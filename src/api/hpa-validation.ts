import { parseQuantityRatio } from "../scheduler/quantities.js";
import { hpaToV2 } from "./hpa-version-conversion.js";
import { isRecord, type KubernetesObject, type StatusCause } from "./types.js";

type Fields = Record<string, unknown>;
const metricFields: Record<string, string> = {
  Object: "object", Pods: "pods", Resource: "resource", ContainerResource: "containerResource", External: "external",
};

function fields(value: unknown): Fields {
  return isRecord(value) ? value : {};
}

function v2(object: KubernetesObject): KubernetesObject {
  return object.apiVersion === "autoscaling/v1" ? hpaToV2(object) : object;
}

function int32(value: unknown): value is number {
  return typeof value === "number" && Number.isInteger(value) && value >= -2_147_483_648 && value <= 2_147_483_647;
}

function pathName(value: unknown): value is string {
  return typeof value === "string" && value !== "" && value !== "." && value !== ".." && !/[/%]/.test(value);
}

function groupVersion(value: unknown, allowCore: boolean): boolean {
  if (value == null || value === "") return allowCore;
  if (typeof value !== "string") return false;
  const parts = value.split("/");
  return parts.length === 1 ? allowCore : parts.length === 2 && parts.every((part) => part !== "");
}

function qualifiedName(value: string): boolean {
  const parts = value.split("/");
  const name = parts.at(-1) ?? "";
  if (parts.length > 2 || name.length > 63 || !/^[A-Za-z0-9](?:[-_.A-Za-z0-9]*[A-Za-z0-9])?$/.test(name)) return false;
  if (parts.length === 1) return true;
  const prefix = parts[0] ?? "";
  return prefix.length > 0 && prefix.length <= 253 && prefix.split(".").every((part) =>
    part.length <= 63 && /^[a-z0-9](?:[-a-z0-9]*[a-z0-9])?$/.test(part),
  );
}

function containerResourceName(value: unknown): boolean {
  if (typeof value !== "string" || !qualifiedName(value)) return false;
  if (!value.includes("/")) return ["cpu", "memory", "ephemeral-storage"].includes(value) || value.startsWith("hugepages-");
  return value.includes("kubernetes.io/") || !value.startsWith("requests.");
}

function add(causes: StatusCause[], reason: string, field: string, message: string): void {
  causes.push({ reason, field, message });
}

function requiredName(value: unknown, field: string, causes: StatusCause[]): void {
  if (value == null || value === "") add(causes, "FieldValueRequired", field, "must be specified");
  else if (!pathName(value)) add(causes, "FieldValueInvalid", field, "must be a valid path segment");
}

function reference(
  value: unknown, field: string, causes: StatusCause[], allowCore: boolean, skipVersion: boolean,
): void {
  const ref = fields(value);
  requiredName(ref.kind, field + ".kind", causes);
  requiredName(ref.name, field + ".name", causes);
  if (!skipVersion && !groupVersion(ref.apiVersion, allowCore || ref.kind === "ReplicationController")) {
    add(causes, "FieldValueInvalid", field + ".apiVersion", "must specify a valid API group and version");
  }
}

function positiveQuantity(value: unknown): boolean {
  const quantity = parseQuantityRatio(value);
  return quantity !== undefined && quantity.numerator > 0n;
}

function metricTarget(value: unknown, field: string, causes: StatusCause[]): Fields {
  const target = fields(value);
  if (!["Utilization", "Value", "AverageValue"].includes(String(target.type))) {
    add(causes, target.type == null || target.type === "" ? "FieldValueRequired" : "FieldValueInvalid",
      field + ".type", "must be Utilization, Value, or AverageValue");
  }
  for (const key of ["value", "averageValue"]) {
    if (target[key] != null && !positiveQuantity(target[key])) add(causes, "FieldValueInvalid", field + "." + key, "must be positive");
  }
  if (target.averageUtilization != null && (!int32(target.averageUtilization) || target.averageUtilization < 1)) {
    add(causes, "FieldValueInvalid", field + ".averageUtilization", "must be greater than zero");
  }
  return target;
}

function metricSource(type: string, source: Fields, field: string, causes: StatusCause[], skipObjectVersion: boolean): void {
  const target = metricTarget(source.target, field + ".target", causes);
  if (type === "Object" || type === "Pods" || type === "External") {
    requiredName(fields(source.metric).name, field + ".metric.name", causes);
  }
  if (type === "Object") reference(source.describedObject, field + ".describedObject", causes, true, skipObjectVersion);
  if (type === "Object" || type === "External") {
    if (target.value == null && target.averageValue == null) {
      add(causes, "FieldValueRequired", field + ".target.averageValue", "must specify a target value or average value");
    }
    if (type === "External" && target.value != null && target.averageValue != null) {
      add(causes, "FieldValueForbidden", field + ".target.value", "cannot set both value and averageValue");
    }
  }
  if (type === "Pods" && target.averageValue == null) {
    add(causes, "FieldValueRequired", field + ".target.averageValue", "must specify a positive average value");
  }
  if (type === "Resource" || type === "ContainerResource") {
    if (source.name == null || source.name === "") add(causes, "FieldValueRequired", field + ".name", "must specify a resource name");
    else if (typeof source.name !== "string") add(causes, "FieldValueInvalid", field + ".name", "must be a resource name");
    else if (type === "ContainerResource" && !containerResourceName(source.name)) {
      add(causes, "FieldValueInvalid", field + ".name", "must be a valid container resource name");
    }
    if (type === "ContainerResource" && (typeof source.container !== "string" || source.container.length > 63 ||
      !/^[a-z0-9](?:[-a-z0-9]*[a-z0-9])?$/.test(source.container))) {
      add(causes, source.container == null || source.container === "" ? "FieldValueRequired" : "FieldValueInvalid",
        field + ".container", "must specify a valid container name");
    }
    if (target.averageUtilization == null && target.averageValue == null) {
      add(causes, "FieldValueRequired", field + ".target.averageUtilization", "must specify utilization or average value");
    } else if (target.averageUtilization != null && target.averageValue != null) {
      add(causes, "FieldValueForbidden", field + ".target.averageValue", "cannot set both utilization and average value");
    }
  }
}

function metricSpec(value: unknown, field: string, causes: StatusCause[], skipObjectVersion: boolean): void {
  const metric = fields(value);
  const type = typeof metric.type === "string" ? metric.type : "";
  const expected = Object.hasOwn(metricFields, type) ? metricFields[type] : undefined;
  if (expected === undefined) add(causes, type === "" ? "FieldValueRequired" : "FieldValueNotSupported",
    field + ".type", "must specify a supported metric source type");
  const present = Object.entries(metricFields).filter(([, key]) => metric[key] != null);
  if (expected !== undefined && metric[expected] == null) {
    add(causes, "FieldValueRequired", field + "." + expected, "must populate the selected metric source");
  }
  for (const [sourceType, key] of present) {
    if (key !== expected) {
      add(causes, "FieldValueForbidden", field + "." + key, "must match the selected metric source");
    } else if (!isRecord(metric[key])) {
      add(causes, "FieldValueInvalid", field + "." + key, "must be an object");
    } else {
      metricSource(sourceType, metric[key], field + "." + key, causes, skipObjectVersion);
    }
  }
}

function scalingRules(value: unknown, field: string, causes: StatusCause[]): void {
  if (value == null) return;
  if (!isRecord(value)) {
    add(causes, "FieldValueInvalid", field, "must be an object");
    return;
  }
  const window = value.stabilizationWindowSeconds;
  if (window != null && (!int32(window) || window < 0 || window > 3600)) {
    add(causes, "FieldValueInvalid", field + ".stabilizationWindowSeconds", "must be between 0 and 3600");
  }
  if (value.selectPolicy != null && !["Max", "Min", "Disabled"].includes(String(value.selectPolicy))) {
    add(causes, "FieldValueNotSupported", field + ".selectPolicy", "must be Max, Min, or Disabled");
  }
  if (!Array.isArray(value.policies) || value.policies.length === 0) {
    add(causes, "FieldValueRequired", field + ".policies", "must specify at least one policy");
    return;
  }
  value.policies.forEach((raw, index) => {
    const policy = fields(raw);
    const path = field + ".policies[" + index + "]";
    if (policy.type !== "Pods" && policy.type !== "Percent") add(causes, "FieldValueNotSupported", path + ".type", "must be Pods or Percent");
    if (!int32(policy.value) || policy.value <= 0) add(causes, "FieldValueInvalid", path + ".value", "must be greater than zero");
    if (!int32(policy.periodSeconds) || policy.periodSeconds < 1 || policy.periodSeconds > 1800) {
      add(causes, "FieldValueInvalid", path + ".periodSeconds", "must be between 1 and 1800");
    }
  });
}

export function validateHpaSpec(object: KubernetesObject, previous: KubernetesObject | undefined, scaleToZero: boolean): StatusCause[] {
  const causes: StatusCause[] = [];
  const spec = fields(v2(object).spec);
  const oldSpec = previous === undefined ? {} : fields(v2(previous).spec);
  const min = spec.minReplicas ?? 1;
  const max = spec.maxReplicas;
  const lowerBound = scaleToZero || oldSpec.minReplicas === 0 ? 0 : 1;
  if (!int32(min) || min < lowerBound) add(causes, "FieldValueInvalid", "spec.minReplicas", "must be at least " + lowerBound);
  if (!int32(max) || max < 1) add(causes, "FieldValueInvalid", "spec.maxReplicas", "must be greater than zero");
  else if (int32(min) && max < min) add(causes, "FieldValueInvalid", "spec.maxReplicas", "must be at least minReplicas");

  const ref = fields(spec.scaleTargetRef);
  const oldRef = fields(oldSpec.scaleTargetRef);
  const sameRefType = previous !== undefined && ref.kind === oldRef.kind && ref.apiVersion === oldRef.apiVersion;
  reference(ref, "spec.scaleTargetRef", causes, false, sameRefType);
  const metrics = Array.isArray(spec.metrics) ? spec.metrics : [];
  const skipObjectVersion = Array.isArray(oldSpec.metrics) && oldSpec.metrics.some((raw) => {
    const metric = fields(raw), described = fields(fields(metric.object).describedObject);
    return metric.type === "Object" && !groupVersion(described.apiVersion, true);
  });
  metrics.forEach((metric, index) => metricSpec(metric, "spec.metrics[" + index + "]", causes, skipObjectVersion));
  if (min === 0 && !metrics.some((raw) => ["Object", "External"].includes(String(fields(raw).type)))) {
    add(causes, "FieldValueForbidden", "spec.metrics", "must include an Object or External metric when minReplicas is zero");
  }
  if (spec.behavior != null) {
    const behavior = fields(spec.behavior);
    scalingRules(behavior.scaleUp, "spec.behavior.scaleUp", causes);
    scalingRules(behavior.scaleDown, "spec.behavior.scaleDown", causes);
  }
  return causes;
}

export function validateHpaStatus(object: KubernetesObject): StatusCause[] {
  const causes: StatusCause[] = [];
  const status = fields(v2(object).status);
  for (const key of ["currentReplicas", "desiredReplicas"]) {
    if (status[key] != null && (!int32(status[key]) || status[key] < 0)) {
      add(causes, "FieldValueInvalid", "status." + key, "must be nonnegative");
    }
  }
  for (const [index, raw] of (Array.isArray(status.conditions) ? status.conditions : []).entries()) {
    const generation = fields(raw).observedGeneration;
    if (generation != null && (typeof generation !== "number" || !Number.isSafeInteger(generation) || generation < 0)) {
      add(causes, "FieldValueInvalid", "status.conditions[" + index + "].observedGeneration", "must be nonnegative");
    }
  }
  return causes;
}
