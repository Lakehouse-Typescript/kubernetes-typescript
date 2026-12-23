import { AdmissionReadBatch } from "./admission-read-batch.js";
import { record } from "../api/json.js";
import { taintInteger } from "../api/taint-toleration.js";
import { ApiError, invalid } from "../api/errors.js";
import type { ResourceDefinition, ResourceRegistry } from "../api/resources.js";
import type { KubernetesObject, StatusCause } from "../api/types.js";
import type { ObjectStore } from "../storage/object-store.js";

type RecordValue = Record<string, unknown>;

interface ExactQuantity {
  numerator: bigint;
  denominator: bigint;
}


function objectName(object: KubernetesObject): string | undefined {
  return typeof object.metadata.name === "string" ? object.metadata.name : undefined;
}

function podResource(resource: ResourceDefinition): boolean {
  return resource.group === "" && resource.version === "v1" && resource.plural === "pods";
}

function runtimeClassResource(resource: ResourceDefinition): boolean {
  return resource.group === "node.k8s.io" && resource.version === "v1" && resource.plural === "runtimeclasses";
}

function gcd(left: bigint, right: bigint): bigint {
  let a = left < 0n ? -left : left;
  let b = right < 0n ? -right : right;
  while (b !== 0n) {
    const remainder = a % b;
    a = b;
    b = remainder;
  }
  return a === 0n ? 1n : a;
}

function exactQuantity(value: unknown): ExactQuantity | undefined {
  if (typeof value !== "string" && typeof value !== "number") return undefined;
  const match = /^([+-]?)(?:(\d+)(?:\.(\d*))?|\.(\d+))(?:[eE]([+-]?\d+))?([a-zA-Z]*)$/.exec(String(value));
  if (match === null || match[1] === "-") return undefined;

  const whole = match[2] ?? "0";
  const fraction = match[3] ?? match[4] ?? "";
  const exponent = Number(match[5] ?? "0");
  if (!Number.isSafeInteger(exponent) || Math.abs(exponent) > 100) return undefined;

  let numerator = BigInt(whole + fraction);
  let denominator = 10n ** BigInt(fraction.length);
  if (exponent > 0) numerator *= 10n ** BigInt(exponent);
  else if (exponent < 0) denominator *= 10n ** BigInt(-exponent);

  const decimalFactors: Record<string, ExactQuantity> = {
    "": { numerator: 1n, denominator: 1n },
    n: { numerator: 1n, denominator: 1_000_000_000n },
    u: { numerator: 1n, denominator: 1_000_000n },
    m: { numerator: 1n, denominator: 1_000n },
    k: { numerator: 1_000n, denominator: 1n },
    K: { numerator: 1_000n, denominator: 1n },
    M: { numerator: 1_000_000n, denominator: 1n },
    G: { numerator: 1_000_000_000n, denominator: 1n },
    T: { numerator: 1_000_000_000_000n, denominator: 1n },
    P: { numerator: 1_000_000_000_000_000n, denominator: 1n },
    E: { numerator: 1_000_000_000_000_000_000n, denominator: 1n },
  };
  const binaryFactors: Record<string, bigint> = {
    Ki: 1n << 10n,
    Mi: 1n << 20n,
    Gi: 1n << 30n,
    Ti: 1n << 40n,
    Pi: 1n << 50n,
    Ei: 1n << 60n,
  };
  const suffix = match[6] ?? "";
  const decimalFactor = decimalFactors[suffix];
  const binaryFactor = binaryFactors[suffix];
  if (decimalFactor === undefined && binaryFactor === undefined) return undefined;
  if (decimalFactor !== undefined) {
    numerator *= decimalFactor.numerator;
    denominator *= decimalFactor.denominator;
  } else {
    numerator *= binaryFactor as bigint;
  }

  const divisor = gcd(numerator, denominator);
  return { numerator: numerator / divisor, denominator: denominator / divisor };
}

function quantityMapsEqual(left: unknown, right: unknown): boolean {
  const leftRecord = record(left);
  const rightRecord = record(right);
  if (left !== undefined && leftRecord === undefined) return false;
  if (right !== undefined && rightRecord === undefined) return false;
  const leftMap = leftRecord ?? {};
  const rightMap = rightRecord ?? {};
  const leftKeys = Object.keys(leftMap).sort();
  const rightKeys = Object.keys(rightMap).sort();
  if (leftKeys.length !== rightKeys.length || leftKeys.some((key, index) => key !== rightKeys[index])) return false;
  return leftKeys.every((key) => {
    const leftQuantity = exactQuantity(leftMap[key]);
    const rightQuantity = exactQuantity(rightMap[key]);
    return leftQuantity !== undefined && rightQuantity !== undefined &&
      leftQuantity.numerator * rightQuantity.denominator === rightQuantity.numerator * leftQuantity.denominator;
  });
}

function quantityMapCauses(value: unknown, field: string): StatusCause[] {
  if (value === undefined) return [];
  const values = record(value);
  if (values === undefined) {
    return [{
      reason: "FieldValueInvalid",
      message: "must be a resource quantity map",
      field,
    }];
  }
  const causes: StatusCause[] = [];
  for (const [resource, quantity] of Object.entries(values)) {
    if (resource === "") {
      causes.push({
        reason: "FieldValueInvalid",
        message: "resource name must not be empty",
        field,
      });
      continue;
    }
    if (exactQuantity(quantity) !== undefined) continue;
    causes.push({
      reason: "FieldValueInvalid",
      message: "must be a valid non-negative resource quantity",
      field: field + "." + resource,
    });
  }
  return causes;
}

function runtimeClassOverhead(runtimeClass: KubernetesObject | undefined): unknown {
  return record(runtimeClass?.overhead)?.podFixed;
}

function runtimeClassTolerations(runtimeClass: KubernetesObject): RecordValue[] {
  const scheduling = record(runtimeClass.scheduling);
  return Array.isArray(scheduling?.tolerations)
    ? scheduling.tolerations.map(record).filter((value): value is RecordValue => value !== undefined)
    : [];
}

function tolerationOperator(toleration: RecordValue): string {
  return typeof toleration.operator === "string" && toleration.operator !== ""
    ? toleration.operator
    : "Equal";
}

function tolerationSeconds(toleration: RecordValue): number | undefined {
  return typeof toleration.tolerationSeconds === "number" ? toleration.tolerationSeconds : undefined;
}

function tolerationIsSuperset(superset: RecordValue, subset: RecordValue): boolean {
  const wildcardKey = (superset.key ?? "") === "" && tolerationOperator(superset) === "Exists";
  if (!wildcardKey && (superset.key ?? "") !== (subset.key ?? "")) return false;
  if ((superset.effect ?? "") !== "" && superset.effect !== subset.effect) return false;
  if (superset.effect === "NoExecute" && tolerationSeconds(superset) !== undefined) {
    const supersetSeconds = tolerationSeconds(superset) as number;
    const subsetSeconds = tolerationSeconds(subset);
    if (subsetSeconds === undefined || subsetSeconds > supersetSeconds) return false;
  }
  const operator = tolerationOperator(superset);
  if (operator === "Exists") return true;
  if (operator === "Lt" || operator === "Gt") {
    return tolerationOperator(subset) === operator && superset.value === subset.value;
  }
  return operator === "Equal" &&
    tolerationOperator(subset) === "Equal" &&
    (superset.value ?? "") === (subset.value ?? "");
}

function mergeTolerations(podTolerations: RecordValue[], classTolerations: RecordValue[]): RecordValue[] {
  const merged: RecordValue[] = [];
  for (const toleration of [...podTolerations, ...classTolerations]) {
    if (merged.some((existing) => tolerationIsSuperset(existing, toleration))) continue;
    for (let index = merged.length - 1; index >= 0; index -= 1) {
      if (tolerationIsSuperset(toleration, merged[index] as RecordValue)) merged.splice(index, 1);
    }
    merged.push(structuredClone(toleration));
  }
  return merged;
}

function immutablePodCauses(
  object: KubernetesObject,
  previous: KubernetesObject,
): StatusCause[] {
  const nextSpec = record(object.spec) ?? {};
  const previousSpec = record(previous.spec) ?? {};
  const causes: StatusCause[] = [];
  const normalizedName = (value: unknown): unknown => value === "" ? undefined : value;
  if (normalizedName(nextSpec.runtimeClassName) !== normalizedName(previousSpec.runtimeClassName)) {
    causes.push({
      reason: "FieldValueForbidden",
      message: "field is immutable",
      field: "spec.runtimeClassName",
    });
  }
  if (!quantityMapsEqual(nextSpec.overhead, previousSpec.overhead)) {
    causes.push({
      reason: "FieldValueForbidden",
      message: "field is immutable",
      field: "spec.overhead",
    });
  }
  return causes;
}

export class RuntimeClassAdmission {
  private readonly reads = new AdmissionReadBatch<KubernetesObject | undefined>();

  constructor(
    private readonly store: ObjectStore,
    private readonly registry: ResourceRegistry,
  ) {}

  async mutateForCreate(resource: ResourceDefinition, object: KubernetesObject): Promise<void> {
    if (!podResource(resource)) return;
    const spec = record(object.spec);
    if (spec === undefined) return;
    const runtimeClass = await this.resolvePodRuntimeClass(object, spec);
    if (runtimeClass === undefined) return;

    const expectedOverhead = runtimeClassOverhead(runtimeClass);
    if (runtimeClass.overhead !== undefined && runtimeClass.overhead !== null) {
      const submittedOverhead = record(spec.overhead);
      if (spec.overhead !== undefined && submittedOverhead === undefined) {
        throw this.podAdmissionError(object, "Pod overhead must be a resource map", [{
          reason: "FieldValueInvalid",
          message: "must be a resource map",
          field: "spec.overhead",
        }]);
      }
      if (submittedOverhead !== undefined && Object.keys(submittedOverhead).length > 0 &&
        !quantityMapsEqual(spec.overhead, expectedOverhead)) {
        throw this.podAdmissionError(object, "Pod overhead does not match its RuntimeClass", [{
          reason: "FieldValueInvalid",
          message: "must match the overhead specified by the RuntimeClass",
          field: "spec.overhead",
        }]);
      }
      if (expectedOverhead === undefined) delete spec.overhead;
      else spec.overhead = structuredClone(expectedOverhead);
    }

    const scheduling = record(runtimeClass.scheduling) ?? {};
    const runtimeSelector = record(scheduling.nodeSelector) ?? {};
    if (spec.nodeSelector !== undefined && record(spec.nodeSelector) === undefined) {
      throw this.podAdmissionError(object, "Pod nodeSelector must be an object");
    }
    const podSelector = record(spec.nodeSelector) ?? {};
    for (const [key, value] of Object.entries(runtimeSelector)) {
      if (Object.hasOwn(podSelector, key) && podSelector[key] !== value) {
        throw this.podAdmissionError(object, "Pod nodeSelector conflicts with its RuntimeClass", [{
          reason: "FieldValueInvalid",
          message: "conflicts with the RuntimeClass scheduling nodeSelector",
          field: "spec.nodeSelector." + key,
        }]);
      }
      podSelector[key] = value;
    }
    if (Object.keys(podSelector).length > 0) spec.nodeSelector = podSelector;

    if (spec.tolerations !== undefined && !Array.isArray(spec.tolerations)) {
      throw this.podAdmissionError(object, "Pod tolerations must be an array");
    }
    const podTolerations = Array.isArray(spec.tolerations)
      ? spec.tolerations.map(record).filter((value): value is RecordValue => value !== undefined)
      : [];
    const classTolerations = runtimeClassTolerations(runtimeClass);
    if (podTolerations.length > 0 || classTolerations.length > 0) {
      spec.tolerations = mergeTolerations(podTolerations, classTolerations);
    }
  }

  async validateWrite(
    resource: ResourceDefinition,
    object: KubernetesObject,
    previous: KubernetesObject | undefined,
    operation: "create" | "update",
  ): Promise<void> {
    if (runtimeClassResource(resource)) {
      const causes = this.runtimeClassValidationCauses(object);
      if (previous !== undefined && previous.handler !== object.handler) {
        causes.push({
          reason: "FieldValueForbidden",
          message: "field is immutable",
          field: "handler",
        });
      }
      if (causes.length > 0) {
        throw invalid("RuntimeClass", objectName(object), causes);
      }
      return;
    }
    if (!podResource(resource)) return;

    if (operation === "update" && previous !== undefined) {
      const causes = immutablePodCauses(object, previous);
      if (causes.length > 0) throw invalid("Pod", objectName(object), causes);
      return;
    }

    const spec = record(object.spec);
    if (spec === undefined) return;
    const runtimeClass = await this.resolvePodRuntimeClass(object, spec);
    const expectedOverhead = runtimeClassOverhead(runtimeClass);
    const classHasOverhead = runtimeClass !== undefined &&
      runtimeClass.overhead !== undefined &&
      runtimeClass.overhead !== null;
    if (classHasOverhead
      ? !quantityMapsEqual(spec.overhead, expectedOverhead)
      : spec.overhead !== undefined) {
      throw this.podAdmissionError(object, "Pod overhead does not match its RuntimeClass", [{
        reason: "FieldValueInvalid",
        message: classHasOverhead
          ? "must match the overhead specified by the RuntimeClass"
          : "requires a RuntimeClass that defines overhead",
        field: "spec.overhead",
      }]);
    }
    if (runtimeClass === undefined) return;

    const runtimeSelector = record(record(runtimeClass.scheduling)?.nodeSelector) ?? {};
    const podSelector = record(spec.nodeSelector) ?? {};
    for (const [key, value] of Object.entries(runtimeSelector)) {
      if (podSelector[key] === value) continue;
      throw this.podAdmissionError(object, "Pod nodeSelector does not include its RuntimeClass scheduling constraints", [{
        reason: "FieldValueInvalid",
        message: "must match the RuntimeClass scheduling nodeSelector",
        field: "spec.nodeSelector." + key,
      }]);
    }
    const podTolerations = Array.isArray(spec.tolerations)
      ? spec.tolerations.map(record).filter((value): value is RecordValue => value !== undefined)
      : [];
    for (const toleration of runtimeClassTolerations(runtimeClass)) {
      if (podTolerations.some((podToleration) => tolerationIsSuperset(podToleration, toleration))) continue;
      throw this.podAdmissionError(object, "Pod tolerations do not include its RuntimeClass scheduling constraints", [{
        reason: "FieldValueInvalid",
        message: "must include the RuntimeClass tolerations",
        field: "spec.tolerations",
      }]);
    }
  }

  private async resolvePodRuntimeClass(
    pod: KubernetesObject,
    spec: RecordValue,
  ): Promise<KubernetesObject | undefined> {
    const requested = spec.runtimeClassName;
    if (requested === undefined || requested === "") return undefined;
    if (typeof requested !== "string") {
      throw this.podAdmissionError(pod, "Pod spec.runtimeClassName must be a string", [{
        reason: "FieldValueInvalid",
        message: "must be a string",
        field: "spec.runtimeClassName",
      }]);
    }
    const resource = this.registry.getByPlural("runtimeclasses", "node.k8s.io", "v1");
    if (resource === undefined) throw new Error("RuntimeClass API resource is not registered");
    const runtimeClass = await this.reads.read(requested, () => this.store.get(resource, undefined, requested));
    if (runtimeClass === undefined) {
      throw this.podAdmissionError(pod, "RuntimeClass " + requested + " was not found", [{
        reason: "FieldValueNotFound",
        message: "RuntimeClass " + requested + " was not found",
        field: "spec.runtimeClassName",
      }]);
    }
    return runtimeClass;
  }

  private runtimeClassValidationCauses(runtimeClass: KubernetesObject): StatusCause[] {
    const causes: StatusCause[] = [];
    const handler = runtimeClass.handler;
    if (typeof handler !== "string" || handler.length === 0 ||
      handler.length > 63 || !/^[a-z0-9](?:[-a-z0-9]*[a-z0-9])?$/.test(handler)) {
      causes.push({
        reason: "FieldValueInvalid",
        message: "must be a non-empty lowercase DNS label",
        field: "handler",
      });
    }
    const overhead = record(runtimeClass.overhead);
    if (runtimeClass.overhead !== undefined && overhead === undefined) {
      causes.push({
        reason: "FieldValueInvalid",
        message: "must be an overhead object",
        field: "overhead",
      });
    } else if (overhead !== undefined) {
      causes.push(...quantityMapCauses(overhead.podFixed, "overhead.podFixed"));
    }
    const scheduling = record(runtimeClass.scheduling);
    if (runtimeClass.scheduling !== undefined && scheduling === undefined) {
      causes.push({
        reason: "FieldValueInvalid",
        message: "must be a scheduling object",
        field: "scheduling",
      });
    }
    const nodeSelector = record(scheduling?.nodeSelector);
    if (scheduling?.nodeSelector !== undefined && nodeSelector === undefined) {
      causes.push({
        reason: "FieldValueInvalid",
        message: "must be a node selector map",
        field: "scheduling.nodeSelector",
      });
    }
    if (nodeSelector !== undefined) {
      for (const [key, value] of Object.entries(nodeSelector)) {
        if (typeof value !== "string") {
          causes.push({
            reason: "FieldValueInvalid",
            message: "must be a string",
            field: "scheduling.nodeSelector." + key,
          });
        }
      }
    }
    if (scheduling?.tolerations !== undefined && !Array.isArray(scheduling.tolerations)) {
      causes.push({
        reason: "FieldValueInvalid",
        message: "must be an array",
        field: "scheduling.tolerations",
      });
    } else if (Array.isArray(scheduling?.tolerations)) {
      scheduling.tolerations.forEach((rawToleration, index) => {
        const field = "scheduling.tolerations[" + index + "]";
        const toleration = record(rawToleration);
        if (toleration === undefined) {
          causes.push({ reason: "FieldValueInvalid", message: "must be an object", field });
          return;
        }
        const key = toleration.key;
        const value = toleration.value;
        const operator = tolerationOperator(toleration);
        const effect = toleration.effect;
        const seconds = toleration.tolerationSeconds;
        if (toleration.operator !== undefined && typeof toleration.operator !== "string") {
          causes.push({
            reason: "FieldValueInvalid",
            message: "must be a string",
            field: field + ".operator",
          });
        }
        if (key !== undefined && typeof key !== "string") {
          causes.push({ reason: "FieldValueInvalid", message: "must be a string", field: field + ".key" });
        } else if ((key === undefined || key === "") && operator !== "Exists") {
          causes.push({
            reason: "FieldValueInvalid",
            message: "an empty key requires the Exists operator",
            field: field + ".key",
          });
        }
        if (this.registry.taintTolerationComparisonOperators && (operator === "Lt" || operator === "Gt") && taintInteger(value) === undefined) {
          causes.push({ reason: "FieldValueInvalid", message: "must be a canonical 64-bit decimal integer", field: field + ".value" });
        } else if (operator !== "Equal" && operator !== "Exists" &&
          !(this.registry.taintTolerationComparisonOperators && (operator === "Lt" || operator === "Gt"))) {
          causes.push({
            reason: "FieldValueNotSupported",
            message: "operator must be Equal or Exists",
            field: field + ".operator",
          });
        }
        if (operator === "Exists" && value !== undefined && value !== "") {
          causes.push({
            reason: "FieldValueForbidden",
            message: "value must be empty when operator is Exists",
            field: field + ".value",
          });
        }
        if (value !== undefined && typeof value !== "string") {
          causes.push({ reason: "FieldValueInvalid", message: "must be a string", field: field + ".value" });
        }
        if (effect !== undefined && !["", "NoSchedule", "PreferNoSchedule", "NoExecute"].includes(String(effect))) {
          causes.push({
            reason: "FieldValueNotSupported",
            message: "effect must be NoSchedule, PreferNoSchedule, or NoExecute",
            field: field + ".effect",
          });
        }
        if (seconds !== undefined &&
          (typeof seconds !== "number" || !Number.isSafeInteger(seconds) || effect !== "NoExecute")) {
          causes.push({
            reason: "FieldValueInvalid",
            message: "tolerationSeconds must be an integer for NoExecute",
            field: field + ".tolerationSeconds",
          });
        }
      });
    }
    return causes;
  }

  private podAdmissionError(pod: KubernetesObject, message: string, causes: StatusCause[] = []): ApiError {
    return new ApiError("Forbidden", message, {
      name: objectName(pod),
      kind: "Pod",
      ...(causes.length === 0 ? {} : { causes }),
    });
  }
}
