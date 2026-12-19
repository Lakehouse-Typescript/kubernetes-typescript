import { isDeepStrictEqual } from "node:util";
import { invalid } from "./errors.js";
import { isRecord, type KubernetesObject, type StatusCause } from "./types.js";

export function validateStorageVersionMigration(
  object: KubernetesObject,
  previous?: KubernetesObject,
  statusOnly = false,
): void {
  const causes: StatusCause[] = [];
  const add = (field: string, message: string): void => {
    causes.push({ reason: "FieldValueInvalid", field, message });
  };
  if (!statusOnly) {
    const resource = isRecord(object.spec?.resource) ? object.spec.resource : {};
    if (typeof resource.resource !== "string" || !/^[a-z](?:[-a-z0-9]*[a-z0-9])?$/.test(resource.resource) ||
      resource.resource.length > 63) add("spec.resource.resource", "must be a DNS 1035 label");
    const group = resource.group ?? "";
    if (typeof group !== "string" || group.length > 253 || (group !== "" && !group.split(".").every((part) =>
      part.length <= 63 && /^[a-z0-9](?:[-a-z0-9]*[a-z0-9])?$/.test(part)))) {
      add("spec.resource.group", "must be a DNS subdomain");
    }
    if (previous !== undefined && !isDeepStrictEqual(object.spec, previous.spec)) add("spec", "field is immutable");
  } else {
    const version = object.status?.resourceVersion;
    if (version !== undefined && version !== "" && (typeof version !== "string" || !/^[0-9]+$/.test(version))) {
      add("status.resourceVersion", "must be a non-negative integer");
    }
    if (previous?.status?.resourceVersion && version !== previous.status.resourceVersion) {
      add("status.resourceVersion", "field is immutable once set");
    }
    const conditions = Array.isArray(object.status?.conditions) ? object.status.conditions : [];
    const oldConditions = Array.isArray(previous?.status?.conditions) ? previous.status.conditions : [];
    const types = new Set<string>();
    const isTrue = (items: unknown[], type: string): boolean => items.some((item) => isRecord(item) && item.type === type && item.status === "True");
    for (const [index, condition] of conditions.entries()) {
      const field = "status.conditions[" + index + "]";
      if (!isRecord(condition) || typeof condition.type !== "string" || condition.type === "" || types.has(condition.type)) {
        add(field + ".type", "must be a unique condition type");
        continue;
      }
      types.add(condition.type);
      if (!["True", "False", "Unknown"].includes(String(condition.status))) add(field + ".status", "must be True, False, or Unknown");
      if (typeof condition.reason !== "string" || condition.reason === "") add(field + ".reason", "is required");
      if (typeof condition.message !== "string") add(field + ".message", "is required");
      if (typeof condition.lastTransitionTime !== "string" || !Number.isFinite(Date.parse(condition.lastTransitionTime))) {
        add(field + ".lastTransitionTime", "must be a valid timestamp");
      }
      if (condition.observedGeneration !== undefined && (!Number.isSafeInteger(condition.observedGeneration) || Number(condition.observedGeneration) < 0)) {
        add(field + ".observedGeneration", "must be a non-negative integer");
      }
    }
    if (isTrue(conditions, "Succeeded") && isTrue(conditions, "Failed")) add("status.conditions", "success and failure are mutually exclusive");
    for (const type of ["Succeeded", "Failed"]) {
      if (isTrue(oldConditions, type) && !isTrue(conditions, type)) add("status.conditions", type + " cannot be cleared");
    }
  }
  if (causes.length > 0) throw invalid(object.kind, object.metadata.name, causes);
}
