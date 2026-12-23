import { isRecord, type KubernetesObject, type StatusCause } from "./types.js";
import { validQualifiedName } from "./validation-names.js";

export const annotationLimit = 256 * 1024;

function add(causes: StatusCause[], field: string, message: string, reason = "FieldValueInvalid"): void {
  causes.push({ reason, field, message });
}

export function labelValue(value: unknown): boolean {
  return typeof value === "string" && (value === "" ||
    value.length <= 63 && /^[A-Za-z0-9](?:[-A-Za-z0-9_.]*[A-Za-z0-9])?$/.test(value));
}

function list(value: unknown): unknown[] {
  return Array.isArray(value) ? value : [];
}

export function isManagedFieldsReset(value: unknown): boolean {
  if (!Array.isArray(value)) return false;
  if (value.length === 0) return true;
  if (value.length !== 1 || !isRecord(value[0])) return false;
  return Object.entries(value[0]).every(([key, entry]) =>
    key === "fieldsV1" || key === "time" ? entry == null : entry == null || entry === "");
}

function validFieldSet(value: unknown): boolean {
  if (!isRecord(value)) return false;
  for (const [key, child] of Object.entries(value)) {
    if (key === ".") continue;
    if (key.length < 2 || key[1] !== ":") return false;
    const type = key[0], payload = key.slice(2);
    if (type !== "f" && type !== "k" && type !== "v" && type !== "i") continue;
    if (type === "i" && !/^[+-]?\d+$/.test(payload)) return false;
    if (type === "k" || type === "v") {
      try {
        const decoded: unknown = JSON.parse(payload);
        if (type === "k" && !isRecord(decoded)) return false;
      } catch { return false; }
    }
    if (!validFieldSet(child)) return false;
  }
  return true;
}

export function canDecodeManagedFields(value: unknown): value is NonNullable<KubernetesObject["metadata"]["managedFields"]> {
  return Array.isArray(value) && value.length > 0 && value.every((entry: unknown) =>
    isRecord(entry) && (entry.operation === "Apply" || entry.operation === "Update") &&
    typeof entry.apiVersion === "string" && entry.apiVersion !== "" && entry.fieldsType === "FieldsV1" &&
    (entry.fieldsV1 == null || validFieldSet(entry.fieldsV1)));
}

export function validFieldManager(value: string): boolean {
  return Buffer.byteLength(value) <= 128 && /^[\p{L}\p{M}\p{N}\p{P}\p{S} ]*$/u.test(value);
}

function validateOwners(value: unknown, causes: StatusCause[]): void {
  if (value != null && !Array.isArray(value)) {
    add(causes, "metadata.ownerReferences", "must be an array");
    return;
  }
  let controllers = 0;
  for (const [index, owner] of list(value).entries()) {
    const field = "metadata.ownerReferences[" + index + "]";
    if (!isRecord(owner)) { add(causes, field, "must be an object"); continue; }
    for (const key of ["apiVersion", "kind", "name", "uid"] as const) {
      if (typeof owner[key] !== "string" || owner[key] === "") add(causes, field + "." + key, "is required", "FieldValueRequired");
    }
    if (typeof owner.apiVersion === "string" && owner.apiVersion !== "") {
      const parts = owner.apiVersion.split("/");
      if (parts.length > 2 || parts[parts.length - 1] === "") {
        add(causes, field + ".apiVersion", "must be <group>/<version> or <version>");
      } else if ((owner.apiVersion === "v1" || owner.apiVersion === "/v1") && owner.kind === "Event") {
        add(causes, field, "core v1 Events cannot be owners");
      }
    }
    if (owner.controller === true) controllers++;
  }
  if (controllers > 1) add(causes, "metadata.ownerReferences", "only one owner may be a controller");
}

function validateManagedFields(value: unknown, causes: StatusCause[]): void {
  if (isManagedFieldsReset(value)) return;
  if (value != null && !Array.isArray(value)) {
    add(causes, "metadata.managedFields", "must be an array");
    return;
  }
  for (const [index, entry] of list(value).entries()) {
    const field = "metadata.managedFields[" + index + "]";
    if (!isRecord(entry)) { add(causes, field, "must be an object"); continue; }
    if (entry.operation == null || entry.operation === "") add(causes, field + ".operation", "is required", "FieldValueRequired");
    else if (entry.operation !== "Apply" && entry.operation !== "Update") {
      add(causes, field + ".operation", "must be Apply or Update", "FieldValueNotSupported");
    }
    if (entry.fieldsType != null && entry.fieldsType !== "" && entry.fieldsType !== "FieldsV1") {
      add(causes, field + ".fieldsType", "must be FieldsV1");
    }
    if (typeof entry.manager === "string" && !validFieldManager(entry.manager)) {
      add(causes, field + ".manager", "must contain printable characters and fit in 128 bytes");
    }
    if (typeof entry.subresource === "string" && Buffer.byteLength(entry.subresource) > 256) {
      add(causes, field + ".subresource", "must be at most 256 bytes", "FieldValueTooLong");
    }
  }
}

export function validateLabels(labels: unknown, field: string, causes: StatusCause[]): void {
  for (const [key, value] of Object.entries(isRecord(labels) ? labels : {})) {
    if (!validQualifiedName(key)) add(causes, field, "invalid label key " + JSON.stringify(key));
    if (!labelValue(value)) add(causes, field, "invalid label value for " + JSON.stringify(key));
  }
}

export function validateAnnotations(annotations: unknown, field: string, causes: StatusCause[]): void {
  let bytes = 0;
  for (const [key, value] of Object.entries(isRecord(annotations) ? annotations : {})) {
    if (!validQualifiedName(key.toLowerCase())) add(causes, field, "invalid annotation key " + JSON.stringify(key));
    bytes += Buffer.byteLength(key) + Buffer.byteLength(String(value));
  }
  if (bytes > annotationLimit) add(causes, field, "must be at most 262144 bytes", "FieldValueTooLong");
}

export function metadataCauses(object: KubernetesObject, namespaced: boolean, previous?: KubernetesObject): StatusCause[] {
  const causes: StatusCause[] = [], metadata = object.metadata;
  const namespace = metadata.namespace ?? "";
  if (namespaced && namespace === "") add(causes, "metadata.namespace", "is required", "FieldValueRequired");
  else if (namespaced && (namespace.length > 63 || !/^[a-z0-9](?:[-a-z0-9]*[a-z0-9])?$/.test(namespace))) {
    add(causes, "metadata.namespace", "must be a valid DNS label");
  } else if (!namespaced && namespace !== "") add(causes, "metadata.namespace", "may not be set for cluster-scoped resources", "FieldValueForbidden");
  validateLabels(metadata.labels, "metadata.labels", causes);
  validateAnnotations(metadata.annotations, "metadata.annotations", causes);
  validateOwners(metadata.ownerReferences, causes);
  validateManagedFields(metadata.managedFields, causes);
  if (metadata.generation !== undefined && (!Number.isInteger(metadata.generation) || metadata.generation < 0)) {
    add(causes, "metadata.generation", "must be a nonnegative integer");
  }
  const finalizers = list(metadata.finalizers);
  if (metadata.finalizers != null && !Array.isArray(metadata.finalizers)) add(causes, "metadata.finalizers", "must be an array");
  if (previous === undefined) {
    for (const finalizer of finalizers) {
      if (!validQualifiedName(finalizer)) add(causes, "metadata.finalizers", "must contain valid qualified names");
    }
    if (finalizers.includes("orphan") && finalizers.includes("foregroundDeletion")) {
      add(causes, "metadata.finalizers", "orphan and foregroundDeletion cannot both be set");
    }
  } else {
    if (previous.metadata.deletionTimestamp !== undefined) {
      const oldFinalizers = new Set(previous.metadata.finalizers ?? []);
      if (finalizers.some((finalizer) => !oldFinalizers.has(finalizer as string))) {
        add(causes, "metadata.finalizers", "new finalizers cannot be added during deletion", "FieldValueForbidden");
      }
    }
    if (metadata.generation !== undefined && metadata.generation < (previous.metadata.generation ?? 0)) {
      add(causes, "metadata.generation", "must not be decremented");
    }
  }
  return causes;
}
