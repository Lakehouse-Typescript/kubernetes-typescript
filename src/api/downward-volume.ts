import { parseQuantityRatio } from "../scheduler/quantities.js";
import { isRecord, type StatusCause } from "./types.js";
import { validQualifiedName } from "./validation-names.js";

const metadataFields = new Set(["metadata.name", "metadata.namespace", "metadata.uid", "metadata.labels", "metadata.annotations"]);
const environmentFields = new Set(["metadata.name", "metadata.namespace", "metadata.uid", "spec.nodeName", "spec.host",
  "spec.serviceAccountName", "status.hostIP", "status.hostIPs", "status.podIP", "status.podIPs"]);
const resourceFields = new Set(["cpu", "memory", "ephemeral-storage"]);
const decimalScales: Record<string, number> = { n: -9, u: -6, m: -3, "": 0, k: 3, M: 6, G: 9, T: 12, P: 15, E: 18 };

function validDivisor(value: unknown, cpu: boolean): boolean {
  if (typeof value !== "string" && typeof value !== "number") return false;
  const text = String(value);
  const match = /^([+-]?)(\d*)(?:\.(\d*))?(n|u|m|k|M|G|T|P|E|Ki|Mi|Gi|Ti|Pi|Ei|[eE][+-]?\d+)?$/.exec(text);
  if (match === null) return false;
  const magnitude = parseQuantityRatio(text.replace(/^[+-]/, ""));
  if (magnitude === undefined) return false;
  if (magnitude.numerator === 0n) return true;
  if (match[1] === "-") return false;

  const suffix = match[4] ?? "", fraction = match[3] ?? "";
  const binary = suffix.endsWith("i"), exponent = /^[eE][+-]?\d+$/.test(suffix);
  const digits = (match[2] || "0").replace(/^0+(?=\d)/, "");
  const shifted = digits + fraction;
  const scale = (exponent ? Number(suffix.slice(1)) : decimalScales[suffix] ?? 0) - fraction.length;
  const cached = binary
    ? fraction.length === 0 && (BigInt(digits) & 7n) !== 0n
    : scale >= -9 && scale % 3 === 0 && !shifted.endsWith("000") && shifted[0] !== "0";
  const accepted = cpu ? ["1m", "1"] : ["1", "1k", "1M", "1G", "1T", "1P", "1E", "1Ki", "1Mi", "1Gi", "1Ti", "1Pi", "1Ei"];
  if (cached) return accepted.includes(text);

  const equals = (candidate: string): boolean => {
    const other = parseQuantityRatio(candidate)!;
    return magnitude.numerator * other.denominator === other.numerator * magnitude.denominator;
  };
  if (exponent) return equals("1");
  if (binary && magnitude.numerator >= 1024n * magnitude.denominator && magnitude.numerator % magnitude.denominator === 0n) {
    return !cpu && accepted.filter((item) => item.endsWith("i")).some(equals);
  }
  return accepted.filter((item) => !item.endsWith("i")).some(equals);
}

export function validateDownwardSelector(file: Record<string, unknown>, field: string, causes: StatusCause[], volume = true): void {
  const add = (path: string, message: string, reason = "FieldValueInvalid"): void => {
    causes.push({ reason, field: path, message });
  };
  const fieldRef = file.fieldRef, resourceRef = file.resourceFieldRef;
  if (fieldRef == null && resourceRef == null) {
    add(field, "one of fieldRef and resourceFieldRef is required", "FieldValueRequired");
    return;
  }
  if (fieldRef != null && resourceRef != null) add(field, "fieldRef and resourceFieldRef may not be specified together");
  if (fieldRef != null) {
    if (!isRecord(fieldRef)) { add(field + ".fieldRef", "must be a field selector"); return; }
    if (fieldRef.apiVersion !== "v1") add(field + ".fieldRef.apiVersion", "must be v1");
    const value = fieldRef.fieldPath;
    if (typeof value !== "string" || value === "") { add(field + ".fieldRef.fieldPath", "Required value", "FieldValueRequired"); return; }
    const subscriptStart = value.indexOf("['");
    if (subscriptStart > 0 && value.endsWith("']")) {
      const name = value.slice(0, subscriptStart), key = value.slice(subscriptStart + 2, -2);
      if ((name !== "metadata.labels" && name !== "metadata.annotations") ||
          !validQualifiedName(name === "metadata.annotations" ? key.toLowerCase() : key)) {
        add(field + ".fieldRef.fieldPath", "must select a valid label or annotation key");
      }
    } else if (!(volume ? metadataFields : environmentFields).has(value)) add(field + ".fieldRef.fieldPath", "unsupported downward API field");
    return;
  }
  if (!isRecord(resourceRef)) { add(field + ".resourceFieldRef", "must be a resource selector"); return; }
  if (volume && (typeof resourceRef.containerName !== "string" || resourceRef.containerName === "")) {
    add(field + ".resourceFieldRef.containerName", "Required value", "FieldValueRequired");
  }
  const resource = resourceRef.resource;
  if (typeof resource !== "string" || resource === "") {
    add(field + ".resourceFieldRef.resource", "Required value", "FieldValueRequired");
  } else {
    const match = /^(requests|limits)\.(.+)$/.exec(resource);
    const name = match?.[2] ?? "";
    if (!resourceFields.has(name) && !name.startsWith("hugepages-")) {
      add(field + ".resourceFieldRef.resource", "unsupported downward API resource");
    } else if (resourceRef.divisor != null && !validDivisor(resourceRef.divisor, name === "cpu")) {
      add(field + ".resourceFieldRef.divisor", "unsupported divisor for this resource");
    }
  }
}

export function validateDownwardVolume(source: Record<string, unknown>, field: string, causes: StatusCause[]): void {
  if (source.defaultMode != null && (typeof source.defaultMode !== "number" || !Number.isInteger(source.defaultMode) ||
      source.defaultMode < 0 || source.defaultMode > 0o777)) {
    causes.push({ reason: "FieldValueInvalid", message: "must be between 0000 and 0777", field: field + ".defaultMode" });
  }
  if (!Array.isArray(source.items)) return;
  source.items.forEach((item, index) => {
    if (!isRecord(item)) return;
    const path = field + ".items[" + index + "]";
    if (typeof item.path !== "string" || item.path === "") {
      causes.push({ reason: "FieldValueRequired", message: "Required value", field: path + ".path" });
    } else if (item.path.startsWith("/") || item.path.startsWith("..") || item.path.split("/").includes("..")) {
      causes.push({ reason: "FieldValueInvalid", message: "must be a non-reserved relative path", field: path + ".path" });
    }
    if (item.mode != null && (typeof item.mode !== "number" || !Number.isInteger(item.mode) || item.mode < 0 || item.mode > 0o777)) {
      causes.push({ reason: "FieldValueInvalid", message: "must be between 0000 and 0777", field: path + ".mode" });
    }
    validateDownwardSelector(item, path, causes);
  });
}
