import type { StatusCause } from "./types.js";

export function validateFibreChannelSource(source: Record<string, unknown>, field: string, causes: StatusCause[]): void {
  const targets = Array.isArray(source.targetWWNs) ? source.targetWWNs : [];
  const identifiers = Array.isArray(source.wwids) ? source.wwids : [];
  if (targets.length === 0 && identifiers.length === 0) {
    causes.push({ reason: "FieldValueRequired", message: "specify targetWWNs or wwids", field: field + ".targetWWNs" });
  }
  if (targets.length > 0 && identifiers.length > 0) {
    causes.push({ reason: "FieldValueInvalid", message: "targetWWNs and wwids are mutually exclusive", field: field + ".targetWWNs" });
  }
  if (targets.length > 0) {
    if (source.lun == null) causes.push({ reason: "FieldValueRequired", message: "is required with targetWWNs", field: field + ".lun" });
    else if (typeof source.lun !== "number" || !Number.isInteger(source.lun) || source.lun < 0 || source.lun > 255) {
      causes.push({ reason: "FieldValueInvalid", message: "must be between 0 and 255", field: field + ".lun" });
    }
  }
}
