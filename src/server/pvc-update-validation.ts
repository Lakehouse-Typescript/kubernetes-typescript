import { invalid } from "../api/errors.js";
import { isRecord, type KubernetesObject } from "../api/types.js";
import { parseResourceQuantity } from "../scheduler/quantities.js";

export function validatePersistentVolumeClaimResize(candidate: KubernetesObject, baseline: KubernetesObject): void {
  const nextSpec = isRecord(candidate.spec) ? candidate.spec : {};
  const previousSpec = isRecord(baseline.spec) ? baseline.spec : {};
  const nextRequests = isRecord(isRecord(nextSpec.resources) ? nextSpec.resources.requests : undefined)
    ? (nextSpec.resources as Record<string, unknown>).requests as Record<string, unknown>
    : {};
  const previousRequests = isRecord(isRecord(previousSpec.resources) ? previousSpec.resources.requests : undefined)
    ? (previousSpec.resources as Record<string, unknown>).requests as Record<string, unknown>
    : {};
  const nextStorage = parseResourceQuantity(nextRequests.storage, "storage");
  const previousStorage = parseResourceQuantity(previousRequests.storage, "storage");
  if (nextStorage === undefined || previousStorage === undefined || nextStorage >= previousStorage) return;

  const status = isRecord(baseline.status) ? baseline.status : {};
  const capacity = isRecord(status.capacity) ? status.capacity : {};
  const currentCapacity = parseResourceQuantity(capacity.storage, "storage") ?? 0n;
  if (nextStorage > currentCapacity) return;
  throw invalid("PersistentVolumeClaim", candidate.metadata.name ?? "", [{
    reason: "FieldValueForbidden",
    message: "field can not be less than status.capacity",
    field: "spec.resources.requests.storage",
  }]);
}

export function validatePersistentVolumeClaimAttributesClassUpdate(
  candidate: KubernetesObject,
  baseline: KubernetesObject,
): void {
  const nextSpec = isRecord(candidate.spec) ? candidate.spec : {};
  const previousSpec = isRecord(baseline.spec) ? baseline.spec : {};
  const nextClassName = typeof nextSpec.volumeAttributesClassName === "string"
    ? nextSpec.volumeAttributesClassName || undefined
    : undefined;
  const previousClassName = typeof previousSpec.volumeAttributesClassName === "string"
    ? previousSpec.volumeAttributesClassName || undefined
    : undefined;
  if (nextClassName === previousClassName) return;
  const status = isRecord(baseline.status) ? baseline.status : {};
  const hasBoundVolume = status.phase === "Bound" &&
    typeof previousSpec.volumeName === "string" && previousSpec.volumeName !== "";
  if (hasBoundVolume) return;
  throw invalid("PersistentVolumeClaim", candidate.metadata.name ?? "", [{
    reason: "FieldValueForbidden",
    message: "volumeAttributesClassName may only be changed after the claim is bound",
    field: "spec.volumeAttributesClassName",
  }]);
}
