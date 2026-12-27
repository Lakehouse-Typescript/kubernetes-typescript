import { getLabel } from "../api/label-selector-validation.js";
import { record } from "../api/json.js";
import type { KubernetesObject } from "../api/types.js";
import { parseResourceQuantity } from "../scheduler/quantities.js";
import { translatedPersistentVolume } from "./csi-migration.js";

function stringValue(value: unknown): string | undefined {
  return typeof value === "string" ? value : undefined;
}

function stringValues(value: unknown): string[] {
  return Array.isArray(value) ? value.filter((entry): entry is string => typeof entry === "string") : [];
}

function claimName(claim: KubernetesObject): string | undefined {
  return stringValue(claim.metadata.name);
}

function claimNamespace(claim: KubernetesObject): string | undefined {
  return stringValue(claim.metadata.namespace);
}

export function claimReferenceMatches(reference: unknown, claim: KubernetesObject): boolean {
  const candidate = record(reference);
  const name = claimName(claim);
  const namespace = claimNamespace(claim);
  if (candidate === undefined || name === undefined || namespace === undefined) return false;
  if (candidate.name !== name || candidate.namespace !== namespace) return false;
  const referenceUid = stringValue(candidate.uid) || undefined;
  const uid = stringValue(claim.metadata.uid);
  return referenceUid === undefined || uid === undefined || referenceUid === uid;
}

function selectorRequirementMatches(
  expression: unknown,
  labels: Record<string, string>,
): boolean {
  const item = record(expression);
  const key = stringValue(item?.key);
  const operator = stringValue(item?.operator);
  if (key === undefined || operator === undefined) return false;
  const values = stringValues(item?.values);
  const actual = getLabel(labels, key);
  switch (operator) {
    case "In":
      return actual !== undefined && values.includes(actual);
    case "NotIn":
      return actual === undefined || !values.includes(actual);
    case "Exists":
      return actual !== undefined;
    case "DoesNotExist":
      return actual === undefined;
    case "Gt":
    case "Lt": {
      const threshold = values.length === 1 ? Number(values[0]) : Number.NaN;
      const current = actual === undefined ? Number.NaN : Number(actual);
      return Number.isInteger(threshold) && Number.isInteger(current) &&
        (operator === "Gt" ? current > threshold : current < threshold);
    }
    default:
      return false;
  }
}

function objectLabels(object: KubernetesObject): Record<string, string> {
  const source = record(object.metadata.labels) ?? {};
  return Object.fromEntries(Object.entries(source).flatMap(([key, value]) =>
    typeof value === "string" ? [[key, value]] : []));
}

function matchesLabelSelector(labels: Record<string, string>, selector: unknown): boolean {
  const configured = record(selector);
  if (configured === undefined) return selector === undefined || selector === null;
  const matchLabels = record(configured.matchLabels);
  if (configured.matchLabels !== undefined && matchLabels === undefined) return false;
  for (const [key, value] of Object.entries(matchLabels ?? {})) {
    if (typeof value !== "string" || labels[key] !== value) return false;
  }
  const expressions = configured.matchExpressions;
  if (expressions !== undefined && !Array.isArray(expressions)) return false;
  return (Array.isArray(expressions) ? expressions : []).every((expression) =>
    selectorRequirementMatches(expression, labels));
}

export function persistentVolumeClaimStorageClass(claim: KubernetesObject): string {
  const spec = record(claim.spec) ?? {};
  if (typeof spec.storageClassName === "string") return spec.storageClassName;
  const annotations = record(claim.metadata.annotations) ?? {};
  return stringValue(annotations["volume.beta.kubernetes.io/storage-class"]) ?? "";
}

export function persistentVolumeClaimVolumeName(claim: KubernetesObject): string | undefined {
  return stringValue(record(claim.spec)?.volumeName) || undefined;
}

export function getDefaultStorageClassName(classes: KubernetesObject[]): string | undefined {
  const defaults = classes.filter((candidate) => {
    const annotations = record(candidate.metadata.annotations) ?? {};
    return annotations["storageclass.kubernetes.io/is-default-class"] === "true" ||
      annotations["storageclass.beta.kubernetes.io/is-default-class"] === "true";
  });
  return defaults.sort((left, right) => {
    const leftDate = Date.parse(stringValue(left.metadata.creationTimestamp) ?? "");
    const rightDate = Date.parse(stringValue(right.metadata.creationTimestamp) ?? "");
    const validLeft = Number.isFinite(leftDate) ? leftDate : 0;
    const validRight = Number.isFinite(rightDate) ? rightDate : 0;
    return validRight - validLeft ||
      (stringValue(left.metadata.name) ?? "").localeCompare(stringValue(right.metadata.name) ?? "");
  }).flatMap((storageClass) => {
    const name = stringValue(storageClass.metadata.name);
    return name === undefined ? [] : [name];
  })[0];
}

export function persistentVolumeStorageClass(volume: KubernetesObject): string {
  const spec = record(volume.spec) ?? {};
  if (typeof spec.storageClassName === "string") return spec.storageClassName;
  const annotations = record(volume.metadata.annotations) ?? {};
  return stringValue(annotations["volume.beta.kubernetes.io/storage-class"]) ?? "";
}

export function persistentVolumeStorageBytes(volume: KubernetesObject): bigint | undefined {
  const spec = record(volume.spec) ?? {};
  const capacity = record(spec.capacity) ?? {};
  return parseResourceQuantity(capacity.storage, "storage");
}

export function persistentVolumeStorageRequest(claim: KubernetesObject): bigint | undefined {
  const spec = record(claim.spec) ?? {};
  const resources = record(spec.resources) ?? {};
  const requests = record(resources.requests) ?? {};
  return parseResourceQuantity(requests.storage, "storage");
}

export function persistentVolumeSupportsAccessModes(volume: KubernetesObject, claim: KubernetesObject): boolean {
  const requiredModes = stringValues(record(claim.spec)?.accessModes);
  const supportedModes = new Set(stringValues(record(volume.spec)?.accessModes));
  return requiredModes.length > 0 && requiredModes.every((mode) => supportedModes.has(mode));
}

function volumeFitsClaim(volume: KubernetesObject, claim: KubernetesObject): boolean {
  if (volume.metadata.deletionTimestamp !== undefined) return false;
  const volumeSpec = record(volume.spec) ?? {};
  const claimSpec = record(claim.spec) ?? {};
  const claimAttributesClass = stringValue(claimSpec.volumeAttributesClassName) ?? "";
  const volumeAttributesClass = stringValue(volumeSpec.volumeAttributesClassName) ?? "";
  if (claimAttributesClass !== volumeAttributesClass) return false;
  const requiredBytes = persistentVolumeStorageRequest(claim);
  const availableBytes = persistentVolumeStorageBytes(volume);
  if (requiredBytes === undefined || availableBytes === undefined || availableBytes < requiredBytes) return false;

  const claimMode = stringValue(claimSpec.volumeMode) ?? "Filesystem";
  const volumeMode = stringValue(volumeSpec.volumeMode) ?? "Filesystem";
  return claimMode === volumeMode;
}

/** Checks a volume that the claim asks for by name. As upstream, its selector and the volume phase do not apply. */
export function persistentVolumeSatisfiesClaim(volume: KubernetesObject, claim: KubernetesObject): boolean {
  return volumeFitsClaim(volume, claim) &&
    persistentVolumeClaimStorageClass(claim) === persistentVolumeStorageClass(volume) &&
    persistentVolumeSupportsAccessModes(volume, claim);
}

export function persistentVolumeMatchesClaim(volume: KubernetesObject, claim: KubernetesObject): boolean {
  const volumeName = stringValue(volume.metadata.name);
  const selectedVolumeName = persistentVolumeClaimVolumeName(claim);
  if (volumeName === undefined || selectedVolumeName !== undefined && selectedVolumeName !== volumeName) return false;

  const claimReference = record(volume.spec)?.claimRef;
  const reserved = claimReferenceMatches(claimReference, claim);
  if (claimReference !== undefined && claimReference !== null && !reserved) return false;
  if (!volumeFitsClaim(volume, claim)) return false;
  if (reserved) return true;
  const phase = stringValue(record(volume.status)?.phase);
  if (phase !== undefined && phase !== "Available") return false;
  return persistentVolumeClaimStorageClass(claim) === persistentVolumeStorageClass(volume) &&
    persistentVolumeSupportsAccessModes(volume, claim) &&
    matchesLabelSelector(objectLabels(volume), record(claim.spec)?.selector);
}

export function persistentVolumeNodeAffinityMatches(volume: KubernetesObject, node: KubernetesObject): boolean {
  let volumeSpec: Record<string, unknown>;
  try {
    volumeSpec = record(translatedPersistentVolume(volume)?.spec) ?? record(volume.spec) ?? {};
  } catch {
    return false;
  }
  const nodeAffinity = record(volumeSpec.nodeAffinity);
  const required = record(nodeAffinity?.required);
  if (required === undefined) return true;
  const terms = Array.isArray(required.nodeSelectorTerms) ? required.nodeSelectorTerms : [];
  if (terms.length === 0) return false;
  const labels = objectLabels(node);
  const nodeName = stringValue(node.metadata.name) ?? "";
  return terms.some((rawTerm) => {
    const term = record(rawTerm);
    if (term === undefined) return false;
    const expressions = Array.isArray(term.matchExpressions) ? term.matchExpressions : [];
    const fields = Array.isArray(term.matchFields) ? term.matchFields : [];
    if (expressions.length === 0 && fields.length === 0) return false;
    return expressions.every((expression) => selectorRequirementMatches(expression, labels)) &&
      fields.every((rawField) => {
        const field = record(rawField);
        return field?.key === "metadata.name" &&
          selectorRequirementMatches({ ...field, key: "metadata.name" }, { "metadata.name": nodeName });
      });
  });
}
