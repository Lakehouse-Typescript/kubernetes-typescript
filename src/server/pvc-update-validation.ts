import { ApiError, invalid } from "../api/errors.js";
import { defaultPersistentVolumeSpec } from "../api/persistent-volume-validation.js";
import { normalizeClaimDataSources } from "../api/pvc-data-source.js";
import { openApiSemanticEqual, type ResourceDefinition, type ResourceRegistry } from "../api/resources.js";
import { semanticallyEqual } from "../api/semantic-equality.js";
import { isRecord, type KubernetesObject, type StatusCause } from "../api/types.js";
import { parseResourceQuantity } from "../scheduler/quantities.js";
import type { ObjectStore } from "../storage/object-store.js";
import { persistentVolumeClaimStorageClass, persistentVolumeStorageRequest } from "../storage/persistent-volume-matching.js";

const betaStorageClassAnnotation = "volume.beta.kubernetes.io/storage-class";
const betaNodeLabels: Record<string, string> = {
  "failure-domain.beta.kubernetes.io/zone": "topology.kubernetes.io/zone",
  "failure-domain.beta.kubernetes.io/region": "topology.kubernetes.io/region",
  "beta.kubernetes.io/os": "kubernetes.io/os",
  "beta.kubernetes.io/arch": "kubernetes.io/arch",
  "beta.kubernetes.io/instance-type": "node.kubernetes.io/instance-type",
};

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
  if (nextClassName === undefined && typeof status.currentVolumeAttributesClassName === "string") {
    throw invalid("PersistentVolumeClaim", candidate.metadata.name ?? "", [{
      reason: "FieldValueForbidden",
      message: `update to ${nextSpec.volumeAttributesClassName === "" ? "empty string" : "nil"} is forbidden when ` +
        "status.currentVolumeAttributesClassName is not nil",
      field: "spec.volumeAttributesClassName",
    }]);
  }
  const hasBoundVolume = status.phase === "Bound" &&
    typeof previousSpec.volumeName === "string" && previousSpec.volumeName !== "";
  if (hasBoundVolume) return;
  throw invalid("PersistentVolumeClaim", candidate.metadata.name ?? "", [{
    reason: "FieldValueForbidden",
    message: "volumeAttributesClassName may only be changed after the claim is bound",
    field: "spec.volumeAttributesClassName",
  }]);
}

type ClaimResources = { requests: Record<string, unknown> };

function normalizedClaimSpec(claim: KubernetesObject): Record<string, unknown> {
  const copy: KubernetesObject = { ...claim, spec: isRecord(claim.spec) ? structuredClone(claim.spec) : {} };
  defaultPersistentVolumeSpec(copy);
  normalizeClaimDataSources(copy);
  const spec = copy.spec!;
  if (spec.volumeName === "") delete spec.volumeName;
  const resources = isRecord(spec.resources) ? spec.resources : {};
  spec.resources = { ...resources, requests: isRecord(resources.requests) ? resources.requests : {} };
  return spec;
}

/** Rejects changes to the claim fields that upstream fixes at creation. */
export function validatePersistentVolumeClaimImmutability(
  resource: ResourceDefinition,
  candidate: KubernetesObject,
  baseline: KubernetesObject,
): void {
  const next = normalizedClaimSpec(candidate), previous = normalizedClaimSpec(baseline);
  const nextAnnotation = candidate.metadata.annotations?.[betaStorageClassAnnotation];
  const previousAnnotation = baseline.metadata.annotations?.[betaStorageClassAnnotation];
  const causes: StatusCause[] = [];
  // The binder sets the volume name once, and a claim without a class can still get one.
  previous.volumeName ??= next.volumeName;
  const setsClass = previous.storageClassName === undefined && next.storageClassName !== undefined &&
    (previousAnnotation === undefined || next.storageClassName === previousAnnotation);
  if (setsClass) previous.storageClassName = next.storageClassName;
  const replacesAnnotation = setsClass && previousAnnotation !== undefined && nextAnnotation === undefined;
  if (nextAnnotation !== previousAnnotation && !replacesAnnotation) {
    causes.push({ reason: "FieldValueInvalid", message: "field is immutable", field: "metadata.annotations." + betaStorageClassAnnotation });
  }
  if (baseline.status?.phase === "Bound") {
    (next.resources as ClaimResources).requests.storage = (previous.resources as ClaimResources).requests.storage;
    next.volumeAttributesClassName = previous.volumeAttributesClassName;
  }
  if (!openApiSemanticEqual(resource, ["spec"], previous, next)) {
    causes.push({
      reason: "FieldValueForbidden",
      message: "spec is immutable after creation except resources.requests and volumeAttributesClassName for bound claims",
      field: "spec",
    });
  }
  if (next.volumeMode !== previous.volumeMode) {
    causes.push({ reason: "FieldValueInvalid", message: "field is immutable", field: "volumeMode" });
  }
  if (causes.length > 0) throw invalid("PersistentVolumeClaim", candidate.metadata.name ?? "", causes);
}

function volumeSource(spec: Record<string, unknown>): Record<string, unknown> {
  const { accessModes: _modes, capacity: _capacity, claimRef: _claim, mountOptions: _options, nodeAffinity: _affinity,
    persistentVolumeReclaimPolicy: _policy, storageClassName: _class, volumeAttributesClassName: _attributes,
    volumeMode: _mode, ...source } = spec;
  return source;
}

// Go clients leave out empty strings and false values, so they do not count as a change.
function withoutEmptyValues(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(withoutEmptyValues);
  if (!isRecord(value)) return value;
  return Object.fromEntries(Object.entries(value).flatMap(([key, item]) =>
    item === "" || item === false || item === null || item === undefined ? [] : [[key, withoutEmptyValues(item)]]));
}

function nodeSelectorTerms(affinity: unknown): Record<string, unknown>[] {
  const required = isRecord(affinity) && isRecord(affinity.required) ? affinity.required.nodeSelectorTerms : undefined;
  return Array.isArray(required) ? required.filter(isRecord) : [];
}

function sameNodeAffinity(previous: unknown, next: unknown): boolean {
  const expected = structuredClone(previous);
  const nextTerms = nodeSelectorTerms(next);
  nodeSelectorTerms(expected).forEach((term, termIndex) => {
    const expressions = Array.isArray(term.matchExpressions) ? term.matchExpressions : [];
    const nextExpressions = nextTerms[termIndex]?.matchExpressions;
    expressions.forEach((expression, index) => {
      const nextExpression: unknown = Array.isArray(nextExpressions) ? nextExpressions[index] : undefined;
      if (isRecord(expression) && isRecord(nextExpression) && betaNodeLabels[String(expression.key)] === nextExpression.key) {
        expression.key = nextExpression.key;
      }
    });
  });
  return semanticallyEqual(expected, next);
}

/** Rejects changes to the volume fields that upstream fixes at creation. */
export function validatePersistentVolumeImmutability(candidate: KubernetesObject, baseline: KubernetesObject): void {
  const next = isRecord(candidate.spec) ? candidate.spec : {}, previous = isRecord(baseline.spec) ? baseline.spec : {};
  const nextSource = volumeSource(next), previousSource = volumeSource(previous);
  const causes: StatusCause[] = [];
  if (isRecord(nextSource.csi) && isRecord(previousSource.csi) && previousSource.csi.controllerExpandSecretRef == null) {
    const { controllerExpandSecretRef: _secret, ...csi } = nextSource.csi;
    nextSource.csi = csi;
  }
  if (!semanticallyEqual(withoutEmptyValues(previousSource), withoutEmptyValues(nextSource))) {
    causes.push({
      reason: "FieldValueForbidden",
      message: "spec.persistentvolumesource is immutable after creation",
      field: "spec.persistentvolumesource",
    });
  }
  if ((next.volumeMode ?? "Filesystem") !== (previous.volumeMode ?? "Filesystem")) {
    causes.push({ reason: "FieldValueInvalid", message: "field is immutable", field: "volumeMode" });
  }
  if (isRecord(previous.nodeAffinity) && !sameNodeAffinity(previous.nodeAffinity, next.nodeAffinity)) {
    causes.push({
      reason: "FieldValueInvalid",
      message: "field is immutable, except for updating from beta label to GA",
      field: "nodeAffinity",
    });
  }
  if (previous.volumeAttributesClassName != null && next.volumeAttributesClassName == null) {
    causes.push({
      reason: "FieldValueForbidden",
      message: "update from non-nil value to nil is forbidden",
      field: "spec.volumeAttributesClassName",
    });
  }
  if (causes.length > 0) throw invalid("PersistentVolume", candidate.metadata.name ?? "", causes);
}

/** The PersistentVolumeClaimResize admission check. It must run after the update has passed validation. */
export async function admitPersistentVolumeClaimResize(
  resource: ResourceDefinition,
  candidate: KubernetesObject,
  baseline: KubernetesObject,
  store: Pick<ObjectStore, "get">,
  registry: ResourceRegistry,
): Promise<void> {
  if (resource.group !== "" || resource.kind !== "PersistentVolumeClaim") return;
  if ((persistentVolumeStorageRequest(candidate) ?? 0n) <= (persistentVolumeStorageRequest(baseline) ?? 0n)) return;
  const forbidden = (message: string): ApiError =>
    new ApiError("Forbidden", `persistentvolumeclaims "${candidate.metadata.name ?? ""}" is forbidden: ${message}`);
  if (baseline.status?.phase !== "Bound") throw forbidden("Only bound persistent volume claims can be expanded");
  const className = persistentVolumeClaimStorageClass(candidate);
  const classes = registry.getByPlural("storageclasses", "storage.k8s.io", "v1");
  const storageClass = className === "" || className !== persistentVolumeClaimStorageClass(baseline) || classes === undefined
    ? undefined : await store.get(classes, undefined, className);
  if (storageClass?.allowVolumeExpansion !== true) {
    throw forbidden("only dynamically provisioned pvc can be resized and " +
      "the storageclass that provisions the pvc must support resize");
  }
}
