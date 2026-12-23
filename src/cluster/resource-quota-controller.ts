import { record, records } from "../api/json.js";
import { isDeepStrictEqual } from "node:util";
import { ApiError } from "../api/errors.js";
import type { ResourceDefinition, ResourceRegistry } from "../api/resources.js";
import type { KubernetesObject } from "../api/types.js";
import { getPodQosClass } from "../api/pod-qos.js";
import type { StoreChange, ObjectStore } from "../storage/object-store.js";
import { storageResourceKey as storageKey, storageKeyGroup, storageKeyVersion } from "../storage/resource-key.js";
import { runWatchLoop, waitForAbort } from "../storage/watch-loop.js";
import { NamespacedReconcileQueue } from "./namespaced-reconcile-queue.js";
import { getDefaultStorageClassName, persistentVolumeClaimStorageClass } from "../storage/persistent-volume-matching.js";
import { podLimits, podRequests } from "../scheduler/default-scheduler.js";
import {
  formatExactResourceQuantity, maxResources, parseExactResourceQuantity, resourceQuantityScale, type ResourceVector,
} from "../scheduler/quantities.js";

type RecordValue = Record<string, unknown>;

interface StoredResourceObject {
  resource: ResourceDefinition;
  object: KubernetesObject;
}

interface PodQuotaResourceOptions {
  podLevelResources: boolean;
  fixPodLevelQosClass: boolean;
  useStatusResources: boolean;
}

const defaultPodQuotaResourceOptions: PodQuotaResourceOptions = {
  podLevelResources: true,
  fixPodLevelQosClass: true,
  useStatusResources: true,
};

export interface ResourceQuotaMutation {
  operation: "create" | "update" | "delete";
  resource: ResourceDefinition;
  object: KubernetesObject;
  previous?: KubernetesObject;
  subresource?: string;
}

export interface ResourceQuotaReservation {
  resource: ResourceDefinition;
  object: KubernetesObject;
  expectedResourceVersion?: string;
}


const quotaIgnoredResources: Record<string, readonly string[]> = {
  "": ["bindings", "componentstatuses", "events"],
  "events.k8s.io": ["events"],
  "authentication.k8s.io": ["tokenreviews", "selfsubjectreviews"],
  "authorization.k8s.io": ["subjectaccessreviews", "selfsubjectaccessreviews", "localsubjectaccessreviews", "selfsubjectrulesreviews"],
};

function quotaIgnoresResource(resource: ResourceDefinition): boolean {
  return resource.customResourceDefinition === undefined && quotaIgnoredResources[resource.group]?.includes(resource.plural) === true;
}

function canonicalNamespacedResources(resources: ResourceDefinition[]): ResourceDefinition[] {
  const result = new Map<string, ResourceDefinition>();
  for (const resource of resources) {
    if (!resource.namespaced || !resource.verbs.includes("list") || quotaIgnoresResource(resource)) continue;
    const key = storageKey(resource);
    const current = result.get(key);
    if (current === undefined || (resource.group === storageKeyGroup(resource) &&
      (resource.version === resource.storageVersion || resource.version === storageKeyVersion(resource)))) result.set(key, resource);
  }
  return [...result.values()].sort((left, right) => storageKey(left).localeCompare(storageKey(right)));
}

function storageClassQuotaResource(quotaResource: string): { storageClassName: string; resource: string } | undefined {
  const marker = ".storageclass.storage.k8s.io/";
  const markerIndex = quotaResource.lastIndexOf(marker);
  if (markerIndex <= 0) return undefined;
  const storageClassName = quotaResource.slice(0, markerIndex);
  const resource = quotaResource.slice(markerIndex + marker.length);
  return resource === "requests.storage" || resource === "persistentvolumeclaims"
    ? { storageClassName, resource }
    : undefined;
}

function effectiveClaimStorageClassName(claim: KubernetesObject, defaultStorageClassName: string | undefined): string {
  const spec = record(claim.spec) ?? {};
  const annotations = record(claim.metadata.annotations) ?? {};
  if (Object.hasOwn(spec, "storageClassName") ||
    Object.hasOwn(annotations, "volume.beta.kubernetes.io/storage-class")) {
    return persistentVolumeClaimStorageClass(claim);
  }
  return defaultStorageClassName ?? "";
}

function parseHardLimits(quota: KubernetesObject): Map<string, bigint> {
  const spec = record(quota.spec) ?? {};
  const hard = record(spec.hard) ?? {};
  const result = new Map<string, bigint>();
  for (const [resource, value] of Object.entries(hard)) {
    const parsed = parseExactResourceQuantity(value);
    if (parsed === undefined) {
      const name = typeof quota.metadata.name === "string" ? quota.metadata.name : "<unnamed>";
      throw new ApiError("Invalid", `ResourceQuota ${name} has an invalid hard limit for ${resource}`, {
        name,
        kind: "ResourceQuota",
        causes: [{ reason: "FieldValueInvalid", message: "must be a valid resource quantity", field: `spec.hard[${resource}]` }],
      });
    }
    result.set(resource, parsed);
  }
  return result;
}

function objectCountQuotaResource(resource: ResourceDefinition): string {
  return `count/${resource.plural}${resource.group === "" ? "" : "." + resource.group}`;
}

function legacyCountMatches(resource: ResourceDefinition, quotaResource: string): boolean {
  return resource.group === "" && resource.plural === quotaResource;
}

function isCoreResource(resource: ResourceDefinition, plural: string): boolean {
  return resource.group === "" && resource.plural === plural;
}

function isResourceClaim(resource: ResourceDefinition): boolean {
  return resource.group === "resource.k8s.io" && resource.plural === "resourceclaims";
}

const deviceClassQuotaSuffix = ".deviceclass.resource.k8s.io/devices";
const implicitDeviceClassResourcePrefix = "deviceclass.resource.kubernetes.io/";
const maxDraAllocationResults = 32n;

function parseDeviceCount(value: unknown): bigint | undefined {
  if (typeof value === "number") {
    return Number.isSafeInteger(value) && value >= 0 ? BigInt(value) : undefined;
  }
  if (typeof value === "string" && /^\d+$/.test(value)) return BigInt(value);
  return undefined;
}

function deviceRequestCount(request: RecordValue): bigint {
  if (request.allocationMode === "All") return maxDraAllocationResults;
  if (request.allocationMode !== undefined && request.allocationMode !== "ExactCount") return 0n;
  if (request.count === undefined) return 1n;
  return parseDeviceCount(request.count) ?? 0n;
}

function addDeviceClassRequest(usage: Map<string, bigint>, request: RecordValue): void {
  const className = typeof request.deviceClassName === "string" ? request.deviceClassName : undefined;
  if (className === undefined || className === "") return;
  const count = deviceRequestCount(request);
  if (count === 0n) return;
  usage.set(className, (usage.get(className) ?? 0n) + count);
}

function resourceClaimDeviceClassUsage(claim: KubernetesObject): Map<string, bigint> {
  const devices = record(record(claim.spec)?.devices) ?? {};
  const requests = Array.isArray(devices.requests) ? devices.requests : [];
  const usage = new Map<string, bigint>();
  for (const rawRequest of requests) {
    const request = record(rawRequest);
    if (request === undefined) continue;
    const firstAvailable = Array.isArray(request.firstAvailable)
      ? request.firstAvailable.map(record).filter((item): item is RecordValue => item !== undefined)
      : [];
    if (firstAvailable.length > 0) {
      const maximumByClass = new Map<string, bigint>();
      for (const subrequest of firstAvailable) {
        const className = typeof subrequest.deviceClassName === "string" ? subrequest.deviceClassName : undefined;
        if (className === undefined || className === "") continue;
        const count = deviceRequestCount(subrequest);
        if (count > (maximumByClass.get(className) ?? 0n)) maximumByClass.set(className, count);
      }
      for (const [className, count] of maximumByClass) {
        usage.set(className, (usage.get(className) ?? 0n) + count);
      }
      continue;
    }
    const exactly = record(request.exactly);
    if (exactly !== undefined) addDeviceClassRequest(usage, exactly);
  }
  return usage;
}

function extendedResourceClaimOwner(claim: KubernetesObject): { namespace: string; name: string; uid: string } | undefined {
  const annotations = record(claim.metadata.annotations) ?? {};
  if (annotations["resource.kubernetes.io/extended-resource-claim"] !== "true") return undefined;
  const owners = Array.isArray(claim.metadata.ownerReferences) ? claim.metadata.ownerReferences : [];
  const owner = owners.map(record).find((candidate) => candidate?.controller === true);
  if (owner?.kind !== "Pod" || owner.apiVersion !== "v1" ||
    typeof owner.name !== "string" || typeof owner.uid !== "string" ||
    typeof claim.metadata.namespace !== "string" || claim.metadata.namespace === "") return undefined;
  return { namespace: claim.metadata.namespace, name: owner.name, uid: owner.uid };
}

function creationTime(object: KubernetesObject): number {
  const timestamp = object.metadata.creationTimestamp;
  if (typeof timestamp !== "string") return 0;
  const parsed = Date.parse(timestamp);
  return Number.isFinite(parsed) ? parsed : 0;
}

function verifiedExtendedResourceClaimPod(
  claim: KubernetesObject,
  namespaceObjects: StoredResourceObject[],
): KubernetesObject | undefined {
  const owner = extendedResourceClaimOwner(claim);
  if (owner === undefined) return undefined;
  const pod = namespaceObjects.find(({ resource, object }) =>
    isCoreResource(resource, "pods") && object.metadata.namespace === owner.namespace &&
    object.metadata.name === owner.name && object.metadata.uid === owner.uid)?.object;
  if (pod === undefined) return undefined;
  const claimName = claim.metadata.name!;
  const status = record(record(pod.status)?.extendedResourceClaimStatus);
  if (status !== undefined) {
    return status.resourceClaimName === claimName ? pod : undefined;
  }
  const ownedClaims = namespaceObjects
    .filter(({ resource }) => isResourceClaim(resource))
    .map(({ object }) => object)
    .filter((candidate) => {
      const candidateOwner = extendedResourceClaimOwner(candidate);
      return candidateOwner?.namespace === owner.namespace && candidateOwner.name === owner.name && candidateOwner.uid === owner.uid;
    })
    .sort((left, right) => creationTime(left) - creationTime(right) ||
      compareObjectNames(left, right));
  return ownedClaims[0]?.metadata.name === claimName ? pod : undefined;
}

function compareObjectNames(left: KubernetesObject, right: KubernetesObject): number {
  const leftName = String(left.metadata.name ?? "");
  const rightName = String(right.metadata.name ?? "");
  return leftName < rightName ? -1 : leftName > rightName ? 1 : 0;
}

function resourceClaimQuotaUsage(
  claim: KubernetesObject,
  namespaceObjects: StoredResourceObject[],
  deviceClassExtendedResourceNames: Map<string, string>,
  podResourceOptions: PodQuotaResourceOptions = defaultPodQuotaResourceOptions,
): Map<string, bigint> {
  const deviceClassUsage = resourceClaimDeviceClassUsage(claim);
  const usage = new Map<string, bigint>();
  for (const [className, count] of deviceClassUsage) {
    usage.set(className + deviceClassQuotaSuffix, count * resourceQuantityScale);
  }

  const extendedUsage = new Map<string, bigint>();
  for (const [className, count] of deviceClassUsage) {
    const extendedResourceName = deviceClassExtendedResourceNames.get(className);
    if (extendedResourceName === undefined) continue;
    const resourceNames = new Set([
      implicitDeviceClassResourcePrefix + className,
      extendedResourceName,
    ]);
    for (const resourceName of resourceNames) {
      const quotaResource = "requests." + resourceName;
      extendedUsage.set(quotaResource, (extendedUsage.get(quotaResource) ?? 0n) + count * resourceQuantityScale);
    }
  }

  const pod = verifiedExtendedResourceClaimPod(claim, namespaceObjects);
  const podPhase = record(pod?.status)?.phase;
  const podRequestsByResource = pod === undefined || podPhase === "Succeeded" || podPhase === "Failed"
    ? new Map<string, bigint>()
    : podResourceVectorForQuota(pod, "requests", podResourceOptions);
  for (const [quotaResource, count] of extendedUsage) {
    const alreadyAccounted = podRequestsByResource.get(quotaResource.slice("requests.".length)) ?? 0n;
    const additional = count > alreadyAccounted ? count - alreadyAccounted : 0n;
    if (additional > 0n) usage.set(quotaResource, additional);
  }
  return usage;
}

function podIsTerminatingByScope(pod: KubernetesObject): boolean {
  const activeDeadlineSeconds = record(pod.spec)?.activeDeadlineSeconds;
  return typeof activeDeadlineSeconds === "number" && activeDeadlineSeconds >= 0;
}

function podUsesCrossNamespaceAffinity(pod: KubernetesObject): boolean {
  const affinity = record(record(pod.spec)?.affinity) ?? {};
  for (const name of ["podAffinity", "podAntiAffinity"]) {
    const terms = record(affinity[name]) ?? {};
    const required = [
      ...(Array.isArray(terms.requiredDuringSchedulingIgnoredDuringExecution) ? terms.requiredDuringSchedulingIgnoredDuringExecution : []),
    ];
    const preferred = Array.isArray(terms.preferredDuringSchedulingIgnoredDuringExecution)
      ? terms.preferredDuringSchedulingIgnoredDuringExecution.map((term) => record(term)?.podAffinityTerm)
      : [];
    for (const rawTerm of [...required, ...preferred]) {
      const term = record(rawTerm);
      if ((Array.isArray(term?.namespaces) && term.namespaces.length > 0) || term?.namespaceSelector !== undefined) return true;
    }
  }
  return false;
}

function podMatchesScopeName(pod: KubernetesObject, scopeName: unknown, options: PodQuotaResourceOptions): boolean {
  switch (scopeName) {
    case "Terminating": return podIsTerminatingByScope(pod);
    case "NotTerminating": return !podIsTerminatingByScope(pod);
    case "BestEffort": return getPodQosClass(pod, options) === "BestEffort";
    case "NotBestEffort": return getPodQosClass(pod, options) !== "BestEffort";
    case "CrossNamespacePodAffinity": return podUsesCrossNamespaceAffinity(pod);
    case "PriorityClass": return typeof record(pod.spec)?.priorityClassName === "string" && record(pod.spec)?.priorityClassName !== "";
    default: return false;
  }
}

function podMatchesScopeSelector(pod: KubernetesObject, rawSelector: unknown, options: PodQuotaResourceOptions): boolean {
  const selector = record(rawSelector);
  const scopeName = selector?.scopeName;
  const operator = selector?.operator;
  const priorityClassName = record(pod.spec)?.priorityClassName;
  const hasPriorityClass = typeof priorityClassName === "string" && priorityClassName !== "";
  const values = Array.isArray(selector?.values) ? selector.values.filter((value): value is string => typeof value === "string") : [];
  const matches = podMatchesScopeName(pod, scopeName, options);
  if (scopeName === "PriorityClass") {
    if (operator === "Exists") return hasPriorityClass;
    if (operator === "DoesNotExist") return !hasPriorityClass;
    if (operator === "In") return hasPriorityClass && values.includes(priorityClassName as string);
    if (operator === "NotIn") return !hasPriorityClass || !values.includes(priorityClassName as string);
    return false;
  }
  if (operator === "Exists") return matches;
  if (operator === "DoesNotExist") return !matches;
  return false;
}

function claimVolumeAttributesClassNames(claim: KubernetesObject): Set<string> {
  const spec = record(claim.spec) ?? {};
  const status = record(claim.status) ?? {};
  const modifyStatus = record(status.modifyVolumeStatus) ?? {};
  return new Set([
    spec.volumeAttributesClassName,
    status.currentVolumeAttributesClassName,
    modifyStatus.targetVolumeAttributesClassName,
  ].filter((name): name is string => typeof name === "string" && name !== ""));
}

function claimMatchesVolumeAttributesClassScope(claim: KubernetesObject, selector: RecordValue): boolean {
  const names = claimVolumeAttributesClassNames(claim);
  const operator = selector.operator;
  const values = Array.isArray(selector.values)
    ? selector.values.filter((value): value is string => typeof value === "string")
    : [];
  const matchesValue = [...names].some((name) => values.includes(name));
  if (operator === "In") return matchesValue;
  if (operator === "NotIn") return names.size === 0 || [...names].some((name) => !values.includes(name));
  if (operator === "Exists") return names.size > 0;
  if (operator === "DoesNotExist") return names.size === 0;
  return false;
}

function objectMatchesQuota(
  quota: KubernetesObject,
  resource: ResourceDefinition,
  object: KubernetesObject,
  options: PodQuotaResourceOptions,
): boolean {
  const spec = record(quota.spec) ?? {};
  const scopes = Array.isArray(spec.scopes) ? spec.scopes : [];
  const scopeSelector = record(spec.scopeSelector);
  const scopeExpressions = Array.isArray(scopeSelector?.matchExpressions) ? scopeSelector.matchExpressions : [];
  const isPod = isCoreResource(resource, "pods");
  if (isCoreResource(resource, "persistentvolumeclaims")) {
    return scopes.every((scope) => scope === "VolumeAttributesClass" && claimVolumeAttributesClassNames(object).size > 0) &&
      scopeExpressions.every((expression) => {
        const candidate = record(expression);
        return candidate?.scopeName === "VolumeAttributesClass"
          ? claimMatchesVolumeAttributesClassScope(object, candidate)
          : false;
      });
  }
  if (!isPod) return scopes.length === 0 && scopeExpressions.length === 0;
  return scopes.every((scope) => podMatchesScopeName(object, scope, options)) &&
    scopeExpressions.every((expression) => podMatchesScopeSelector(object, expression, options));
}

const quotaConstrainedPodResources: Record<string, { field: "requests" | "limits"; resource: "cpu" | "memory" }> = {
  cpu: { field: "requests", resource: "cpu" },
  "requests.cpu": { field: "requests", resource: "cpu" },
  "limits.cpu": { field: "limits", resource: "cpu" },
  memory: { field: "requests", resource: "memory" },
  "requests.memory": { field: "requests", resource: "memory" },
  "limits.memory": { field: "limits", resource: "memory" },
};

function hasSupportedPodLevelResources(pod: KubernetesObject): boolean {
  const resources = record(record(pod.spec)?.resources) ?? {};
  return [record(resources.requests), record(resources.limits)].some((values) =>
    values !== undefined && Object.keys(values).some((name) =>
      name === "cpu" || name === "memory" || name.startsWith("hugepages-")));
}

function validatePodQuotaConstraints(
  quota: KubernetesObject,
  pod: KubernetesObject,
  podLevelResourcesEnabled: boolean,
): void {
  if (podLevelResourcesEnabled && hasSupportedPodLevelResources(pod)) return;
  const hard = specHard(quota);
  const requiredResources = Object.keys(hard)
    .filter((name) => quotaConstrainedPodResources[name] !== undefined)
    .sort();
  if (requiredResources.length === 0) return;

  const spec = record(pod.spec) ?? {};
  const containers = [
    ...records(spec.containers),
    ...records(spec.initContainers),
  ];
  const missingByResource = new Map<string, string[]>();
  for (const container of containers) {
    const name = typeof container.name === "string" ? container.name : "<unnamed>";
    const declared = record(container.resources) ?? {};
    for (const quotaResource of requiredResources) {
      const requirement = quotaConstrainedPodResources[quotaResource];
      if (requirement === undefined) continue;
      if (record(declared[requirement.field])?.[requirement.resource] !== undefined) continue;
      const names = missingByResource.get(quotaResource) ?? [];
      names.push(name);
      missingByResource.set(quotaResource, names);
    }
  }
  if (missingByResource.size === 0) return;
  const missing = [...missingByResource.entries()]
    .sort(([left], [right]) => left.localeCompare(right))
    .map(([resource, names]) => `${resource} for: ${[...names].sort().join(",")}`);
  throw new ApiError("Forbidden", "must specify " + missing.join("; "));
}

function shouldValidatePodQuotaConstraints(mutation: ResourceQuotaMutation): boolean {
  if (!isCoreResource(mutation.resource, "pods")) return false;
  if (mutation.operation === "create" || mutation.subresource === "resize") return true;
  return mutation.operation === "update" && mutation.previous !== undefined &&
    podIsTerminatingByScope(mutation.previous) !== podIsTerminatingByScope(mutation.object);
}

type PodQuotaResourceField = "requests" | "limits";
type PodQuotaContainerResourceMode = "spec" | "allocated" | "actuated";

function podResizeIsInfeasible(pod: KubernetesObject): boolean {
  for (const condition of records(record(pod.status)?.conditions)) {
    if (condition.type === "PodResizePending") return condition.reason === "Infeasible";
  }
  return false;
}

function podContainerResourceVector(
  pod: KubernetesObject,
  field: PodQuotaResourceField,
  mode: PodQuotaContainerResourceMode,
  resizeInfeasible: boolean,
): ResourceVector {
  const originalSpec = record(pod.spec);
  if (originalSpec === undefined) return new Map();
  // Only the spec fields and container entries below are replaced. Other Pod
  // data stays read-only while calculating resource vectors.
  const spec = { ...originalSpec };
  const effective = { ...pod, spec };
  delete spec.resources;
  const status = record(pod.status) ?? {};
  for (const [containerField, statusField] of [
    ["containers", "containerStatuses"],
    ["initContainers", "initContainerStatuses"],
  ] as const) {
    if (!Array.isArray(spec[containerField])) continue;
    const statuses = records(status[statusField]);
    spec[containerField] = (spec[containerField] as unknown[]).map((rawContainer) => {
      const container = record(rawContainer);
      if (container === undefined) return rawContainer;
      const declared = record(container.resources) ?? {};
      const specValues = record(declared[field]) ?? {};
      if (mode === "spec") return rawContainer;
      const reported = statuses.find((candidate) => candidate.name === container.name);
      const reportedResources = record(reported?.resources);
      const statusValues = record(reportedResources?.[field]);
      const allocatedValues = record(reported?.allocatedResources);
      let effectiveValues: RecordValue;
      if (mode === "allocated") {
        effectiveValues = allocatedValues ?? (resizeInfeasible ? {} : specValues);
      } else if (field === "requests") {
        effectiveValues = statusValues ?? allocatedValues ?? (resizeInfeasible ? {} : specValues);
      } else {
        effectiveValues = statusValues ?? (resizeInfeasible ? {} : specValues);
      }
      return {
        ...container,
        resources: { ...declared, [field]: effectiveValues },
      };
    });
  }
  return field === "requests"
    ? podRequests(effective, { excludeOverhead: true, parseQuantity: parseExactResourceQuantity })
    : podLimits(effective, { excludeOverhead: true, parseQuantity: parseExactResourceQuantity });
}

function maximumResourceVector(...vectors: ResourceVector[]): ResourceVector {
  const result: ResourceVector = new Map();
  for (const vector of vectors) maxResources(result, vector);
  return result;
}

function podLevelResourceMap(pod: KubernetesObject, field: PodQuotaResourceField): RecordValue | undefined {
  const podResources = record(record(pod.spec)?.resources);
  const requests = record(podResources?.requests);
  const limits = record(podResources?.limits);
  const supportsPodLevelResource = (values: RecordValue | undefined): boolean =>
    values !== undefined && Object.keys(values).some((name) =>
      name === "cpu" || name === "memory" || name.startsWith("hugepages-"));
  const shouldApply = field === "requests"
    ? supportsPodLevelResource(requests)
    : supportsPodLevelResource(requests) || supportsPodLevelResource(limits);
  return shouldApply ? record(podResources?.[field]) : undefined;
}

function applyPodLevelResourceVector(
  vector: ResourceVector,
  pod: KubernetesObject,
  field: PodQuotaResourceField,
  enabled: boolean,
): void {
  if (!enabled) return;
  for (const [name, quantity] of Object.entries(podLevelResourceMap(pod, field) ?? {})) {
    if (name !== "cpu" && name !== "memory" && !name.startsWith("hugepages-")) continue;
    const parsed = parseExactResourceQuantity(quantity);
    if (parsed !== undefined) vector.set(name, parsed);
  }
}

function addPodOverhead(
  vector: ResourceVector,
  pod: KubernetesObject,
  field: PodQuotaResourceField,
): void {
  for (const [name, quantity] of Object.entries(record(record(pod.spec)?.overhead) ?? {})) {
    const overhead = parseExactResourceQuantity(quantity);
    if (overhead === undefined) continue;
    const current = vector.get(name);
    if (field === "limits") {
      if (current === undefined || current <= 0n) continue;
      vector.set(name, current + overhead);
    } else {
      vector.set(name, (current ?? 0n) + overhead);
    }
  }
}

function podResourceVectorForQuota(
  pod: KubernetesObject,
  field: PodQuotaResourceField,
  options: PodQuotaResourceOptions,
): ResourceVector {
  const resizeInfeasible = options.useStatusResources && podResizeIsInfeasible(pod);
  const specResources = podContainerResourceVector(pod, field, "spec", false);
  let result: ResourceVector;
  if (!options.useStatusResources) {
    result = specResources;
  } else if (field === "requests") {
    const allocatedResources = podContainerResourceVector(pod, field, "allocated", resizeInfeasible);
    const actuatedResources = podContainerResourceVector(pod, field, "actuated", resizeInfeasible);
    result = resizeInfeasible
      ? maximumResourceVector(actuatedResources, allocatedResources)
      : maximumResourceVector(specResources, actuatedResources, allocatedResources);
  } else {
    const actuatedResources = podContainerResourceVector(pod, field, "actuated", resizeInfeasible);
    result = resizeInfeasible
      ? actuatedResources
      : maximumResourceVector(specResources, actuatedResources);
  }
  applyPodLevelResourceVector(result, pod, field, options.podLevelResources);
  addPodOverhead(result, pod, field);
  return result;
}

interface PodQuotaVectorCache {
  requests?: ResourceVector;
  limits?: ResourceVector;
}

function podQuotaVector(
  pod: KubernetesObject,
  field: PodQuotaResourceField,
  options: PodQuotaResourceOptions,
  cache?: PodQuotaVectorCache,
): ResourceVector {
  if (cache === undefined) return podResourceVectorForQuota(pod, field, options);
  return cache[field] ??= podResourceVectorForQuota(pod, field, options);
}

function podUsageForResource(
  object: KubernetesObject,
  quotaResource: string,
  options: PodQuotaResourceOptions = defaultPodQuotaResourceOptions,
  cache?: PodQuotaVectorCache,
): bigint {
  const countsAgainstQuota = podCountsAgainstQuota(object);
  if (quotaResource === "pods") return countsAgainstQuota ? resourceQuantityScale : 0n;
  if (!countsAgainstQuota) return 0n;
  if (quotaResource === "cpu" || quotaResource === "requests.cpu") return podQuotaVector(object, "requests", options, cache).get("cpu") ?? 0n;
  if (quotaResource === "memory" || quotaResource === "requests.memory") return podQuotaVector(object, "requests", options, cache).get("memory") ?? 0n;
  if (quotaResource === "ephemeral-storage" || quotaResource === "requests.ephemeral-storage") {
    return podQuotaVector(object, "requests", options, cache).get("ephemeral-storage") ?? 0n;
  }
  if (quotaResource === "limits.cpu") return podQuotaVector(object, "limits", options, cache).get("cpu") ?? 0n;
  if (quotaResource === "limits.memory") return podQuotaVector(object, "limits", options, cache).get("memory") ?? 0n;
  if (quotaResource === "limits.ephemeral-storage") return podQuotaVector(object, "limits", options, cache).get("ephemeral-storage") ?? 0n;
  if (quotaResource.startsWith("requests.")) {
    const resourceName = quotaResource.slice("requests.".length);
    return resourceName.startsWith("hugepages-") || resourceName.includes("/")
      ? podQuotaVector(object, "requests", options, cache).get(resourceName) ?? 0n
      : 0n;
  }
  if (quotaResource.startsWith("hugepages-")) return podQuotaVector(object, "requests", options, cache).get(quotaResource) ?? 0n;
  return 0n;
}

function podCountsAgainstQuota(object: KubernetesObject, now = Date.now()): boolean {
  const phase = record(object.status)?.phase;
  if (phase === "Succeeded" || phase === "Failed") return false;
  const deletionTimestamp = object.metadata.deletionTimestamp;
  const gracePeriodSeconds = object.metadata.deletionGracePeriodSeconds;
  if (typeof deletionTimestamp === "string" && typeof gracePeriodSeconds === "number" &&
    Number.isFinite(gracePeriodSeconds) && gracePeriodSeconds >= 0) {
    const deletionTime = Date.parse(deletionTimestamp);
    if (Number.isFinite(deletionTime) && now > deletionTime + gracePeriodSeconds * 1_000) return false;
  }
  return true;
}

function pvcStorageQuotaUsage(claim: KubernetesObject): bigint {
  const requests = record(record(record(claim.spec)?.resources)?.requests) ?? {};
  const requestedStorage = parseExactResourceQuantity(requests.storage);
  if (requestedStorage === undefined) return 0n;
  const allocatedResources = record(record(claim.status)?.allocatedResources) ?? {};
  const allocatedStorage = parseExactResourceQuantity(allocatedResources.storage);
  const storage = allocatedStorage !== undefined && allocatedStorage > requestedStorage
    ? allocatedStorage
    : requestedStorage;
  return ((storage + resourceQuantityScale - 1n) / resourceQuantityScale) * resourceQuantityScale;
}

function objectUsageForQuotaResource(
  resource: ResourceDefinition,
  object: KubernetesObject,
  quotaResource: string,
  defaultStorageClassName?: string,
  podResourceOptions: PodQuotaResourceOptions = defaultPodQuotaResourceOptions,
  podCache?: PodQuotaVectorCache,
): bigint {
  if (quotaIgnoresResource(resource)) return 0n;
  if (quotaResource === objectCountQuotaResource(resource)) return resourceQuantityScale;
  if (isCoreResource(resource, "pods")) return podUsageForResource(object, quotaResource, podResourceOptions, podCache);
  if (legacyCountMatches(resource, quotaResource)) return resourceQuantityScale;
  const storageClassQuota = storageClassQuotaResource(quotaResource);
  if (isCoreResource(resource, "persistentvolumeclaims") && storageClassQuota !== undefined &&
    effectiveClaimStorageClassName(object, defaultStorageClassName) === storageClassQuota.storageClassName) {
    if (storageClassQuota.resource === "persistentvolumeclaims") return resourceQuantityScale;
    return pvcStorageQuotaUsage(object);
  }
  if (isCoreResource(resource, "persistentvolumeclaims") && quotaResource === "requests.storage") {
    return pvcStorageQuotaUsage(object);
  }
  if (isCoreResource(resource, "services") && (quotaResource === "services.nodeports" || quotaResource === "services.loadbalancers")) {
    const spec = record(object.spec) ?? {};
    const ports = Array.isArray(spec.ports) ? spec.ports : [];
    if (quotaResource === "services.loadbalancers") return spec.type === "LoadBalancer" ? resourceQuantityScale : 0n;
    if (spec.type === "NodePort") return BigInt(ports.length) * resourceQuantityScale;
    if (spec.type === "LoadBalancer") {
      const count = spec.allocateLoadBalancerNodePorts === false
        ? BigInt(ports.filter((port) => (record(port)?.nodePort ?? 0) !== 0).length)
        : BigInt(ports.length);
      return count * resourceQuantityScale;
    }
  }
  return 0n;
}

function specHard(quota: KubernetesObject): RecordValue {
  return record(record(quota.spec)?.hard) ?? {};
}

function hasStorageClassQuota(quota: KubernetesObject): boolean {
  return Object.keys(specHard(quota)).some((resource) => storageClassQuotaResource(resource) !== undefined);
}

function resourceObjectsForQuota(
  resources: StoredResourceObject[],
  quota: KubernetesObject,
  hardResources: string[],
  defaultStorageClassName?: string,
  deviceClassExtendedResourceNames: Map<string, string> = new Map(),
  podResourceOptions: PodQuotaResourceOptions = defaultPodQuotaResourceOptions,
): Map<string, bigint> {
  const used = new Map(hardResources.map((resource) => [resource, 0n]));
  for (const { resource, object } of resources) {
    if (!objectMatchesQuota(quota, resource, object, podResourceOptions)) continue;
    const podCache: PodQuotaVectorCache | undefined = isCoreResource(resource, "pods") ? {} : undefined;
    const resourceClaimUsage = isResourceClaim(resource)
      ? resourceClaimQuotaUsage(object, resources, deviceClassExtendedResourceNames, podResourceOptions)
      : undefined;
    for (const quotaResource of hardResources) {
      const amount = resourceClaimUsage?.get(quotaResource) ??
        objectUsageForQuotaResource(resource, object, quotaResource, defaultStorageClassName, podResourceOptions, podCache);
      if (amount !== 0n) used.set(quotaResource, (used.get(quotaResource) ?? 0n) + amount);
    }
  }
  return used;
}

function quotaTracksResource(name: string, resource: ResourceDefinition): boolean {
  if (name === objectCountQuotaResource(resource) || legacyCountMatches(resource, name)) return true;
  if (isCoreResource(resource, "pods")) {
    return ["pods", "cpu", "memory", "ephemeral-storage", "limits.cpu", "limits.memory", "limits.ephemeral-storage"].includes(name) ||
      name.startsWith("requests.") || name.startsWith("hugepages-");
  }
  if (isCoreResource(resource, "persistentvolumeclaims")) return name === "requests.storage" || storageClassQuotaResource(name) !== undefined;
  if (isCoreResource(resource, "services")) return name === "services.nodeports" || name === "services.loadbalancers";
  return isResourceClaim(resource) && (name.endsWith(deviceClassQuotaSuffix) || name.startsWith("requests.") && name.includes("/"));
}

function podQuotaInputs(pod: KubernetesObject): unknown {
  const status = record(pod.status) ?? {};
  const containerResources = (field: string): unknown => records(status[field])
    .map((container) => [container.name, container.resources, container.allocatedResources]);
  const resize = records(status.conditions).find((condition) => condition.type === "PodResizePending");
  return [pod.spec, pod.metadata.deletionTimestamp, pod.metadata.deletionGracePeriodSeconds, status.phase, status.qosClass,
    status.resources, status.allocatedResources, status.extendedResourceClaimStatus, resize?.reason,
    containerResources("containerStatuses"), containerResources("initContainerStatuses")];
}

function quotaTracksUsage(quota: KubernetesObject, resource: ResourceDefinition): boolean {
  return Object.keys(specHard(quota)).some((name) => quotaTracksResource(name, resource)) ||
    hasResourceClaimQuota(quota) && isCoreResource(resource, "pods");
}

function quotaUsageMayChange(
  quota: KubernetesObject, resource: ResourceDefinition, change: StoreChange,
  options: PodQuotaResourceOptions, defaultStorageClassName?: string,
): boolean {
  const before = change.type === "ADDED" ? undefined : change.type === "DELETED" ? change.object : change.previous;
  const after = change.type === "DELETED" ? undefined : change.object;
  const hard = Object.keys(specHard(quota)).filter((name) => quotaTracksResource(name, resource));
  if (!quotaTracksUsage(quota, resource)) return false;
  if (change.type === "MODIFIED" && before === undefined) return true;
  if (before !== undefined && after !== undefined && isCoreResource(resource, "pods") &&
    isDeepStrictEqual(podQuotaInputs(before), podQuotaInputs(after))) return false;
  if (hasResourceClaimQuota(quota) && (isResourceClaim(resource) || isCoreResource(resource, "pods"))) {
    if (before === undefined || after === undefined ||
      !isDeepStrictEqual([before.spec, before.status, before.metadata.ownerReferences, before.metadata.annotations],
        [after.spec, after.status, after.metadata.ownerReferences, after.metadata.annotations])) return true;
  }
  const beforeCache: PodQuotaVectorCache | undefined = isCoreResource(resource, "pods") ? {} : undefined;
  const afterCache: PodQuotaVectorCache | undefined = isCoreResource(resource, "pods") ? {} : undefined;
  const usage = (object: KubernetesObject | undefined, name: string, cache?: PodQuotaVectorCache): bigint =>
    object !== undefined && objectMatchesQuota(quota, resource, object, options)
      ? objectUsageForQuotaResource(resource, object, name, defaultStorageClassName, options, cache) : 0n;
  return hard.some((name) => usage(before, name, beforeCache) !== usage(after, name, afterCache));
}

function hasDraExtendedResourceQuota(quota: KubernetesObject): boolean {
  return Object.keys(specHard(quota)).some((resource) =>
    resource.startsWith("requests.") && resource.slice("requests.".length).includes("/"));
}

function hasResourceClaimQuota(quota: KubernetesObject): boolean {
  return hasDraExtendedResourceQuota(quota) ||
    Object.keys(specHard(quota)).some((resource) => resource.endsWith(deviceClassQuotaSuffix));
}

function usageFromQuotaStatus(quota: KubernetesObject, hardResources: string[]): Map<string, bigint> | undefined {
  const used = record(record(quota.status)?.used);
  if (used === undefined) return undefined;
  const result = new Map<string, bigint>();
  for (const resource of hardResources) {
    const amount = parseExactResourceQuantity(used[resource]);
    if (amount === undefined || amount < 0n) return undefined;
    result.set(resource, amount);
  }
  return result;
}

function applyMutationUsageDelta(
  usage: Map<string, bigint>,
  quota: KubernetesObject,
  mutation: ResourceQuotaMutation,
  hardResources: string[],
  defaultStorageClassName?: string,
  podResourceOptions: PodQuotaResourceOptions = defaultPodQuotaResourceOptions,
): void {
  const apply = (object: KubernetesObject, sign: bigint): void => {
    if (!objectMatchesQuota(quota, mutation.resource, object, podResourceOptions)) return;
    const podCache: PodQuotaVectorCache | undefined = isCoreResource(mutation.resource, "pods") ? {} : undefined;
    for (const resource of hardResources) {
      const amount = objectUsageForQuotaResource(
        mutation.resource,
        object,
        resource,
        defaultStorageClassName,
        podResourceOptions,
        podCache,
      );
      if (amount !== 0n) usage.set(resource, (usage.get(resource) ?? 0n) + amount * sign);
    }
  };
  if (mutation.previous !== undefined) apply(mutation.previous, -1n);
  if (mutation.operation !== "delete") apply(mutation.object, 1n);
}

function storedObjectKey(resource: ResourceDefinition, object: KubernetesObject): string | undefined {
  const name = object.metadata.name;
  if (typeof name !== "string" || name === "") return undefined;
  return [storageKey(resource), object.metadata.namespace ?? "", name].join("\u0000");
}

function projectResourceObjects(
  currentObjects: StoredResourceObject[],
  mutations: ResourceQuotaMutation[],
): StoredResourceObject[] {
  const projected = new Map<string, StoredResourceObject>();
  for (const entry of currentObjects) {
    const key = storedObjectKey(entry.resource, entry.object);
    if (key !== undefined) projected.set(key, entry);
  }
  for (const mutation of mutations) {
    const key = storedObjectKey(mutation.resource, mutation.object);
    if (key === undefined) continue;
    if (mutation.operation === "delete") projected.delete(key);
    else projected.set(key, { resource: mutation.resource, object: mutation.object });
  }
  return [...projected.values()];
}

export interface ResourceQuotaControllerOptions {
  resyncIntervalMs?: number;
  onError?: (error: unknown) => void;
  podLevelResources?: boolean;
  fixPodLevelQosClass?: boolean;
  useStatusResources?: boolean;
}

interface PendingWrite {
  run(): Promise<void>;
  reject(error: unknown): void;
}

export class ResourceQuotaController {
  private readonly pendingWrites = new Map<string, PendingWrite[]>();
  private readonly resyncIntervalMs: number;
  private readonly onError: (error: unknown) => void;
  private readonly podResourceOptions: PodQuotaResourceOptions;
  private readonly namespaceLocks = new Map<string, Promise<void>>();
  private usageReady = false;

  constructor(
    private readonly store: ObjectStore,
    private readonly registry: ResourceRegistry,
    options: ResourceQuotaControllerOptions = {},
  ) {
    this.resyncIntervalMs = options.resyncIntervalMs ?? 30_000;
    this.onError = options.onError ?? ((error) => console.error("ResourceQuota reconciliation failed", error));
    this.podResourceOptions = {
      podLevelResources: options.podLevelResources ?? defaultPodQuotaResourceOptions.podLevelResources,
      fixPodLevelQosClass: options.fixPodLevelQosClass ?? defaultPodQuotaResourceOptions.fixPodLevelQosClass,
      useStatusResources: options.useStatusResources ?? defaultPodQuotaResourceOptions.useStatusResources,
    };
  }

  async withWriteLock<T>(resource: ResourceDefinition, namespace: string | undefined, operation: () => Promise<T>): Promise<T> {
    if (!namespace) return operation();
    const quotas = this.registry.getByPlural("resourcequotas");
    if (!quotas) return operation();
    if (storageKey(resource) === storageKey(quotas)) return this.withNamespaceLock(namespace, operation);

    return new Promise<T>((resolve, reject) => {
      const write: PendingWrite = {
        async run() {
          try { resolve(await operation()); } catch (error) { reject(error); }
        },
        reject,
      };
      const pending = this.pendingWrites.get(namespace);
      if (pending && pending.length < 32) {
        pending.push(write);
        return;
      }

      const batch = [write];
      // Hold the namespace lock until every write settles so a new quota sees the entire batch.
      const completed = this.withNamespaceLock(namespace, async () => {
        if (this.pendingWrites.get(namespace) === batch) this.pendingWrites.delete(namespace);
        if (batch.length > 1 && (await this.store.list(quotas, namespace)).items.length === 0) {
          await Promise.all(batch.map((item) => item.run()));
        } else {
          for (const item of batch) await item.run();
        }
      });
      this.pendingWrites.set(namespace, batch);
      void completed.catch((error) => {
        for (const item of batch) item.reject(error);
      });
    });
  }

  async withNamespaceLock<T>(namespace: string | undefined, operation: () => Promise<T>): Promise<T> {
    if (namespace === undefined || namespace === "") return operation();
    // Later writes must queue behind this exclusive operation.
    this.pendingWrites.delete(namespace);
    const previous = this.namespaceLocks.get(namespace) ?? Promise.resolve();
    let release = (): void => undefined;
    const current = new Promise<void>((resolve) => { release = resolve; });
    this.namespaceLocks.set(namespace, current);
    await previous;
    try {
      return await operation();
    } finally {
      release();
      if (this.namespaceLocks.get(namespace) === current) this.namespaceLocks.delete(namespace);
    }
  }

  async admitWrite(
    resource: ResourceDefinition,
    object: KubernetesObject,
    previous: KubernetesObject | undefined,
    subresource?: string,
  ): Promise<void> {
    await this.reserveWrites([{
      operation: previous === undefined ? "create" : "update",
      resource,
      object,
      ...(previous === undefined ? {} : { previous }),
      ...(subresource === undefined ? {} : { subresource }),
    }]);
  }

  async reserveWrites(mutations: ResourceQuotaMutation[]): Promise<ResourceQuotaReservation[]> {
    const reservations: ResourceQuotaReservation[] = [];
    const quotasResource = this.registry.getByPlural("resourcequotas");
    if (quotasResource === undefined) return reservations;
    const quotaStorageKey = storageKey(quotasResource);
    mutations = mutations.filter((mutation) => !(mutation.operation === "update" &&
      storageKey(mutation.resource) === quotaStorageKey && mutation.previous !== undefined &&
      isDeepStrictEqual(mutation.object.spec, mutation.previous.spec)));
    const namespaces = [...new Set(mutations.flatMap((mutation) => {
      const namespace = mutation.resource.namespaced ? mutation.object.metadata.namespace : undefined;
      return typeof namespace === "string" && namespace !== "" ? [namespace] : [];
    }))].sort();
    for (const namespace of namespaces) {
      const namespaceMutations = mutations.filter((mutation) =>
        mutation.resource.namespaced && mutation.object.metadata.namespace === namespace);
      const storedQuotas = (await this.store.list(quotasResource, namespace)).items;
      const quotaMutations = namespaceMutations.filter((mutation) =>
        storageKey(mutation.resource) === quotaStorageKey);
      const quotaMutationsByName = new Map<string, ResourceQuotaMutation>();
      const finalQuotas = new Map<string, KubernetesObject>();
      for (const quota of storedQuotas) {
        const name = quota.metadata.name;
        if (typeof name === "string") finalQuotas.set(name, quota);
      }
      for (const mutation of quotaMutations) {
        const name = mutation.object.metadata.name;
        if (typeof name !== "string") continue;
        quotaMutationsByName.set(name, mutation);
        if (mutation.operation === "delete") finalQuotas.delete(name);
        else finalQuotas.set(name, mutation.object);
      }
      const finalQuotaObjects = [...finalQuotas.values()];
      for (const mutation of namespaceMutations) {
        if (!shouldValidatePodQuotaConstraints(mutation)) continue;
        for (const quota of finalQuotaObjects) {
          if (objectMatchesQuota(quota, mutation.resource, mutation.object, this.podResourceOptions)) {
            validatePodQuotaConstraints(quota, mutation.object, this.podResourceOptions.podLevelResources);
          }
        }
      }
      // Other Pod updates, such as kubelet status reports, change the recorded usage but are never rejected.
      const enforceLimits = namespaceMutations.some((mutation) => mutation.operation !== "update" ||
        !isCoreResource(mutation.resource, "pods") || shouldValidatePodQuotaConstraints(mutation));
      let currentObjects: StoredResourceObject[] | undefined;
      let projectedObjects: StoredResourceObject[] | undefined;
      let defaultStorageClassLoaded = false;
      let cachedDefaultStorageClassName: string | undefined;
      let cachedDeviceClassExtendedResourceNames: Map<string, string> | undefined;
      for (const quota of finalQuotaObjects) {
        const name = quota.metadata.name;
        if (typeof name !== "string") continue;
        const hard = parseHardLimits(quota);
        const hardResources = [...hard.keys()];
        const storedUsage = usageFromQuotaStatus(quota, hardResources);
        // Normal writes keep status.used atomic; these cases need a namespace snapshot to rebuild it.
        const hasPersistentVolumeClaimMutation = namespaceMutations.some((mutation) =>
          isCoreResource(mutation.resource, "persistentvolumeclaims"));
        const requiresResourceClaimSnapshot = hasResourceClaimQuota(quota) && namespaceMutations.some((mutation) =>
          isCoreResource(mutation.resource, "pods") || isResourceClaim(mutation.resource));
        let requiresSnapshot = !this.usageReady || quotaMutationsByName.has(name) ||
          storedUsage === undefined || requiresResourceClaimSnapshot;
        if (!requiresSnapshot && hasStorageClassQuota(quota) && hasPersistentVolumeClaimMutation && !defaultStorageClassLoaded) {
          cachedDefaultStorageClassName = await this.defaultStorageClassName();
          defaultStorageClassLoaded = true;
        }
        let projectedUsage: Map<string, bigint> | undefined;
        if (!requiresSnapshot && storedUsage !== undefined) {
          projectedUsage = new Map(storedUsage);
          for (const mutation of namespaceMutations) {
            applyMutationUsageDelta(
              projectedUsage,
              quota,
              mutation,
              hardResources,
              cachedDefaultStorageClassName,
              this.podResourceOptions,
            );
          }
          if ([...projectedUsage.values()].some((usage) => usage < 0n)) requiresSnapshot = true;
        }
        let currentUsage: Map<string, bigint>;
        let used: Map<string, bigint>;
        if (requiresSnapshot) {
          currentObjects ??= await this.namespaceObjects(namespace, finalQuotaObjects);
          projectedObjects ??= projectResourceObjects(currentObjects, namespaceMutations);
          if (hasStorageClassQuota(quota)) {
            if (!defaultStorageClassLoaded) {
              cachedDefaultStorageClassName = await this.defaultStorageClassName();
              defaultStorageClassLoaded = true;
            }
          }
          if (hasResourceClaimQuota(quota)) {
            cachedDeviceClassExtendedResourceNames ??= await this.deviceClassExtendedResourceNames();
          }
          currentUsage = resourceObjectsForQuota(
            currentObjects,
            quota,
            hardResources,
            cachedDefaultStorageClassName,
            cachedDeviceClassExtendedResourceNames,
            this.podResourceOptions,
          );
          used = resourceObjectsForQuota(
            projectedObjects,
            quota,
            hardResources,
            cachedDefaultStorageClassName,
            cachedDeviceClassExtendedResourceNames,
            this.podResourceOptions,
          );
        } else {
          if (storedUsage === undefined || projectedUsage === undefined) {
            throw new Error("quota usage delta is incomplete after snapshot selection");
          }
          currentUsage = storedUsage;
          used = projectedUsage;
        }
        let usageIncreased = false;
        for (const [quotaResource, limit] of enforceLimits ? hard : []) {
          const newUsage = used.get(quotaResource) ?? 0n;
          const before = currentUsage.get(quotaResource) ?? 0n;
          const delta = newUsage - before;
          if (newUsage <= limit || delta <= 0n) continue;
          throw new ApiError("Forbidden", `exceeded quota: ${name}, requested: ${quotaResource}=${formatExactResourceQuantity(delta)}, used: ${formatExactResourceQuantity(before)}, limited: ${formatExactResourceQuantity(limit)}`, {
            name,
            kind: "ResourceQuota",
          });
        }
        for (const quotaResource of hardResources) {
          if ((used.get(quotaResource) ?? 0n) > (currentUsage.get(quotaResource) ?? 0n)) {
            usageIncreased = true;
            break;
          }
        }
        if (!usageIncreased && storedUsage !== undefined && isDeepStrictEqual(quota.status?.hard, specHard(quota)) &&
          hardResources.every((resource) => (storedUsage.get(resource) ?? 0n) === (used.get(resource) ?? 0n))) continue;
        const status = {
          hard: structuredClone(specHard(quota)),
          used: Object.fromEntries(hardResources.map((resource) => [resource, formatExactResourceQuantity(used.get(resource) ?? 0n)])),
        };
        if (!usageIncreased && isDeepStrictEqual(quota.status, status)) continue;

        const updated = structuredClone(quota);
        updated.status = status;
        const mutation = quotaMutationsByName.get(name);
        if (mutation !== undefined) {
          if (mutation.operation !== "delete") {
            reservations.push({ resource: quotasResource, object: updated });
          }
          continue;
        }
        const expectedResourceVersion = quota.metadata.resourceVersion;
        if (typeof expectedResourceVersion !== "string" || expectedResourceVersion === "") {
          throw new ApiError("Conflict", `ResourceQuota ${name} has no resourceVersion for an atomic usage reservation`, {
            name,
            kind: "ResourceQuota",
          });
        }
        reservations.push({ resource: quotasResource, object: updated, expectedResourceVersion });
      }
    }
    return reservations;
  }

  async run(signal: AbortSignal): Promise<void> {
    const quotasResource = this.registry.getByPlural("resourcequotas");
    if (quotasResource === undefined) return;
    const watchedResources = [
      quotasResource,
      this.registry.getByPlural("storageclasses", "storage.k8s.io", "v1"),
      this.registry.getByPlural("deviceclasses", "resource.k8s.io", "v1"),
    ].filter((resource): resource is ResourceDefinition => resource !== undefined);
    const queue = new NamespacedReconcileQueue(signal, async (namespace) => {
      await this.reconcile(quotasResource, namespace);
      if (namespace === undefined) this.usageReady = true;
    }, (error) => this.reportError(error));
    const monitors = new Map<string, AbortController>();
    const tasks = new Set<Promise<void>>();
    const monitorStop = new AbortController();
    const monitorSignal = AbortSignal.any([signal, monitorStop.signal]);
    const syncMonitors = async (): Promise<void> => {
      const quotas = (await this.store.list(quotasResource)).items.filter((quota) => quota.metadata.deletionTimestamp === undefined);
      if (monitorSignal.aborted) return;
      const wanted = new Map(canonicalNamespacedResources(this.registry.list())
        .filter((resource) => resource.verbs.includes("watch") && storageKey(resource) !== storageKey(quotasResource) &&
          quotas.some((quota) => quotaTracksUsage(quota, resource)))
        .map((resource) => [storageKey(resource), resource]));
      for (const [key, controller] of monitors) {
        if (wanted.has(key)) continue;
        controller.abort();
        monitors.delete(key);
      }
      for (const [key, resource] of wanted) {
        if (monitors.has(key)) continue;
        const controller = new AbortController();
        monitors.set(key, controller);
        const task = this.watchQuotaUsage(resource, quotasResource, queue, AbortSignal.any([monitorSignal, controller.signal]))
          .catch((error: unknown) => this.reportError(error)).finally(() => { tasks.delete(task); });
        tasks.add(task);
      }
    };
    let monitorSync: Promise<void> | undefined;
    let monitorSyncRequested = false;
    const requestMonitorSync = (): void => {
      if (monitorSignal.aborted) return;
      monitorSyncRequested = true;
      if (monitorSync !== undefined) return;
      monitorSync = (async () => {
        let retryDelayMs = 250;
        while (monitorSyncRequested && !monitorSignal.aborted) {
          monitorSyncRequested = false;
          try {
            await syncMonitors();
            retryDelayMs = 250;
          } catch (error) {
            this.reportError(error);
            monitorSyncRequested = true;
            await waitForAbort(monitorSignal, retryDelayMs);
            retryDelayMs = Math.min(retryDelayMs * 2, 5_000);
          }
        }
      })().finally(() => {
        monitorSync = undefined;
        if (monitorSyncRequested && !monitorSignal.aborted) requestMonitorSync();
      });
    };
    const resync = setInterval(() => {
      requestMonitorSync();
      void queue.request();
    }, this.resyncIntervalMs);
    requestMonitorSync();
    void queue.request();
    try {
      await Promise.all(watchedResources.map((resource) =>
        this.watchResource(resource, quotasResource, queue, signal, requestMonitorSync)));
    } finally {
      clearInterval(resync);
      monitorStop.abort();
      await monitorSync;
      for (const controller of monitors.values()) controller.abort();
      await Promise.allSettled(tasks);
    }
  }

  private async watchQuotaUsage(
    resource: ResourceDefinition, quotasResource: ResourceDefinition, queue: NamespacedReconcileQueue, signal: AbortSignal,
  ): Promise<void> {
    await runWatchLoop(this.store, { resource, includeInitialState: false }, signal, {
      onInitial: async () => {
        // Reconcile after the watch opens so changes during startup are included.
        const quotas = (await this.store.list(quotasResource)).items;
        for (const quota of quotas) {
          const namespace = quota.metadata.namespace;
          if (typeof namespace === "string" && namespace !== "" && quotaTracksUsage(quota, resource)) {
            void queue.request(namespace);
          }
        }
      },
      onChange: async (change) => {
        const namespace = change.object.metadata.namespace;
        if (typeof namespace !== "string" || namespace === "") return;
        const quotas = (await this.store.list(quotasResource, namespace)).items;
        if (quotas.length === 0) return;
        const defaultClass = isCoreResource(resource, "persistentvolumeclaims") && quotas.some(hasStorageClassQuota)
          ? await this.defaultStorageClassName() : undefined;
        if (quotas.some((quota) => quotaUsageMayChange(quota, resource, change, this.podResourceOptions, defaultClass))) {
          void queue.request(namespace);
        }
      },
      onReconnect: () => { void queue.request(); },
      onError: (error) => this.reportError(error),
    });
  }

  async initialize(): Promise<void> {
    const quotasResource = this.registry.getByPlural("resourcequotas");
    if (quotasResource === undefined) {
      this.usageReady = true;
      return;
    }
    try {
      await this.reconcile(quotasResource);
      this.usageReady = true;
    } catch (error) {
      this.reportError(error);
    }
  }

  private async watchResource(
    resource: ResourceDefinition,
    quotasResource: ResourceDefinition,
    queue: NamespacedReconcileQueue,
    signal: AbortSignal,
    onQuotaChange?: () => void,
  ): Promise<void> {
    const watchingQuotas = storageKey(resource) === storageKey(quotasResource);
    const knownQuotaSpecs = new Map<string, unknown>();
    await runWatchLoop(this.store, { resource, includeInitialState: true }, signal, {
      onInitial: (changes) => {
        if (watchingQuotas) {
          for (const change of changes) {
            const key = `${change.object.metadata.namespace ?? ""}/${change.object.metadata.name ?? ""}`;
            knownQuotaSpecs.set(key, structuredClone(change.object.spec));
          }
          onQuotaChange?.();
        }
        queue.requestInitial(changes);
      },
      onChange: (change) => {
        if (watchingQuotas && !this.quotaSpecChanged(change, knownQuotaSpecs)) return;
        if (watchingQuotas) onQuotaChange?.();
        queue.requestChange(change);
      },
      onReconnect: () => queue.request(),
      onError: (error) => this.reportError(error),
    });
  }

  private quotaSpecChanged(change: StoreChange, knownSpecs: Map<string, unknown>): boolean {
    const name = typeof change.object.metadata.name === "string"
      ? `${change.object.metadata.namespace ?? ""}/${change.object.metadata.name}` : undefined;
    if (typeof name !== "string") return true;
    const hasPrevious = change.previous !== undefined || knownSpecs.has(name);
    const previousSpec = change.previous === undefined ? knownSpecs.get(name) : change.previous.spec;
    const statusOnlyUpdate = change.type === "MODIFIED" && hasPrevious &&
      isDeepStrictEqual(previousSpec, change.object.spec);
    if (change.type === "DELETED") knownSpecs.delete(name);
    else knownSpecs.set(name, structuredClone(change.object.spec));
    return !statusOnlyUpdate;
  }

  private reportError(error: unknown): void {
    try {
      this.onError(error);
    } catch (reportingError) {
      console.error("ResourceQuota error handler failed", reportingError);
    }
  }

  private async reconcile(quotasResource: ResourceDefinition, scope?: string): Promise<void> {
    const quotas = (await this.store.list(quotasResource, scope)).items;
    const defaultStorageClassName = quotas.some(hasStorageClassQuota)
      ? await this.defaultStorageClassName()
      : undefined;
    const deviceClassExtendedResourceNames = quotas.some(hasDraExtendedResourceQuota)
      ? await this.deviceClassExtendedResourceNames()
      : new Map<string, string>();
    const quotasByNamespace = new Map<string, KubernetesObject[]>();
    for (const quota of quotas) {
      const namespace = quota.metadata.namespace;
      if (typeof namespace !== "string" || namespace === "" || quota.metadata.deletionTimestamp !== undefined) continue;
      const group = quotasByNamespace.get(namespace) ?? [];
      group.push(quota);
      quotasByNamespace.set(namespace, group);
    }
    const objectsByNamespace = new Map<string, StoredResourceObject[]>();
    for (const quota of quotas) {
      const namespace = quota.metadata.namespace;
      if (typeof namespace !== "string" || namespace === "" || quota.metadata.deletionTimestamp !== undefined) continue;
      let objects = objectsByNamespace.get(namespace);
      if (objects === undefined) {
        objects = await this.namespaceObjects(namespace, quotasByNamespace.get(namespace) ?? []);
        objectsByNamespace.set(namespace, objects);
      }
      const hard = parseHardLimits(quota);
      const hardResources = [...hard.keys()];
      const used = resourceObjectsForQuota(
        objects,
        quota,
        hardResources,
        defaultStorageClassName,
        deviceClassExtendedResourceNames,
        this.podResourceOptions,
      );
      const status = {
        hard: structuredClone(specHard(quota)),
        used: Object.fromEntries(hardResources.map((resource) => [resource, formatExactResourceQuantity(used.get(resource) ?? 0n)])),
      };
      if (isDeepStrictEqual(quota.status, status)) continue;
      const name = quota.metadata.name;
      if (typeof name !== "string") continue;
      const updated = structuredClone(quota);
      updated.status = status;
      await this.store.update(quotasResource, updated, quota.metadata.resourceVersion);
    }
  }

  private async namespaceObjects(namespace: string, quotas: readonly KubernetesObject[]): Promise<StoredResourceObject[]> {
    const resources = canonicalNamespacedResources(this.registry.list())
      .filter((resource) => quotas.some((quota) => quotaTracksUsage(quota, resource)));
    const snapshots = await Promise.all(resources.map(async (resource) => {
      const result = await this.store.list(resource, namespace);
      return result.items.map((object) => ({ resource, object }));
    }));
    const unique = new Map<string, StoredResourceObject>();
    for (const entry of snapshots.flat()) {
      const name = entry.object.metadata.name;
      if (typeof name !== "string") continue;
      const key = [entry.resource.group, entry.resource.plural, namespace, name].join("\u0000");
      if (!unique.has(key)) unique.set(key, entry);
    }
    return [...unique.values()];
  }

  private async defaultStorageClassName(): Promise<string | undefined> {
    const resource = this.registry.getByPlural("storageclasses", "storage.k8s.io", "v1");
    if (resource === undefined) return undefined;
    const classes = await this.store.list(resource);
    return getDefaultStorageClassName(classes.items);
  }

  private async deviceClassExtendedResourceNames(): Promise<Map<string, string>> {
    const resource = this.registry.getByPlural("deviceclasses", "resource.k8s.io", "v1");
    if (resource === undefined) return new Map();
    const classes = await this.store.list(resource);
    const result = new Map<string, string>();
    for (const deviceClass of classes.items) {
      const name = deviceClass.metadata.name;
      if (typeof name !== "string" || name === "") continue;
      const spec = record(deviceClass.spec) ?? {};
      const configuredName = spec.extendedResourceName;
      result.set(name, typeof configuredName === "string" && configuredName !== ""
        ? configuredName
        : implicitDeviceClassResourcePrefix + name);
    }
    return result;
  }
}
