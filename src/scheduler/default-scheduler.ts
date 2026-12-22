import { randomInt } from "node:crypto";
import { PodSnapshotCache } from "./pod-snapshot-cache.js";
import { record } from "../api/json.js";
import { hostPortReservationsConflict, hostPortsForPod, type HostPortReservation } from "../api/pod-host-ports.js";
import { toleratesTaint as matchesTaint } from "../api/taint-toleration.js";
import type { ResourceRegistry } from "../api/resources.js";
import type { KubernetesObject } from "../api/types.js";
import { PodBinder } from "../cluster/pod-binder.js";
import type { ObjectStore, StoreChange } from "../storage/object-store.js";
import { runWatchLoop } from "../storage/watch-loop.js";
import { NamespacedReconcileQueue } from "../cluster/namespaced-reconcile-queue.js";
import { workloadDisruptionUnit } from "../cluster/workload-hierarchy.js";
import { nodeDisablesResizePreemption, podResizeDeferred } from "../cluster/pod-resize.js";
import { ephemeralClaimIsForPod, ephemeralClaimName, podVolumeClaimName } from "../storage/ephemeral-volume.js";
import { csiDriverForProvisioner, translatedStorageClass } from "../storage/csi-migration.js";
import {
  DynamicResourceAllocator,
  type DynamicResourceAllocationState,
  type DynamicResourceClaimPlan,
} from "./dynamic-resource-allocation.js";
import {
  persistentVolumeClaimStorageClass,
  persistentVolumeMatchesClaim,
  persistentVolumeNodeAffinityMatches,
  persistentVolumeStorageBytes,
} from "../storage/persistent-volume-matching.js";
import {
  addResources,
  maxResources,
  parseResourceQuantity,
  type ResourceQuantityParser,
  type ResourceVector,
} from "./quantities.js";
import { defaultSchedulerProfile, type ResourceScoring, type SchedulerProfile } from "./scheduler-config.js";
import { balancedAllocationScore, feasibleNodeLimit, imageLocalityScores, nodesInZoneOrder } from "./node-scoring.js";
import { SchedulingBackoff } from "./scheduling-backoff.js";
import { pluginEnabled } from "./scheduler-plugins.js";
import { SchedulerExtenders, type SchedulerExtenderConfig, type ExtenderVictims } from "./scheduler-extenders.js";
import { nodeDeclaresFeatures, requiredNodeFeatures } from "./node-declared-features.js";
import { VolumeBindingTimeouts } from "./volume-binding-timeouts.js";
import { SchedulerEventRecorder, schedulerFailureReason, schedulingFailureMessage } from "./scheduler-events.js";
import {
  nodeVolumeLimitsAllow,
  nodeVolumeRequestForPod,
  volumeChecksForPod,
  volumeClaimFullyBound,
  volumePreFilterAllows,
  volumeRestrictionsAllow,
  volumeRestrictionsForPod,
  volumeStorageChanged,
  volumeZoneAllows,
  VolumePodIndex,
  type NodeVolumeRequest,
  type PodVolumeRestrictions,
  type VolumeSchedulingState,
} from "./scheduler-volume-filters.js";

interface CandidateNode {
  object: KubernetesObject;
  name: string;
  score: number;
  resourceScore: number;
  preferredNodeAffinityScore: number;
  intolerablePreferNoScheduleTaints: number;
  topologySpreadScore: number;
  interPodAffinityScore: number;
  balancedAllocationScore: number;
  imageLocalityScore: number;
  volumeBindingScore: number;
  dynamicResourceScore: number;
  tieBreaker: number;
  requested: ResourceVector;
  storageClaims: KubernetesObject[];
  staticBindings: Array<{ claim: KubernetesObject; volume: KubernetesObject }>;
  dynamicResourceClaims: DynamicResourceClaimPlan[];
}

interface PreemptionCandidate {
  nodeName: string;
  victims: KubernetesObject[];
  pdbViolations: number;
  highestVictimPriority: number;
  adjustedPrioritySum: number;
  earliestHighestPriorityStartTime: number;
}

interface SchedulerStorageState extends VolumeSchedulingState {
  capacities: KubernetesObject[];
  assumedVolumeClaims: Map<string, string>;
}

interface SchedulingSnapshot {
  pods: KubernetesObject[];
  nodes: KubernetesObject[];
  namespaces: KubernetesObject[];
  usage: Map<string, ResourceVector>;
  hostPorts: Map<string, HostPortReservation[]>;
  storage: SchedulerStorageState;
  dynamic: DynamicResourceAllocationState;
  selectors: TopologySpreadDefaultSelectorResources;
  groups: Map<string, KubernetesObject>;
  composites: Map<string, KubernetesObject>;
}

interface PodUsageSnapshot {
  pods: Set<KubernetesObject>;
  usage: Map<string, ResourceVector>;
  scoring: Map<string, ResourceVector> | undefined;
}

const maxPodUsageChanges = 64;

function copySchedulingSnapshot(snapshot: SchedulingSnapshot, rebuildUsage = false): SchedulingSnapshot {
  // Planning replaces objects rather than mutating them. Copy the mutable
  // containers and share the read-only object versions between branches.
  return {
    ...snapshot,
    pods: [...snapshot.pods],
    usage: rebuildUsage ? new Map() :
      new Map([...snapshot.usage].map(([name, usage]) => [name, new Map(usage)])),
    hostPorts: rebuildUsage ? new Map() :
      new Map([...snapshot.hostPorts].map(([name, ports]) => [name, [...ports]])),
    storage: {
      ...snapshot.storage,
      claimsByKey: new Map(snapshot.storage.claimsByKey),
      volumesByName: new Map(snapshot.storage.volumesByName),
      assumedVolumeClaims: new Map(snapshot.storage.assumedVolumeClaims),
    },
    dynamic: { ...snapshot.dynamic, claimsByKey: new Map(snapshot.dynamic.claimsByKey) },
  };
}

interface WorkloadTree {
  object: KubernetesObject;
  children: WorkloadTree[];
}

interface WorkloadPlan {
  satisfied: boolean;
  snapshot: SchedulingSnapshot;
  placements: Array<{ pod: KubernetesObject; candidate: CandidateNode }>;
}

interface PlacementOption {
  domain: Set<string> | undefined;
  placements: WorkloadPlan["placements"];
}

interface PreemptionUnit {
  pods: KubernetesObject[];
  priority: number;
  type: "Pod" | "PodGroup" | "CompositePodGroup";
  startTime: number;
}

function workloadPriority(workload: KubernetesObject): number {
  const priority = record(workload.spec)?.priority;
  return typeof priority === "number" && Number.isSafeInteger(priority) ? priority : 0;
}

interface TopologySpreadConstraintState {
  selector: unknown;
  matchLabelKeys: string[];
  maxSkew: number;
  minDomains: number;
  topologyKey: string;
  whenUnsatisfiable: "DoNotSchedule" | "ScheduleAnyway";
  nodeAffinityPolicy: "Honor" | "Ignore";
  nodeTaintsPolicy: "Honor" | "Ignore";
  systemDefaulted: boolean;
  countsByDomain: Map<string, number>;
  countsByNode: Map<string, number>;
  matchesIncoming?: boolean;
  minimumCount?: number;
}

interface TopologyPodPlacement {
  namespace: string;
  nodeName: string;
  labels: Record<string, string>;
}

interface TopologyPodCounts {
  namespace: string;
  labels: Array<[string, string]>;
  byNode: Map<string, number>;
  version: number;
}

interface TopologyPodCountCache {
  entries: Map<string, TopologyPodCounts>;
  changes: Array<{ previous: TopologyPodPlacement | undefined; next: TopologyPodPlacement | undefined }>;
}

const maxTopologyCountSelectors = 16;
const maxTopologyCountChanges = 64;
const minTopologyCountPods = 128;
const maxDefaultTopologySelectors = 64;
const minDefaultTopologyResources = 32;

type DefaultTopologySelectorCache = Map<string, Record<string, unknown> | undefined>;

interface TopologySpreadDefaultSelectorResources {
  services: KubernetesObject[];
  replicationControllers: KubernetesObject[];
  replicaSets: KubernetesObject[];
  statefulSets: KubernetesObject[];
}

interface ResolvedPodAffinityTerm {
  selector: unknown;
  matchLabelKeys: string[];
  mismatchLabelKeys: string[];
  ownerLabels: Record<string, string>;
  namespaces: Set<string>;
  topologyKey: string;
}

interface WeightedPodAffinityTerm {
  term: ResolvedPodAffinityTerm;
  weight: number;
}

interface InterPodAffinityState {
  requiredAffinityTerms: ResolvedPodAffinityTerm[];
  requiredAntiAffinityTerms: ResolvedPodAffinityTerm[];
  preferredAffinityTerms: WeightedPodAffinityTerm[];
  preferredAntiAffinityTerms: WeightedPodAffinityTerm[];
  affinityCountsByTerm: Map<ResolvedPodAffinityTerm, Map<string, number>>;
  antiAffinityCountsByTerm: Map<ResolvedPodAffinityTerm, Map<string, number>>;
  existingAntiAffinityCountsByTopology: Map<string, Map<string, number>>;
  topologyScores: Map<string, Map<string, number>>;
  hasExistingAffinityMatches: boolean;
  pod: KubernetesObject;
}


function stringValue(value: unknown): string | undefined {
  return typeof value === "string" ? value : undefined;
}

function stringMap(value: unknown): Record<string, string> {
  const result: Record<string, string> = {};
  const source = record(value);
  if (source === undefined) return result;
  for (const [key, entry] of Object.entries(source)) {
    if (typeof entry === "string") result[key] = entry;
  }
  return result;
}

function stringValues(value: unknown): string[] {
  return Array.isArray(value) ? value.filter((entry): entry is string => typeof entry === "string") : [];
}

function objectName(object: KubernetesObject): string | undefined {
  return typeof object.metadata.name === "string" ? object.metadata.name : undefined;
}

function podPriority(pod: KubernetesObject): number {
  const priority = record(pod.spec)?.priority;
  return typeof priority === "number" && Number.isSafeInteger(priority) ? priority : 0;
}

function podCreationTime(pod: KubernetesObject): number {
  const timestamp = stringValue(pod.metadata.creationTimestamp);
  if (timestamp === undefined) return 0;
  const parsed = Date.parse(timestamp);
  return Number.isFinite(parsed) ? parsed : 0;
}

function podStartTime(pod: KubernetesObject, fallback = Date.now()): number {
  const timestamp = stringValue(record(pod.status)?.startTime);
  if (timestamp === undefined) return fallback;
  const parsed = Date.parse(timestamp);
  return Number.isFinite(parsed) ? parsed : fallback;
}

function podIdentity(pod: KubernetesObject): string {
  const uid = stringValue(pod.metadata.uid);
  if (uid !== undefined) return uid;
  return `${stringValue(pod.metadata.namespace) ?? "default"}/${stringValue(pod.metadata.name) ?? ""}`;
}

function schedulingGroupKey(pod: KubernetesObject): string | undefined {
  const name = stringValue(record(record(pod.spec)?.schedulingGroup)?.podGroupName);
  return name === undefined || name === "" ? undefined : (pod.metadata.namespace ?? "default") + "/" + name;
}

function groupKey(group: KubernetesObject): string | undefined {
  const name = objectName(group);
  return name === undefined ? undefined : (group.metadata.namespace ?? "default") + "/" + name;
}

function workloadQueueKey(group: KubernetesObject): string {
  return "workload:" + (stringValue(group.metadata.uid) ?? group.kind + "/" + (groupKey(group) ?? ""));
}

function parentGroupKey(group: KubernetesObject): string | undefined {
  const parent = stringValue(record(group.spec)?.parentCompositePodGroupName);
  return parent === undefined || parent === "" ? undefined : (group.metadata.namespace ?? "default") + "/" + parent;
}

function comparePreemptionUnits(left: PreemptionUnit, right: PreemptionUnit): number {
  const rank = { Pod: 1, PodGroup: 2, CompositePodGroup: 3 };
  return right.priority - left.priority || rank[right.type] - rank[left.type] ||
    right.pods.length - left.pods.length || left.startTime - right.startTime;
}

function comparePreemptionCandidates(left: PreemptionCandidate, right: PreemptionCandidate): number {
  return left.pdbViolations - right.pdbViolations ||
    left.highestVictimPriority - right.highestVictimPriority ||
    left.adjustedPrioritySum - right.adjustedPrioritySum ||
    left.victims.length - right.victims.length ||
    right.earliestHighestPriorityStartTime - left.earliestHighestPriorityStartTime;
}

function pdbViolationsByVictim(
  victims: KubernetesObject[],
  disruptionBudgets: KubernetesObject[],
): Map<string, number> {
  const remainingAllowed = disruptionBudgets.map((budget) => {
    const allowed = record(budget.status)?.disruptionsAllowed;
    return typeof allowed === "number" && Number.isSafeInteger(allowed) ? allowed : 0;
  });
  const result = new Map<string, number>();
  for (const victim of victims) {
    const labels = labelsFor(victim);
    const name = objectName(victim);
    if (Object.keys(labels).length === 0 || name === undefined) continue;
    let violations = 0;
    for (let index = 0; index < disruptionBudgets.length; index++) {
      const budget = disruptionBudgets[index];
      if (budget === undefined || budget.metadata.namespace !== victim.metadata.namespace) continue;
      const spec = record(budget.spec) ?? {};
      const selector = record(spec.selector);
      if (selector === undefined ||
          Object.keys(record(selector.matchLabels) ?? {}).length === 0 &&
          (!Array.isArray(selector.matchExpressions) || selector.matchExpressions.length === 0) ||
          !labelSelectorMatches(selector, labels)) continue;
      const disruptedPods = record(record(budget.status)?.disruptedPods) ?? {};
      if (disruptedPods[name] !== undefined) continue;
      remainingAllowed[index] = (remainingAllowed[index] ?? 0) - 1;
      if ((remainingAllowed[index] ?? 0) < 0) {
        violations += 1;
        break;
      }
    }
    if (violations > 0) result.set(podIdentity(victim), violations);
  }
  return result;
}

function podTerminatingBySchedulerPreemption(pod: KubernetesObject): boolean {
  if (pod.metadata.deletionTimestamp === undefined) return false;
  const conditions = record(pod.status)?.conditions;
  return Array.isArray(conditions) && conditions.some((rawCondition) => {
    const condition = record(rawCondition);
    return condition?.type === "DisruptionTarget" && condition.status === "True" &&
      condition.reason === "PreemptionByScheduler";
  });
}

function comparePendingPods(left: KubernetesObject, right: KubernetesObject): number {
  const priorityOrder = podPriority(right) - podPriority(left);
  if (priorityOrder !== 0) return priorityOrder;
  const creationOrder = podCreationTime(left) - podCreationTime(right);
  if (creationOrder !== 0) return creationOrder;
  const namespaceOrder = stringValue(left.metadata.namespace)?.localeCompare(
    stringValue(right.metadata.namespace) ?? "",
  ) ?? 0;
  return namespaceOrder || (objectName(left) ?? "").localeCompare(objectName(right) ?? "");
}

function claimKey(namespace: string, name: string): string {
  return `${namespace}/${name}`;
}

function claimObjectKey(claim: KubernetesObject): string | undefined {
  const name = stringValue(claim.metadata.name);
  const namespace = stringValue(claim.metadata.namespace);
  return name === undefined || namespace === undefined ? undefined : claimKey(namespace, name);
}

function claimReferenceMatches(reference: unknown, claim: KubernetesObject): boolean {
  const candidate = record(reference);
  const name = stringValue(claim.metadata.name);
  const namespace = stringValue(claim.metadata.namespace);
  if (candidate === undefined || name === undefined || namespace === undefined) return false;
  if (candidate.name !== name || candidate.namespace !== namespace) return false;
  const referenceUid = stringValue(candidate.uid);
  const uid = stringValue(claim.metadata.uid);
  return referenceUid === undefined || uid === undefined || referenceUid === uid;
}

function claimHasStorageClass(claim: KubernetesObject): boolean {
  const spec = record(claim.spec) ?? {};
  const annotations = stringMap(claim.metadata.annotations);
  return spec.storageClassName !== undefined ||
    annotations["volume.beta.kubernetes.io/storage-class"] !== undefined;
}

function hasDefaultStorageClass(storageClasses: Map<string, KubernetesObject>): boolean {
  return [...storageClasses.values()].some((storageClass) => {
    const annotations = stringMap(storageClass.metadata.annotations);
    return annotations["storageclass.kubernetes.io/is-default-class"] === "true" ||
      annotations["storageclass.beta.kubernetes.io/is-default-class"] === "true";
  });
}

function volumeSelectedByAnotherClaim(
  volumeName: string,
  claim: KubernetesObject,
  state: SchedulerStorageState,
): boolean {
  const currentClaimKey = claimObjectKey(claim);
  return [...state.claimsByKey.entries()].some(([key, candidate]) =>
    key !== currentClaimKey && stringValue(record(candidate.spec)?.volumeName) === volumeName);
}

function labelSelectorMatches(selector: unknown, labels: Record<string, string>): boolean {
  const configured = record(selector);
  if (configured === undefined) return false;
  const matchLabels = record(configured.matchLabels);
  if (configured.matchLabels !== undefined && matchLabels === undefined) return false;
  for (const [key, value] of Object.entries(matchLabels ?? {})) {
    if (typeof value !== "string" || labels[key] !== value) return false;
  }
  const expressions = configured.matchExpressions;
  if (expressions !== undefined && !Array.isArray(expressions)) return false;
  return (Array.isArray(expressions) ? expressions : []).every((expression) =>
    selectorExpressionMatches(expression, labels));
}

function storageClassTopologyMatches(storageClass: KubernetesObject, node: KubernetesObject): boolean {
  const configured = record(storageClass)?.allowedTopologies;
  if (configured === undefined || configured === null) return true;
  if (!Array.isArray(configured)) return false;
  if (configured.length === 0) return true;
  const labels = labelsFor(node);
  return configured.some((rawTerm) => {
    const term = record(rawTerm);
    if (term === undefined) return false;
    const requirements = Array.isArray(term.matchLabelExpressions) ? term.matchLabelExpressions : [];
    return requirements.every((rawRequirement) => {
      const requirement = record(rawRequirement);
      const key = stringValue(requirement?.key);
      const values = stringValues(requirement?.values);
      return key !== undefined && values.length > 0 && labels[key] !== undefined && values.includes(labels[key] ?? "");
    });
  });
}

function storageRequestBytes(claim: KubernetesObject): bigint | undefined {
  const spec = record(claim.spec) ?? {};
  const resources = record(spec.resources) ?? {};
  const requests = record(resources.requests) ?? {};
  return parseResourceQuantity(requests.storage, "storage");
}

function csiStorageCapacityAvailable(
  claim: KubernetesObject,
  storageClass: KubernetesObject,
  node: KubernetesObject,
  state: SchedulerStorageState,
): boolean {
  const className = objectName(storageClass);
  const provisioner = stringValue(record(storageClass)?.provisioner);
  if (className === undefined || provisioner === undefined || provisioner === "" || provisioner === "kubernetes.io/no-provisioner") {
    return false;
  }
  const csiDriver = state.csiDriversByName.get(csiDriverForProvisioner(provisioner));
  if (record(csiDriver?.spec)?.storageCapacity !== true) return true;

  const requiredBytes = storageRequestBytes(claim);
  if (requiredBytes === undefined) return false;
  const labels = labelsFor(node);
  return state.capacities.some((capacityObject) => {
    if (stringValue(capacityObject.storageClassName) !== className) return false;
    const maximum = capacityObject.maximumVolumeSize;
    const available = maximum === undefined || maximum === null ? capacityObject.capacity : maximum;
    const bytes = parseResourceQuantity(available, "storage");
    return bytes !== undefined && bytes >= requiredBytes &&
      labelSelectorMatches(capacityObject.nodeTopology, labels);
  });
}

function dynamicProvisioningMatchesNode(
  claim: KubernetesObject,
  node: KubernetesObject,
  state: SchedulerStorageState,
): boolean {
  const className = persistentVolumeClaimStorageClass(claim);
  const storageClass = state.storageClassesByName.get(className);
  if (storageClass === undefined || stringValue(record(storageClass)?.volumeBindingMode) !== "WaitForFirstConsumer") {
    return false;
  }
  try {
    if (!storageClassTopologyMatches(translatedStorageClass(storageClass), node)) return false;
  } catch {
    return false;
  }
  const provisioner = stringValue(record(storageClass)?.provisioner);
  if (provisioner === undefined || provisioner === "" || provisioner === "kubernetes.io/no-provisioner") return false;
  return csiStorageCapacityAvailable(claim, storageClass, node, state);
}

function storageClaimsForPod(pod: KubernetesObject, state: SchedulerStorageState): KubernetesObject[] | null {
  const podSpec = record(pod.spec) ?? {};
  const namespace = typeof pod.metadata.namespace === "string" ? pod.metadata.namespace : "default";
  const requestedClaims = new Set<string>();
  for (const rawVolume of Array.isArray(podSpec.volumes) ? podSpec.volumes : []) {
    const volume = record(rawVolume);
    if (volume === undefined) continue;
    const name = podVolumeClaimName(pod, volume);
    if (name !== undefined && record(volume.ephemeral) !== undefined) {
      const claim = state.claimsByKey.get(claimKey(namespace, name));
      if (claim === undefined || !ephemeralClaimIsForPod(claim, pod)) return null;
    }
    if (name !== undefined && name !== "") requestedClaims.add(claimKey(namespace, name));
  }
  if (requestedClaims.size === 0) return [];

  const claims = [...requestedClaims].map((key) => state.claimsByKey.get(key));
  if (claims.some((claim) => claim === undefined)) return null;
  (claims as KubernetesObject[]).sort((left, right) => {
    const a = storageRequestBytes(left) ?? 0n, b = storageRequestBytes(right) ?? 0n;
    return a < b ? -1 : a > b ? 1 : 0;
  });
  return claims as KubernetesObject[];
}

function storagePlanForNode(
  node: KubernetesObject,
  state: SchedulerStorageState,
  claims: KubernetesObject[] | null,
): { storageClaims: KubernetesObject[]; staticBindings: Array<{ claim: KubernetesObject; volume: KubernetesObject }> } | undefined {
  if (claims === null) return undefined;
  if (claims.length === 0) return { storageClaims: [], staticBindings: [] };
  const storageClaims: KubernetesObject[] = [];
  const staticBindings: Array<{ claim: KubernetesObject; volume: KubernetesObject }> = [];
  const usedVolumes = new Set<string>();
  const nodeName = objectName(node);
  if (nodeName === undefined) return undefined;

  for (const claim of claims) {
    const spec = record(claim.spec) ?? {};
    if (claim.metadata.deletionTimestamp !== undefined) return undefined;
    const selectedVolumeName = stringValue(spec.volumeName);
    if (volumeClaimFullyBound(claim) || selectedVolumeName !== undefined) {
      if (!volumeClaimFullyBound(claim) || selectedVolumeName === undefined) return undefined;
      const boundVolume = state.volumesByName.get(selectedVolumeName);
      if (boundVolume === undefined || !persistentVolumeMatchesClaim(boundVolume, claim) ||
        !persistentVolumeNodeAffinityMatches(boundVolume, node)) return undefined;
      continue;
    }

    if (!claimHasStorageClass(claim) && hasDefaultStorageClass(state.storageClassesByName)) return undefined;
    const storageClassName = persistentVolumeClaimStorageClass(claim);
    const storageClass = state.storageClassesByName.get(storageClassName);
    if (stringValue(record(storageClass)?.volumeBindingMode) !== "WaitForFirstConsumer") return undefined;
    const annotations = stringMap(claim.metadata.annotations);
    const selectedNode = annotations["volume.kubernetes.io/selected-node"];
    if (selectedNode !== undefined && selectedNode !== nodeName) return undefined;
    if (selectedNode !== undefined) {
      if (!dynamicProvisioningMatchesNode(claim, node, state)) return undefined;
      storageClaims.push(claim);
      continue;
    }

    const staticMatches = [...state.volumesByName.values()]
      .filter((volume) => {
        const name = objectName(volume);
        const assumedBy = name === undefined ? undefined : state.assumedVolumeClaims.get(name);
        return (name === undefined || !usedVolumes.has(name)) &&
          (assumedBy === undefined || assumedBy === claimObjectKey(claim)) &&
          (name === undefined || !volumeSelectedByAnotherClaim(name, claim, state)) &&
          persistentVolumeMatchesClaim(volume, claim) && persistentVolumeNodeAffinityMatches(volume, node);
      })
      .sort((left, right) => {
        const leftCapacity = persistentVolumeStorageBytes(left) ?? 0n;
        const rightCapacity = persistentVolumeStorageBytes(right) ?? 0n;
        return leftCapacity === rightCapacity
          ? (objectName(left) ?? "").localeCompare(objectName(right) ?? "")
          : leftCapacity < rightCapacity ? -1 : 1;
      });
    const reservedVolumes = staticMatches.filter((volume) =>
      claimReferenceMatches(record(volume.spec)?.claimRef, claim));
    const staticVolume = (reservedVolumes.length > 0 ? reservedVolumes : staticMatches)[0];
    if (staticVolume !== undefined) {
      const volumeName = objectName(staticVolume);
      if (volumeName === undefined) return undefined;
      usedVolumes.add(volumeName);
      staticBindings.push({ claim, volume: staticVolume });
      storageClaims.push(claim);
      continue;
    }

    if (!dynamicProvisioningMatchesNode(claim, node, state)) return undefined;
    storageClaims.push(claim);
  }

  return { storageClaims, staticBindings };
}

function volumeBindingScore(
  plan: { storageClaims: KubernetesObject[]; staticBindings: Array<{ claim: KubernetesObject; volume: KubernetesObject }> },
  node: KubernetesObject,
  state: SchedulerStorageState,
  profile: SchedulerProfile,
): number {
  if (profile.storageCapacityScoring === false) return 0;
  const classes = new Map<string, { requested: bigint; capacity: bigint }>();
  if (plan.staticBindings.length > 0) {
    for (const binding of plan.staticBindings) {
      const name = persistentVolumeClaimStorageClass(binding.claim);
      const resource = classes.get(name) ?? { requested: 0n, capacity: 0n };
      resource.requested += storageRequestBytes(binding.claim) ?? 0n;
      resource.capacity += parseResourceQuantity(record(record(binding.volume.spec)?.capacity)?.storage, "storage") ?? 0n;
      classes.set(name, resource);
    }
  } else {
    for (const claim of plan.storageClaims) {
      const name = persistentVolumeClaimStorageClass(claim);
      const storageClass = state.storageClassesByName.get(name);
      const provisioner = stringValue(record(storageClass)?.provisioner);
      if (provisioner === undefined ||
        record(state.csiDriversByName.get(csiDriverForProvisioner(provisioner))?.spec)?.storageCapacity !== true) continue;
      const requested = storageRequestBytes(claim);
      if (requested === undefined) continue;
      const capacity = state.capacities.find((item) => {
        const limit = parseResourceQuantity(item.maximumVolumeSize ?? item.capacity, "storage");
        return item.storageClassName === name && limit !== undefined && limit >= requested &&
          labelSelectorMatches(item.nodeTopology, labelsFor(node));
      });
      const available = parseResourceQuantity(capacity?.capacity, "storage");
      if (available === undefined) continue;
      const resource = classes.get(name) ?? { requested: 0n, capacity: available };
      resource.requested += requested;
      resource.capacity = available;
      classes.set(name, resource);
    }
  }
  if (classes.size === 0) return 0;
  const shape = profile.volumeBindingShape ?? [{ utilization: 0, score: 10 }, { utilization: 100, score: 0 }];
  let total = 0;
  for (const { requested, capacity } of classes.values()) {
    const utilization = capacity === 0n || requested > capacity ? 100 : Number(requested * 100n / capacity);
    const first = shape[0], last = shape.at(-1);
    if (first === undefined || last === undefined) continue;
    let score = last.score * 10;
    if (utilization <= first.utilization) score = first.score * 10;
    else for (let index = 1; index < shape.length; index++) {
      const left = shape[index - 1], right = shape[index];
      if (left === undefined || right === undefined || utilization > right.utilization) continue;
      score = left.score * 10 + Math.trunc((right.score - left.score) * 10 *
        (utilization - left.utilization) / (right.utilization - left.utilization));
      break;
    }
    total += score;
  }
  return Math.round(total / classes.size);
}

function dynamicResourceScore(plans: DynamicResourceClaimPlan[]): number {
  let score = 0;
  for (const plan of plans) {
    const allocation = plan.allocation ?? record(record(plan.claim.status)?.allocation);
    const results = record(allocation?.devices)?.results;
    const selected = new Set((Array.isArray(results) ? results : []).map((result) => stringValue(record(result)?.request)));
    const requests = record(record(record(plan.claim.spec)?.devices))?.requests;
    for (const raw of Array.isArray(requests) ? requests : []) {
      const request = record(raw);
      const name = stringValue(request?.name);
      if (name === undefined || !Array.isArray(request?.firstAvailable)) continue;
      for (let index = 0; index < request.firstAvailable.length; index++) {
        const alternative = stringValue(record(request.firstAvailable[index])?.name);
        if (alternative !== undefined && selected.has(name + "/" + alternative)) score += 8 - index;
      }
    }
  }
  return score;
}

function requestsForContainer(container: unknown, parseQuantity: ResourceQuantityParser = parseResourceQuantity): ResourceVector {
  const result: ResourceVector = new Map();
  const containerRecord = record(container);
  const resources = record(containerRecord?.resources);
  const requests = record(resources?.requests);
  if (requests === undefined) return result;
  for (const [name, quantity] of Object.entries(requests)) {
    const parsed = parseQuantity(quantity, name);
    if (parsed !== undefined) result.set(name, parsed);
  }
  return result;
}

export function podRequests(
  pod: KubernetesObject,
  options: { excludeOverhead?: boolean; parseQuantity?: ResourceQuantityParser } = {},
): ResourceVector {
  const parseQuantity = options.parseQuantity ?? parseResourceQuantity;
  const spec = record(pod.spec) ?? {};
  const regular: ResourceVector = new Map();
  if (Array.isArray(spec.containers)) {
    for (const container of spec.containers) addResources(regular, requestsForContainer(container, parseQuantity));
  }
  const restartableInit: ResourceVector = new Map();
  const initMaximum: ResourceVector = new Map();
  if (Array.isArray(spec.initContainers)) {
    for (const container of spec.initContainers) {
      const containerRecord = record(container);
      const requests = requestsForContainer(container, parseQuantity);
      let initRequests: ResourceVector;
      if (containerRecord?.restartPolicy === "Always") {
        addResources(restartableInit, requests);
        initRequests = new Map(restartableInit);
      } else {
        initRequests = new Map(restartableInit);
        addResources(initRequests, requests);
      }
      maxResources(initMaximum, initRequests);
    }
  }
  addResources(regular, restartableInit);
  maxResources(regular, initMaximum);
  const podResources = record(spec.resources);
  const podLevelRequests = record(podResources?.requests);
  if (podLevelRequests !== undefined) {
    for (const [name, quantity] of Object.entries(podLevelRequests)) {
      if (name !== "cpu" && name !== "memory" && !name.startsWith("hugepages-")) continue;
      const parsed = parseQuantity(quantity, name);
      if (parsed !== undefined) regular.set(name, parsed);
    }
  }
  const overhead = record(spec.overhead);
  if (options.excludeOverhead !== true && overhead !== undefined) {
    for (const [name, quantity] of Object.entries(overhead)) {
      const parsed = parseQuantity(quantity, name);
      if (parsed !== undefined) regular.set(name, (regular.get(name) ?? 0n) + parsed);
    }
  }
  return regular;
}

export interface PodRequestAccountingOptions {
  useDesired?: boolean;
  podLevelResources?: boolean;
  podLevelResize?: boolean;
}

export function podRequestsForScheduling(
  pod: KubernetesObject, options: PodRequestAccountingOptions = {},
): ResourceVector {
  const spec = record(pod.spec), status = record(pod.status);
  if (!spec) return new Map();
  const podLevelResources = options.podLevelResources !== false;
  const podLevelResize = podLevelResources && options.podLevelResize !== false;
  if (!status) {
    const effectiveSpec = { ...spec };
    if (!podLevelResources) delete effectiveSpec.resources;
    return podRequests({ ...pod, spec: effectiveSpec });
  }
  const conditions = Array.isArray(status.conditions) ? status.conditions.map(record) : [];
  const infeasible = conditions.find((condition) => condition?.type === "PodResizePending")?.reason === "Infeasible";
  const useDesired = options.useDesired !== false && !infeasible;
  const statuses = new Map<string, Record<string, unknown>>();
  let hasReportedRequests = false;
  for (const field of ["containerStatuses", "initContainerStatuses"]) {
    if (!Array.isArray(status[field])) continue;
    for (const raw of status[field] as unknown[]) {
      const entry = record(raw);
      if (entry && typeof entry.name === "string") {
        statuses.set(entry.name, entry);
        if (record(entry.allocatedResources) !== undefined || record(record(entry.resources)?.requests) !== undefined) {
          hasReportedRequests = true;
        }
      }
    }
  }
  const actualPodRequests = record(record(status.resources)?.requests);
  const allocatedPodRequests = record(status.allocatedResources);
  const desiredPodRequests = record(record(spec.resources)?.requests);
  // Without reported requests, all container sources use the desired values.
  if (useDesired && !hasReportedRequests && actualPodRequests === undefined && allocatedPodRequests === undefined &&
    (!podLevelResources || desiredPodRequests === undefined)) {
    const effectiveSpec = { ...spec };
    if (!podLevelResources) delete effectiveSpec.resources;
    return podRequests({ ...pod, spec: effectiveSpec });
  }
  const aggregate = (source: "desired" | "allocated" | "actual"): ResourceVector => {
    const effectiveSpec = { ...spec };
    delete effectiveSpec.resources;
    for (const field of ["containers", "initContainers"]) {
      if (!Array.isArray(spec[field])) continue;
      effectiveSpec[field] = (spec[field] as unknown[]).map((raw) => {
        const container = record(raw);
        if (!container || source === "desired") return raw;
        const reported = typeof container.name === "string" ? statuses.get(container.name) : undefined;
        const resources = record(container.resources) ?? {};
        const allocated = record(reported?.allocatedResources);
        const actual = record(record(reported?.resources)?.requests);
        const requests = (source === "actual" ? actual : undefined) ?? allocated ??
          (infeasible ? {} : record(resources.requests) ?? {});
        return { ...container, resources: { ...resources, requests } };
      });
    }
    return podRequests({ ...pod, spec: effectiveSpec }, { excludeOverhead: true });
  };
  const vector = (requests: unknown): ResourceVector => requestsForContainer({ resources: { requests } });
  const result = useDesired ? aggregate("desired") : new Map<string, bigint>();
  if (podLevelResize && allocatedPodRequests && actualPodRequests) {
    maxResources(result, vector(allocatedPodRequests));
    maxResources(result, vector(actualPodRequests));
  } else {
    maxResources(result, aggregate("allocated"));
    maxResources(result, aggregate("actual"));
  }
  if (podLevelResources && desiredPodRequests) {
    const reported = podLevelResize ? record(status.resources) : undefined;
    const effective: ResourceVector = new Map();
    if (!reported || useDesired) maxResources(effective, vector(desiredPodRequests));
    if (reported) {
      maxResources(effective, vector(reported.requests));
      maxResources(effective, vector(allocatedPodRequests));
    }
    for (const [name, value] of effective) {
      if (name === "cpu" || name === "memory" || name.startsWith("hugepages-")) result.set(name, value);
    }
  }
  for (const [name, value] of vector(spec.overhead)) result.set(name, (result.get(name) ?? 0n) + value);
  return result;
}

function nonZeroPodRequestsForScoring(pod: KubernetesObject, options: PodRequestAccountingOptions): ResourceVector {
  const spec = record(pod.spec);
  if (spec === undefined) return new Map();
  const effectiveSpec = { ...spec };
  for (const field of ["containers", "initContainers"]) {
    if (!Array.isArray(spec[field])) continue;
    effectiveSpec[field] = (spec[field] as unknown[]).map((raw) => {
      const container = record(raw);
      if (container === undefined) return raw;
      const resources = record(container.resources) ?? {};
      const requests = { ...record(resources.requests) };
      if (requests.cpu === undefined) requests.cpu = "100m";
      if (requests.memory === undefined) requests.memory = "200Mi";
      return { ...container, resources: { ...resources, requests } };
    });
  }
  return podRequestsForScheduling({ ...pod, spec: effectiveSpec }, options);
}

export function podLimits(
  pod: KubernetesObject,
  options: { excludeOverhead?: boolean; parseQuantity?: ResourceQuantityParser } = {},
): ResourceVector {
  const parseQuantity = options.parseQuantity ?? parseResourceQuantity;
  const spec = record(pod.spec) ?? {};
  const regular: ResourceVector = new Map();
  if (Array.isArray(spec.containers)) {
    for (const container of spec.containers) addResources(regular, limitsForContainer(container, parseQuantity));
  }
  const restartableInit: ResourceVector = new Map();
  const initMaximum: ResourceVector = new Map();
  if (Array.isArray(spec.initContainers)) {
    for (const container of spec.initContainers) {
      const containerRecord = record(container);
      const limits = limitsForContainer(container, parseQuantity);
      let initLimits: ResourceVector;
      if (containerRecord?.restartPolicy === "Always") {
        addResources(restartableInit, limits);
        initLimits = new Map(restartableInit);
      } else {
        initLimits = new Map(restartableInit);
        addResources(initLimits, limits);
      }
      maxResources(initMaximum, initLimits);
    }
  }
  addResources(regular, restartableInit);
  maxResources(regular, initMaximum);
  const podLevelLimits = record(record(spec.resources)?.limits);
  if (podLevelLimits !== undefined) {
    for (const [name, quantity] of Object.entries(podLevelLimits)) {
      if (name !== "cpu" && name !== "memory" && !name.startsWith("hugepages-")) continue;
      const parsed = parseQuantity(quantity, name);
      if (parsed !== undefined) regular.set(name, parsed);
    }
  }
  const overhead = record(spec.overhead);
  if (options.excludeOverhead !== true && overhead !== undefined) {
    for (const [name, quantity] of Object.entries(overhead)) {
      const parsed = parseQuantity(quantity, name);
      const limit = regular.get(name);
      if (parsed !== undefined && limit !== undefined && limit > 0n) {
        regular.set(name, limit + parsed);
      }
    }
  }
  return regular;
}

function limitsForContainer(container: unknown, parseQuantity: ResourceQuantityParser = parseResourceQuantity): ResourceVector {
  const result: ResourceVector = new Map();
  const containerRecord = record(container);
  const resources = record(containerRecord?.resources);
  const limits = record(resources?.limits);
  if (limits === undefined) return result;
  for (const [name, quantity] of Object.entries(limits)) {
    const parsed = parseQuantity(quantity, name);
    if (parsed !== undefined) result.set(name, parsed);
  }
  return result;
}

function nodeCapacity(node: KubernetesObject): ResourceVector {
  const status = record(node.status) ?? {};
  const capacity = record(status.allocatable) ?? record(status.capacity) ?? {};
  const result: ResourceVector = new Map();
  for (const [name, quantity] of Object.entries(capacity)) {
    const parsed = parseResourceQuantity(quantity, name);
    if (parsed !== undefined) result.set(name, parsed);
  }
  return result;
}

function podIsTerminal(pod: KubernetesObject): boolean {
  const phase = record(pod.status)?.phase;
  return phase === "Succeeded" || phase === "Failed";
}

function labelsFor(object: KubernetesObject): Record<string, string> {
  return stringMap(object.metadata.labels);
}

function selectorMatchesPod(spec: Record<string, unknown>, labels: Record<string, string>): boolean {
  const selector = record(spec.nodeSelector);
  if (selector !== undefined) {
    for (const [key, value] of Object.entries(selector)) {
      if (typeof value !== "string" || labels[key] !== value) return false;
    }
  }
  return true;
}

function selectorExpressionMatches(
  expression: unknown,
  labels: Record<string, string>,
): boolean {
  const item = record(expression);
  if (item === undefined || typeof item.key !== "string" || typeof item.operator !== "string") return false;
  const key = item.key;
  const operator = item.operator;
  const values = Array.isArray(item.values) ? item.values.filter((value): value is string => typeof value === "string") : [];
  const actual = labels[key];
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
      return actual !== undefined && values.length === 1 && Number(actual) > Number(values[0]);
    case "Lt":
      return actual !== undefined && values.length === 1 && Number(actual) < Number(values[0]);
    default:
      return false;
  }
}

function nodeSelectorTermMatches(rawTerm: unknown, node: KubernetesObject): boolean {
  const term = record(rawTerm);
  if (term === undefined) return false;
  const expressions = Array.isArray(term.matchExpressions) ? term.matchExpressions : [];
  const fields = Array.isArray(term.matchFields) ? term.matchFields : [];
  if (expressions.length === 0 && fields.length === 0) return false;
  const labels = labelsFor(node);
  const nodeName = node.metadata.name!;
  const labelsMatch = expressions.every((expression) => selectorExpressionMatches(expression, labels));
  const fieldsMatch = fields.every((rawField) => {
    const field = record(rawField);
    return field?.key === "metadata.name" &&
      selectorExpressionMatches({ ...field, key: "metadata.name" }, { "metadata.name": nodeName });
  });
  return labelsMatch && fieldsMatch;
}

function nodeAffinityMatches(spec: Record<string, unknown>, node: KubernetesObject): boolean {
  const affinity = record(spec.affinity);
  const nodeAffinity = record(affinity?.nodeAffinity);
  const required = record(nodeAffinity?.requiredDuringSchedulingIgnoredDuringExecution);
  if (required === undefined) return true;
  const terms = Array.isArray(required.nodeSelectorTerms) ? required.nodeSelectorTerms : [];
  return terms.some((term) => nodeSelectorTermMatches(term, node));
}

function preFilterNodeAffinityAllows(spec: Record<string, unknown>, node: KubernetesObject): boolean {
  const required = record(record(record(spec.affinity)?.nodeAffinity)?.requiredDuringSchedulingIgnoredDuringExecution);
  if (required === undefined) return true;
  const terms = Array.isArray(required.nodeSelectorTerms) ? required.nodeSelectorTerms : [];
  if (terms.length === 0) return true;
  let matches = false;
  for (const rawTerm of terms) {
    const fields = record(rawTerm)?.matchFields;
    const names = (Array.isArray(fields) ? fields : []).map(record).filter((field) =>
      field?.key === "metadata.name" && field.operator === "In");
    if (names.length === 0) return true;
    matches ||= names.every((field) => Array.isArray(field?.values) && field.values.includes(node.metadata.name));
  }
  return matches;
}

function preferredNodeAffinityScore(spec: Record<string, unknown>, node: KubernetesObject): number {
  const nodeAffinity = record(record(spec.affinity)?.nodeAffinity);
  const preferred = nodeAffinity?.preferredDuringSchedulingIgnoredDuringExecution;
  if (!Array.isArray(preferred)) return 0;
  return preferred.reduce((score, rawTerm) => {
    const term = record(rawTerm);
    if (term === undefined) return score;
    const weight = term.weight;
    if (typeof weight !== "number" || !Number.isInteger(weight) || weight < 1 || weight > 100) return score;
    return nodeSelectorTermMatches(term.preference, node) ? score + weight : score;
  }, 0);
}

function toleratesTaint(podSpec: Record<string, unknown>, taint: Record<string, unknown>, comparisonOperators: boolean): boolean {
  const tolerations = Array.isArray(podSpec.tolerations) ? podSpec.tolerations : [];
  return tolerations.some((rawToleration) => {
    const toleration = record(rawToleration);
    if (toleration === undefined) return false;
    return matchesTaint(toleration, taint, comparisonOperators);
  });
}

function taintsAllowPod(podSpec: Record<string, unknown>, node: KubernetesObject, comparisonOperators: boolean): boolean {
  const taints = record(node.spec)?.taints;
  if (!Array.isArray(taints)) return true;
  return taints.every((rawTaint) => {
    const taint = record(rawTaint);
    if (taint === undefined) return true;
    const effect = taint.effect;
    if (effect !== "NoSchedule" && effect !== "NoExecute") return true;
    return toleratesTaint(podSpec, taint, comparisonOperators);
  });
}

function intolerablePreferNoScheduleTaints(podSpec: Record<string, unknown>, node: KubernetesObject, comparisonOperators: boolean): number {
  const taints = record(node.spec)?.taints;
  if (!Array.isArray(taints)) return 0;
  return taints.reduce((count, rawTaint) => {
    const taint = record(rawTaint);
    return taint?.effect === "PreferNoSchedule" && !toleratesTaint(podSpec, taint, comparisonOperators)
      ? count + 1
      : count;
  }, 0);
}

function topologySpreadSelectorMatches(
  constraint: TopologySpreadConstraintState,
  podLabels: Record<string, string>,
  candidateLabels: Record<string, string>,
): boolean {
  const selector = record(constraint.selector);
  const matchLabels = record(selector?.matchLabels);
  const expressions = Array.isArray(selector?.matchExpressions) ? selector.matchExpressions : [];
  const hasSelectorRequirements = Object.keys(matchLabels ?? {}).length > 0 || expressions.length > 0;
  const matchLabelKeys = constraint.matchLabelKeys.filter((key) => podLabels[key] !== undefined);
  if (!hasSelectorRequirements && matchLabelKeys.length === 0) return false;
  if (hasSelectorRequirements && !labelSelectorMatches(selector, candidateLabels)) return false;
  return matchLabelKeys.every((key) => candidateLabels[key] === podLabels[key]);
}

function topologyPodPlacement(pod: KubernetesObject | undefined): TopologyPodPlacement | undefined {
  if (pod === undefined || pod.metadata.deletionTimestamp !== undefined) return undefined;
  const nodeName = stringValue(record(pod.spec)?.nodeName);
  if (nodeName === undefined) return undefined;
  return { namespace: stringValue(pod.metadata.namespace) ?? "default", nodeName, labels: labelsFor(pod) };
}

function adjustTopologyPodCounts(
  counts: TopologyPodCounts, placement: TopologyPodPlacement | undefined, direction: number,
): void {
  if (placement === undefined || placement.namespace !== counts.namespace) return;
  for (const [key, value] of counts.labels) if (placement.labels[key] !== value) return;
  const next = (counts.byNode.get(placement.nodeName) ?? 0) + direction;
  if (next === 0) counts.byNode.delete(placement.nodeName);
  else counts.byNode.set(placement.nodeName, next);
}

function simpleTopologyPodCounts(
  pods: KubernetesObject[], namespace: string, state: TopologySpreadConstraintState,
  caches: WeakMap<KubernetesObject[], TopologyPodCountCache> | undefined,
): Map<string, number> | undefined {
  if (caches === undefined || pods.length < minTopologyCountPods || state.matchLabelKeys.length > 0) return undefined;
  const selector = record(state.selector);
  const matchLabels = record(selector?.matchLabels);
  const expressions = selector?.matchExpressions;
  if (matchLabels === undefined || expressions !== undefined && (!Array.isArray(expressions) || expressions.length > 0)) {
    return undefined;
  }
  const labels: Array<[string, string]> = [];
  for (const [key, value] of Object.entries(matchLabels)) {
    if (typeof value !== "string") return undefined;
    labels.push([key, value]);
  }
  if (labels.length === 0) return undefined;
  labels.sort(([left], [right]) => left < right ? -1 : left > right ? 1 : 0);
  const key = JSON.stringify([namespace, labels]);
  let cache = caches.get(pods);
  if (cache === undefined) {
    cache = { entries: new Map(), changes: [] };
    caches.set(pods, cache);
  }
  let counts = cache.entries.get(key);
  if (counts === undefined) {
    // Node eligibility is applied later, so constraints can share these counts.
    counts = { namespace, labels, byNode: new Map(), version: cache.changes.length };
    for (const pod of pods) {
      if ((stringValue(pod.metadata.namespace) ?? "default") !== namespace) continue;
      adjustTopologyPodCounts(counts, topologyPodPlacement(pod), 1);
    }
    if (cache.entries.size >= maxTopologyCountSelectors) {
      const oldest = cache.entries.keys().next().value;
      if (oldest !== undefined) cache.entries.delete(oldest);
    }
    cache.entries.set(key, counts);
  } else {
    // Replay only the placements since this selector was last used.
    for (let index = counts.version; index < cache.changes.length; index++) {
      const change = cache.changes[index]!;
      adjustTopologyPodCounts(counts, change.previous, -1);
      adjustTopologyPodCounts(counts, change.next, 1);
    }
    counts.version = cache.changes.length;
  }
  return counts.byNode;
}

function topologySpreadNodeIncluded(
  podSpec: Record<string, unknown>,
  constraint: TopologySpreadConstraintState,
  node: KubernetesObject,
  comparisonOperators: boolean,
): boolean {
  const labels = labelsFor(node);
  if (constraint.nodeAffinityPolicy === "Honor" &&
    (!selectorMatchesPod(podSpec, labels) || !nodeAffinityMatches(podSpec, node))) return false;
  return constraint.nodeTaintsPolicy !== "Honor" || taintsAllowPod(podSpec, node, comparisonOperators);
}

function mergeDefaultTopologySelector(
  matchLabels: Record<string, string>,
  matchExpressions: unknown[],
  selectorValue: unknown,
): void {
  const selector = record(selectorValue);
  if (selector === undefined) return;
  for (const [key, value] of Object.entries(stringMap(selector.matchLabels))) matchLabels[key] = value;
  if (Array.isArray(selector.matchExpressions)) matchExpressions.push(...selector.matchExpressions);
}

function defaultTopologySpreadSelector(
  pod: KubernetesObject,
  resources: TopologySpreadDefaultSelectorResources,
  caches?: WeakMap<TopologySpreadDefaultSelectorResources, DefaultTopologySelectorCache>,
): Record<string, unknown> | undefined {
  const namespace = stringValue(pod.metadata.namespace) ?? "default";
  const podLabels = labelsFor(pod);
  const ownerReferences = pod.metadata.ownerReferences;
  const controller = Array.isArray(ownerReferences)
    ? ownerReferences.find((reference) => record(reference)?.controller === true)
    : undefined;
  const owner = record(controller);
  const ownerApiVersion = stringValue(owner?.apiVersion);
  const ownerKind = stringValue(owner?.kind);
  const ownerName = stringValue(owner?.name);
  let cache: DefaultTopologySelectorCache | undefined;
  let cacheKey: string | undefined;
  if (caches !== undefined && resources.services.length + resources.replicationControllers.length +
    resources.replicaSets.length + resources.statefulSets.length >= minDefaultTopologyResources) {
    cache = caches.get(resources);
    if (cache === undefined) {
      cache = new Map();
      caches.set(resources, cache);
    }
    const labels = Object.entries(podLabels).sort(([left], [right]) => left < right ? -1 : left > right ? 1 : 0);
    cacheKey = JSON.stringify([namespace, labels, ownerApiVersion, ownerKind, ownerName]);
    if (cache.has(cacheKey)) return cache.get(cacheKey);
  }
  const matchLabels: Record<string, string> = {};
  const matchExpressions: unknown[] = [];

  for (const service of resources.services) {
    if ((stringValue(service.metadata.namespace) ?? "default") !== namespace) continue;
    const serviceSelector = record(record(service.spec)?.selector);
    if (serviceSelector === undefined || !labelSelectorMatches({ matchLabels: serviceSelector }, podLabels)) continue;
    mergeDefaultTopologySelector(matchLabels, matchExpressions, { matchLabels: serviceSelector });
  }

  if (ownerName !== undefined) {
    if (ownerApiVersion === "v1" && ownerKind === "ReplicationController") {
      const replicationController = resources.replicationControllers.find((candidate) =>
        objectName(candidate) === ownerName &&
        (stringValue(candidate.metadata.namespace) ?? "default") === namespace);
      mergeDefaultTopologySelector(matchLabels, matchExpressions, {
        matchLabels: record(record(replicationController?.spec)?.selector),
      });
    } else if (ownerApiVersion === "apps/v1" && ownerKind === "ReplicaSet") {
      const replicaSet = resources.replicaSets.find((candidate) =>
        objectName(candidate) === ownerName &&
        (stringValue(candidate.metadata.namespace) ?? "default") === namespace);
      mergeDefaultTopologySelector(matchLabels, matchExpressions, record(replicaSet?.spec)?.selector);
    } else if (ownerApiVersion === "apps/v1" && ownerKind === "StatefulSet") {
      const statefulSet = resources.statefulSets.find((candidate) =>
        objectName(candidate) === ownerName &&
        (stringValue(candidate.metadata.namespace) ?? "default") === namespace);
      mergeDefaultTopologySelector(matchLabels, matchExpressions, record(statefulSet?.spec)?.selector);
    }
  }

  const result = Object.keys(matchLabels).length === 0 && matchExpressions.length === 0
    ? undefined : { matchLabels, matchExpressions };
  if (cache !== undefined && cacheKey !== undefined) {
    if (cache.size >= maxDefaultTopologySelectors) {
      const oldest = cache.keys().next().value;
      if (oldest !== undefined) cache.delete(oldest);
    }
    cache.set(cacheKey, result);
  }
  return result;
}

function topologySpreadStatesForPod(
  pod: KubernetesObject,
  pods: KubernetesObject[],
  nodes: KubernetesObject[],
  defaultSelectorResources: TopologySpreadDefaultSelectorResources,
  comparisonOperators: boolean,
  defaultConstraints?: Array<Record<string, unknown>>,
  podCountCaches?: WeakMap<KubernetesObject[], TopologyPodCountCache>,
  selectorCaches?: WeakMap<TopologySpreadDefaultSelectorResources, DefaultTopologySelectorCache>,
): TopologySpreadConstraintState[] {
  const podSpec = record(pod.spec) ?? {};
  const explicitConstraints = Array.isArray(podSpec.topologySpreadConstraints)
    ? podSpec.topologySpreadConstraints
    : [];
  const useDefaults = explicitConstraints.length === 0;
  const systemDefaulted = useDefaults && defaultConstraints === undefined;
  const defaultSelector = useDefaults
    ? defaultTopologySpreadSelector(pod, defaultSelectorResources, selectorCaches)
    : undefined;
  if (useDefaults && defaultSelector === undefined) return [];
  const rawConstraints: unknown[] = useDefaults
    ? (defaultConstraints ?? [
        { maxSkew: 3, topologyKey: "kubernetes.io/hostname", whenUnsatisfiable: "ScheduleAnyway", labelSelector: defaultSelector },
        { maxSkew: 5, topologyKey: "topology.kubernetes.io/zone", whenUnsatisfiable: "ScheduleAnyway", labelSelector: defaultSelector },
      ]).map((constraint) => ({ ...constraint, labelSelector: defaultSelector }))
    : explicitConstraints;
  const podLabels = labelsFor(pod);
  const namespace = stringValue(pod.metadata.namespace) ?? "default";
  const nodesByName = new Map(nodes.flatMap((node) => {
    const name = objectName(node);
    return name === undefined ? [] : [[name, node] as const];
  }));

  return rawConstraints.flatMap((rawConstraint) => {
    const constraint = record(rawConstraint);
    if (constraint === undefined) return [];
    const maxSkew = constraint.maxSkew;
    const topologyKey = stringValue(constraint.topologyKey);
    const whenUnsatisfiable = constraint.whenUnsatisfiable;
    if (typeof maxSkew !== "number" || !Number.isInteger(maxSkew) || maxSkew < 1 ||
      topologyKey === undefined || topologyKey === "" ||
      (whenUnsatisfiable !== "DoNotSchedule" && whenUnsatisfiable !== "ScheduleAnyway")) return [];

    const minDomainsValue = constraint.minDomains;
    const state: TopologySpreadConstraintState = {
      selector: constraint.labelSelector,
      matchLabelKeys: stringValues(constraint.matchLabelKeys),
      maxSkew,
      minDomains: typeof minDomainsValue === "number" && Number.isInteger(minDomainsValue) && minDomainsValue > 0
        ? minDomainsValue
        : 1,
      topologyKey,
      whenUnsatisfiable,
      nodeAffinityPolicy: constraint.nodeAffinityPolicy === "Ignore" ? "Ignore" : "Honor",
      nodeTaintsPolicy: constraint.nodeTaintsPolicy === "Honor" ? "Honor" : "Ignore",
      systemDefaulted,
      countsByDomain: new Map(),
      countsByNode: new Map(),
    };

    const includedDomains = new Map<KubernetesObject, string>();
    for (const node of nodes) {
      if (!topologySpreadNodeIncluded(podSpec, state, node, comparisonOperators)) continue;
      const domain = labelsFor(node)[topologyKey];
      if (domain === undefined) continue;
      includedDomains.set(node, domain);
      if (!state.countsByDomain.has(domain)) state.countsByDomain.set(domain, 0);
    }

    if (includedDomains.size === 0) return [state];
    const podCounts = simpleTopologyPodCounts(pods, namespace, state, podCountCaches);
    if (podCounts !== undefined) {
      for (const [nodeName, count] of podCounts) {
        const node = nodesByName.get(nodeName);
        const domain = node === undefined ? undefined : includedDomains.get(node);
        if (domain === undefined) continue;
        state.countsByDomain.set(domain, (state.countsByDomain.get(domain) ?? 0) + count);
        state.countsByNode.set(nodeName, count);
      }
      return [state];
    }

    for (const existingPod of pods) {
      if (existingPod.metadata.deletionTimestamp !== undefined ||
        (stringValue(existingPod.metadata.namespace) ?? "default") !== namespace) continue;
      const nodeName = stringValue(record(existingPod.spec)?.nodeName);
      const node = nodeName === undefined ? undefined : nodesByName.get(nodeName);
      const domain = node === undefined ? undefined : includedDomains.get(node);
      if (domain === undefined || !topologySpreadSelectorMatches(state, podLabels, labelsFor(existingPod))) continue;
      state.countsByDomain.set(domain, (state.countsByDomain.get(domain) ?? 0) + 1);
      if (nodeName !== undefined) state.countsByNode.set(nodeName, (state.countsByNode.get(nodeName) ?? 0) + 1);
    }
    return [state];
  });
}

function topologySpreadAllowsNode(
  podLabels: Record<string, string>,
  node: KubernetesObject,
  constraints: TopologySpreadConstraintState[],
): boolean {
  const labels = labelsFor(node);
  for (const constraint of constraints) {
    if (constraint.whenUnsatisfiable !== "DoNotSchedule") continue;
    const domain = labels[constraint.topologyKey];
    if (domain === undefined) return false;
    // Counts stay fixed while this Pod's candidate nodes are evaluated.
    if (!(constraint.matchesIncoming ??= topologySpreadSelectorMatches(constraint, podLabels, podLabels))) continue;
    let minimumCount = constraint.minimumCount;
    if (minimumCount === undefined) {
      minimumCount = 0;
      if (constraint.countsByDomain.size >= constraint.minDomains && constraint.countsByDomain.size > 0) {
        minimumCount = Number.POSITIVE_INFINITY;
        for (const count of constraint.countsByDomain.values()) minimumCount = Math.min(minimumCount, count);
      }
      constraint.minimumCount = minimumCount;
    }
    const matchingCount = constraint.countsByDomain.get(domain) ?? 0;
    if (matchingCount + 1 - minimumCount > constraint.maxSkew) return false;
  }
  return true;
}

function scoreTopologySpreadCandidates(
  candidates: CandidateNode[],
  constraints: TopologySpreadConstraintState[],
): void {
  const softConstraints = constraints.filter((constraint) => constraint.whenUnsatisfiable === "ScheduleAnyway");
  if (softConstraints.length === 0) return;
  const requireAllTopologies = softConstraints.some((constraint) => !constraint.systemDefaulted);
  const eligibleCandidates = requireAllTopologies
    ? candidates.filter((candidate) =>
        softConstraints.every((constraint) => labelsFor(candidate.object)[constraint.topologyKey] !== undefined))
    : candidates;
  const topologyWeights = new Map<TopologySpreadConstraintState, number>();
  for (const constraint of softConstraints) {
    const domainCount = constraint.topologyKey === "kubernetes.io/hostname"
      ? eligibleCandidates.length
      : new Set(eligibleCandidates.map((candidate) =>
          labelsFor(candidate.object)[constraint.topologyKey] ?? "",
        )).size;
    topologyWeights.set(constraint, Math.log(domainCount + 2));
  }
  const rawScores = new Map<string, number>();
  for (const candidate of eligibleCandidates) {
    let score = 0;
    for (const constraint of softConstraints) {
      const domain = labelsFor(candidate.object)[constraint.topologyKey];
      if (domain === undefined) continue;
      const topologyWeight = topologyWeights.get(constraint) ?? 0;
      const matchingCount = constraint.topologyKey === "kubernetes.io/hostname"
        ? constraint.countsByNode.get(candidate.name) ?? 0
        : constraint.countsByDomain.get(domain) ?? 0;
      score += matchingCount * topologyWeight + constraint.maxSkew - 1;
    }
    rawScores.set(candidate.name, Math.round(score));
  }
  if (rawScores.size === 0) return;
  const values = [...rawScores.values()];
  const maximumScore = values.reduce((maximum, score) => Math.max(maximum, score), 0);
  const minimumScore = values.reduce((minimum, score) => Math.min(minimum, score), Number.POSITIVE_INFINITY);
  for (const candidate of candidates) {
    const rawScore = rawScores.get(candidate.name);
    if (rawScore === undefined) {
      candidate.topologySpreadScore = 0;
    } else {
      candidate.topologySpreadScore = maximumScore === 0
        ? 100
        : Math.trunc((100 * (maximumScore + minimumScore - rawScore)) / maximumScore);
    }
  }
}

function podNamespace(pod: KubernetesObject): string {
  return stringValue(pod.metadata.namespace) ?? "default";
}

function resolvePodAffinityTerm(
  rawTerm: unknown,
  ownerPod: KubernetesObject,
  namespaces: KubernetesObject[],
): ResolvedPodAffinityTerm | undefined {
  const term = record(rawTerm);
  const topologyKey = stringValue(term?.topologyKey);
  if (term === undefined || topologyKey === undefined || topologyKey === "") return undefined;

  const namespaceNames = new Set(stringValues(term.namespaces));
  const namespaceSelectorConfigured = term.namespaceSelector !== undefined && term.namespaceSelector !== null;
  if (namespaceSelectorConfigured) {
    for (const namespace of namespaces) {
      const name = objectName(namespace);
      if (name !== undefined && labelSelectorMatches(term.namespaceSelector, labelsFor(namespace))) {
        namespaceNames.add(name);
      }
    }
  }
  if (!namespaceSelectorConfigured && namespaceNames.size === 0) {
    namespaceNames.add(podNamespace(ownerPod));
  }

  return {
    selector: term.labelSelector,
    matchLabelKeys: stringValues(term.matchLabelKeys),
    mismatchLabelKeys: stringValues(term.mismatchLabelKeys),
    ownerLabels: labelsFor(ownerPod),
    namespaces: namespaceNames,
    topologyKey,
  };
}

function resolvePodAffinityTerms(
  rawTerms: unknown,
  ownerPod: KubernetesObject,
  namespaces: KubernetesObject[],
): ResolvedPodAffinityTerm[] {
  return (Array.isArray(rawTerms) ? rawTerms : []).flatMap((rawTerm) => {
    const term = resolvePodAffinityTerm(rawTerm, ownerPod, namespaces);
    return term === undefined ? [] : [term];
  });
}

function resolveWeightedPodAffinityTerms(
  rawTerms: unknown,
  ownerPod: KubernetesObject,
  namespaces: KubernetesObject[],
): WeightedPodAffinityTerm[] {
  return (Array.isArray(rawTerms) ? rawTerms : []).flatMap((rawWeightedTerm) => {
    const weightedTerm = record(rawWeightedTerm);
    const weight = weightedTerm?.weight;
    if (typeof weight !== "number" || !Number.isInteger(weight) || weight < 1 || weight > 100) return [];
    const term = resolvePodAffinityTerm(weightedTerm?.podAffinityTerm, ownerPod, namespaces);
    return term === undefined ? [] : [{ term, weight }];
  });
}

function podAffinityTermMatchesPod(term: ResolvedPodAffinityTerm, pod: KubernetesObject): boolean {
  if (!term.namespaces.has(podNamespace(pod))) return false;
  const labels = labelsFor(pod);
  if (!labelSelectorMatches(term.selector, labels)) return false;
  for (const key of term.matchLabelKeys) {
    const value = term.ownerLabels[key];
    if (value !== undefined && labels[key] !== value) return false;
  }
  for (const key of term.mismatchLabelKeys) {
    const value = term.ownerLabels[key];
    if (value !== undefined && labels[key] === value) return false;
  }
  return true;
}

function incrementTopologyCount(
  countsByTopology: Map<string, Map<string, number>>,
  topologyKey: string,
  topologyValue: string,
): void {
  const countsByValue = countsByTopology.get(topologyKey) ?? new Map<string, number>();
  countsByValue.set(topologyValue, (countsByValue.get(topologyValue) ?? 0) + 1);
  countsByTopology.set(topologyKey, countsByValue);
}

function incrementTermTopologyCount(
  countsByTerm: Map<ResolvedPodAffinityTerm, Map<string, number>>,
  term: ResolvedPodAffinityTerm,
  topologyValue: string,
): void {
  const countsByValue = countsByTerm.get(term) ?? new Map<string, number>();
  countsByValue.set(topologyValue, (countsByValue.get(topologyValue) ?? 0) + 1);
  countsByTerm.set(term, countsByValue);
}

function addInterPodAffinityScore(
  scoresByTopology: Map<string, Map<string, number>>,
  term: ResolvedPodAffinityTerm,
  pod: KubernetesObject,
  node: KubernetesObject,
  weight: number,
): void {
  if (!podAffinityTermMatchesPod(term, pod)) return;
  const topologyValue = labelsFor(node)[term.topologyKey];
  if (topologyValue === undefined) return;
  const scoresByValue = scoresByTopology.get(term.topologyKey) ?? new Map<string, number>();
  scoresByValue.set(topologyValue, (scoresByValue.get(topologyValue) ?? 0) + weight);
  scoresByTopology.set(term.topologyKey, scoresByValue);
}

function interPodAffinityStateForPod(
  pod: KubernetesObject,
  pods: KubernetesObject[],
  nodes: KubernetesObject[],
  namespaces: KubernetesObject[],
  profile: SchedulerProfile,
  podsWithAffinity: KubernetesObject[],
): InterPodAffinityState {
  const podAffinity = record(record(record(pod.spec)?.affinity)?.podAffinity) ?? {};
  const podAntiAffinity = record(record(record(pod.spec)?.affinity)?.podAntiAffinity) ?? {};
  const hasPreferred = [podAffinity, podAntiAffinity].some((affinity) =>
    Array.isArray(affinity.preferredDuringSchedulingIgnoredDuringExecution) &&
    affinity.preferredDuringSchedulingIgnoredDuringExecution.length > 0);
  const scoreExisting = profile.ignoreExistingPodAffinityPreferences !== true || hasPreferred;
  const state: InterPodAffinityState = {
    requiredAffinityTerms: resolvePodAffinityTerms(
      podAffinity.requiredDuringSchedulingIgnoredDuringExecution,
      pod,
      namespaces,
    ),
    requiredAntiAffinityTerms: resolvePodAffinityTerms(
      podAntiAffinity.requiredDuringSchedulingIgnoredDuringExecution,
      pod,
      namespaces,
    ),
    preferredAffinityTerms: resolveWeightedPodAffinityTerms(
      podAffinity.preferredDuringSchedulingIgnoredDuringExecution,
      pod,
      namespaces,
    ),
    preferredAntiAffinityTerms: resolveWeightedPodAffinityTerms(
      podAntiAffinity.preferredDuringSchedulingIgnoredDuringExecution,
      pod,
      namespaces,
    ),
    affinityCountsByTerm: new Map(),
    antiAffinityCountsByTerm: new Map(),
    existingAntiAffinityCountsByTopology: new Map(),
    topologyScores: new Map(),
    hasExistingAffinityMatches: false,
    pod,
  };

  const hasIncomingTerms = state.requiredAffinityTerms.length > 0 || state.requiredAntiAffinityTerms.length > 0 ||
    state.preferredAffinityTerms.length > 0 || state.preferredAntiAffinityTerms.length > 0;
  const relevantPods = hasIncomingTerms ? pods : podsWithAffinity;
  if (relevantPods.length === 0) return state;

  const nodesByName = new Map(nodes.flatMap((node) => {
    const name = objectName(node);
    return name === undefined ? [] : [[name, node] as const];
  }));
  const assignedPods = relevantPods.flatMap((existingPod) => {
    const nodeName = stringValue(record(existingPod.spec)?.nodeName);
    const node = nodeName === undefined ? undefined : nodesByName.get(nodeName);
    return node === undefined ? [] : [{ pod: existingPod, node }];
  });

  for (const { pod: existingPod, node } of assignedPods) {
    const nodeLabels = labelsFor(node);
    const matchesAllRequiredAffinityTerms = state.requiredAffinityTerms.length > 0 &&
      state.requiredAffinityTerms.every((term) => podAffinityTermMatchesPod(term, existingPod));
    if (matchesAllRequiredAffinityTerms) {
      for (const term of state.requiredAffinityTerms) {
        const topologyValue = nodeLabels[term.topologyKey];
        if (topologyValue === undefined) continue;
        incrementTermTopologyCount(state.affinityCountsByTerm, term, topologyValue);
        state.hasExistingAffinityMatches = true;
      }
    }
    for (const term of state.requiredAntiAffinityTerms) {
      const topologyValue = nodeLabels[term.topologyKey];
      if (topologyValue !== undefined && podAffinityTermMatchesPod(term, existingPod)) {
        incrementTermTopologyCount(state.antiAffinityCountsByTerm, term, topologyValue);
      }
    }

    for (const term of state.preferredAffinityTerms) {
      addInterPodAffinityScore(state.topologyScores, term.term, existingPod, node, term.weight);
    }
    for (const term of state.preferredAntiAffinityTerms) {
      addInterPodAffinityScore(state.topologyScores, term.term, existingPod, node, -term.weight);
    }

    const existingPodAffinity = record(record(record(existingPod.spec)?.affinity)?.podAffinity) ?? {};
    const existingPodAntiAffinity = record(record(record(existingPod.spec)?.affinity)?.podAntiAffinity) ?? {};
    if (scoreExisting) {
      const existingRequiredAffinityTerms = resolvePodAffinityTerms(
        existingPodAffinity.requiredDuringSchedulingIgnoredDuringExecution, existingPod, namespaces,
      );
      for (const term of existingRequiredAffinityTerms) {
        addInterPodAffinityScore(state.topologyScores, term, pod, node, profile.interPodAffinityHardWeight ?? 1);
      }
    }
    const existingRequiredAntiAffinityTerms = resolvePodAffinityTerms(
      existingPodAntiAffinity.requiredDuringSchedulingIgnoredDuringExecution,
      existingPod,
      namespaces,
    );
    for (const term of existingRequiredAntiAffinityTerms) {
      const topologyValue = nodeLabels[term.topologyKey];
      if (topologyValue !== undefined && podAffinityTermMatchesPod(term, pod)) {
        incrementTopologyCount(state.existingAntiAffinityCountsByTopology, term.topologyKey, topologyValue);
      }
    }
    if (scoreExisting) {
      const existingPreferredAffinityTerms = resolveWeightedPodAffinityTerms(
        existingPodAffinity.preferredDuringSchedulingIgnoredDuringExecution, existingPod, namespaces,
      );
      for (const term of existingPreferredAffinityTerms) {
        addInterPodAffinityScore(state.topologyScores, term.term, pod, node, term.weight);
      }
      const existingPreferredAntiAffinityTerms = resolveWeightedPodAffinityTerms(
        existingPodAntiAffinity.preferredDuringSchedulingIgnoredDuringExecution, existingPod, namespaces,
      );
      for (const term of existingPreferredAntiAffinityTerms) {
        addInterPodAffinityScore(state.topologyScores, term.term, pod, node, -term.weight);
      }
    }
  }

  return state;
}

function interPodAffinityAllowsNode(node: KubernetesObject, state: InterPodAffinityState): boolean {
  const nodeLabels = labelsFor(node);
  if (state.requiredAffinityTerms.length > 0) {
    const affinitySatisfied = state.requiredAffinityTerms.every((term) => {
      const topologyValue = nodeLabels[term.topologyKey];
      return topologyValue !== undefined &&
        (state.affinityCountsByTerm.get(term)?.get(topologyValue) ?? 0) > 0;
    });
    if (!affinitySatisfied) {
      if (state.hasExistingAffinityMatches ||
        !state.requiredAffinityTerms.every((term) => podAffinityTermMatchesPod(term, state.pod)) ||
        state.requiredAffinityTerms.some((term) => nodeLabels[term.topologyKey] === undefined)) return false;
    }
  }

  for (const term of state.requiredAntiAffinityTerms) {
    const topologyValue = nodeLabels[term.topologyKey];
    if (topologyValue !== undefined &&
      (state.antiAffinityCountsByTerm.get(term)?.get(topologyValue) ?? 0) > 0) return false;
  }
  for (const [topologyKey, countsByValue] of state.existingAntiAffinityCountsByTopology) {
    const topologyValue = nodeLabels[topologyKey];
    if (topologyValue !== undefined && (countsByValue.get(topologyValue) ?? 0) > 0) return false;
  }
  return true;
}

function scoreInterPodAffinityCandidates(
  candidates: CandidateNode[],
  state: InterPodAffinityState,
): void {
  if (state.topologyScores.size === 0) return;
  const rawScores = candidates.map((candidate) => {
    const labels = labelsFor(candidate.object);
    let score = 0;
    for (const [topologyKey, scoresByValue] of state.topologyScores) {
      const topologyValue = labels[topologyKey];
      if (topologyValue !== undefined) score += scoresByValue.get(topologyValue) ?? 0;
    }
    return { candidate, score };
  });
  const minimumScore = rawScores.reduce((minimum, entry) => Math.min(minimum, entry.score), Number.POSITIVE_INFINITY);
  const maximumScore = rawScores.reduce((maximum, entry) => Math.max(maximum, entry.score), Number.NEGATIVE_INFINITY);
  const scoreRange = maximumScore - minimumScore;
  for (const { candidate, score } of rawScores) {
    candidate.interPodAffinityScore = scoreRange === 0 ? 0 : Math.trunc((100 * (score - minimumScore)) / scoreRange);
  }
}

function scoreCandidates(candidates: CandidateNode[], weights: Record<string, number>): void {
  const maxAffinityScore = candidates.reduce(
    (maximum, candidate) => Math.max(maximum, candidate.preferredNodeAffinityScore),
    0,
  );
  const maxIntolerableTaints = candidates.reduce(
    (maximum, candidate) => Math.max(maximum, candidate.intolerablePreferNoScheduleTaints),
    0,
  );
  const maxDynamicScore = candidates.reduce((maximum, candidate) => Math.max(maximum, candidate.dynamicResourceScore), 0);
  for (const candidate of candidates) {
    const affinityScore = maxAffinityScore === 0
      ? candidate.preferredNodeAffinityScore
      : (candidate.preferredNodeAffinityScore / maxAffinityScore) * 100;
    const taintScore = maxIntolerableTaints === 0
      ? candidate.intolerablePreferNoScheduleTaints
      : 100 - (candidate.intolerablePreferNoScheduleTaints / maxIntolerableTaints) * 100;
    candidate.score =
      candidate.resourceScore * (weights.NodeResourcesFit ?? 0) +
      affinityScore * (weights.NodeAffinity ?? 0) +
      taintScore * (weights.TaintToleration ?? 0) +
      candidate.topologySpreadScore * (weights.PodTopologySpread ?? 0) +
      candidate.interPodAffinityScore * (weights.InterPodAffinity ?? 0) +
      candidate.balancedAllocationScore * (weights.NodeResourcesBalancedAllocation ?? 0) +
      candidate.imageLocalityScore * (weights.ImageLocality ?? 0) +
      candidate.volumeBindingScore * (weights.VolumeBinding ?? 0) +
      (maxDynamicScore === 0 ? 0 : Math.floor(candidate.dynamicResourceScore * 100 / maxDynamicScore)) *
        (weights.DynamicResources ?? 0);
  }
}

function nodeFilterFailure(
  pod: KubernetesObject, node: KubernetesObject, comparisonOperators: boolean, profile: SchedulerProfile,
  filterEnabled?: (point: "preFilter" | "filter", name: string) => boolean,
  requiredFeatures?: readonly string[],
): string | undefined {
  const spec = record(pod.spec) ?? {};
  const nodeSpec = record(node.spec) ?? {};
  const enabled = filterEnabled ?? ((point, name) => pluginEnabled(profile.plugins, point, name));
  if (profile.nodeDeclaredFeatures !== false && enabled("filter", "NodeDeclaredFeatures")) {
    const features = requiredFeatures ?? requiredNodeFeatures(pod);
    if (features.length > 0 && !nodeDeclaresFeatures(node, features)) return "NodeDeclaredFeatures";
  }
  if (enabled("filter", "NodeName") && typeof spec.nodeName === "string" && spec.nodeName !== node.metadata.name) return "NodeName";
  if (enabled("preFilter", "NodeAffinity") && !preFilterNodeAffinityAllows(spec, node)) return "NodeAffinity";
  if (enabled("filter", "NodeUnschedulable") && nodeSpec.unschedulable === true &&
    !toleratesTaint(spec, { key: "node.kubernetes.io/unschedulable", effect: "NoSchedule" }, comparisonOperators)) return "NodeUnschedulable";
  if (enabled("filter", "NodeAffinity")) {
    if (!selectorMatchesPod(spec, labelsFor(node)) || !nodeAffinityMatches(spec, node)) return "NodeAffinity";
    if (profile.addedAffinity !== undefined &&
      !nodeAffinityMatches({ affinity: { nodeAffinity: profile.addedAffinity } }, node)) return "NodeAffinity";
  }
  if (enabled("filter", "TaintToleration") && !taintsAllowPod(spec, node, comparisonOperators)) return "TaintToleration";
  return undefined;
}

function nodeMatchesPod(
  pod: KubernetesObject, node: KubernetesObject, comparisonOperators: boolean, profile: SchedulerProfile,
): boolean {
  return nodeFilterFailure(pod, node, comparisonOperators, profile) === undefined;
}

function nodeNameHash(name: string): number {
  let hash = 2166136261;
  for (const character of name) {
    hash ^= character.charCodeAt(0);
    hash = Math.imul(hash, 16777619);
  }
  return hash >>> 0;
}

function insufficientResources(
  capacity: ResourceVector, used: ResourceVector, requested: ResourceVector, profile: SchedulerProfile,
  checkResources = pluginEnabled(profile.plugins, "filter", "NodeResourcesFit"), failures?: string[],
): boolean {
  if (!checkResources) return false;
  let insufficient = false;
  for (const [resource, amount] of requested) {
    if (amount <= 0n) continue;
    const extended = resource.includes("/") && !resource.includes("kubernetes.io/") && !resource.startsWith("requests.");
    if (extended && (profile.ignoredResources?.includes(resource) ||
      profile.ignoredResourceGroups?.includes(resource.split("/")[0] ?? ""))) continue;
    const maximum = capacity.get(resource);
    if (resource === "pods" && maximum === undefined) continue;
    if (maximum === undefined || (used.get(resource) ?? 0n) + amount > maximum) {
      if (failures === undefined) return true;
      failures.push(resource === "pods" ? "Too many pods" : "Insufficient " + resource);
      insufficient = true;
    }
  }
  return insufficient;
}

const defaultScoringResources = [{ name: "cpu", weight: 1 }, { name: "memory", weight: 1 }];

function scoreNode(
  capacity: ResourceVector,
  used: ResourceVector,
  requested: ResourceVector,
  profile: SchedulerProfile,
  scoringUsage: ResourceVector = used,
  scoringRequests: ResourceVector = requested,
  checkResources = pluginEnabled(profile.plugins, "filter", "NodeResourcesFit"),
): number | undefined {
  if (insufficientResources(capacity, used, requested, profile, checkResources)) return undefined;
  if ((profile.scoreWeights.NodeResourcesFit ?? 0) === 0) return 0;

  let weightedScore = 0;
  let weight = 0;
  const scoring: ResourceScoring | undefined = profile.resourceScoring;
  const resources = scoring?.resources ?? defaultScoringResources;
  for (const { name: resource, weight: resourceWeight } of resources) {
    const maximum = capacity.get(resource);
    if (maximum === undefined || maximum === 0n) continue;
    if (resource === "pods") continue;
    if (resource !== "cpu" && resource !== "memory" && resource !== "ephemeral-storage" &&
        (requested.get(resource) ?? 0n) === 0n) continue;
    const useNonZero = resource === "cpu" || resource === "memory";
    const total = ((useNonZero ? scoringUsage : used).get(resource) ?? 0n) +
      ((useNonZero ? scoringRequests : requested).get(resource) ?? 0n);
    const after = total > maximum ? maximum : total;
    const utilization = Number((after * 100n) / maximum);
    let score = Number(((maximum - after) * 100n) / maximum);
    if (scoring?.type === "MostAllocated") score = utilization;
    if (scoring?.type === "RequestedToCapacityRatio" && scoring.shape !== undefined) {
      const shape = scoring.shape;
      const first = shape[0];
      const last = shape[shape.length - 1];
      if (first === undefined || last === undefined) continue;
      score = first.score * 10;
      if (utilization >= last.utilization) score = last.score * 10;
      else for (let index = 1; index < shape.length; index++) {
        const left = shape[index - 1];
        const right = shape[index];
        if (left === undefined || right === undefined || utilization < left.utilization || utilization > right.utilization) continue;
        score = left.score * 10 + Math.trunc((right.score - left.score) * 10 *
          (utilization - left.utilization) / (right.utilization - left.utilization));
        break;
      }
    }
    if (scoring?.type === "RequestedToCapacityRatio" && score === 0) continue;
    weightedScore += score * resourceWeight;
    weight += resourceWeight;
  }
  if (weight === 0) return 0;
  if (scoring?.type === "RequestedToCapacityRatio") return Math.round(weightedScore / weight);
  return scoring === undefined ? weightedScore / weight : Math.floor(weightedScore / weight);
}

function requestsForNode(
  requested: ResourceVector,
  dynamicResourceClaims: DynamicResourceClaimPlan[],
): ResourceVector {
  // Candidates share the request vector until a generated claim removes a resource.
  let nodeRequests = requested;
  for (const plan of dynamicResourceClaims) {
    if (plan.generatedExtendedResourceClaim !== true) continue;
    for (const mapping of plan.requestMappings ?? []) {
      if (typeof mapping.resourceName === "string" && requested.has(mapping.resourceName)) {
        if (nodeRequests === requested) nodeRequests = new Map(requested);
        nodeRequests.delete(mapping.resourceName);
      }
    }
  }
  return nodeRequests;
}

function setPodScheduledCondition(
  pod: KubernetesObject,
  status: "True" | "False",
  reason: string,
  message: string,
): KubernetesObject {
  const next = structuredClone(pod);
  const currentStatus = record(next.status) ?? {};
  const conditions = Array.isArray(currentStatus.conditions)
    ? currentStatus.conditions.filter((item) => record(item)?.type !== "PodScheduled")
    : [];
  conditions.push({
    type: "PodScheduled",
    status,
    reason,
    message,
    lastTransitionTime: new Date().toISOString(),
  });
  next.status = { ...currentStatus, conditions };
  return next;
}

export interface SchedulerOptions {
  schedulerName?: string;
  profiles?: SchedulerProfile[];
  extenders?: SchedulerExtenderConfig[];
  podInitialBackoffSeconds?: number;
  podMaxBackoffSeconds?: number;
  genericWorkload?: boolean;
  compositePodGroup?: boolean;
  podGroupPreemptionPolicy?: boolean;
  resizePreemption?: boolean;
  podLevelResources?: boolean;
  podLevelResize?: boolean;
  topologyAwareWorkloadScheduling?: boolean;
  volumeLimitScaling?: boolean;
  onError?: (error: unknown) => void;
  onPreempt?: (preemptor: KubernetesObject, nodeName: string, victims: KubernetesObject[]) => Promise<void>;
  onPreemptWorkload?: (preemptor: KubernetesObject, victims: KubernetesObject[], nodeName?: string) => Promise<void>;
  onPreemptResize?: (preemptor: KubernetesObject, nodeName: string, victims: KubernetesObject[]) => Promise<void>;
}

const emptyHostPorts: readonly HostPortReservation[] = Object.freeze([]);

export class DefaultScheduler {
  private readonly profiles: Map<string, SchedulerProfile>;
  private readonly extenders: SchedulerExtenders;
  private readonly extenderFailures = new WeakMap<KubernetesObject, { unresolvable: Set<string>; reasons: Map<string, string> }>();
  private readonly genericWorkload: boolean;
  private readonly compositePodGroup: boolean;
  private readonly podGroupPreemptionPolicy: boolean;
  private readonly resizePreemption: boolean;
  private readonly requestAccounting: PodRequestAccountingOptions;
  private readonly topologyAwareWorkloadScheduling: boolean;
  private readonly volumeLimitScaling: boolean;
  private readonly onError: (error: unknown) => void;
  private readonly onPreempt: SchedulerOptions["onPreempt"];
  private readonly onPreemptWorkload: SchedulerOptions["onPreemptWorkload"];
  private readonly onPreemptResize: SchedulerOptions["onPreemptResize"];
  private readonly binder: PodBinder;
  private readonly eventRecorder: SchedulerEventRecorder;
  private readonly dynamicResourceAllocator: DynamicResourceAllocator;
  private readonly volumeBindings: VolumeBindingTimeouts;
  private readonly volumeReservations = new Map<string, { candidate: CandidateNode }>();
  private readonly scoringRequests = new WeakMap<KubernetesObject, ResourceVector>();
  private readonly hostPortCache = new WeakMap<KubernetesObject, readonly HostPortReservation[]>();
  private readonly schedulingRequestCache = new WeakMap<KubernetesObject, ResourceVector>();
  private readonly nodeCapacities = new WeakMap<KubernetesObject, ResourceVector>();
  private readonly zoneOrders = new WeakMap<KubernetesObject[], KubernetesObject[]>();
  private readonly affinityPods = new WeakMap<KubernetesObject[], KubernetesObject[]>();
  private readonly podNameIndexes = new WeakMap<KubernetesObject[], Map<string, Map<string, number>>>();
  private readonly nominationIndexes = new WeakMap<KubernetesObject[], Map<string, KubernetesObject[]>>();
  private readonly topologyPodCountCaches = new WeakMap<KubernetesObject[], TopologyPodCountCache>();
  private readonly volumePodIndexes = new WeakMap<KubernetesObject[], VolumePodIndex>();
  private readonly defaultTopologySelectorCaches =
    new WeakMap<TopologySpreadDefaultSelectorResources, DefaultTopologySelectorCache>();
  private readonly scoringUsage = new WeakMap<KubernetesObject[], Map<string, ResourceVector>>();
  private readonly podSnapshots: PodSnapshotCache;
  private podUsageSnapshot: PodUsageSnapshot | undefined;
  private pendingPodKeys: Set<string> | undefined;
  private nextStartNodeIndex = 0;
  private backoff: SchedulingBackoff | undefined;
  private readonly initialBackoffMs: number;
  private readonly maximumBackoffMs: number;

  constructor(
    private readonly store: ObjectStore,
    private readonly registry: ResourceRegistry,
    options: SchedulerOptions = {},
  ) {
    this.podSnapshots = new PodSnapshotCache(store);
    if (options.profiles !== undefined && options.schedulerName !== undefined) {
      throw new Error("schedulerName and profiles cannot be configured together");
    }
    this.onError = options.onError ?? ((error) => console.error("scheduler reconciliation failed", error));
    this.extenders = new SchedulerExtenders(options.extenders ?? [], this.onError);
    const profiles = options.profiles ?? [{ ...defaultSchedulerProfile({
      genericWorkload: options.genericWorkload ?? false,
      topologyAwareWorkloadScheduling: options.topologyAwareWorkloadScheduling ?? false,
      resizePreemption: options.resizePreemption ?? false,
    }), schedulerName: options.schedulerName ?? "default-scheduler" }];
    this.profiles = new Map(profiles.map((profile) => [profile.schedulerName, {
      ...profile,
      ignoredResources: [...new Set([...(profile.ignoredResources ?? []), ...this.extenders.ignoredResources])],
    }]));
    if (this.profiles.size === 0 || this.profiles.size !== profiles.length) throw new Error("scheduler profiles must have unique names");
    this.initialBackoffMs = (options.podInitialBackoffSeconds ?? 1) * 1_000;
    this.maximumBackoffMs = (options.podMaxBackoffSeconds ?? 10) * 1_000;
    this.genericWorkload = options.genericWorkload ?? false;
    this.compositePodGroup = options.compositePodGroup ?? false;
    this.podGroupPreemptionPolicy = options.podGroupPreemptionPolicy ?? false;
    this.resizePreemption = options.resizePreemption ?? false;
    this.requestAccounting = {
      podLevelResources: options.podLevelResources ?? true,
      podLevelResize: options.podLevelResize ?? true,
    };
    this.topologyAwareWorkloadScheduling = options.topologyAwareWorkloadScheduling ?? false;
    this.volumeLimitScaling = options.volumeLimitScaling ?? true;
    this.onPreempt = options.onPreempt;
    this.onPreemptWorkload = options.onPreemptWorkload;
    this.onPreemptResize = options.onPreemptResize;
    this.binder = new PodBinder(store, registry);
    this.eventRecorder = new SchedulerEventRecorder(store, registry.getByPlural("events", "", "v1"));
    this.dynamicResourceAllocator = new DynamicResourceAllocator(store, registry);
    this.volumeBindings = new VolumeBindingTimeouts((pod, node) => {
      this.volumeReservations.delete(pod);
      const backoff = this.backoff;
      if (backoff !== undefined) backoff.fail(pod, backoff.begin(pod), true);
      this.onError(new Error("volume binding timed out for Pod " + pod + " on node " + node));
    });
  }

  private profileFor(pod: KubernetesObject): SchedulerProfile {
    const name = stringValue(record(pod.spec)?.schedulerName) ?? "default-scheduler";
    const profile = this.profiles.get(name);
    if (profile === undefined) throw new Error("unknown scheduler profile " + name);
    return profile;
  }

  private handles(pod: KubernetesObject): boolean {
    return this.profiles.has(stringValue(record(pod.spec)?.schedulerName) ?? "default-scheduler");
  }

  private schedulingGatesAllow(pod: KubernetesObject): boolean {
    if (!pluginEnabled(this.profileFor(pod).plugins, "preEnqueue", "SchedulingGates")) return true;
    const gates = record(pod.spec)?.schedulingGates;
    return !Array.isArray(gates) || gates.length === 0;
  }

  private podWork(pod: KubernetesObject): "schedule" | "resize" | undefined {
    const spec = record(pod.spec);
    if (spec === undefined || pod.metadata.deletionTimestamp !== undefined || podIsTerminal(pod) || !this.handles(pod)) return undefined;
    if (typeof spec.nodeName === "string") return this.resizePreemption && podResizeDeferred(pod) ? "resize" : undefined;
    return this.schedulingGatesAllow(pod) ? "schedule" : undefined;
  }

  private observePodChange(change: StoreChange): void {
    this.podSnapshots.observe(change);
    if (!this.podSnapshots.canRetain(0)) this.podUsageSnapshot = undefined;
    const keys = this.pendingPodKeys;
    if (keys === undefined) return;
    const key = podIdentity(change.object);
    if (change.previous !== undefined) keys.delete(podIdentity(change.previous));
    if (change.type === "DELETED" || this.podWork(change.object) === undefined) keys.delete(key);
    else keys.add(key);
  }

  private requirePluginCycleState(profile: SchedulerProfile, pod: KubernetesObject, requiredFeatures?: readonly string[]): void {
    const requiresPreFilter = [
      "NodePorts", "NodeResourcesFit", "VolumeRestrictions", "VolumeBinding",
      "PodTopologySpread", "InterPodAffinity", "DynamicResources",
    ];
    for (const name of requiresPreFilter) {
      if (pluginEnabled(profile.plugins, "filter", name) && !pluginEnabled(profile.plugins, "preFilter", name)) {
        throw new Error(name + " requires its PreFilter cycle state");
      }
    }
    if (profile.nodeDeclaredFeatures !== false && (requiredFeatures ?? requiredNodeFeatures(pod)).length > 0 &&
      pluginEnabled(profile.plugins, "filter", "NodeDeclaredFeatures") &&
      !pluginEnabled(profile.plugins, "preFilter", "NodeDeclaredFeatures")) {
      throw new Error("NodeDeclaredFeatures requires its PreFilter cycle state");
    }
    for (const name of ["TaintToleration", "PodTopologySpread", "InterPodAffinity"]) {
      if (pluginEnabled(profile.plugins, "score", name) && !pluginEnabled(profile.plugins, "preScore", name)) {
        throw new Error(name + " requires its PreScore cycle state");
      }
    }
  }

  private requestsForScoring(pod: KubernetesObject): ResourceVector {
    let requests = this.scoringRequests.get(pod);
    if (requests === undefined) {
      requests = nonZeroPodRequestsForScoring(pod, this.requestAccounting);
      this.scoringRequests.set(pod, requests);
    }
    return requests;
  }

  private hostPorts(pod: KubernetesObject): readonly HostPortReservation[] {
    let ports = this.hostPortCache.get(pod);
    if (ports === undefined) {
      ports = hostPortsForPod(pod);
      if (ports.length === 0) ports = emptyHostPorts;
      this.hostPortCache.set(pod, ports);
    }
    return ports;
  }

  private schedulingRequests(pod: KubernetesObject): ResourceVector {
    // Shared Pod versions can reuse their request vectors across snapshots.
    let requests = this.schedulingRequestCache.get(pod);
    if (requests === undefined) {
      requests = podRequestsForScheduling(pod, this.requestAccounting);
      this.schedulingRequestCache.set(pod, requests);
    }
    return new Map(requests);
  }

  // Node objects and their ordering remain fixed for a scheduling snapshot.
  private nodeCapacityFor(node: KubernetesObject): ResourceVector {
    let capacity = this.nodeCapacities.get(node);
    if (capacity === undefined) {
      capacity = nodeCapacity(node);
      this.nodeCapacities.set(node, capacity);
    }
    return capacity;
  }

  private nodesInZoneOrderFor(nodes: KubernetesObject[]): KubernetesObject[] {
    let ordered = this.zoneOrders.get(nodes);
    if (ordered === undefined) {
      ordered = nodesInZoneOrder(nodes);
      this.zoneOrders.set(nodes, ordered);
    }
    return ordered;
  }

  private hasPodAffinity(pod: KubernetesObject): boolean {
    const affinity = record(record(pod.spec)?.affinity);
    return record(affinity?.podAffinity) !== undefined || record(affinity?.podAntiAffinity) !== undefined;
  }

  private podsWithAffinity(pods: KubernetesObject[]): KubernetesObject[] {
    let candidates = this.affinityPods.get(pods);
    if (candidates === undefined) {
      candidates = pods.filter((pod) => this.hasPodAffinity(pod));
      this.affinityPods.set(pods, candidates);
    }
    return candidates;
  }

  private podNamesFor(pods: KubernetesObject[]): Map<string, Map<string, number>> {
    let index = this.podNameIndexes.get(pods);
    if (index !== undefined) return index;
    index = new Map();
    for (let position = 0; position < pods.length; position++) {
      const pod = pods[position];
      if (pod === undefined) continue;
      const name = stringValue(pod.metadata.name);
      if (name === undefined) continue;
      const namespace = stringValue(pod.metadata.namespace) ?? "default";
      let names = index.get(namespace);
      if (names === undefined) { names = new Map(); index.set(namespace, names); }
      if (!names.has(name)) names.set(name, position);
    }
    this.podNameIndexes.set(pods, index);
    return index;
  }

  private nominatedPodsByNode(pods: KubernetesObject[]): Map<string, KubernetesObject[]> {
    let index = this.nominationIndexes.get(pods);
    if (index !== undefined) return index;
    index = new Map();
    for (const pod of pods) {
      const name = record(pod.status)?.nominatedNodeName;
      if (typeof name !== "string") continue;
      const group = index.get(name);
      if (group === undefined) index.set(name, [pod]);
      else group.push(pod);
    }
    this.nominationIndexes.set(pods, index);
    return index;
  }

  private updatePodIndexes(
    pods: KubernetesObject[], previous: KubernetesObject | undefined, next: KubernetesObject, position?: number,
  ): void {
    this.volumePodIndexes.get(pods)?.update(previous, next, position);
    const topologyCache = this.topologyPodCountCaches.get(pods);
    if (topologyCache !== undefined) {
      const before = topologyPodPlacement(previous), after = topologyPodPlacement(next);
      if (before !== undefined || after !== undefined) {
        if (topologyCache.changes.length >= maxTopologyCountChanges) this.topologyPodCountCaches.delete(pods);
        else topologyCache.changes.push({ previous: before, next: after });
      }
    }
    if (typeof record(previous?.status)?.nominatedNodeName === "string" ||
      typeof record(next.status)?.nominatedNodeName === "string") this.nominationIndexes.delete(pods);
    const index = this.podNameIndexes.get(pods);
    if (index !== undefined) {
      const name = stringValue(next.metadata.name), namespace = stringValue(next.metadata.namespace) ?? "default";
      if (previous !== undefined && (stringValue(previous.metadata.name) !== name ||
        (stringValue(previous.metadata.namespace) ?? "default") !== namespace)) {
        this.podNameIndexes.delete(pods);
      } else if (previous === undefined && name !== undefined) {
        let names = index.get(namespace);
        if (names === undefined) { names = new Map(); index.set(namespace, names); }
        if (!names.has(name)) names.set(name, pods.length);
      }
    }
    if ((previous !== undefined && this.hasPodAffinity(previous)) || this.hasPodAffinity(next)) this.affinityPods.delete(pods);
    const usage = this.scoringUsage.get(pods);
    if (usage === undefined) return;
    if (previous !== undefined) this.adjustScoringUsage(usage, previous, -1n);
    this.adjustScoringUsage(usage, next, 1n);
  }

  private adjustScoringUsage(usage: Map<string, ResourceVector>, pod: KubernetesObject, direction: bigint): void {
    const nodeName = stringValue(record(pod.spec)?.nodeName);
    if (nodeName === undefined || podIsTerminal(pod)) return;
    const nodeUsage = usage.get(nodeName) ?? new Map();
    const requests = this.requestsForScoring(pod);
    for (const resource of ["cpu", "memory"]) {
      nodeUsage.set(resource, (nodeUsage.get(resource) ?? 0n) + direction * (requests.get(resource) ?? 0n));
    }
    usage.set(nodeName, nodeUsage);
  }

  private adjustAssignedUsage(usage: Map<string, ResourceVector>, pod: KubernetesObject, direction: bigint): void {
    const name = stringValue(record(pod.spec)?.nodeName);
    if (name === undefined || podIsTerminal(pod)) return;
    const vector = usage.get(name) ?? new Map();
    for (const [resource, amount] of this.schedulingRequests(pod)) {
      if (resource === "pods") continue;
      const total = (vector.get(resource) ?? 0n) + direction * amount;
      if (direction < 0n && total === 0n) vector.delete(resource);
      else vector.set(resource, total);
    }
    const count = (vector.get("pods") ?? 0n) + direction;
    if (count === 0n) usage.delete(name);
    else {
      vector.set("pods", count);
      usage.set(name, vector);
    }
  }

  private assignedUsageFor(pods: KubernetesObject[], nodes: KubernetesObject[]): Map<string, ResourceVector> {
    const previous = this.podUsageSnapshot;
    this.podUsageSnapshot = undefined;
    const current = this.podSnapshots.canRetain(pods.length) ? new Set(pods) : undefined;
    const result = new Map<string, ResourceVector>();
    if (current === undefined || current.size !== pods.length) {
      for (const node of nodes) {
        const name = node.metadata.name;
        if (name !== undefined) result.set(name, new Map());
      }
      for (const pod of pods) {
        const name = stringValue(record(pod.spec)?.nodeName);
        const usage = name === undefined ? undefined : result.get(name);
        if (usage === undefined || podIsTerminal(pod)) continue;
        const requested = this.schedulingRequests(pod);
        requested.set("pods", 1n);
        addResources(usage, requested);
      }
      return result;
    }

    // Reuse totals for stable Pod versions and rebuild after large changes.
    const trackScoring = this.genericWorkload || [...this.profiles.values()]
      .some((profile) => (profile.scoreWeights.NodeResourcesFit ?? 0) !== 0);
    let usage: Map<string, ResourceVector> | undefined;
    let scoring: Map<string, ResourceVector> | undefined;
    if (previous !== undefined && (!trackScoring || previous.scoring !== undefined)) {
      const added: KubernetesObject[] = [], removed: KubernetesObject[] = [];
      for (const pod of current) {
        if (previous.pods.has(pod)) continue;
        added.push(pod);
        if (added.length > maxPodUsageChanges) break;
      }
      if (added.length <= maxPodUsageChanges) {
        for (const pod of previous.pods) {
          if (current.has(pod)) continue;
          removed.push(pod);
          if (removed.length > maxPodUsageChanges) break;
        }
      }
      if (added.length <= maxPodUsageChanges && removed.length <= maxPodUsageChanges) {
        usage = previous.usage;
        scoring = trackScoring ? previous.scoring : undefined;
        for (const pod of removed) {
          this.adjustAssignedUsage(usage, pod, -1n);
          if (scoring !== undefined) this.adjustScoringUsage(scoring, pod, -1n);
        }
        for (const pod of added) {
          this.adjustAssignedUsage(usage, pod, 1n);
          if (scoring !== undefined) this.adjustScoringUsage(scoring, pod, 1n);
        }
        if (scoring !== undefined) {
          for (const pod of removed) {
            const name = stringValue(record(pod.spec)?.nodeName);
            if (name !== undefined && !usage.has(name)) scoring.delete(name);
          }
        }
      }
    }
    if (usage === undefined) {
      usage = new Map();
      scoring = trackScoring ? new Map() : undefined;
      for (const pod of pods) {
        this.adjustAssignedUsage(usage, pod, 1n);
        if (scoring !== undefined) this.adjustScoringUsage(scoring, pod, 1n);
      }
    }
    this.podUsageSnapshot = { pods: current, usage, scoring };
    // Scheduling branches may change their totals without changing the cached snapshot.
    if (scoring !== undefined) {
      this.scoringUsage.set(pods, new Map([...scoring].map(([name, vector]) => [name, new Map(vector)])));
    }
    for (const node of nodes) {
      const name = node.metadata.name;
      if (name !== undefined) result.set(name, new Map(usage.get(name)));
    }
    return result;
  }

  private scoringUsageFor(pods: KubernetesObject[]): Map<string, ResourceVector> {
    let usage = this.scoringUsage.get(pods);
    if (usage === undefined) {
      usage = new Map();
      for (const pod of pods) this.adjustScoringUsage(usage, pod, 1n);
      this.scoringUsage.set(pods, usage);
    }
    return usage;
  }

  async run(signal: AbortSignal): Promise<void> {
    this.extenders.setSignal(signal);
    this.pendingPodKeys = undefined;
    const pods = this.registry.getByPlural("pods");
    const nodes = this.registry.getByPlural("nodes");
    if (pods === undefined || nodes === undefined) throw new Error("core Pod and Node APIs are required by the scheduler");
    const resources = [
      pods,
      nodes,
      this.registry.getByPlural("namespaces", "", "v1"),
      this.registry.getByPlural("services"),
      this.registry.getByPlural("replicationcontrollers", "", "v1"),
      this.registry.getByPlural("replicasets", "apps", "v1"),
      this.registry.getByPlural("statefulsets", "apps", "v1"),
      this.registry.getByPlural("persistentvolumeclaims"),
      this.registry.getByPlural("persistentvolumes"),
      this.registry.getByPlural("storageclasses", "storage.k8s.io", "v1"),
      this.registry.getByPlural("csidrivers", "storage.k8s.io", "v1"),
      this.registry.getByPlural("csinodes", "storage.k8s.io", "v1"),
      this.registry.getByPlural("volumeattachments", "storage.k8s.io", "v1"),
      this.registry.getByPlural("csistoragecapacities", "storage.k8s.io", "v1"),
      this.registry.getByPlural("priorityclasses", "scheduling.k8s.io", "v1"),
      this.registry.getByPlural("poddisruptionbudgets", "policy", "v1"),
      ...(this.genericWorkload ? [this.registry.getByPlural("podgroups", "scheduling.k8s.io", "v1beta1")] : []),
      ...(this.compositePodGroup ? [this.registry.getByPlural("compositepodgroups", "scheduling.k8s.io", "v1alpha3")] : []),
      ...this.dynamicResourceAllocator.watchedResources(),
    ].filter((resource): resource is NonNullable<ReturnType<ResourceRegistry["getByPlural"]>> => resource !== undefined);
    const queue = new NamespacedReconcileQueue(signal, () => this.reconcile(), this.onError);
    this.backoff = new SchedulingBackoff(this.initialBackoffMs, this.maximumBackoffMs, () => { void queue.request(); });
    try {
      await Promise.all(resources.map((resource) => runWatchLoop(this.store, {
        resource, includeInitialState: resource === pods,
      }, signal, {
        onInitial: (changes) => {
          if (resource === pods) {
            this.pendingPodKeys = new Set(changes.filter((change) => this.podWork(change.object) !== undefined)
              .map((change) => podIdentity(change.object)));
            // Reuse the watch snapshot when work is already waiting.
            if (this.pendingPodKeys.size > 0) this.podSnapshots.seed(pods, changes);
          }
          this.backoff?.reconnect();
          void queue.request();
        },
        onChange: (change) => {
          if (resource === pods) this.observePodChange(change);
          if (this.backoff?.notify(resource.plural, change) !== false) void queue.request();
        },
        onReconnect: () => {
          if (resource === pods) {
            this.pendingPodKeys = undefined;
            this.podSnapshots.clear();
            this.podUsageSnapshot = undefined;
          }
          this.backoff?.reconnect();
          void queue.request();
        },
        onError: (error) => {
          if (resource === pods) {
            this.pendingPodKeys = undefined;
            this.podSnapshots.clear();
            this.podUsageSnapshot = undefined;
          }
          this.onError(error);
        },
      })));
      await queue.settled();
    } finally {
      this.volumeBindings.close();
      this.volumeReservations.clear();
      this.backoff.close();
      this.backoff = undefined;
      this.pendingPodKeys = undefined;
      this.podSnapshots.clear();
      this.podUsageSnapshot = undefined;
    }
  }

  private async reconcile(): Promise<void> {
    // Events can arrive while the snapshot lists are being read.
    const snapshotVersion = this.backoff?.snapshotVersion() ?? 0;
    const podResource = this.registry.getByPlural("pods");
    const nodeResource = this.registry.getByPlural("nodes");
    if (podResource === undefined || nodeResource === undefined) return;
    // The Pod watch keeps this set current after its initial snapshot. Most
    // cluster changes happen with no Pods waiting for scheduling.
    if (this.pendingPodKeys?.size === 0) {
      this.backoff?.retain(new Set());
      this.volumeBindings.retain(new Set());
      this.volumeReservations.clear();
      return;
    }
    const pods = await this.podSnapshots.list(podResource);
    const pendingPods: KubernetesObject[] = [];
    const deferredPods: KubernetesObject[] = [];
    for (const pod of pods) {
      const work = this.podWork(pod);
      if (work === "schedule") pendingPods.push(pod);
      else if (work === "resize") deferredPods.push(pod);
    }
    if (pendingPods.length === 0 && deferredPods.length === 0) {
      this.backoff?.retain(new Set());
      this.volumeBindings.retain(new Set());
      this.volumeReservations.clear();
      return;
    }
    const claimResource = this.registry.getByPlural("persistentvolumeclaims", "", "v1");
    const volumeResource = this.registry.getByPlural("persistentvolumes", "", "v1");
    const classResource = this.registry.getByPlural("storageclasses", "storage.k8s.io", "v1");
    const driverResource = this.registry.getByPlural("csidrivers", "storage.k8s.io", "v1");
    const csiNodeResource = this.registry.getByPlural("csinodes", "storage.k8s.io", "v1");
    const attachmentResource = this.registry.getByPlural("volumeattachments", "storage.k8s.io", "v1");
    const capacityResource = this.registry.getByPlural("csistoragecapacities", "storage.k8s.io", "v1");
    const disruptionBudgetResource = this.registry.getByPlural("poddisruptionbudgets", "policy", "v1");
    const namespaceResource = this.registry.getByPlural("namespaces", "", "v1");
    const serviceResource = this.registry.getByPlural("services");
    const replicationControllerResource = this.registry.getByPlural("replicationcontrollers", "", "v1");
    const replicaSetResource = this.registry.getByPlural("replicasets", "apps", "v1");
    const statefulSetResource = this.registry.getByPlural("statefulsets", "apps", "v1");
    const [nodeList, namespaceList, claimList, volumeList, classList, driverList, csiNodeList, attachmentList, capacityList,
      serviceList, replicationControllerList, replicaSetList, statefulSetList, disruptionBudgetList] = await Promise.all([
      this.store.list(nodeResource),
      namespaceResource === undefined ? Promise.resolve(undefined) : this.store.list(namespaceResource),
      claimResource === undefined ? Promise.resolve(undefined) : this.store.list(claimResource),
      volumeResource === undefined ? Promise.resolve(undefined) : this.store.list(volumeResource),
      classResource === undefined ? Promise.resolve(undefined) : this.store.list(classResource),
      driverResource === undefined ? Promise.resolve(undefined) : this.store.list(driverResource),
      csiNodeResource === undefined ? Promise.resolve(undefined) : this.store.list(csiNodeResource),
      attachmentResource === undefined ? Promise.resolve(undefined) : this.store.list(attachmentResource),
      capacityResource === undefined ? Promise.resolve(undefined) : this.store.list(capacityResource),
      serviceResource === undefined ? Promise.resolve(undefined) : this.store.list(serviceResource),
      replicationControllerResource === undefined ? Promise.resolve(undefined) : this.store.list(replicationControllerResource),
      replicaSetResource === undefined ? Promise.resolve(undefined) : this.store.list(replicaSetResource),
      statefulSetResource === undefined ? Promise.resolve(undefined) : this.store.list(statefulSetResource),
      disruptionBudgetResource === undefined ? Promise.resolve(undefined) : this.store.list(disruptionBudgetResource),
    ]);
    const nodes = nodeList.items;
    const namespaces = namespaceList?.items ?? [];
    const disruptionBudgets = disruptionBudgetList?.items ?? [];
    const claims = claimList?.items ?? [];
    const volumes = volumeList?.items ?? [];
    const storageClasses = classList?.items ?? [];
    const csiDrivers = driverList?.items ?? [];
    const storageCapacities = capacityList?.items ?? [];
    const defaultSelectorResources: TopologySpreadDefaultSelectorResources = {
      services: serviceList?.items ?? [],
      replicationControllers: replicationControllerList?.items ?? [],
      replicaSets: replicaSetList?.items ?? [],
      statefulSets: statefulSetList?.items ?? [],
    };
    const storageState: SchedulerStorageState = {
      claimsByKey: new Map(claims.flatMap((claim) => {
        const key = claimObjectKey(claim);
        return key === undefined ? [] : [[key, claim] as const];
      })),
      volumesByName: new Map(volumes.flatMap((volume) => {
        const name = objectName(volume);
        return name === undefined ? [] : [[name, volume] as const];
      })),
      storageClassesByName: new Map(storageClasses.flatMap((storageClass) => {
        const name = objectName(storageClass);
        return name === undefined ? [] : [[name, storageClass] as const];
      })),
      csiDriversByName: new Map(csiDrivers.flatMap((driver) => {
        const name = objectName(driver);
        return name === undefined ? [] : [[name, driver] as const];
      })),
      csiNodesByName: new Map((csiNodeList?.items ?? []).flatMap((node) => {
        const name = objectName(node);
        return name === undefined ? [] : [[name, node] as const];
      })),
      volumeAttachments: attachmentList?.items ?? [],
      capacities: storageCapacities,
      assumedVolumeClaims: new Map(),
    };
    const dynamicResourceState = await this.dynamicResourceAllocator.listState(nodes);
    const usage = this.assignedUsageFor(pods, nodes);
    const usedHostPortsByNode = new Map<string, HostPortReservation[]>();
    for (const pod of pods) {
      const nodeName = record(pod.spec)?.nodeName;
      if (typeof nodeName !== "string") continue;
      const podHostPorts = this.hostPorts(pod);
      if (podHostPorts.length > 0) {
        const used = usedHostPortsByNode.get(nodeName) ?? [];
        used.push(...podHostPorts);
        usedHostPortsByNode.set(nodeName, used);
      }
    }

    const groupResource = this.genericWorkload
      ? this.registry.getByPlural("podgroups", "scheduling.k8s.io", "v1beta1") : undefined;
    const groups = groupResource === undefined ? [] : (await this.store.list(groupResource)).items;
    const groupsByKey = new Map(groups.flatMap((group) => {
      const key = groupKey(group);
      return key === undefined ? [] : [[key, group] as const];
    }));
    const compositeResource = this.compositePodGroup
      ? this.registry.getByPlural("compositepodgroups", "scheduling.k8s.io", "v1alpha3") : undefined;
    const composites = compositeResource === undefined ? [] : (await this.store.list(compositeResource)).items;
    const compositesByKey = new Map(composites.flatMap((group) => {
      const key = groupKey(group);
      return key === undefined ? [] : [[key, group] as const];
    }));
    const rootForGroup = (group: KubernetesObject): KubernetesObject | undefined => {
      if (!this.compositePodGroup) return group;
      const seen = new Set<string>();
      let current = group;
      for (let depth = 0; depth < 5; depth++) {
        if (current.metadata.deletionTimestamp !== undefined) return undefined;
        const parent = parentGroupKey(current);
        if (parent === undefined) return current;
        if (seen.has(parent)) return undefined;
        seen.add(parent);
        const next = compositesByKey.get(parent);
        if (next === undefined) return undefined;
        current = next;
      }
      return undefined;
    };
    const queueObject = (pod: KubernetesObject): KubernetesObject => {
      if (typeof record(pod.spec)?.nodeName === "string") return pod;
      const group = groupsByKey.get(schedulingGroupKey(pod) ?? "");
      return group === undefined ? pod : rootForGroup(group) ?? group;
    };
    const queuedPods = [...pendingPods, ...deferredPods]
      .sort((left, right) => comparePendingPods(queueObject(left), queueObject(right)) || comparePendingPods(left, right));
    const pendingIdentities = new Set(pendingPods.map(podIdentity));
    const groupKeysByRoot = new Map<string, Set<string>>();
    for (const [key, group] of groupsByKey) {
      const root = rootForGroup(group);
      if (root === undefined) continue;
      const rootKey = root.kind + "/" + groupKey(root);
      const keys = groupKeysByRoot.get(rootKey) ?? new Set<string>();
      keys.add(key);
      groupKeysByRoot.set(rootKey, keys);
    }
    const pendingByRoot = new Map<string, KubernetesObject[]>();
    const queueKeys = new Set(queuedPods.map(podIdentity));
    for (const pod of pendingPods) {
      const group = groupsByKey.get(schedulingGroupKey(pod) ?? "");
      const root = group === undefined ? undefined : rootForGroup(group);
      if (root === undefined) continue;
      const rootKey = root.kind + "/" + groupKey(root);
      const members = pendingByRoot.get(rootKey) ?? [];
      members.push(pod);
      pendingByRoot.set(rootKey, members);
      queueKeys.add(workloadQueueKey(root));
    }
    this.backoff?.retain(queueKeys);
    this.volumeBindings.retain(pendingIdentities);
    for (const identity of this.volumeReservations.keys()) {
      if (!pendingIdentities.has(identity)) this.volumeReservations.delete(identity);
    }
    const errors: unknown[] = [];
    const processedGroups = new Set<string>();
    const snapshot: SchedulingSnapshot = {
      pods, nodes, namespaces, usage, hostPorts: usedHostPortsByNode,
      storage: storageState, dynamic: dynamicResourceState, selectors: defaultSelectorResources, groups: groupsByKey,
      composites: compositesByKey,
    };
    for (const pod of queuedPods) {
      try {
        if (typeof record(pod.spec)?.nodeName === "string") {
          const identity = podIdentity(pod);
          if (this.backoff?.ready(identity) === false) continue;
          const attempt = this.backoff?.begin(identity, snapshotVersion) ?? 0;
          try {
            await this.scheduleDeferredResize(pod, snapshot, disruptionBudgets, attempt);
          } catch (error) {
            this.backoff?.fail(identity, attempt, true);
            throw error;
          }
          continue;
        }
        const key = this.genericWorkload ? schedulingGroupKey(pod) : undefined;
        if (key !== undefined) {
          const group = groupsByKey.get(key);
          if (group === undefined || group.metadata.deletionTimestamp !== undefined) continue;
          const root = rootForGroup(group);
          if (root === undefined) continue;
          const rootKey = root.kind + "/" + groupKey(root);
          if (processedGroups.has(rootKey)) continue;
          processedGroups.add(rootKey);
          const workloadKey = workloadQueueKey(root);
          if (this.backoff?.ready(workloadKey) === false) continue;
          const attempt = this.backoff?.begin(workloadKey, snapshotVersion) ?? 0;
          const members = pendingByRoot.get(rootKey) ?? [pod];
          const rejections = new Set<string>(["WorkloadTopology"]);
          try {
            const outcome = root.kind === "CompositePodGroup"
              ? await this.scheduleComposite(root, snapshot, disruptionBudgets, rejections)
              : await this.scheduleGroup(group, members, snapshot, disruptionBudgets, rejections);
            const currentPods = new Map(snapshot.pods.map((member) => [podIdentity(member), member]));
            const remaining = members.some((member) => {
              const current = currentPods.get(podIdentity(member));
              return current !== undefined && record(current.spec)?.nodeName === undefined &&
                current.metadata.deletionTimestamp === undefined && !podIsTerminal(current);
            });
            if (remaining) {
              this.backoff?.fail(workloadKey, attempt, outcome === "retry", {
                pod, plugins: rejections, groupKeys: groupKeysByRoot.get(rootKey) ?? new Set([key]),
              });
            } else this.backoff?.forget(workloadKey);
          } catch (error) {
            this.backoff?.fail(workloadKey, attempt, true);
            throw error;
          }
          continue;
        }
        const identity = podIdentity(pod);
        if (this.backoff !== undefined && !this.backoff.ready(identity)) continue;
        const attempt = this.backoff?.begin(identity, snapshotVersion) ?? 0;
        try {
          await this.schedulePod(pod, snapshot, disruptionBudgets, attempt);
        } catch (error) {
          this.backoff?.fail(identity, attempt, true);
          throw error;
        }
      } catch (error) {
        errors.push(error);
      }
    }
    if (errors.length > 0) throw new AggregateError(errors, "Pod scheduling failed");
  }

  private workloadTree(root: KubernetesObject, snapshot: SchedulingSnapshot): WorkloadTree | undefined {
    const rootSpec = record(root.spec) ?? {};
    const workload = stringValue(record(rootSpec.workloadRef)?.workloadName);
    if (workload === undefined) return undefined;
    const priority = workloadPriority(root);
    const preemption = stringValue(rootSpec.preemptionPolicy) ?? "PreemptLowerPriority";
    let memberPreemption: string | undefined = this.podGroupPreemptionPolicy ? preemption : undefined;
    const visited = new Set<string>();
    const visit = (object: KubernetesObject, depth: number): WorkloadTree | undefined => {
      const key = groupKey(object), spec = record(object.spec) ?? {};
      const identity = object.kind + "/" + key;
      if (key === undefined || depth > 5 || visited.has(identity) || object.metadata.deletionTimestamp !== undefined ||
        stringValue(record(spec.workloadRef)?.workloadName) !== workload || workloadPriority(object) !== priority ||
        this.podGroupPreemptionPolicy && (stringValue(spec.preemptionPolicy) ?? "PreemptLowerPriority") !== preemption) return undefined;
      visited.add(identity);
      const policy = record(spec.schedulingPolicy);
      const gang = record(policy?.gang), basic = record(policy?.basic);
      const minimum = object.kind === "CompositePodGroup" ? gang?.minGroupCount : gang?.minCount;
      if ((gang === undefined) === (basic === undefined) ||
        gang !== undefined && (typeof minimum !== "number" || !Number.isSafeInteger(minimum) || minimum < 1)) return undefined;
      if (object.kind === "PodGroup") {
        const members = snapshot.pods.filter((pod) => schedulingGroupKey(pod) === key &&
          pod.metadata.deletionTimestamp === undefined && !podIsTerminal(pod));
        for (const pod of members) {
          const policy = stringValue(record(pod.spec)?.preemptionPolicy) ?? "PreemptLowerPriority";
          if (!this.handles(pod) || podPriority(pod) !== priority || memberPreemption !== undefined && policy !== memberPreemption) return undefined;
          memberPreemption = policy;
        }
        return { object, children: [] };
      }
      const children: WorkloadTree[] = [];
      const objects = [...snapshot.composites.values(), ...snapshot.groups.values()]
        .filter((child) => parentGroupKey(child) === key && child.metadata.deletionTimestamp === undefined)
        .sort(comparePendingPods);
      for (const child of objects) {
        const childSpec = record(child.spec) ?? {};
        if (gang !== undefined && record(record(childSpec.schedulingPolicy)?.gang) === undefined ||
          record(spec.disruptionMode)?.all !== undefined && record(childSpec.disruptionMode)?.all === undefined) return undefined;
        const subtree = visit(child, depth + 1);
        if (subtree === undefined) return undefined;
        children.push(subtree);
      }
      return { object, children };
    };
    return visit(root, 1);
  }

  private async planWorkload(
    tree: WorkloadTree, snapshot: SchedulingSnapshot, allowedNodes?: Set<string>, rejections?: Set<string>,
  ): Promise<WorkloadPlan> {
    const groupIds = new Set<string>();
    const collect = (node: WorkloadTree): void => {
      if (node.object.kind === "PodGroup") groupIds.add(groupKey(node.object) ?? "");
      else node.children.forEach(collect);
    };
    collect(tree);
    const profile = this.profileForGroups(snapshot, groupIds);
    const options: Array<PlacementOption & { snapshot: SchedulingSnapshot }> = [];
    for (const domain of this.topologyDomains(tree.object, snapshot, groupIds, allowedNodes)) {
      let assumed = copySchedulingSnapshot(snapshot);
      const placements: WorkloadPlan["placements"] = [];
      const policy = record(record(tree.object.spec)?.schedulingPolicy);
      const gang = record(policy?.gang);
      let satisfied: boolean;
      if (tree.object.kind === "PodGroup") {
        const key = groupKey(tree.object);
        const members = assumed.pods.filter((pod) => schedulingGroupKey(pod) === key &&
          pod.metadata.deletionTimestamp === undefined && !podIsTerminal(pod));
        const scheduled = members.filter((pod) => typeof record(pod.spec)?.nodeName === "string").length;
        const pending = members.filter((pod) => {
          const spec = record(pod.spec) ?? {};
          return spec.nodeName === undefined && this.schedulingGatesAllow(pod);
        }).sort(comparePendingPods);
        const minimum = this.gangEnabled(profile) ? gang?.minCount ?? 1 : 1;
        for (const pod of pending) {
          const waitingNode = this.volumeBindings.nodeFor(podIdentity(pod));
          const candidate = (await this.candidatesForPod(pod, assumed.pods, assumed.nodes, assumed.namespaces,
            assumed.usage, assumed.hostPorts, assumed.storage, assumed.dynamic, assumed.selectors, true, domain, rejections))
            .find((node) => (domain === undefined || domain.has(node.name)) &&
              (waitingNode === undefined || node.name === waitingNode));
          if (candidate === undefined) continue;
          placements.push({ pod, candidate });
          this.assumePlacement(assumed, pod, candidate);
        }
        satisfied = typeof minimum === "number" && scheduled + placements.length >= minimum;
      } else {
        let count = 0;
        for (const child of tree.children) {
          const plan = await this.planWorkload(child, assumed, domain, rejections);
          if (!plan.satisfied) continue;
          count++;
          assumed = plan.snapshot;
          placements.push(...plan.placements);
        }
        const minimum = this.gangEnabled(profile) ? gang?.minGroupCount ?? 1 : 1;
        satisfied = typeof minimum === "number" && count >= minimum;
      }
      if (!satisfied) continue;
      options.push({ domain, placements, snapshot: assumed });
    }
    const best = options[this.bestPlacement(options, snapshot, groupIds, profile)];
    return best === undefined ? { satisfied: false, snapshot, placements: [] } :
      { satisfied: true, snapshot: best.snapshot, placements: best.placements };
  }

  private async scheduleComposite(
    root: KubernetesObject, snapshot: SchedulingSnapshot, disruptionBudgets: KubernetesObject[], rejections: Set<string>,
  ): Promise<"wait" | "retry"> {
    const tree = this.workloadTree(root, snapshot);
    if (tree === undefined) return "wait";
    const groupIds = new Set<string>();
    const collect = (node: WorkloadTree): void => {
      if (node.object.kind === "PodGroup") groupIds.add(groupKey(node.object) ?? "");
      else node.children.forEach(collect);
    };
    collect(tree);
    const pending = snapshot.pods.filter((pod) => groupIds.has(schedulingGroupKey(pod) ?? "") &&
      record(pod.spec)?.nodeName === undefined && pod.metadata.deletionTimestamp === undefined && !podIsTerminal(pod) &&
      this.schedulingGatesAllow(pod));
    const planning = this.withVolumeReservations(snapshot, new Set(pending.map(podIdentity)));
    for (const pod of pending) {
      if (await this.dynamicResourceAllocator.cleanupStaleExtendedResourceClaim(pod, snapshot.dynamic)) return "retry";
    }
    const plan = await this.planWorkload(tree, planning, undefined, rejections);
    if (!plan.satisfied) {
      if (pending.some((pod) => this.volumeBindings.nodeFor(podIdentity(pod)) !== undefined)) return "retry";
      await this.preemptForWorkload(root, pending, 1, 0, planning, disruptionBudgets,
        async (state) => (await this.planWorkload(tree, state)).satisfied);
      return "wait";
    }
    if (plan.placements.length === 0 && pending.length > 0) {
      await this.preemptForWorkload(root, pending, 1, 0, planning, disruptionBudgets, async (state) => {
        const candidate = await this.planWorkload(tree, state);
        return candidate.satisfied && candidate.placements.length > 0;
      });
      return "wait";
    }
    const ready: WorkloadPlan["placements"] = [];
    for (const placement of plan.placements) {
      if (await this.bind(placement.pod, placement.candidate, snapshot.usage, snapshot.storage, snapshot.dynamic, true)) ready.push(placement);
    }
    if (ready.length !== plan.placements.length) return "retry";
    for (const { pod, candidate } of ready) {
      if (!await this.bindCandidate(pod, candidate, snapshot)) return "retry";
    }
    for (const key of groupIds) {
      const group = snapshot.groups.get(key);
      if (group === undefined) continue;
      const gang = record(record(record(group.spec)?.schedulingPolicy)?.gang);
      const minimum = gang?.minCount ?? 1;
      const count = snapshot.pods.filter((pod) => schedulingGroupKey(pod) === key &&
        typeof record(pod.spec)?.nodeName === "string" && pod.metadata.deletionTimestamp === undefined && !podIsTerminal(pod)).length;
      if (typeof minimum === "number" && count >= minimum) {
        await this.groupCondition(group, true, "Scheduled", "The PodGroup scheduling requirement has been satisfied");
      }
    }
    return "wait";
  }

  private async scheduleGroup(
    group: KubernetesObject,
    pending: KubernetesObject[],
    snapshot: SchedulingSnapshot,
    disruptionBudgets: KubernetesObject[],
    rejections: Set<string>,
  ): Promise<"wait" | "retry"> {
    const planning = this.withVolumeReservations(snapshot, new Set(pending.map(podIdentity)));
    const key = groupKey(group);
    const policy = record(record(group.spec)?.schedulingPolicy);
    const gang = record(policy?.gang);
    const profile = pending[0] === undefined ? this.profileForGroups(snapshot, new Set([key ?? ""])) : this.profileFor(pending[0]);
    const minCount = !this.gangEnabled(profile) || gang === undefined && record(policy?.basic) !== undefined ? 1 : gang?.minCount;
    const members = snapshot.pods.filter((pod) => schedulingGroupKey(pod) === key &&
      pod.metadata.deletionTimestamp === undefined && !podIsTerminal(pod));
    const priorities = new Set(members.map(podPriority));
    const preemptionPolicies = new Set(members.map((pod) => stringValue(record(pod.spec)?.preemptionPolicy) ?? "PreemptLowerPriority"));
    if (typeof minCount !== "number" || !Number.isSafeInteger(minCount) || minCount < 1 ||
      priorities.size > 1 || members.some((pod) => podPriority(pod) !== workloadPriority(group)) || preemptionPolicies.size > 1 ||
      this.podGroupPreemptionPolicy && members.some((pod) =>
        (stringValue(record(pod.spec)?.preemptionPolicy) ?? "PreemptLowerPriority") !==
        (stringValue(record(group.spec)?.preemptionPolicy) ?? "PreemptLowerPriority")) ||
      members.some((pod) => !this.handles(pod)) ||
      new Set(members.map((pod) => stringValue(record(pod.spec)?.schedulerName) ?? "default-scheduler")).size > 1) {
      await this.groupCondition(group, false, "SchedulerError", "The PodGroup has an invalid scheduling policy or conflicting Pod scheduling settings");
      return "wait";
    }
    if (members.length < minCount) return "wait";
    const scheduled = members.filter((pod) => typeof record(pod.spec)?.nodeName === "string").length;
    for (const pod of pending) {
      if (await this.dynamicResourceAllocator.cleanupStaleExtendedResourceClaim(pod, snapshot.dynamic)) return "retry";
    }
    const placements = await this.planGroup(pending, planning, group, undefined, rejections);
    if (scheduled + placements.length < minCount) {
      if (pending.some((pod) => this.volumeBindings.nodeFor(podIdentity(pod)) !== undefined)) return "retry";
      await this.groupCondition(group, false, "Unschedulable", "The PodGroup cannot meet its minimum count with available placements");
      await this.preemptForWorkload(group, pending, minCount, scheduled, planning, disruptionBudgets);
      return "wait";
    }
    if (placements.length === 0 && pending.length > 0 && scheduled >= minCount) {
      await this.preemptForWorkload(group, pending, minCount, scheduled, planning, disruptionBudgets,
        async (state) => (await this.planGroup(pending, state, group)).length > 0);
      return "wait";
    }
    const ready: typeof placements = [];
    for (const { pod, candidate } of placements) {
      if (await this.bind(pod, candidate, snapshot.usage, snapshot.storage, snapshot.dynamic, true)) ready.push({ pod, candidate });
    }
    if (scheduled + ready.length < minCount) return "retry";
    let bound = scheduled;
    for (const { pod, candidate } of ready) {
      if (await this.bindCandidate(pod, candidate, snapshot)) bound++;
      else return "retry";
    }
    if (bound >= minCount) await this.groupCondition(group, true, "Scheduled", "The PodGroup scheduling requirement has been satisfied");
    return ready.length === placements.length ? "wait" : "retry";
  }

  private async planGroup(
    pending: KubernetesObject[],
    snapshot: SchedulingSnapshot,
    group?: KubernetesObject,
    allowedNodes?: Set<string>,
    rejections?: Set<string>,
  ): Promise<Array<{ pod: KubernetesObject; candidate: CandidateNode }>> {
    const groupIds = new Set(group === undefined ? [] : [groupKey(group) ?? ""]);
    const profile = pending[0] === undefined ? this.profileForGroups(snapshot, groupIds) : this.profileFor(pending[0]);
    let options: Array<{ domain: Set<string> | undefined; placements: Array<{ pod: KubernetesObject; candidate: CandidateNode }> }> = [];
    for (const domain of this.topologyDomains(group, snapshot, groupIds, allowedNodes)) {
      options.push({ domain, placements: await this.planWithinNodes(pending, snapshot, domain, rejections) });
    }
    const minimum = record(record(record(group?.spec)?.schedulingPolicy)?.gang)?.minCount;
    if (this.gangEnabled(profile) && typeof minimum === "number") {
      const scheduled = snapshot.pods.filter((pod) => groupIds.has(schedulingGroupKey(pod) ?? "") &&
        typeof record(pod.spec)?.nodeName === "string" && !podIsTerminal(pod)).length;
      options = options.filter((option) => scheduled + option.placements.length >= minimum);
    }
    return options[this.bestPlacement(options, snapshot, groupIds, profile)]?.placements ?? [];
  }

  private topologyDomains(
    group: KubernetesObject | undefined,
    snapshot: SchedulingSnapshot,
    groupIds: Set<string>,
    allowedNodes?: Set<string>,
  ): Array<Set<string> | undefined> {
    const profile = this.profileForGroups(snapshot, groupIds);
    const topology = this.topologyAwareWorkloadScheduling && pluginEnabled(profile?.plugins, "placementGenerate", "TopologyPlacementGenerator")
      ? record(record(group?.spec)?.schedulingConstraints)?.topology : undefined;
    const key = Array.isArray(topology) ? stringValue(record(topology[0])?.key) : undefined;
    if (key === undefined) return [allowedNodes];
    const existing = new Set<string>();
    for (const pod of snapshot.pods) {
      const nodeName = stringValue(record(pod.spec)?.nodeName);
      if (nodeName === undefined || !groupIds.has(schedulingGroupKey(pod) ?? "") || podIsTerminal(pod)) continue;
      const node = snapshot.nodes.find((item) => objectName(item) === nodeName);
      const value = node === undefined ? undefined : labelsFor(node)[key];
      if (value === undefined) return [];
      existing.add(value);
    }
    if (existing.size > 1) return [];
    const domains = new Map<string, Set<string>>();
    for (const node of snapshot.nodes) {
      const name = objectName(node), value = labelsFor(node)[key];
      if (name === undefined || value === undefined || (allowedNodes !== undefined && !allowedNodes.has(name)) ||
        (existing.size > 0 && !existing.has(value))) continue;
      const domain = domains.get(value) ?? new Set<string>();
      domain.add(name);
      domains.set(value, domain);
    }
    return [...domains.values()];
  }

  private profileForGroups(snapshot: SchedulingSnapshot, groups: Set<string>): SchedulerProfile | undefined {
    const pod = snapshot.pods.find((item) => groups.has(schedulingGroupKey(item) ?? "") && this.handles(item));
    return pod === undefined ? undefined : this.profileFor(pod);
  }

  private gangEnabled(profile: SchedulerProfile | undefined): boolean {
    return pluginEnabled(profile?.plugins, "preEnqueue", "GangScheduling") ||
      pluginEnabled(profile?.plugins, "permit", "GangScheduling");
  }

  private bestPlacement(
    options: PlacementOption[], snapshot: SchedulingSnapshot, groups: Set<string>, profile: SchedulerProfile | undefined,
  ): number {
    if (options.length < 2 || !this.topologyAwareWorkloadScheduling) return 0;
    const plugins = profile?.plugins?.placementScore ?? [];
    const scheduled = snapshot.pods.filter((pod) => groups.has(schedulingGroupKey(pod) ?? "") &&
      typeof record(pod.spec)?.nodeName === "string" && !podIsTerminal(pod)).length;
    const maxCount = options.reduce((max, option) => Math.max(max, scheduled + option.placements.length), 0);
    let best = 0;
    let highest = -Infinity;
    options.forEach((option, index) => {
      let score = 0;
      for (const plugin of plugins) {
        const weight = plugin.weight || 1;
        if (plugin.name === "PodGroupPodsCount" && maxCount > 0) {
          score += weight * Math.floor((scheduled + option.placements.length) * 100 / maxCount);
        } else if (plugin.name === "NodeResourcesFit" && profile !== undefined) {
          score += weight * this.placementResourceScore(option, snapshot, profile);
        }
      }
      if (score > highest) {
        highest = score;
        best = index;
      }
    });
    return best;
  }

  private placementResourceScore(option: PlacementOption, snapshot: SchedulingSnapshot, profile: SchedulerProfile): number {
    const requested: ResourceVector = new Map();
    for (const { pod } of option.placements) addResources(requested, this.requestsForScoring(pod));
    const allocated: ResourceVector = new Map();
    const capacity: ResourceVector = new Map();
    const nodes = new Set<string>();
    for (const node of snapshot.nodes) {
      const name = objectName(node);
      if (name === undefined || option.domain !== undefined && !option.domain.has(name)) continue;
      nodes.add(name);
      addResources(capacity, this.nodeCapacityFor(node));
      addResources(allocated, snapshot.usage.get(name) ?? new Map());
    }
    for (const resource of ["cpu", "memory"]) allocated.set(resource, 0n);
    const scoringUsage = this.scoringUsageFor(snapshot.pods);
    for (const node of nodes) {
      const usage = scoringUsage.get(node);
      for (const resource of ["cpu", "memory"]) {
        allocated.set(resource, (allocated.get(resource) ?? 0n) + (usage?.get(resource) ?? 0n));
      }
    }
    let total = 0;
    let weights = 0;
    for (const resource of profile.resourceScoring?.resources ?? [{ name: "cpu", weight: 1 }, { name: "memory", weight: 1 }]) {
      const maximum = capacity.get(resource.name) ?? 0n;
      const incoming = requested.get(resource.name) ?? 0n;
      if (maximum === 0n || resource.name === "pods" ||
        !["cpu", "memory", "ephemeral-storage"].includes(resource.name) && incoming === 0n) continue;
      const used = (allocated.get(resource.name) ?? 0n) + incoming;
      total += Number((used > maximum ? maximum : used) * 100n / maximum) * resource.weight;
      weights += resource.weight;
    }
    return weights === 0 ? 0 : Math.floor(total / weights);
  }

  private async planWithinNodes(
    pending: KubernetesObject[],
    snapshot: SchedulingSnapshot,
    allowedNodes?: Set<string>,
    rejections?: Set<string>,
  ): Promise<Array<{ pod: KubernetesObject; candidate: CandidateNode }>> {
    const assumed = copySchedulingSnapshot(snapshot);
    const placements: Array<{ pod: KubernetesObject; candidate: CandidateNode }> = [];
    for (const pod of pending) {
      const waitingNode = this.volumeBindings.nodeFor(podIdentity(pod));
      const candidate = (await this.candidatesForPod(
        pod, assumed.pods, assumed.nodes, assumed.namespaces, assumed.usage, assumed.hostPorts,
        assumed.storage, assumed.dynamic, assumed.selectors, true, allowedNodes, rejections,
      )).find((node) => (allowedNodes === undefined || allowedNodes.has(node.name)) &&
        (waitingNode === undefined || node.name === waitingNode));
      if (candidate === undefined) continue;
      placements.push({ pod, candidate });
      this.assumePlacement(assumed, pod, candidate);
    }
    return placements;
  }

  private withVolumeReservations(snapshot: SchedulingSnapshot, excluded: Set<string>): SchedulingSnapshot {
    if (this.volumeReservations.size === 0) return snapshot;
    const pods = new Map(snapshot.pods.map((pod) => [podIdentity(pod), pod]));
    const nodes = new Map(snapshot.nodes.flatMap((node) => {
      const name = objectName(node);
      return name === undefined ? [] : [[name, node] as const];
    }));
    let planning: SchedulingSnapshot | undefined;
    for (const [identity, reservation] of this.volumeReservations) {
      const pod = pods.get(identity);
      const node = nodes.get(reservation.candidate.name);
      if (pod === undefined || node === undefined || this.volumeBindings.nodeFor(identity) !== reservation.candidate.name ||
        !nodeMatchesPod(pod, node, this.registry.taintTolerationComparisonOperators, this.profileFor(pod))) {
        this.volumeReservations.delete(identity);
        this.volumeBindings.finish(identity);
        continue;
      }
      if (excluded.has(identity)) continue;
      planning ??= copySchedulingSnapshot(snapshot);
      this.assumePlacement(planning, pod, reservation.candidate);
    }
    return planning ?? snapshot;
  }

  private assumePlacement(assumed: SchedulingSnapshot, pod: KubernetesObject, candidate: CandidateNode): void {
      const assumedPod = { ...pod, spec: { ...pod.spec, nodeName: candidate.name } };
      const index = assumed.pods.findIndex((item) => podIdentity(item) === podIdentity(pod));
      this.updatePodIndexes(assumed.pods, index < 0 ? undefined : assumed.pods[index], assumedPod, index < 0 ? undefined : index);
      if (index >= 0) assumed.pods[index] = assumedPod;
      else assumed.pods.push(assumedPod);
      const usage = assumed.usage.get(candidate.name) ?? new Map();
      addResources(usage, candidate.requested);
      assumed.usage.set(candidate.name, usage);
      const ports = assumed.hostPorts.get(candidate.name) ?? [];
      ports.push(...this.hostPorts(pod));
      assumed.hostPorts.set(candidate.name, ports);
      const plugins = this.profileFor(pod).plugins;
      const reserveVolumes = pluginEnabled(plugins, "reserve", "VolumeBinding");
      for (const binding of reserveVolumes ? candidate.staticBindings : []) {
        const volumeName = objectName(binding.volume), claimKey = claimObjectKey(binding.claim);
        if (volumeName !== undefined && claimKey !== undefined) assumed.storage.assumedVolumeClaims.set(volumeName, claimKey);
      }
      for (const claim of reserveVolumes ? candidate.storageClaims : []) {
        const claimKey = claimObjectKey(claim);
        if (claimKey === undefined || candidate.staticBindings.some((binding) => claimObjectKey(binding.claim) === claimKey)) continue;
        const latest = assumed.storage.claimsByKey.get(claimKey) ?? claim;
        if (volumeClaimFullyBound(latest)) continue;
        const copy = structuredClone(latest);
        copy.metadata.annotations = { ...copy.metadata.annotations, "volume.kubernetes.io/selected-node": candidate.name };
        assumed.storage.claimsByKey.set(claimKey, copy);
        volumeStorageChanged(assumed.storage);
      }
      for (const plan of pluginEnabled(plugins, "reserve", "DynamicResources") ? candidate.dynamicResourceClaims : []) {
        if (plan.allocation === undefined) continue;
        const copy = structuredClone(plan.claim);
        copy.status = { ...copy.status, allocation: structuredClone(plan.allocation) };
        const claimKey = plan.generatedExtendedResourceClaim === true ? "__assumed__/" + podIdentity(pod) :
          (copy.metadata.namespace ?? "default") + "/" + String(copy.metadata.name);
        assumed.dynamic.claimsByKey.set(claimKey, copy);
      }
  }

  private withoutPods(snapshot: SchedulingSnapshot, removed: Set<string>): SchedulingSnapshot {
    const result = copySchedulingSnapshot(snapshot, true);
    result.pods = result.pods.filter((pod) => !removed.has(podIdentity(pod)));
    for (const pod of result.pods) {
      const nodeName = stringValue(record(pod.spec)?.nodeName);
      if (nodeName === undefined) continue;
      const ports = result.hostPorts.get(nodeName) ?? [];
      ports.push(...this.hostPorts(pod));
      result.hostPorts.set(nodeName, ports);
      if (podIsTerminal(pod)) continue;
      const usage = result.usage.get(nodeName) ?? new Map();
      const requested = this.schedulingRequests(pod);
      requested.set("pods", 1n);
      addResources(usage, requested);
      result.usage.set(nodeName, usage);
    }
    return result;
  }

  private effectivePodPriority(pod: KubernetesObject, snapshot: SchedulingSnapshot): number {
    const key = this.genericWorkload ? schedulingGroupKey(pod) : undefined;
    const group = key === undefined ? undefined : snapshot.groups.get(key);
    const root = group === undefined ? undefined : workloadDisruptionUnit(group, snapshot.composites)?.root;
    return root === undefined ? podPriority(pod) : workloadPriority(root);
  }

  private preemptionUnits(
    snapshot: SchedulingSnapshot, priority: number, preemptor?: KubernetesObject,
  ): PreemptionUnit[] {
    const units: PreemptionUnit[] = [];
    const allGroups = new Map<string, PreemptionUnit>();
    const protectedGroups = new Set<PreemptionUnit>();
    const now = Date.now();
    for (const pod of snapshot.pods) {
      if (typeof record(pod.spec)?.nodeName !== "string" || pod.metadata.deletionTimestamp !== undefined || podIsTerminal(pod)) continue;
      const key = this.genericWorkload ? schedulingGroupKey(pod) : undefined;
      const group = key === undefined ? undefined : snapshot.groups.get(key);
      const hierarchy = group === undefined ? undefined : workloadDisruptionUnit(group, snapshot.composites);
      if (group !== undefined && hierarchy === undefined) continue;
      const root = hierarchy?.root;
      if (preemptor !== undefined && (key !== undefined && preemptor.kind === "PodGroup" && key === groupKey(preemptor) ||
        root !== undefined && root.kind === preemptor.kind && groupKey(root) === groupKey(preemptor))) continue;
      const victimPriority = root === undefined ? podPriority(pod) : workloadPriority(root);
      if (victimPriority >= priority) continue;
      const all = hierarchy?.all;
      let unit: PreemptionUnit;
      if (all !== undefined) {
        const unitKey = all.kind + "/" + groupKey(all);
        const existing = allGroups.get(unitKey);
        if (existing === undefined) {
          unit = { pods: [], priority: victimPriority,
            type: all.kind === "CompositePodGroup" ? "CompositePodGroup" : "PodGroup", startTime: Infinity };
          allGroups.set(unitKey, unit);
          units.push(unit);
        } else unit = existing;
      } else {
        unit = { pods: [], priority: victimPriority, type: key === undefined ? "Pod" : "PodGroup", startTime: Infinity };
        units.push(unit);
      }
      unit.pods.push(pod);
      unit.startTime = Math.min(unit.startTime, podStartTime(pod, now));
      if (this.volumeReservations.has(podIdentity(pod)) || preemptor?.kind === "Pod" && podIdentity(preemptor) === podIdentity(pod)) {
        protectedGroups.add(unit);
      }
    }
    return units.filter((unit) => !protectedGroups.has(unit)).sort(comparePreemptionUnits);
  }

  private async preemptForWorkload(
    preemptor: KubernetesObject,
    pending: KubernetesObject[],
    minCount: number,
    scheduled: number,
    snapshot: SchedulingSnapshot,
    disruptionBudgets: KubernetesObject[],
    isFeasible?: (state: SchedulingSnapshot) => Promise<boolean>,
  ): Promise<void> {
    if (this.onPreemptWorkload === undefined || pending.length === 0) return;
    const preemptionPolicy = this.podGroupPreemptionPolicy ? record(preemptor.spec)?.preemptionPolicy :
      pending.some((pod) => record(pod.spec)?.preemptionPolicy === "Never") ? "Never" : "PreemptLowerPriority";
    if (preemptionPolicy === "Never") return;
    const first = pending[0];
    if (first !== undefined && !pluginEnabled(this.profileFor(first).plugins,
      preemptor.kind === "Pod" ? "postFilter" : "podGroupPostFilter", "DefaultPreemption")) return;
    const priority = workloadPriority(preemptor);
    const assigned = snapshot.pods.filter((pod) => typeof record(pod.spec)?.nodeName === "string" && !podIsTerminal(pod));
    const terminating = new Set(assigned.filter((pod) => pod.metadata.deletionTimestamp !== undefined).map(podIdentity));
    const feasible = async (removed: Set<string>): Promise<boolean> => {
      const state = this.withoutPods(snapshot, removed);
      return isFeasible === undefined
        ? scheduled + (await this.planGroup(pending, state, preemptor.kind === "PodGroup" ? preemptor : undefined)).length >= minCount
        : isFeasible(state);
    };
    if (terminating.size > 0 && await feasible(terminating)) return;
    const units = this.preemptionUnits(snapshot, priority, preemptor);
    if (units.length === 0) return;
    const removed = new Set(units.flatMap((unit) => unit.pods.map(podIdentity)));
    if (!await feasible(removed)) return;
    const violations = pdbViolationsByVictim(units.flatMap((unit) => unit.pods), disruptionBudgets);
    const violates = (unit: PreemptionUnit): number => Number(unit.pods.some((pod) => violations.has(podIdentity(pod))));
    units.sort((left, right) => violates(right) - violates(left) || comparePreemptionUnits(left, right));
    for (const unit of units) {
      const identities = unit.pods.map(podIdentity);
      for (const identity of identities) removed.delete(identity);
      if (!await feasible(removed)) for (const identity of identities) removed.add(identity);
    }
    let victims = assigned.filter((pod) => removed.has(podIdentity(pod)));
    if (this.extenders.configured && first !== undefined && victims.length > 0) {
      const byNode = new Map<string, ExtenderVictims>();
      for (const victim of victims) {
        const node = stringValue(victim.spec?.nodeName);
        if (node === undefined) return;
        const entry = byNode.get(node) ?? { victims: [], pdbViolations: 0 };
        entry.victims.push(victim);
        entry.pdbViolations += violations.get(podIdentity(victim)) ?? 0;
        byNode.set(node, entry);
      }
      const filtered = await this.extenders.preempt(first, byNode, assigned);
      victims = [...filtered.values()].flatMap((entry) => entry.victims);
      const selected = new Set(victims.map(podIdentity));
      if (units.some((unit) => unit.pods.some((pod) => selected.has(podIdentity(pod))) &&
        unit.pods.some((pod) => !selected.has(podIdentity(pod)))) ||
        victims.some((pod) => !units.some((unit) => unit.pods.some((member) => podIdentity(member) === podIdentity(pod)))) ||
        !await feasible(selected)) return;
    }
    if (victims.length > 0) await this.onPreemptWorkload(structuredClone(preemptor), structuredClone(victims));
  }

  private async groupCondition(group: KubernetesObject, scheduled: boolean, reason: string, message: string): Promise<void> {
    const resource = this.registry.getByPlural("podgroups", "scheduling.k8s.io", "v1beta1");
    const name = objectName(group);
    if (resource === undefined || name === undefined) return;
    const latest = await this.store.get(resource, group.metadata.namespace, name);
    if (latest === undefined || latest.metadata.uid !== group.metadata.uid) return;
    const conditions = Array.isArray(latest.status?.conditions) ? latest.status.conditions : [];
    const current = record(conditions.find((condition) => record(condition)?.type === "PodGroupInitiallyScheduled"));
    if (current?.status === "True") return;
    const status = scheduled ? "True" : "False";
    if (current?.status === status && current.reason === reason && current.message === message) return;
    const condition = {
      type: "PodGroupInitiallyScheduled", status, reason, message,
      lastTransitionTime: current?.status === status && typeof current.lastTransitionTime === "string"
        ? current.lastTransitionTime : new Date().toISOString(),
      ...(typeof latest.metadata.generation === "number" ? { observedGeneration: latest.metadata.generation } : {}),
    };
    const updated = structuredClone(latest);
    updated.status = { ...updated.status, conditions: [
      ...conditions.filter((item) => record(item)?.type !== condition.type), condition,
    ] };
    await this.store.update(resource, updated, latest.metadata.resourceVersion);
  }

  private async candidatesForPod(
    pod: KubernetesObject,
    pods: KubernetesObject[],
    nodes: KubernetesObject[],
    namespaces: KubernetesObject[],
    usage: Map<string, ResourceVector>,
    usedHostPortsByNode: Map<string, HostPortReservation[]>,
    storageState: SchedulerStorageState,
    dynamicResourceState: DynamicResourceAllocationState,
    defaultSelectorResources: TopologySpreadDefaultSelectorResources,
    allCandidates = false,
    allowedNodes?: Set<string>,
    rejections?: Set<string>,
    failureCounts?: Map<string, number>,
  ): Promise<CandidateNode[]> {
    const reject = (plugin: string, count = 1, reason = schedulerFailureReason(plugin)): void => {
      rejections?.add(plugin);
      if (failureCounts !== undefined && count > 0) failureCounts.set(reason, (failureCounts.get(reason) ?? 0) + count);
    };
    this.extenderFailures.delete(pod);
    const requested = this.schedulingRequests(pod);
    const podSpec = record(pod.spec) ?? {};
    const profile = this.profileFor(pod);
    const pluginNames = new Map<Parameters<typeof pluginEnabled>[1], Set<string>>();
    const enabled = (point: Parameters<typeof pluginEnabled>[1], name: string): boolean => {
      if (profile.plugins === undefined) return true;
      let names = pluginNames.get(point);
      if (names === undefined) {
        names = new Set(profile.plugins[point].map((plugin) => plugin.name));
        pluginNames.set(point, names);
      }
      return names.has(name);
    };
    const checkResources = enabled("filter", "NodeResourcesFit");
    const requiredFeatures = profile.nodeDeclaredFeatures !== false && enabled("filter", "NodeDeclaredFeatures")
      ? requiredNodeFeatures(pod) : [];
    this.requirePluginCycleState(profile, pod, requiredFeatures);
    const volumeFilters = {
      binding: enabled("preFilter", "VolumeBinding"),
      restrictions: enabled("preFilter", "VolumeRestrictions"),
      zone: enabled("preFilter", "VolumeZone") || enabled("filter", "VolumeZone"),
    };
    if (!volumePreFilterAllows(pod, storageState, volumeFilters)) {
      if (rejections !== undefined) {
        if (volumeFilters.binding && !volumePreFilterAllows(pod, storageState, { binding: true, restrictions: false, zone: false })) {
          reject("VolumeBinding", nodes.length);
        }
        if (volumeFilters.restrictions && !volumePreFilterAllows(pod, storageState, { binding: false, restrictions: true, zone: false })) {
          reject("VolumeRestrictions", nodes.length);
        }
        if (volumeFilters.zone && !volumePreFilterAllows(pod, storageState, { binding: false, restrictions: false, zone: true })) {
          reject("VolumeZone", nodes.length);
        }
      }
      return [];
    }
    const scoringUsage = (profile.scoreWeights.NodeResourcesFit ?? 0) === 0 ? undefined : this.scoringUsageFor(pods);
    const emptyUsage: ResourceVector = new Map();
    const scoringRequests = (profile.scoreWeights.NodeResourcesFit ?? 0) === 0 ? requested : this.requestsForScoring(pod);
    const placementNodes = allowedNodes === undefined ? nodes : nodes.filter((node) => allowedNodes.has(objectName(node) ?? ""));
    const imageScores = (profile.scoreWeights.ImageLocality ?? 0) === 0 ? new Map<string, number>() : imageLocalityScores(pod, placementNodes);
    const topologySpreadConstraints = topologySpreadStatesForPod(pod, pods, nodes, defaultSelectorResources,
      this.registry.taintTolerationComparisonOperators, profile.defaultConstraints, this.topologyPodCountCaches,
      this.defaultTopologySelectorCaches);
    const topologyPodLabels = enabled("filter", "PodTopologySpread") &&
      topologySpreadConstraints.some((constraint) => constraint.whenUnsatisfiable === "DoNotSchedule") ? labelsFor(pod) : undefined;
    const interPodAffinityState = interPodAffinityStateForPod(pod, pods, nodes, namespaces, profile, this.podsWithAffinity(pods));
    const requestedHostPorts = this.hostPorts(pod);
    const volumeChecks = volumeChecksForPod(pod);
    let nodeVolumeRequest: NodeVolumeRequest | null | undefined;
    const volumeRequestForPod = (): NodeVolumeRequest | null => {
      if (nodeVolumeRequest === undefined) nodeVolumeRequest = nodeVolumeRequestForPod(pod, storageState);
      return nodeVolumeRequest;
    };
    let volumeRestrictions: PodVolumeRestrictions | undefined;
    let volumeIndex: VolumePodIndex | undefined;
    const indexForVolumes = (): VolumePodIndex => {
      if (volumeIndex === undefined) {
        volumeIndex = this.volumePodIndexes.get(pods);
        if (volumeIndex === undefined) {
          volumeIndex = new VolumePodIndex(pods);
          this.volumePodIndexes.set(pods, volumeIndex);
        }
      }
      return volumeIndex;
    };
    const volumePodsForNode = (name: string): readonly KubernetesObject[] => {
      if (pods.length < 128 || nodes.length < 2) return pods;
      return indexForVolumes().forNode(name);
    };
    const volumeClaimIndex = pods.length < 128 || nodes.length < 2 ? undefined : indexForVolumes;
    requested.set("pods", 1n);
    let requestedStorageClaims: KubernetesObject[] | null | undefined;
    let nominatedByNode: Map<string, KubernetesObject[]> | undefined;
    let candidates: CandidateNode[] = [];
    const orderedNodes = this.nodesInZoneOrderFor(placementNodes);
    const limit = allCandidates ? orderedNodes.length : feasibleNodeLimit(
      orderedNodes.length, profile.percentageOfNodesToScore ?? 0, Object.values(profile.scoreWeights).some((weight) => weight > 0),
    );
    const start = orderedNodes.length === 0 || allCandidates ? 0 : this.nextStartNodeIndex % orderedNodes.length;
    let processed = 0;
    for (; processed < orderedNodes.length; processed++) {
      const node = orderedNodes[(start + processed) % orderedNodes.length];
      if (node === undefined) continue;
      const name = node.metadata.name;
      if (typeof name !== "string") {
        reject("NodeName");
        continue;
      }
      const nodeFailure = nodeFilterFailure(pod, node, this.registry.taintTolerationComparisonOperators, profile, enabled, requiredFeatures);
      if (nodeFailure !== undefined) {
        reject(nodeFailure);
        continue;
      }
      if (topologyPodLabels !== undefined && !topologySpreadAllowsNode(topologyPodLabels, node, topologySpreadConstraints)) {
        reject("PodTopologySpread");
        continue;
      }
      if (enabled("filter", "InterPodAffinity") && !interPodAffinityAllowsNode(node, interPodAffinityState)) {
        reject("InterPodAffinity");
        continue;
      }
      if (enabled("filter", "NodePorts") && hostPortReservationsConflict(requestedHostPorts, usedHostPortsByNode.get(name) ?? [])) {
        reject("NodePorts");
        continue;
      }
      if (enabled("filter", "VolumeRestrictions") && volumeChecks.restrictions) {
        volumeRestrictions ??= volumeRestrictionsForPod(pod, pods, storageState, volumeClaimIndex);
        if (volumeRestrictions.exclusiveConflict || volumeRestrictions.hasInlineVolumes &&
          !volumeRestrictionsAllow(pod, name, volumePodsForNode(name), storageState, volumeRestrictions)) {
          reject("VolumeRestrictions");
          continue;
        }
      }
      if (enabled("filter", "NodeVolumeLimits") && volumeChecks.nodeLimits &&
        !nodeVolumeLimitsAllow(pod, name, pods, storageState, this.volumeLimitScaling, volumeClaimIndex, volumeRequestForPod)) {
        reject("NodeVolumeLimits");
        continue;
      }
      if (enabled("filter", "VolumeZone") && volumeChecks.zone && !volumeZoneAllows(pod, node, storageState)) {
        reject("VolumeZone");
        continue;
      }
      if (nominatedByNode === undefined) {
        nominatedByNode = this.nominatedPodsByNode(pods);
      }
      const nodeNominations = nominatedByNode.get(name);
      if (nodeNominations !== undefined) {
        const nominated = this.nominatedPodsForNode(pod, nodeNominations, name);
        if (nominated.length > 0 && !this.podFitsOnNode(pod, node, [...pods, ...nominated], nodes, namespaces,
          storageState, dynamicResourceState, defaultSelectorResources)) {
          reject("NominatedPods");
          continue;
        }
      }
      const dynamicResourceClaims = enabled("filter", "DynamicResources")
        ? this.dynamicResourceAllocator.planForNode(pod, node, dynamicResourceState) : [];
      if (dynamicResourceClaims === undefined) {
        reject("DynamicResources");
        continue;
      }
      const capacity = this.nodeCapacityFor(node);
      const nodeRequests = requestsForNode(requested, dynamicResourceClaims);
      const score = scoreNode(capacity, usage.get(name) ?? new Map(), nodeRequests, profile,
        scoringUsage?.get(name) ?? emptyUsage, scoringRequests, checkResources);
      if (score === undefined) {
        const failures: string[] = [];
        insufficientResources(capacity, usage.get(name) ?? emptyUsage, nodeRequests, profile, checkResources, failures);
        for (const reason of failures) {
          reject("NodeResourcesFit", 1, reason);
        }
        continue;
      }
      let storagePlan: ReturnType<typeof storagePlanForNode>;
      if (enabled("filter", "VolumeBinding")) {
        if (requestedStorageClaims === undefined) requestedStorageClaims = storageClaimsForPod(pod, storageState);
        storagePlan = storagePlanForNode(node, storageState, requestedStorageClaims);
      } else {
        storagePlan = { storageClaims: [], staticBindings: [] };
      }
      if (storagePlan === undefined) {
        reject("VolumeBinding");
        continue;
      }
      candidates.push({
        object: node,
        name,
        score: 0,
        resourceScore: score,
        preferredNodeAffinityScore: preferredNodeAffinityScore(podSpec, node) +
          (profile.addedAffinity === undefined ? 0 :
            preferredNodeAffinityScore({ affinity: { nodeAffinity: profile.addedAffinity } }, node)),
        intolerablePreferNoScheduleTaints: intolerablePreferNoScheduleTaints(podSpec, node, this.registry.taintTolerationComparisonOperators),
        topologySpreadScore: 0,
        interPodAffinityScore: 0,
        balancedAllocationScore: (profile.scoreWeights.NodeResourcesBalancedAllocation ?? 0) === 0 ? 0 :
          balancedAllocationScore(usage.get(name) ?? new Map(), nodeRequests, capacity, profile.balancedResources),
        imageLocalityScore: imageScores.get(name) ?? 0,
        volumeBindingScore: enabled("score", "VolumeBinding") ? volumeBindingScore(storagePlan, node, storageState, profile) : 0,
        dynamicResourceScore: enabled("score", "DynamicResources") ? dynamicResourceScore(dynamicResourceClaims) : 0,
        tieBreaker: nodeNameHash(name + "/" + (pod.metadata.uid ?? pod.metadata.name ?? "")),
        requested: nodeRequests,
        storageClaims: storagePlan.storageClaims,
        staticBindings: storagePlan.staticBindings,
        dynamicResourceClaims,
      });
      if (candidates.length >= limit) {
        processed++;
        break;
      }
    }
    if (!allCandidates && orderedNodes.length > 0) this.nextStartNodeIndex = (start + processed) % orderedNodes.length;

    if (this.extenders.configured && candidates.length > 0) {
      const filtered = await this.extenders.filter(pod, candidates.map((candidate) => candidate.object));
      this.extenderFailures.set(pod, { unresolvable: filtered.unresolvable, reasons: filtered.reasons });
      const allowed = new Set(filtered.nodes.map((node) => node.metadata.name));
      candidates = candidates.filter((candidate) => allowed.has(candidate.name));
      if (candidates.length === 0) {
        for (const [name, reason] of filtered.reasons) reject("Extender", 1, name + ": " + reason);
        if (filtered.reasons.size === 0) reject("Extender", 1);
      }
    }
    scoreInterPodAffinityCandidates(candidates, interPodAffinityState);
    scoreTopologySpreadCandidates(candidates, topologySpreadConstraints);
    scoreCandidates(candidates, profile.scoreWeights);
    if (this.extenders.configured && candidates.length > 1) {
      const scores = await this.extenders.prioritize(pod, candidates.map((candidate) => candidate.object));
      for (const candidate of candidates) candidate.score += scores.get(candidate.name) ?? 0;
    }
    candidates.sort((left, right) =>
      right.score - left.score ||
      left.tieBreaker - right.tieBreaker ||
      left.name.localeCompare(right.name),
    );
    return candidates;
  }

  private async scheduleDeferredResize(
    pod: KubernetesObject, snapshot: SchedulingSnapshot, disruptionBudgets: KubernetesObject[], attempt: number,
  ): Promise<void> {
    const identity = podIdentity(pod);
    const nodeName = stringValue(record(pod.spec)?.nodeName);
    const node = snapshot.nodes.find((item) => objectName(item) === nodeName);
    const profile = this.profileFor(pod);
    this.backoff?.fail(identity, attempt, false, { pod, plugins: new Set(["NodeResourcesFit", "DeferredPodScheduling"]) });
    if (nodeName === undefined || node === undefined || nodeDisablesResizePreemption(node) ||
      !pluginEnabled(profile.plugins, "filter", "NodeResourcesFit") ||
      !pluginEnabled(profile.plugins, "postFilter", "DefaultPreemption") ||
      record(pod.spec)?.preemptionPolicy === "Never" || this.onPreemptResize === undefined) return;
    const planning = this.withVolumeReservations(snapshot, new Set([identity]));
    if (this.resizeFitsOnNode(pod, node, planning.pods, new Set())) return;
    if (planning.pods.some((candidate) => record(candidate.spec)?.nodeName === nodeName &&
      this.effectivePodPriority(candidate, planning) < podPriority(pod) && podTerminatingBySchedulerPreemption(candidate))) return;
    const preemption = await this.findPreemptionCandidate(pod, planning, disruptionBudgets, nodeName);
    if (preemption !== undefined) await this.onPreemptResize(structuredClone(pod), nodeName, structuredClone(preemption.victims));
  }

  private async schedulePod(
    pod: KubernetesObject,
    snapshot: SchedulingSnapshot,
    disruptionBudgets: KubernetesObject[],
    attempt: number,
  ): Promise<void> {
    const { pods, nodes, namespaces, dynamic: dynamicResourceState, selectors: defaultSelectorResources } = snapshot;
    const identity = podIdentity(pod);
    const waitingNode = this.volumeBindings.nodeFor(identity);
    if (await this.dynamicResourceAllocator.cleanupStaleExtendedResourceClaim(pod, dynamicResourceState)) {
      this.backoff?.fail(identity, attempt, true);
      return;
    }
    const planning = this.withVolumeReservations(snapshot, new Set([identity]));
    const rejections = new Set<string>();
    const failureCounts = new Map<string, number>();
    const candidates = await this.candidatesForPod(
      pod, planning.pods, nodes, namespaces, planning.usage, planning.hostPorts, planning.storage, planning.dynamic, defaultSelectorResources,
      waitingNode !== undefined, undefined, rejections, failureCounts,
    );
    if (waitingNode !== undefined && !candidates.some((candidate) => candidate.name === waitingNode)) {
      this.backoff?.fail(identity, attempt, true);
      return;
    }
    if (candidates.length === 0) {
      this.backoff?.fail(identity, attempt, false, { pod, plugins: rejections });
      await this.recordUnschedulable(pod, schedulingFailureMessage(nodes.length, failureCounts));
      const nominatedNodeName = stringValue(record(pod.status)?.nominatedNodeName);
      const preemptionPolicy = stringValue(record(pod.spec)?.preemptionPolicy);
      const hasTerminatingVictim = nominatedNodeName !== undefined && pods.some((candidate) =>
        record(candidate.spec)?.nodeName === nominatedNodeName &&
        this.effectivePodPriority(candidate, planning) < podPriority(pod) && podTerminatingBySchedulerPreemption(candidate));
      if ((this.onPreempt !== undefined || this.genericWorkload && this.onPreemptWorkload !== undefined) &&
        preemptionPolicy !== "Never" && !hasTerminatingVictim &&
        pluginEnabled(this.profileFor(pod).plugins, "postFilter", "DefaultPreemption")) {
        const preemption = await this.findPreemptionCandidate(pod, planning, disruptionBudgets);
        if (preemption !== undefined) {
          if (this.genericWorkload && this.onPreemptWorkload !== undefined) {
            await this.onPreemptWorkload(structuredClone(pod), structuredClone(preemption.victims), preemption.nodeName);
          } else if (this.onPreempt !== undefined) {
            await this.onPreempt(structuredClone(pod), preemption.nodeName, structuredClone(preemption.victims));
          }
          const podResource = this.registry.getByPlural("pods", "", "v1");
          if (podResource !== undefined) {
            const refreshedPods = await this.podSnapshots.list(podResource);
            this.affinityPods.delete(pods);
            this.scoringUsage.delete(pods);
            this.podNameIndexes.delete(pods);
            this.nominationIndexes.delete(pods);
            this.topologyPodCountCaches.delete(pods);
            this.volumePodIndexes.delete(pods);
            pods.splice(0, pods.length, ...refreshedPods);
          }
          return;
        }
        if (nominatedNodeName !== undefined) await this.clearNominatedNodeName(pod);
      }
      return;
    }
    const selected = waitingNode === undefined ? candidates[0] : candidates.find((candidate) => candidate.name === waitingNode);
    if (selected === undefined) return;
    if (await this.bindCandidate(pod, selected, snapshot)) this.backoff?.forget(identity);
    else this.backoff?.fail(identity, attempt, true);
  }

  private async bindCandidate(pod: KubernetesObject, selected: CandidateNode, snapshot: SchedulingSnapshot): Promise<boolean> {
    const { pods, usage, hostPorts, storage, dynamic } = snapshot;
    if (!await this.bind(pod, selected, usage, storage, dynamic)) return false;
    const podResource = this.registry.getByPlural("pods");
    const name = stringValue(pod.metadata.name);
    if (podResource === undefined || name === undefined) return false;
    const latestPod = await this.store.get(podResource, pod.metadata.namespace, name);
    if (latestPod === undefined || record(latestPod.spec)?.nodeName !== selected.name) return false;
    const usedHostPorts = hostPorts.get(selected.name) ?? [];
    usedHostPorts.push(...this.hostPorts(latestPod));
    hostPorts.set(selected.name, usedHostPorts);
    const namespace = stringValue(latestPod.metadata.namespace) ?? "default";
    const existingIndex = this.podNamesFor(pods).get(namespace)?.get(name) ?? -1;
    this.updatePodIndexes(pods, existingIndex < 0 ? undefined : pods[existingIndex], latestPod, existingIndex < 0 ? undefined : existingIndex);
    if (existingIndex === -1) pods.push(latestPod);
    else pods[existingIndex] = latestPod;
    return true;
  }

  private async findPreemptionCandidate(
    pod: KubernetesObject, snapshot: SchedulingSnapshot, disruptionBudgets: KubernetesObject[], resizeNodeName?: string,
  ): Promise<PreemptionCandidate | undefined> {
    const { pods, nodes, namespaces, storage: storageState, dynamic: dynamicResourceState,
      selectors: defaultSelectorResources } = snapshot;
    const incomingPriority = podPriority(pod);
    const units = this.preemptionUnits(snapshot, incomingPriority, pod);
    const profile = this.profileFor(pod);
    const unresolvable = this.extenderFailures.get(pod)?.unresolvable;
    const potentialNodes = nodes.filter((node) => objectName(node) !== undefined && !unresolvable?.has(objectName(node) ?? "") &&
      (resizeNodeName === undefined ? nodeMatchesPod(pod, node, this.registry.taintTolerationComparisonOperators, profile) :
        objectName(node) === resizeNodeName && !nodeDisablesResizePreemption(node)));
    const target = Math.min(potentialNodes.length, Math.max(
      Math.floor(potentialNodes.length * (profile.preemptionMinCandidateNodesPercentage ?? 10) / 100),
      profile.preemptionMinCandidateNodesAbsolute ?? 100,
    ));
    if (target === 0) return undefined;
    const offset = randomInt(potentialNodes.length);
    const nonViolating: PreemptionCandidate[] = [];
    const violating: PreemptionCandidate[] = [];
    for (let index = 0; index < potentialNodes.length; index++) {
      const node = potentialNodes[(offset + index) % potentialNodes.length];
      if (node === undefined) continue;
      const nodeName = objectName(node);
      if (nodeName === undefined) continue;
      if (resizeNodeName === undefined && pluginEnabled(profile.plugins, "filter", "DynamicResources") &&
        this.dynamicResourceAllocator.planForNode(pod, node, dynamicResourceState) === undefined) continue;
      const potentialVictims = units.filter((unit) => unit.pods.some((victim) => record(victim.spec)?.nodeName === nodeName));
      if (potentialVictims.length === 0) continue;

      const preempted = new Set(potentialVictims.flatMap((unit) => unit.pods.map(podIdentity)));
      const fits = (): boolean => resizeNodeName === undefined
        ? this.podFitsAfterPreemption(pod, node, pods, preempted, nodes, namespaces,
          storageState, dynamicResourceState, defaultSelectorResources)
        : this.resizeFitsOnNode(pod, node, pods, preempted);
      if (!fits()) continue;

      const violationsByVictim = pdbViolationsByVictim(potentialVictims.flatMap((unit) => unit.pods), disruptionBudgets);
      const violatesBudget = (unit: PreemptionUnit): boolean => unit.pods.some((victim) => violationsByVictim.has(podIdentity(victim)));
      const violatingVictims = potentialVictims.filter(violatesBudget);
      const nonViolatingVictims = potentialVictims.filter((unit) => !violatesBudget(unit));
      for (const unit of [...violatingVictims, ...nonViolatingVictims]) {
        const keys = unit.pods.map(podIdentity);
        for (const key of keys) preempted.delete(key);
        if (!fits()) for (const key of keys) preempted.add(key);
      }

      const victims = potentialVictims.flatMap((unit) => unit.pods.filter((victim) => preempted.has(podIdentity(victim))));
      if (victims.length === 0) continue;
      const highestVictimPriority = podPriority(victims[0] as KubernetesObject);
      const now = Date.now();
      const highestPriorityStartTimes = victims
        .filter((victim) => podPriority(victim) === highestVictimPriority)
        .map((victim) => podStartTime(victim, now));
      const candidate: PreemptionCandidate = {
        nodeName,
        victims,
        pdbViolations: victims.reduce((total, victim) => total + (violationsByVictim.get(podIdentity(victim)) ?? 0), 0),
        highestVictimPriority,
        adjustedPrioritySum: victims.reduce((total, victim) => total + podPriority(victim) + 2_147_483_648, 0),
        earliestHighestPriorityStartTime: Math.min(...highestPriorityStartTimes),
      };
      const shortlist = candidate.pdbViolations === 0 ? nonViolating : violating;
      if (shortlist.length < target) shortlist.push(candidate);
      if (nonViolating.length > 0 && nonViolating.length + violating.length >= target) break;
    }
    const candidates = [...nonViolating, ...violating];
    if (this.extenders.configured && candidates.length > 0) {
      const input = new Map<string, ExtenderVictims>(candidates.map((candidate) => [candidate.nodeName, {
        victims: candidate.victims, pdbViolations: candidate.pdbViolations,
      }]));
      const filtered = await this.extenders.preempt(pod, input, pods);
      for (let index = candidates.length - 1; index >= 0; index--) {
        const candidate = candidates[index];
        const result = candidate === undefined ? undefined : filtered.get(candidate.nodeName);
        if (candidate === undefined || result === undefined || result.victims.length === 0) {
          candidates.splice(index, 1);
          continue;
        }
        const highest = Math.max(...result.victims.map(podPriority));
        candidate.victims = result.victims;
        candidate.pdbViolations = result.pdbViolations;
        candidate.highestVictimPriority = highest;
        candidate.adjustedPrioritySum = result.victims.reduce((sum, victim) => sum + podPriority(victim) + 2_147_483_648, 0);
        candidate.earliestHighestPriorityStartTime = Math.min(...result.victims
          .filter((victim) => podPriority(victim) === highest).map((victim) => podStartTime(victim, Date.now())));
      }
    }
    candidates.sort(comparePreemptionCandidates);
    return candidates[0];
  }

  private resizeFitsOnNode(
    pod: KubernetesObject, node: KubernetesObject, pods: KubernetesObject[], removed: Set<string>,
  ): boolean {
    const nodeName = objectName(node);
    if (nodeName === undefined || record(pod.spec)?.nodeName !== nodeName) return false;
    const used: ResourceVector = new Map();
    const identity = podIdentity(pod);
    for (const other of pods) {
      const otherId = podIdentity(other);
      if (otherId === identity || removed.has(otherId) || record(other.spec)?.nodeName !== nodeName || podIsTerminal(other)) continue;
      addResources(used, this.schedulingRequests(other));
    }
    return scoreNode(this.nodeCapacityFor(node), used, this.schedulingRequests(pod), this.profileFor(pod)) !== undefined;
  }

  private podFitsAfterPreemption(
    pod: KubernetesObject,
    node: KubernetesObject,
    pods: KubernetesObject[],
    preempted: Set<string>,
    nodes: KubernetesObject[],
    namespaces: KubernetesObject[],
    storageState: SchedulerStorageState,
    dynamicResourceState: DynamicResourceAllocationState,
    defaultSelectorResources: TopologySpreadDefaultSelectorResources,
  ): boolean {
    const nodeName = objectName(node);
    if (nodeName === undefined) return false;
    const remainingPods = pods.filter((candidate) => !preempted.has(podIdentity(candidate)));
    const nominated = this.nominatedPodsForNode(pod, remainingPods, nodeName);
    return (nominated.length === 0 || this.podFitsOnNode(pod, node, [...remainingPods, ...nominated], nodes,
      namespaces, storageState, dynamicResourceState, defaultSelectorResources)) &&
      this.podFitsOnNode(pod, node, remainingPods, nodes, namespaces, storageState, dynamicResourceState, defaultSelectorResources);
  }

  private nominatedPodsForNode(pod: KubernetesObject, pods: KubernetesObject[], nodeName: string): KubernetesObject[] {
    const identity = podIdentity(pod);
    return pods.filter((candidate) => podIdentity(candidate) !== identity &&
      record(candidate.spec)?.nodeName === undefined && candidate.metadata.deletionTimestamp === undefined &&
      !podIsTerminal(candidate) && record(candidate.status)?.nominatedNodeName === nodeName &&
      podPriority(candidate) >= podPriority(pod))
      .map((candidate) => ({ ...candidate, spec: { ...record(candidate.spec), nodeName } }));
  }

  private podFitsOnNode(
    pod: KubernetesObject, node: KubernetesObject, pods: KubernetesObject[], nodes: KubernetesObject[],
    namespaces: KubernetesObject[], storageState: SchedulerStorageState,
    dynamicResourceState: DynamicResourceAllocationState, defaultSelectorResources: TopologySpreadDefaultSelectorResources,
  ): boolean {
    const profile = this.profileFor(pod);
    const enabled = (name: string): boolean => pluginEnabled(profile.plugins, "filter", name);
    const nodeName = objectName(node);
    if (nodeName === undefined || !nodeMatchesPod(pod, node, this.registry.taintTolerationComparisonOperators, profile)) return false;
    if (!volumePreFilterAllows(pod, storageState, {
      binding: pluginEnabled(profile.plugins, "preFilter", "VolumeBinding"),
      restrictions: pluginEnabled(profile.plugins, "preFilter", "VolumeRestrictions"),
      zone: pluginEnabled(profile.plugins, "preFilter", "VolumeZone") || enabled("VolumeZone"),
    }) || enabled("VolumeRestrictions") && !volumeRestrictionsAllow(pod, nodeName, pods, storageState) ||
      enabled("NodeVolumeLimits") && !nodeVolumeLimitsAllow(pod, nodeName, pods, storageState, this.volumeLimitScaling) ||
      enabled("VolumeZone") && !volumeZoneAllows(pod, node, storageState)) return false;
    const topologySpreadConstraints = topologySpreadStatesForPod(pod, pods, nodes, defaultSelectorResources,
      this.registry.taintTolerationComparisonOperators, this.profileFor(pod).defaultConstraints);
    const interPodAffinityState = interPodAffinityStateForPod(pod, pods, nodes, namespaces, profile, this.podsWithAffinity(pods));
    if (enabled("PodTopologySpread") && !topologySpreadAllowsNode(labelsFor(pod), node, topologySpreadConstraints) ||
        enabled("InterPodAffinity") && !interPodAffinityAllowsNode(node, interPodAffinityState) ||
        enabled("NodePorts") && hostPortReservationsConflict(this.hostPorts(pod), pods
          .filter((candidate) => record(candidate.spec)?.nodeName === nodeName)
          .flatMap((item) => this.hostPorts(item)))) return false;

    const usage: ResourceVector = new Map();
    for (const candidate of pods) {
      if (record(candidate.spec)?.nodeName !== nodeName || podIsTerminal(candidate)) continue;
      const requested = this.schedulingRequests(candidate);
      requested.set("pods", 1n);
      addResources(usage, requested);
    }
    const requested = this.schedulingRequests(pod);
    requested.set("pods", 1n);
    const dynamicResourceClaims = enabled("DynamicResources")
      ? this.dynamicResourceAllocator.planForNode(pod, node, dynamicResourceState) : [];
    if (dynamicResourceClaims === undefined ||
      scoreNode(this.nodeCapacityFor(node), usage, requestsForNode(requested, dynamicResourceClaims), profile) === undefined) return false;
    return !enabled("VolumeBinding") || storagePlanForNode(node, storageState, storageClaimsForPod(pod, storageState)) !== undefined;
  }

  private async clearNominatedNodeName(pod: KubernetesObject): Promise<void> {
    const podResource = this.registry.getByPlural("pods", "", "v1");
    const name = stringValue(pod.metadata.name);
    const namespace = stringValue(pod.metadata.namespace);
    if (podResource === undefined || name === undefined) return;
    const latest = await this.store.get(podResource, namespace, name);
    if (latest === undefined || typeof record(latest.status)?.nominatedNodeName !== "string") return;
    const status = { ...(record(latest.status) ?? {}) };
    delete status.nominatedNodeName;
    await this.store.update(podResource, { ...structuredClone(latest), status }, latest.metadata.resourceVersion);
  }

  private async recordUnschedulable(pod: KubernetesObject, message: string): Promise<void> {
    const podResource = this.registry.getByPlural("pods");
    const name = pod.metadata.name;
    const namespace = pod.metadata.namespace;
    if (podResource === undefined || name === undefined) return;
    await this.eventRecorder.record(pod, this.profileFor(pod).schedulerName, "Warning", "FailedScheduling", "Scheduling", message)
      .catch(this.onError);
    const existing = record(pod.status)?.conditions;
    const current = Array.isArray(existing)
      ? existing.find((item) => record(item)?.type === "PodScheduled")
      : undefined;
    const condition = record(current);
    if (condition?.status === "False" && condition.reason === "Unschedulable" && condition.message === message) return;
    const latest = await this.store.get(podResource, namespace, name);
    if (latest === undefined || typeof record(latest.spec)?.nodeName === "string") return;
    const updated = setPodScheduledCondition(latest, "False", "Unschedulable", message);
    await this.store.update(podResource, updated, latest.metadata.resourceVersion);
  }

  private async bind(
    pod: KubernetesObject,
    candidate: CandidateNode,
    usage: Map<string, ResourceVector>,
    storageState: SchedulerStorageState,
    dynamicResourceState: DynamicResourceAllocationState,
    prepareOnly = false,
  ): Promise<boolean> {
    const podResource = this.registry.getByPlural("pods");
    const name = pod.metadata.name;
    const namespace = pod.metadata.namespace;
    if (podResource === undefined || name === undefined) return false;
    const latest = await this.store.get(podResource, namespace, name);
    const latestSpec = record(latest?.spec);
    if (latest === undefined || latestSpec === undefined || typeof latestSpec.nodeName === "string") return false;
    const nodeResource = this.registry.getByPlural("nodes");
    if (nodeResource === undefined) return false;
    const latestNode = await this.store.get(nodeResource, undefined, candidate.name);
    if (latestNode === undefined || !this.handles(latest) ||
        !nodeMatchesPod(latest, latestNode, this.registry.taintTolerationComparisonOperators, this.profileFor(latest))) return false;

    const claimResource = this.registry.getByPlural("persistentvolumeclaims", "", "v1");
    const volumeResource = this.registry.getByPlural("persistentvolumes", "", "v1");
    let volumesReady = true;
    const plugins = this.profileFor(latest).plugins;
    for (const plannedClaim of pluginEnabled(plugins, "preBind", "VolumeBinding") ? candidate.storageClaims : []) {
      const key = claimObjectKey(plannedClaim);
      const claimName = stringValue(plannedClaim.metadata.name);
      const claimNamespace = stringValue(plannedClaim.metadata.namespace);
      if (claimResource === undefined || key === undefined || claimName === undefined || claimNamespace === undefined) return false;
      const claim = await this.store.get(claimResource, claimNamespace, claimName);
      if (claim === undefined || claim.metadata.deletionTimestamp !== undefined) return false;
      if (claim.metadata.uid !== plannedClaim.metadata.uid) return false;
      const isEphemeral = (Array.isArray(latestSpec.volumes) ? latestSpec.volumes : []).some((value) => {
        const volume = record(value);
        return volume !== undefined && record(volume.ephemeral) !== undefined && ephemeralClaimName(latest, volume.name) === claimName;
      });
      if (isEphemeral && !ephemeralClaimIsForPod(claim, latest)) return false;
      const claimSpec = record(claim.spec) ?? {};
      if (volumeClaimFullyBound(claim)) {
        const boundVolumeName = stringValue(claimSpec.volumeName);
        const boundVolume = boundVolumeName === undefined || volumeResource === undefined
          ? undefined
          : await this.store.get(volumeResource, undefined, boundVolumeName);
        if (boundVolume === undefined || !persistentVolumeMatchesClaim(boundVolume, claim) ||
          !persistentVolumeNodeAffinityMatches(boundVolume, latestNode)) return false;
        continue;
      }
      if (stringValue(claimSpec.volumeName) !== undefined) return false;
      const storageClass = storageState.storageClassesByName.get(persistentVolumeClaimStorageClass(claim));
      if (stringValue(record(storageClass)?.volumeBindingMode) !== "WaitForFirstConsumer") return false;
      const annotations = stringMap(claim.metadata.annotations);
      const selectedNode = annotations["volume.kubernetes.io/selected-node"];
      if (selectedNode !== undefined && selectedNode !== candidate.name) return false;

      const staticBinding = candidate.staticBindings.find((binding) => claimObjectKey(binding.claim) === key);
      if (staticBinding !== undefined) {
        if (volumeResource === undefined) return false;
        const staticVolumeName = objectName(staticBinding.volume);
        if (staticVolumeName === undefined || volumeSelectedByAnotherClaim(staticVolumeName, claim, storageState)) return false;
        const currentVolume = await this.store.get(volumeResource, undefined, staticVolumeName);
        if (currentVolume === undefined || !persistentVolumeMatchesClaim(currentVolume, claim) ||
          !persistentVolumeNodeAffinityMatches(currentVolume, latestNode)) return false;
        const currentVolumeSpec = record(currentVolume.spec) ?? {};
        const currentClaimRef = record(currentVolumeSpec.claimRef);
        if (currentVolumeSpec.claimRef !== undefined && currentVolumeSpec.claimRef !== null &&
          !claimReferenceMatches(currentClaimRef, claim)) return false;
        const uid = stringValue(claim.metadata.uid);
        const claimRef: Record<string, unknown> = {
          ...(currentClaimRef ?? {}),
          apiVersion: "v1",
          kind: "PersistentVolumeClaim",
          name: claimName,
          namespace: claimNamespace,
          ...(uid === undefined ? {} : { uid }),
        };
        if (!claimReferenceMatches(currentClaimRef, claim) || uid !== undefined && stringValue(currentClaimRef?.uid) !== uid) {
          const updatedVolume = structuredClone(currentVolume);
          const updatedAnnotations = stringMap(currentVolume.metadata.annotations);
          updatedVolume.metadata.annotations = {
            ...updatedAnnotations,
            "pv.kubernetes.io/bound-by-controller": "yes",
          };
          updatedVolume.spec = { ...currentVolumeSpec, claimRef };
          const savedVolume = await this.store.update(volumeResource, updatedVolume, currentVolume.metadata.resourceVersion);
          storageState.volumesByName.set(staticVolumeName, savedVolume);
        } else {
          storageState.volumesByName.set(staticVolumeName, currentVolume);
        }
        storageState.assumedVolumeClaims.set(staticVolumeName, key);
        storageState.claimsByKey.set(key, claim);
        volumeStorageChanged(storageState);
        volumesReady = false;
        continue;
      }

      if (selectedNode !== candidate.name) {
        const updatedClaim = structuredClone(claim);
        updatedClaim.metadata.annotations = {
          ...annotations,
          "volume.kubernetes.io/selected-node": candidate.name,
        };
        const savedClaim = await this.store.update(claimResource, updatedClaim, claim.metadata.resourceVersion);
        storageState.claimsByKey.set(key, savedClaim);
      } else {
        storageState.claimsByKey.set(key, claim);
      }
      volumeStorageChanged(storageState);
      volumesReady = false;
    }
    if (!volumesReady) {
      this.volumeBindings.begin(podIdentity(pod), candidate.name, this.profileFor(latest).volumeBindingTimeoutSeconds ?? 600);
      this.volumeReservations.set(podIdentity(pod), { candidate });
      return false;
    }
    this.volumeBindings.finish(podIdentity(pod));
    this.volumeReservations.delete(podIdentity(pod));
    if (prepareOnly) return true;

    if (pluginEnabled(plugins, "preBind", "DynamicResources")) {
      await this.dynamicResourceAllocator.reserve(latest, candidate.dynamicResourceClaims, dynamicResourceState);
    }
    if (await this.extenders.bind(latest, candidate.name)) {
      const bound = await this.store.get(podResource, namespace, name);
      if (bound?.spec?.nodeName !== candidate.name) throw new Error("scheduler extender did not bind the Pod to " + candidate.name);
    } else {
      await this.binder.bind(namespace ?? "default", name, candidate.name);
    }
    await this.eventRecorder.record(latest, this.profileFor(latest).schedulerName, "Normal", "Scheduled", "Binding",
      "Successfully assigned " + (namespace ?? "default") + "/" + name + " to " + candidate.name).catch(this.onError);
    const nodeUsage = usage.get(candidate.name) ?? new Map();
    addResources(nodeUsage, candidate.requested);
    usage.set(candidate.name, nodeUsage);
    return true;
  }
}
