import { isDeepStrictEqual } from "node:util";
import { record } from "../api/json.js";
import type { KubernetesObject } from "../api/types.js";
import type { StoreChange } from "../storage/object-store.js";

export interface SchedulingFailureContext {
  pod: KubernetesObject;
  plugins: ReadonlySet<string>;
  groupKeys?: ReadonlySet<string>;
}

/** The key under which a Pod waits: a Pod created again under the same name is another Pod. */
export function podIdentity(pod: KubernetesObject): string {
  const uid = pod.metadata.uid;
  if (typeof uid === "string" && uid !== "") return uid;
  return (pod.metadata.namespace || "default") + "/" + (pod.metadata.name ?? "");
}

const nodePlugins = new Set([
  "NodeName", "NodeUnschedulable", "TaintToleration", "NodeAffinity", "NodePorts",
  "NodeResourcesFit", "NodeDeclaredFeatures", "PodTopologySpread", "InterPodAffinity",
  "VolumeBinding", "VolumeRestrictions", "NodeVolumeLimits", "VolumeZone", "DynamicResources",
  "DeferredPodScheduling", "WorkloadTopology",
]);
// A Pod that leaves a node, or needs less there, can help all of these.
const freedPodPlugins = new Set([
  "NodeResourcesFit", "NodePorts", "PodTopologySpread", "InterPodAffinity", "VolumeRestrictions",
  "NodeVolumeLimits", "DynamicResources", "DeferredPodScheduling",
]);
// A Pod that arrives on a node, or changes its labels, can only help these.
const placedPodPlugins = new Set(["PodTopologySpread", "InterPodAffinity"]);
const resourcePlugins: Record<string, ReadonlySet<string>> = {
  namespaces: new Set(["InterPodAffinity"]),
  services: new Set(["PodTopologySpread"]),
  replicationcontrollers: new Set(["PodTopologySpread"]),
  replicasets: new Set(["PodTopologySpread"]),
  statefulsets: new Set(["PodTopologySpread"]),
  persistentvolumeclaims: new Set(["VolumeBinding", "VolumeRestrictions", "NodeVolumeLimits", "VolumeZone"]),
  persistentvolumes: new Set(["VolumeBinding", "VolumeRestrictions", "NodeVolumeLimits", "VolumeZone"]),
  storageclasses: new Set(["VolumeBinding", "VolumeZone"]),
  csidrivers: new Set(["VolumeBinding", "NodeVolumeLimits"]),
  csinodes: new Set(["VolumeBinding", "NodeVolumeLimits"]),
  volumeattachments: new Set(["NodeVolumeLimits"]),
  csistoragecapacities: new Set(["VolumeBinding"]),
  resourceclaims: new Set(["DynamicResources", "NodeResourcesFit"]),
  deviceclasses: new Set(["DynamicResources", "NodeResourcesFit"]),
  resourceslices: new Set(["DynamicResources", "NodeResourcesFit"]),
  devicetaintrules: new Set(["DynamicResources"]),
  // They change which victims preemption prefers, never whether a Pod fits.
  poddisruptionbudgets: new Set(),
  priorityclasses: new Set(),
};
const groupResources = new Set(["podgroups", "compositepodgroups"]);
const knownPlugins = new Set([...nodePlugins, ...freedPodPlugins,
  ...Object.values(resourcePlugins).flatMap((plugins) => [...plugins])]);

function equal(left: unknown, right: unknown): boolean {
  return isDeepStrictEqual(left, right);
}

function sameObject(left: KubernetesObject, right: KubernetesObject): boolean {
  if (left.metadata.uid !== undefined && right.metadata.uid !== undefined) return left.metadata.uid === right.metadata.uid;
  return left.metadata.name === right.metadata.name &&
    (left.metadata.namespace ?? "default") === (right.metadata.namespace ?? "default");
}

function podStatusForScheduling(pod: KubernetesObject): unknown {
  const status = record(pod.status) ?? {};
  const conditions = Array.isArray(status.conditions) ? status.conditions.map(record)
    .filter((condition) => condition?.type === "PodResizePending" || condition?.type === "DisruptionTarget")
    .map((condition) => [condition?.type, condition?.status, condition?.reason]) : [];
  const containerResources = (field: string): unknown => Array.isArray(status[field])
    ? (status[field] as unknown[]).map(record).map((container) =>
      [container?.name, container?.allocatedResources, container?.resources]) : undefined;
  return [status.phase, status.startTime, status.nominatedNodeName, status.resources, status.allocatedResources,
    status.resourceClaimStatuses, status.extendedResourceClaimStatus, conditions,
    containerResources("containerStatuses"), containerResources("initContainerStatuses")];
}

function readyStatus(node: KubernetesObject): unknown {
  const conditions = record(node.status)?.conditions;
  return Array.isArray(conditions) ? record(conditions.find((item) => record(item)?.type === "Ready"))?.status : undefined;
}

export function schedulingEventChanged(resource: string, change: StoreChange): boolean {
  const previous = change.previous;
  const object = change.object;
  if (change.type !== "MODIFIED" || previous === undefined) return true;
  if (resource !== "pods" && resource !== "nodes") return true;
  if (!equal(object.spec, previous.spec) || !equal(object.metadata.labels, previous.metadata.labels) ||
    !equal(object.metadata.annotations, previous.metadata.annotations) ||
    object.metadata.deletionTimestamp !== previous.metadata.deletionTimestamp) return true;
  if (resource === "pods") return !equal(object.metadata.ownerReferences, previous.metadata.ownerReferences) ||
    !equal(podStatusForScheduling(object), podStatusForScheduling(previous));
  const status = record(object.status) ?? {}, oldStatus = record(previous.status) ?? {};
  return !equal(status.allocatable, oldStatus.allocatable) || !equal(status.capacity, oldStatus.capacity) ||
    !equal(status.declaredFeatures, oldStatus.declaredFeatures) || readyStatus(object) !== readyStatus(previous);
}

function intersects(plugins: ReadonlySet<string>, affected: ReadonlySet<string>): boolean {
  for (const plugin of plugins) if (affected.has(plugin)) return true;
  return false;
}

// The nodes on which a Pod takes up room, now or after preemption.
function placement(pod: KubernetesObject | undefined): { node: unknown; nominated: unknown } | undefined {
  const status = record(pod?.status), node = record(pod?.spec)?.nodeName;
  if (pod === undefined || status?.phase === "Succeeded" || status?.phase === "Failed") return undefined;
  const nominated = typeof node === "string" ? undefined : status?.nominatedNodeName;
  return typeof node === "string" || typeof nominated === "string" ? { node, nominated } : undefined;
}

function podResources(pod: KubernetesObject): unknown {
  const spec = record(pod.spec) ?? {}, status = record(pod.status) ?? {};
  const resources = (value: unknown): unknown => Array.isArray(value)
    ? value.map(record).map((container) => [container?.name, container?.resources, container?.allocatedResources]) : undefined;
  return [spec.resources, resources(spec.containers), resources(spec.initContainers), status.resources, status.allocatedResources,
    resources(status.containerStatuses), resources(status.initContainerStatuses)];
}

function podEventPlugins(change: StoreChange): ReadonlySet<string> | undefined {
  const next = change.type === "DELETED" ? undefined : placement(change.object);
  if (change.type !== "ADDED" && change.previous === undefined) return freedPodPlugins;
  const previous = placement(change.previous ?? (change.type === "DELETED" ? change.object : undefined));
  if (previous === undefined) return next === undefined ? undefined : placedPodPlugins;
  if (next === undefined || previous.node !== undefined && previous.node !== next.node ||
    previous.nominated !== undefined && previous.nominated !== next.nominated && previous.nominated !== next.node ||
    !equal(podResources(change.object), podResources(change.previous ?? change.object))) return freedPodPlugins;
  return placedPodPlugins;
}

// Preemption nominates a node for the waiting Pod itself. That alone does not make it fit.
function onlyNominated(change: StoreChange): boolean {
  const { object, previous } = change;
  if (change.type !== "MODIFIED" || previous === undefined ||
    record(object.status)?.nominatedNodeName === record(previous.status)?.nominatedNodeName) return false;
  const status = { ...record(object.status) }, oldStatus = record(previous.status) ?? {};
  if (oldStatus.nominatedNodeName === undefined) delete status.nominatedNodeName;
  else status.nominatedNodeName = oldStatus.nominatedNodeName;
  return !schedulingEventChanged("pods", { ...change, object: { ...object, status } });
}

function nodeUpdateAffects(plugin: string, node: KubernetesObject, previous: KubernetesObject): boolean {
  const spec = record(node.spec) ?? {}, oldSpec = record(previous.spec) ?? {};
  const status = record(node.status) ?? {}, oldStatus = record(previous.status) ?? {};
  const labelsChanged = !equal(node.metadata.labels, previous.metadata.labels);
  const taintsChanged = !equal(spec.taints, oldSpec.taints);
  const capacityChanged = !equal(status.allocatable, oldStatus.allocatable) || !equal(status.capacity, oldStatus.capacity);
  const deleted = node.metadata.deletionTimestamp !== previous.metadata.deletionTimestamp;
  if (deleted) return true;
  switch (plugin) {
    case "NodeName": return false;
    case "NodeUnschedulable": return spec.unschedulable !== oldSpec.unschedulable;
    case "TaintToleration": return taintsChanged;
    case "NodeAffinity": return labelsChanged;
    case "NodePorts": return false;
    case "NodeResourcesFit":
    case "DeferredPodScheduling": return capacityChanged;
    case "NodeDeclaredFeatures": return !equal(status.declaredFeatures, oldStatus.declaredFeatures);
    case "PodTopologySpread":
    case "InterPodAffinity": return labelsChanged || taintsChanged;
    case "WorkloadTopology": return labelsChanged;
    default: return true;
  }
}

export function schedulingEventMayHelp(
  context: SchedulingFailureContext | undefined, resource: string, change: StoreChange,
): boolean {
  if (context === undefined || context.plugins.size === 0) return true;
  const { pod, plugins } = context;
  for (const plugin of plugins) if (!knownPlugins.has(plugin)) return true;
  if (resource === "pods") {
    if (sameObject(pod, change.object)) return !onlyNominated(change);
    if (context.groupKeys !== undefined) {
      const inGroup = (candidate: KubernetesObject | undefined): boolean => {
        const name = record(record(candidate?.spec)?.schedulingGroup)?.podGroupName;
        return typeof name === "string" && context.groupKeys?.has((candidate?.metadata.namespace ?? "default") + "/" + name) === true;
      };
      if (inGroup(change.object) || inGroup(change.previous)) return true;
    }
    const affected = podEventPlugins(change);
    return affected !== undefined && intersects(plugins, affected);
  }
  if (resource === "nodes") {
    if (!intersects(plugins, nodePlugins)) return false;
    if (change.type !== "MODIFIED" || change.previous === undefined) return true;
    for (const plugin of plugins) {
      if (nodePlugins.has(plugin) && nodeUpdateAffects(plugin, change.object, change.previous)) return true;
    }
    return false;
  }
  if (groupResources.has(resource)) return context.groupKeys !== undefined;
  const affected = resourcePlugins[resource];
  return affected === undefined || intersects(plugins, affected);
}
