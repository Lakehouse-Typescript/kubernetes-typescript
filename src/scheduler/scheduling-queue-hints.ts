import { isDeepStrictEqual } from "node:util";
import { record } from "../api/json.js";
import type { KubernetesObject } from "../api/types.js";
import type { StoreChange } from "../storage/object-store.js";

export interface SchedulingFailureContext {
  pod: KubernetesObject;
  plugins: ReadonlySet<string>;
  groupKeys?: ReadonlySet<string>;
}

const nodePlugins = new Set([
  "NodeName", "NodeUnschedulable", "TaintToleration", "NodeAffinity", "NodePorts",
  "NodeResourcesFit", "NodeDeclaredFeatures", "PodTopologySpread", "InterPodAffinity",
  "VolumeBinding", "VolumeRestrictions", "NodeVolumeLimits", "VolumeZone", "DynamicResources",
  "DeferredPodScheduling", "WorkloadTopology",
]);
const assignedPodPlugins = new Set([
  "NodeResourcesFit", "NodePorts", "PodTopologySpread", "InterPodAffinity", "VolumeRestrictions",
  "NodeVolumeLimits", "DynamicResources", "DeferredPodScheduling",
]);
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
};
const knownPlugins = new Set([...nodePlugins, ...assignedPodPlugins,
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

function assignedOrNominated(pod: KubernetesObject | undefined): boolean {
  if (pod === undefined) return false;
  return typeof record(pod.spec)?.nodeName === "string" || typeof record(pod.status)?.nominatedNodeName === "string";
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
    if (sameObject(pod, change.object)) return true;
    if (context.groupKeys !== undefined) {
      const inGroup = (candidate: KubernetesObject | undefined): boolean => {
        const name = record(record(candidate?.spec)?.schedulingGroup)?.podGroupName;
        return typeof name === "string" && context.groupKeys?.has((candidate?.metadata.namespace ?? "default") + "/" + name) === true;
      };
      if (inGroup(change.object) || inGroup(change.previous)) return true;
    }
    if (!assignedOrNominated(change.object) && !assignedOrNominated(change.previous)) return false;
    return intersects(plugins, assignedPodPlugins);
  }
  if (resource === "nodes") {
    if (!intersects(plugins, nodePlugins)) return false;
    if (change.type !== "MODIFIED" || change.previous === undefined) return true;
    for (const plugin of plugins) {
      if (nodePlugins.has(plugin) && nodeUpdateAffects(plugin, change.object, change.previous)) return true;
    }
    return false;
  }
  const affected = resourcePlugins[resource];
  return affected === undefined || intersects(plugins, affected);
}
