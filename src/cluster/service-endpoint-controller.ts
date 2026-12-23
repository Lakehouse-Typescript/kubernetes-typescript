import { runWatchLoop } from "../storage/watch-loop.js";
import { KeyedReconcileQueue } from "./keyed-reconcile-queue.js";
import { PodLabelIndex } from "./pod-label-index.js";
import { EndpointPodNodeIndex, projectEndpointPod, projectEndpointPodChange } from "./endpoint-pod.js";
import { serviceEndpointSelector, ServiceSelectorIndex } from "./service-selector-index.js";
import { ControllerEventRecorder } from "./controller-event-recorder.js";
import { planEndpointSlices, recycleEndpointSlices, type EndpointGroup } from "./endpoint-slice-plan.js";
import { portsKey, repackSubsets, truncateSubsets, type EndpointSubset } from "./endpoint-subsets.js";
import { EndpointTopologyHints, nodeReady, nodeZone, topologyHintsEnabled } from "./endpoint-topology-hints.js";
import { EndpointTriggerTimes, TRIGGER_TIME_ANNOTATION } from "./endpoint-trigger-time.js";
import { record, records } from "../api/json.js";
import { createHash, randomUUID } from "node:crypto";
import { isIP } from "node:net";
import { isDeepStrictEqual } from "node:util";
import { ApiError } from "../api/errors.js";
import type { ResourceDefinition, ResourceRegistry } from "../api/resources.js";
import type { KubernetesObject, ObjectMeta, OwnerReference } from "../api/types.js";
import type { ObjectStore } from "../storage/object-store.js";
import type { StoreChange } from "../storage/object-store.js";

const ENDPOINTS_MANAGED_BY_LABEL = "endpoints.kubernetes.io/managed-by";
const ENDPOINT_SLICE_SERVICE_NAME_LABEL = "kubernetes.io/service-name";
const ENDPOINT_SLICE_MANAGED_BY_LABEL = "endpointslice.kubernetes.io/managed-by";
const HEADLESS_SERVICE_LABEL = "service.kubernetes.io/headless";
const ENDPOINTS_CONTROLLER_NAME = "endpoint-controller";
const ENDPOINT_SLICE_CONTROLLER_NAME = "endpointslice-controller.k8s.io";
const MAX_ENDPOINTS_PER_SLICE = 100;
const MAX_ENDPOINTS_CAPACITY = 1_000;
const OVER_CAPACITY_ANNOTATION = "endpoints.kubernetes.io/over-capacity";
const LEADER_ANNOTATION = "control-plane.alpha.kubernetes.io/leader";

type RecordValue = Record<string, unknown>;
type AddressType = "IPv4" | "IPv6";


function stringValue(value: unknown): string | undefined {
  return typeof value === "string" ? value : undefined;
}

function stringMap(value: unknown): Record<string, string> {
  const source = record(value) ?? {};
  return Object.fromEntries(Object.entries(source).flatMap(([key, entry]) =>
    typeof entry === "string" ? [[key, entry]] : []));
}

function stringValues(value: unknown): string[] {
  return Array.isArray(value) ? value.filter((entry): entry is string => typeof entry === "string") : [];
}

function objectName(object: KubernetesObject): string | undefined {
  return stringValue(object.metadata.name);
}

function objectNamespace(object: KubernetesObject): string | undefined {
  return stringValue(object.metadata.namespace);
}

function objectKey(namespace: string, name: string): string {
  return `${namespace}/${name}`;
}

function metadataKey(object: KubernetesObject): string | undefined {
  const namespace = objectNamespace(object);
  const name = objectName(object);
  return namespace === undefined || name === undefined ? undefined : objectKey(namespace, name);
}

class EndpointObjectIndex {
  private readonly objects = new Map<string, KubernetesObject>();
  private readonly groups = new Map<string, Map<string, KubernetesObject>>();

  constructor(private readonly groupFor: (object: KubernetesObject) => string | undefined) {}

  key(object: KubernetesObject): string | undefined {
    return metadataKey(object) ?? objectName(object);
  }

  get(key: string): KubernetesObject | undefined { return this.objects.get(key); }
  all(): ReadonlyMap<string, KubernetesObject> { return this.objects; }
  group(key: string): Iterable<KubernetesObject> { return this.groups.get(key)?.values() ?? []; }
  groupSize(key: string): number { return this.groups.get(key)?.size ?? 0; }

  clear(): void {
    this.objects.clear();
    this.groups.clear();
  }

  remove(key: string): void {
    const previous = this.objects.get(key);
    if (previous === undefined) return;
    this.objects.delete(key);
    const group = this.groupFor(previous);
    if (group === undefined) return;
    const members = this.groups.get(group);
    members?.delete(key);
    if (members?.size === 0) this.groups.delete(group);
  }

  set(object: KubernetesObject): void {
    const key = this.key(object);
    if (key === undefined) return;
    this.remove(key);
    this.objects.set(key, object);
    const group = this.groupFor(object);
    if (group === undefined) return;
    let members = this.groups.get(group);
    if (members === undefined) { members = new Map(); this.groups.set(group, members); }
    members.set(key, object);
  }
}

function sliceServiceKey(object: KubernetesObject): string | undefined {
  const namespace = objectNamespace(object);
  const name = stringValue(stringMap(object.metadata.labels)[ENDPOINT_SLICE_SERVICE_NAME_LABEL]);
  return namespace === undefined || name === undefined ? undefined : objectKey(namespace, name);
}

function podIsTerminal(pod: KubernetesObject): boolean {
  const phase = stringValue(record(pod.status)?.phase);
  return phase === "Succeeded" || phase === "Failed";
}

function podIsReady(pod: KubernetesObject): boolean {
  const conditions = record(pod.status)?.conditions;
  if (!Array.isArray(conditions)) return false;
  return conditions.some((condition) => {
    const item = record(condition);
    return item?.type === "Ready" && item.status === "True";
  });
}

function podIsTerminating(pod: KubernetesObject): boolean {
  return pod.metadata.deletionTimestamp !== undefined;
}

function podAddresses(pod: KubernetesObject): Array<{ ip: string; addressType: AddressType }> {
  const status = record(pod.status) ?? {};
  const candidates = Array.isArray(status.podIPs)
    ? status.podIPs.flatMap((entry) => {
      const ip = stringValue(record(entry)?.ip);
      return ip === undefined ? [] : [ip];
    })
    : [];
  const podIP = stringValue(status.podIP);
  if (candidates.length === 0 && podIP !== undefined) candidates.push(podIP);
  const addresses: Array<{ ip: string; addressType: AddressType }> = [];
  for (const ip of new Set(candidates)) {
    const version = isIP(ip);
    if (version === 4) addresses.push({ ip, addressType: "IPv4" });
    if (version === 6) addresses.push({ ip, addressType: "IPv6" });
  }
  return addresses;
}

function serviceAddressTypes(service: KubernetesObject): AddressType[] {
  const spec = record(service.spec) ?? {};
  const configured = stringValues(spec.ipFamilies).filter((family): family is AddressType =>
    family === "IPv4" || family === "IPv6");
  if (configured.length > 0) return [...new Set(configured)];

  const clusterIP = stringValue(spec.clusterIP);
  if (clusterIP !== undefined && clusterIP !== "" && clusterIP !== "None") {
    const version = isIP(clusterIP);
    if (version === 4) return ["IPv4"];
    if (version === 6) return ["IPv6"];
  }
  return ["IPv4", "IPv6"];
}

function servicePortNumber(servicePort: RecordValue, pod: KubernetesObject): number | undefined {
  const port = servicePort.port;
  const targetPort = servicePort.targetPort;
  if (targetPort === undefined || targetPort === null || targetPort === "") {
    return typeof port === "number" && Number.isInteger(port) && port > 0 && port <= 65_535
      ? port
      : undefined;
  }
  if (typeof targetPort === "number") {
    return Number.isInteger(targetPort) && targetPort > 0 && targetPort <= 65_535 ? targetPort : undefined;
  }
  if (typeof targetPort !== "string") return undefined;

  const name = targetPort;
  const protocol = stringValue(servicePort.protocol) ?? "TCP";
  const spec = record(pod.spec) ?? {};
  const regularContainers = Array.isArray(spec.containers) ? spec.containers : [];
  for (const rawContainer of regularContainers) {
    const ports = record(rawContainer)?.ports;
    if (!Array.isArray(ports)) continue;
    for (const rawPort of ports) {
      const containerPort = record(rawPort);
      const candidate = containerPort?.containerPort;
      const candidateProtocol = stringValue(containerPort?.protocol) ?? "TCP";
      if (containerPort?.name === name && candidateProtocol === protocol &&
        typeof candidate === "number" && Number.isInteger(candidate) && candidate > 0 && candidate <= 65_535) {
        return candidate;
      }
    }
  }

  const initContainers = Array.isArray(spec.initContainers) ? spec.initContainers : [];
  for (const rawContainer of initContainers) {
    const container = record(rawContainer);
    if (container?.restartPolicy !== "Always") continue;
    const ports = container.ports;
    if (!Array.isArray(ports)) continue;
    for (const rawPort of ports) {
      const containerPort = record(rawPort);
      const candidate = containerPort?.containerPort;
      const candidateProtocol = stringValue(containerPort?.protocol) ?? "TCP";
      if (containerPort?.name === name && candidateProtocol === protocol &&
        typeof candidate === "number" && Number.isInteger(candidate) && candidate > 0 && candidate <= 65_535) {
        return candidate;
      }
    }
  }
  return undefined;
}

function endpointPortsForPod(service: KubernetesObject, pod: KubernetesObject): RecordValue[] {
  const servicePorts = record(service.spec)?.ports;
  if (!Array.isArray(servicePorts)) return [];
  return servicePorts.flatMap((rawPort) => {
    const servicePort = record(rawPort);
    if (servicePort === undefined) return [];
    const port = servicePortNumber(servicePort, pod);
    if (port === undefined) return [];
    return [endpointPort(servicePort, port)];
  });
}

function endpointPort(servicePort: RecordValue, port: number | undefined): RecordValue {
  const result: RecordValue = {
    name: stringValue(servicePort.name) ?? "",
    protocol: stringValue(servicePort.protocol) ?? "TCP",
  };
  if (port !== undefined) result.port = port;
  const appProtocol = stringValue(servicePort.appProtocol);
  if (appProtocol !== undefined) result.appProtocol = appProtocol;
  return result;
}

function serviceOwnerReferences(service: KubernetesObject): OwnerReference[] {
  const name = objectName(service);
  const uid = stringValue(service.metadata.uid);
  if (name === undefined || uid === undefined) return [];
  return [{
    apiVersion: "v1",
    kind: "Service",
    name,
    uid,
    controller: true,
    blockOwnerDeletion: true,
  }];
}

function serviceLabels(service: KubernetesObject): Record<string, string> {
  const labels = stringMap(service.metadata.labels);
  delete labels[ENDPOINT_SLICE_SERVICE_NAME_LABEL];
  delete labels[ENDPOINT_SLICE_MANAGED_BY_LABEL];
  delete labels[HEADLESS_SERVICE_LABEL];
  return labels;
}

function endpointSliceLabels(service: KubernetesObject): Record<string, string> {
  const name = objectName(service);
  const clusterIP = record(service.spec)?.clusterIP;
  return {
    ...serviceLabels(service),
    ...(clusterIP === undefined || clusterIP === null || clusterIP === "" || clusterIP === "None" ? { [HEADLESS_SERVICE_LABEL]: "" } : {}),
    ...(name === undefined ? {} : { [ENDPOINT_SLICE_SERVICE_NAME_LABEL]: name }),
    [ENDPOINT_SLICE_MANAGED_BY_LABEL]: ENDPOINT_SLICE_CONTROLLER_NAME,
  };
}

function endpointsLabels(service: KubernetesObject): Record<string, string> {
  const labels = stringMap(service.metadata.labels);
  delete labels[HEADLESS_SERVICE_LABEL];
  const clusterIP = record(service.spec)?.clusterIP;
  return {
    ...labels,
    ...(clusterIP === undefined || clusterIP === null || clusterIP === "" || clusterIP === "None" ? { [HEADLESS_SERVICE_LABEL]: "" } : {}),
    [ENDPOINTS_MANAGED_BY_LABEL]: ENDPOINTS_CONTROLLER_NAME,
  };
}

function managedSlice(slice: KubernetesObject): boolean {
  return stringMap(slice.metadata.labels)[ENDPOINT_SLICE_MANAGED_BY_LABEL] === ENDPOINT_SLICE_CONTROLLER_NAME;
}

function setAnnotation(metadata: ObjectMeta, key: string, value: string | undefined): void {
  if (value !== undefined) metadata.annotations = { ...metadata.annotations, [key]: value };
  else if (metadata.annotations?.[key] !== undefined) {
    metadata.annotations = { ...metadata.annotations };
    delete metadata.annotations[key];
  }
}

function podTargetReference(pod: KubernetesObject): RecordValue {
  return {
    kind: "Pod",
    name: objectName(pod) ?? "",
    namespace: objectNamespace(pod) ?? "",
    ...(stringValue(pod.metadata.uid) === undefined ? {} : { uid: pod.metadata.uid }),
  };
}

function endpointHostname(pod: KubernetesObject, service: KubernetesObject): string | undefined {
  const podSpec = record(pod.spec) ?? {};
  const hostname = stringValue(podSpec.hostname);
  return hostname !== undefined && hostname !== "" && podSpec.subdomain === objectName(service) &&
      objectNamespace(pod) === objectNamespace(service)
    ? hostname
    : undefined;
}

function legacyEndpointAddress(
  pod: KubernetesObject,
  service: KubernetesObject,
  ip: string,
): RecordValue {
  const podSpec = record(pod.spec) ?? {};
  const nodeName = stringValue(podSpec.nodeName);
  const hostname = endpointHostname(pod, service);
  return {
    ip,
    ...(nodeName === undefined || nodeName === "" ? {} : { nodeName }),
    ...(hostname === undefined ? {} : { hostname }),
    targetRef: podTargetReference(pod),
  };
}

function endpointSliceEndpoint(
  pod: KubernetesObject,
  service: KubernetesObject,
  ips: string[],
  nodesByName: ReadonlyMap<string, KubernetesObject>,
  topologyHints: boolean,
): RecordValue {
  const spec = record(pod.spec) ?? {};
  const terminating = podIsTerminating(pod);
  const serving = podIsReady(pod);
  const publishNotReady = record(service.spec)?.publishNotReadyAddresses === true;
  const nodeName = stringValue(spec.nodeName);
  const node = nodeName === undefined ? undefined : nodesByName.get(nodeName);
  const zone = stringValue(record(node?.metadata.labels)?.["topology.kubernetes.io/zone"]);
  const hostname = endpointHostname(pod, service);
  const ready = publishNotReady || serving && !terminating;
  const distribution = topologyHints ? undefined : stringValue(record(service.spec)?.trafficDistribution);
  const preferClose = distribution === "PreferClose" || distribution === "PreferSameZone" || distribution === "PreferSameNode";
  const zoneHint = ready && preferClose && zone !== undefined && zone !== "" ? [{ name: zone }] : undefined;
  const nodeHint = ready && distribution === "PreferSameNode" && nodeName !== undefined && nodeName !== ""
    ? [{ name: nodeName }] : undefined;
  return {
    addresses: ips,
    conditions: {
      ready,
      serving,
      terminating,
    },
    targetRef: podTargetReference(pod),
    ...(nodeName === undefined || nodeName === "" ? {} : { nodeName }),
    ...(zone === undefined || zone === "" ? {} : { zone }),
    ...(zoneHint === undefined && nodeHint === undefined ? {} : { hints: {
      ...(zoneHint === undefined ? {} : { forZones: zoneHint }),
      ...(nodeHint === undefined ? {} : { forNodes: nodeHint }),
    } }),
    ...(hostname === undefined ? {} : { hostname }),
  };
}

function legacyAddressType(service: KubernetesObject, pods: KubernetesObject[]): AddressType {
  const spec = record(service.spec) ?? {};
  const family = stringValues(spec.ipFamilies).find((value) => value === "IPv4" || value === "IPv6");
  if (family === "IPv4" || family === "IPv6") return family;
  const clusterIP = stringValue(spec.clusterIP);
  if (clusterIP !== undefined && clusterIP !== "" && clusterIP !== "None") {
    const version = isIP(clusterIP);
    if (version === 4) return "IPv4";
    if (version === 6) return "IPv6";
  }
  for (const pod of pods) {
    const podIP = stringValue(record(pod.status)?.podIP);
    const version = podIP === undefined ? 0 : isIP(podIP);
    if (version === 4) return "IPv4";
    if (version === 6) return "IPv6";
  }
  return "IPv4";
}

function podShouldBeInEndpoints(pod: KubernetesObject, includeTerminating: boolean): boolean {
  if (podIsTerminal(pod) || podAddresses(pod).length === 0) return false;
  return includeTerminating || !podIsTerminating(pod);
}

function endpointSubsets(service: KubernetesObject, pods: KubernetesObject[]): EndpointSubset[] {
  const spec = record(service.spec) ?? {};
  const publishNotReady = spec.publishNotReadyAddresses === true;
  const family = legacyAddressType(service, pods);
  const groups = new Map<string, EndpointSubset>();
  const rawPorts = Array.isArray(spec.ports) ? spec.ports : [];
  const headlessWithoutPorts = rawPorts.length === 0 && spec.clusterIP === "None";

  const addAddress = (ports: RecordValue[], pod: KubernetesObject, address: RecordValue): void => {
    const key = portsKey(ports);
    let group = groups.get(key);
    if (group === undefined) {
      group = { ports, addresses: [], notReadyAddresses: [] };
      groups.set(key, group);
    }
    const ready = publishNotReady || podIsReady(pod) && !podIsTerminating(pod);
    (ready ? group.addresses : group.notReadyAddresses).push(address);
  };

  for (const pod of pods) {
    if (!podShouldBeInEndpoints(pod, publishNotReady)) continue;
    const ip = podAddresses(pod).find((address) => address.addressType === family)?.ip;
    if (ip === undefined) continue;
    const address = legacyEndpointAddress(pod, service, ip);
    if (headlessWithoutPorts) {
      addAddress([], pod, address);
      continue;
    }
    for (const rawPort of rawPorts) {
      const servicePort = record(rawPort);
      if (servicePort === undefined) continue;
      const port = servicePortNumber(servicePort, pod);
      if (port === undefined) continue;
      addAddress([endpointPort(servicePort, port)], pod, address);
    }
  }

  return repackSubsets([...groups.values()]).map(({ ports, addresses }) => ({
    addresses: addresses.filter(({ ready }) => ready).map(({ value }) => value),
    notReadyAddresses: addresses.filter(({ ready }) => !ready).map(({ value }) => value),
    ports,
  }));
}

// Group the endpoints of one address type by the ports that their Pods serve.
function endpointGroups(
  service: KubernetesObject,
  pods: KubernetesObject[],
  nodesByName: ReadonlyMap<string, KubernetesObject>,
  addressType: AddressType,
  topologyHints: boolean,
): EndpointGroup[] {
  const groups = new Map<string, EndpointGroup>();
  for (const pod of pods) {
    if (!podShouldBeInEndpoints(pod, true)) continue;
    const podSpec = record(pod.spec) ?? {};
    const nodeName = stringValue(podSpec.nodeName);
    const node = nodeName === undefined ? undefined : nodesByName.get(nodeName);
    if (node === undefined && record(service.spec)?.publishNotReadyAddresses !== true) continue;
    const ips = podAddresses(pod)
      .filter((address) => address.addressType === addressType)
      .map((address) => address.ip);
    if (ips.length === 0) continue;
    const ports = endpointPortsForPod(service, pod);
    const key = portsKey(ports);
    let group = groups.get(key);
    if (group === undefined) {
      group = { ports, endpoints: [] };
      groups.set(key, group);
    }
    group.endpoints.push(endpointSliceEndpoint(pod, service, ips, nodesByName, topologyHints));
  }
  return [...groups.values()];
}

function emptySlice(service: KubernetesObject, addressType: AddressType): KubernetesObject {
  return {
    apiVersion: "discovery.k8s.io/v1",
    kind: "EndpointSlice",
    metadata: {
      namespace: objectNamespace(service),
      labels: endpointSliceLabels(service),
      ownerReferences: serviceOwnerReferences(service),
    },
    addressType,
    ports: [],
    endpoints: [],
  };
}

function endpointPortsKey(ports: RecordValue[]): string {
  const ordered = [...ports].sort((left, right) => JSON.stringify(left).localeCompare(JSON.stringify(right)));
  return JSON.stringify(ordered.map((port) => [
    stringValue(port.name) ?? "",
    typeof port.port === "number" ? port.port : null,
    stringValue(port.protocol) ?? "TCP",
    stringValue(port.appProtocol) ?? null,
  ]));
}

// Derive the first free name from the Service, address type and ports, so a repeated create cannot duplicate a slice.
function newSliceName(serviceKey: string, slice: KubernetesObject, taken: (name: string) => boolean): string {
  const identity = `${serviceKey}/${String(slice.addressType)}/${endpointPortsKey(records(slice.ports))}`;
  for (let index = 0; ; index += 1) {
    const name = `eps-${createHash("sha256").update(`${identity}/${index}`).digest("hex").slice(0, 32)}`;
    if (!taken(name)) return name;
  }
}

function desiredEndpoints(service: KubernetesObject, pods: KubernetesObject[]): KubernetesObject | undefined {
  const name = objectName(service);
  const namespace = objectNamespace(service);
  if (name === undefined || namespace === undefined) return undefined;
  const subsets = endpointSubsets(service, pods);
  const truncated = truncateSubsets(subsets, MAX_ENDPOINTS_CAPACITY);
  return {
    apiVersion: "v1",
    kind: "Endpoints",
    metadata: {
      name,
      namespace,
      labels: endpointsLabels(service),
      ...(truncated ? { annotations: { [OVER_CAPACITY_ANNOTATION]: "truncated" } } : {}),
    },
    subsets,
  };
}

function isConflict(error: unknown): boolean {
  return error instanceof ApiError && error.reason === "Conflict";
}

// Finish all operations even if one fails. The queue retries conflicts without reporting them.
async function settleAll(operations: Promise<void>[]): Promise<void> {
  const errors = (await Promise.allSettled(operations)).flatMap((result) => result.status === "rejected" ? [result.reason as unknown] : []);
  if (errors.length === 0) return;
  const failures = errors.filter((error) => !isConflict(error));
  if (failures.length > 1) throw new AggregateError(failures, "Service endpoint reconciliation failed");
  throw failures[0] ?? errors[0];
}

export interface ServiceEndpointControllerOptions {
  concurrentServiceEndpointSyncs?: number;
  onError?: (error: unknown) => void;
}

export class ServiceEndpointController {
  private readonly onError: (error: unknown) => void;
  private readonly concurrentServiceEndpointSyncs: number;
  private readonly recorder: ControllerEventRecorder;
  private readonly topologyHints = new EndpointTopologyHints();
  private readonly triggerTimes = new EndpointTriggerTimes();

  constructor(
    private readonly store: ObjectStore,
    private readonly registry: ResourceRegistry,
    options: ServiceEndpointControllerOptions = {},
  ) {
    this.onError = options.onError ?? ((error) => console.error("service endpoint reconciliation failed", error));
    this.concurrentServiceEndpointSyncs = options.concurrentServiceEndpointSyncs ?? 5;
    if (!Number.isSafeInteger(this.concurrentServiceEndpointSyncs) || this.concurrentServiceEndpointSyncs < 1 ||
      this.concurrentServiceEndpointSyncs > 50) throw new RangeError("concurrentServiceEndpointSyncs must be between 1 and 50");
    this.recorder = new ControllerEventRecorder(store, registry.getByPlural("events"), "endpoint-slice-controller");
  }

  async run(signal: AbortSignal): Promise<void> {
    const resources = {
      services: this.registry.getByPlural("services"),
      pods: this.registry.getByPlural("pods"),
      nodes: this.registry.getByPlural("nodes"),
      endpoints: this.registry.getByPlural("endpoints"),
      slices: this.registry.getByPlural("endpointslices", "discovery.k8s.io", "v1"),
    };
    if (resources.services === undefined || resources.pods === undefined) return;
    const indexes = {
      services: new EndpointObjectIndex(objectNamespace),
      pods: new EndpointObjectIndex(objectNamespace),
      nodes: new EndpointObjectIndex(() => undefined),
      endpoints: new EndpointObjectIndex(metadataKey),
      slices: new EndpointObjectIndex(sliceServiceKey),
    };
    const podLabels = new PodLabelIndex((namespace) => indexes.pods.group(namespace),
      (namespace) => indexes.pods.groupSize(namespace));
    const podNodes = new EndpointPodNodeIndex(() => indexes.pods.all());
    const serviceSelectors = new ServiceSelectorIndex((namespace) => indexes.services.group(namespace),
      (namespace) => indexes.services.groupSize(namespace));
    type Kind = keyof typeof indexes;
    const watched = (Object.keys(resources) as Kind[]).flatMap((kind) => {
      const resource = resources[kind];
      return resource === undefined ? [] : [{ kind, resource }];
    });
    const ready = new Set<Kind>();
    const queue = new KeyedReconcileQueue(signal, this.concurrentServiceEndpointSyncs,
      (key) => this.reconcileService(signal, key, indexes, podLabels, indexes.slices), this.onError);
    const enqueue = (key: string | undefined): void => {
      if (key !== undefined && ready.size === watched.length) queue.request(key);
    };
    let started = false;
    const enqueueAll = (): void => {
      for (const [key] of indexes.services.all()) enqueue(key);
      for (const [key, endpoint] of indexes.endpoints.all()) {
        // Endpoints of a Service deleted while the controller was down may lack the label.
        if (started ? stringMap(endpoint.metadata.labels)[ENDPOINTS_MANAGED_BY_LABEL] === ENDPOINTS_CONTROLLER_NAME
          : endpoint.metadata.annotations?.[LEADER_ANNOTATION] === undefined) enqueue(key);
      }
      for (const slice of indexes.slices.all().values()) if (managedSlice(slice)) enqueue(sliceServiceKey(slice));
      started = true;
    };
    const changed = (kind: Kind, change: StoreChange): void => {
      const index = indexes[kind];
      const key = index.key(change.object);
      if (key === undefined) return;
      const indexedPrevious = index.get(key);
      const previous = indexedPrevious ?? change.previous;
      const current = change.type === "DELETED" ? undefined : change.object;
      if (change.type === "DELETED") index.remove(key);
      else if (current !== undefined) index.set(current);
      if (kind === "pods") {
        podLabels.update(indexedPrevious, current);
        podNodes.update(key, indexedPrevious, current);
      }
      if (kind === "services") {
        serviceSelectors.update(indexedPrevious, current);
        enqueue(key);
      } else if (kind === "pods") {
        if (previous !== undefined && current !== undefined && isDeepStrictEqual(previous, current)) return;
        const affected = previous !== undefined && current !== undefined &&
          previous.metadata.namespace === current.metadata.namespace && isDeepStrictEqual(previous.metadata.labels, current.metadata.labels)
          ? [current] : [previous, current];
        for (const pod of affected) {
          if (pod === undefined) continue;
          for (const service of serviceSelectors.matching(pod)) enqueue(service);
        }
      } else if (kind === "nodes") {
        if (ready.size !== watched.length) return;
        const sameZone = previous !== undefined && current !== undefined && nodeZone(previous) === nodeZone(current);
        if (sameZone && nodeReady(previous) === nodeReady(current)) return;
        this.topologyHints.invalidateNodes();
        for (const service of this.topologyHints.overloadedServices(indexes.nodes.all().values())) enqueue(service);
        const node = objectName(change.object);
        if (sameZone || node === undefined) return;
        const affected = new Set<string>();
        for (const podKey of podNodes.forNode(node)) {
          const pod = indexes.pods.get(podKey);
          if (pod !== undefined) for (const service of serviceSelectors.matching(pod)) affected.add(service);
        }
        for (const service of affected) enqueue(service);
      } else if (kind === "endpoints") {
        if ([previous, current].some((endpoint) => endpoint !== undefined &&
          stringMap(endpoint.metadata.labels)[ENDPOINTS_MANAGED_BY_LABEL] === ENDPOINTS_CONTROLLER_NAME)) enqueue(key);
      } else {
        for (const slice of [previous, current]) {
          if (slice !== undefined && managedSlice(slice)) enqueue(sliceServiceKey(slice));
        }
      }
    };
    try {
      await Promise.all(watched.map(({ kind, resource }) =>
        runWatchLoop(this.store, { resource, includeInitialState: true,
          ...(kind === "pods" ? { projectInitialObject: projectEndpointPod, projectLiveChange: projectEndpointPodChange,
            projectedObjectsOwned: true } : {}) }, signal, {
          onInitial: (changes) => {
            const index = indexes[kind];
            const previousServices = kind === "services" ? [...index.all().keys()] : [];
            if (kind === "pods") { podLabels.clear(); podNodes.clear(); }
            if (kind === "nodes") this.topologyHints.invalidateNodes();
            if (kind === "services") serviceSelectors.clear();
            index.clear();
            for (const change of changes) index.set(change.object);
            ready.add(kind);
            if (ready.size === watched.length) enqueueAll();
            // A Service may have been deleted while the watch was interrupted.
            for (const key of previousServices) enqueue(key);
          },
          onChange: (change) => changed(kind, change),
          onError: this.onError,
        })));
    } finally {
      await queue.settled();
    }
  }

  private async reconcileService(signal: AbortSignal, key: string, indexes: {
    services: EndpointObjectIndex;
    pods: EndpointObjectIndex;
    nodes: EndpointObjectIndex;
    endpoints: EndpointObjectIndex;
    slices: EndpointObjectIndex;
  }, podLabels: PodLabelIndex, writtenSlices?: EndpointObjectIndex): Promise<void> {
    if (signal.aborted) return;
    const endpointResource = this.registry.getByPlural("endpoints");
    const sliceResource = this.registry.getByPlural("endpointslices", "discovery.k8s.io", "v1");
    const service = indexes.services.get(key);
    const slices = [...indexes.slices.group(key)].filter(managedSlice);
    const operations: Promise<void>[] = [];
    if (service === undefined) {
      this.triggerTimes.delete(key);
      this.topologyHints.delete(key);
      const endpoint = indexes.endpoints.get(key);
      if (endpoint !== undefined && endpointResource !== undefined) operations.push(this.deleteLeftoverEndpoints(endpointResource, endpoint));
      if (sliceResource !== undefined) operations.push(this.writeSlices(slices, (slice) => this.deleteSlice(sliceResource, slice, writtenSlices)));
      return settleAll(operations);
    }
    const namespace = objectNamespace(service);
    const selector = serviceEndpointSelector(service);
    // Like upstream, keep existing endpoints when a Service loses its selector or becomes an ExternalName Service.
    if (namespace === undefined || selector === undefined) return;
    const pods = podLabels.matching(namespace, selector)
      .sort((left, right) => (objectName(left) ?? "").localeCompare(objectName(right) ?? ""));
    const triggerTime = this.triggerTimes.observe(key, service, pods);
    const endpoint = desiredEndpoints(service, pods);
    if (endpoint !== undefined && endpointResource !== undefined) operations.push(this.reconcileObject(endpointResource, endpoint, triggerTime));
    if (sliceResource !== undefined && objectName(service) !== undefined) {
      operations.push(this.reconcileSlices(sliceResource, key, service, pods, indexes, slices, triggerTime, writtenSlices));
    }
    // One failure, such as a quota on Endpoints, must not hold back the other resource.
    await settleAll(operations);
  }

  private async reconcileSlices(
    resource: ResourceDefinition,
    key: string,
    service: KubernetesObject,
    pods: KubernetesObject[],
    indexes: { nodes: EndpointObjectIndex; slices: EndpointObjectIndex },
    existing: KubernetesObject[],
    triggerTime: string | undefined,
    written: EndpointObjectIndex | undefined,
  ): Promise<void> {
    const operations: Promise<void>[] = [];
    const nodes = indexes.nodes.all();
    const addressTypes: unknown[] = serviceAddressTypes(service);
    const unsupported = existing.filter((slice) => !addressTypes.includes(slice.addressType));
    for (const { addressType } of unsupported) this.topologyHints.remove(key, String(addressType));
    operations.push(this.writeSlices(unsupported, (slice) => this.deleteSlice(resource, slice, written)));

    const topologyHints = topologyHintsEnabled(service);
    for (const addressType of serviceAddressTypes(service)) {
      const placeholder = emptySlice(service, addressType);
      const plan = planEndpointSlices({
        existing: existing.filter((slice) => slice.addressType === addressType),
        groups: endpointGroups(service, pods, nodes, addressType, topologyHints),
        placeholder, maximum: MAX_ENDPOINTS_PER_SLICE, ignoreHints: topologyHints,
      });
      const event = topologyHints ? this.topologyHints.assign(key, addressType, plan, nodes.values())
        : this.topologyHints.remove(key, addressType);
      if (event !== undefined) operations.push(this.recorder.record(service, event.type, event.reason, event.message).catch(this.onError));
      recycleEndpointSlices(plan, placeholder);
      for (const slice of [...plan.create, ...plan.update]) setAnnotation(slice.metadata, TRIGGER_TIME_ANNOTATION, triggerTime);
      const names = new Set<string>();
      for (const slice of plan.create) {
        slice.metadata.name = newSliceName(key, slice, (name) =>
          names.has(name) || indexes.slices.get(objectKey(String(slice.metadata.namespace), name)) !== undefined);
        names.add(slice.metadata.name);
      }
      operations.push((async () => {
        // Create before deleting, so the endpoints of a replaced slice stay available. A terminating Service gets no new slices.
        if (service.metadata.deletionTimestamp === undefined) {
          await this.writeSlices(plan.create, async (slice) => {
            const created = await this.createObject(resource, slice);
            if (created !== undefined) written?.set(created);
          });
        }
        await settleAll([
          this.writeSlices(plan.update, async (slice) => {
            try {
              const updated = await this.store.update(resource, slice, slice.metadata.resourceVersion);
              written?.set(updated);
            } catch (error) {
              // The watch reports the deletion and requests the Service again.
              if (!(error instanceof ApiError && error.reason === "NotFound")) throw error;
            }
          }),
          this.writeSlices(plan.remove, (slice) => this.deleteSlice(resource, slice, written)),
        ]);
      })());
    }
    await settleAll(operations);
  }

  // Write one slice at a time and continue with the others when a write fails.
  private async writeSlices(slices: KubernetesObject[], write: (slice: KubernetesObject) => Promise<void>): Promise<void> {
    const results: Promise<void>[] = [];
    for (const slice of slices) {
      const result = write(slice);
      results.push(result);
      await result.catch(() => {});
    }
    await settleAll(results);
  }

  private async deleteSlice(resource: ResourceDefinition, slice: KubernetesObject, written: EndpointObjectIndex | undefined): Promise<void> {
    await this.deleteObject(resource, slice);
    const key = metadataKey(slice);
    if (key !== undefined) written?.remove(key);
  }

  // Endpoints follow their Service, whoever created them. Ask the store first because
  // the Service may have been created again before its watch event arrived.
  private async deleteLeftoverEndpoints(resource: ResourceDefinition, endpoint: KubernetesObject): Promise<void> {
    const services = this.registry.getByPlural("services");
    const name = objectName(endpoint);
    if (services === undefined || name === undefined || await this.store.get(services, objectNamespace(endpoint), name) !== undefined) return;
    await this.deleteObject(resource, endpoint);
  }

  private async createObject(resource: ResourceDefinition, desired: KubernetesObject): Promise<KubernetesObject | undefined> {
    const namespace = resource.namespaced ? objectNamespace(desired) : undefined;
    const created = structuredClone(desired);
    created.metadata.uid = randomUUID();
    created.metadata.creationTimestamp = new Date().toISOString();
    try {
      return await this.store.create(resource, created);
    } catch (error) {
      const namespaces = this.registry.getByPlural("namespaces");
      if (error instanceof ApiError && error.reason === "Forbidden" && namespace !== undefined && namespaces !== undefined) {
        const currentNamespace = await this.store.get(namespaces, undefined, namespace);
        if (currentNamespace?.metadata.deletionTimestamp !== undefined || currentNamespace?.status?.phase === "Terminating") return undefined;
      }
      throw error;
    }
  }

  private async reconcileObject(resource: ResourceDefinition, desired: KubernetesObject, triggerTime?: string): Promise<void> {
    const namespace = resource.namespaced ? objectNamespace(desired) : undefined;
    const name = objectName(desired);
    if (name === undefined) return;
    const current = await this.store.get(resource, namespace, name);
    if (current === undefined) {
      const created = { ...desired, metadata: { ...desired.metadata } };
      setAnnotation(created.metadata, TRIGGER_TIME_ANNOTATION, triggerTime);
      await this.createObject(resource, created);
      return;
    }

    const { annotations, ...metadata } = structuredClone(desired.metadata);
    const updated: KubernetesObject = {
      ...structuredClone(current),
      ...structuredClone(desired),
      metadata: {
        ...structuredClone(current.metadata),
        ...metadata,
        uid: current.metadata.uid,
        creationTimestamp: current.metadata.creationTimestamp,
        resourceVersion: current.metadata.resourceVersion,
      },
    };
    setAnnotation(updated.metadata, OVER_CAPACITY_ANNOTATION, annotations?.[OVER_CAPACITY_ANNOTATION]);
    if (isDeepStrictEqual(current, updated)) return;
    // The trigger time describes a change and is not a reason to write the object.
    setAnnotation(updated.metadata, TRIGGER_TIME_ANNOTATION, triggerTime);
    await this.store.update(resource, updated, current.metadata.resourceVersion);
  }

  private async deleteObject(resource: ResourceDefinition, object: KubernetesObject): Promise<void> {
    const name = objectName(object);
    if (name === undefined) return;
    try {
      await this.store.delete(resource, resource.namespaced ? objectNamespace(object) : undefined, name, object.metadata.resourceVersion);
    } catch (error) {
      if (error instanceof ApiError && error.reason === "NotFound") return;
      throw error;
    }
  }
}
