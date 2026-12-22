import { runWatchLoop } from "../storage/watch-loop.js";
import { KeyedReconcileQueue } from "./keyed-reconcile-queue.js";
import { PodLabelIndex } from "./pod-label-index.js";
import { EndpointPodNodeIndex, projectEndpointPod, projectEndpointPodChange } from "./endpoint-pod.js";
import { serviceEndpointSelector, ServiceSelectorIndex } from "./service-selector-index.js";
import { record } from "../api/json.js";
import { createHash, randomUUID } from "node:crypto";
import { isIP } from "node:net";
import { isDeepStrictEqual } from "node:util";
import { ApiError } from "../api/errors.js";
import type { ResourceRegistry } from "../api/resources.js";
import type { KubernetesObject, OwnerReference } from "../api/types.js";
import type { ObjectStore } from "../storage/object-store.js";
import type { StoreChange } from "../storage/object-store.js";

const ENDPOINTS_MANAGED_BY_LABEL = "endpoints.kubernetes.io/managed-by";
const ENDPOINT_SLICE_SERVICE_NAME_LABEL = "kubernetes.io/service-name";
const ENDPOINT_SLICE_MANAGED_BY_LABEL = "endpointslice.kubernetes.io/managed-by";
const HEADLESS_SERVICE_LABEL = "service.kubernetes.io/headless";
const ENDPOINTS_CONTROLLER_NAME = "endpoint-controller";
const ENDPOINT_SLICE_CONTROLLER_NAME = "endpointslice-controller.k8s.io";
const MAX_ENDPOINTS_PER_SLICE = 100;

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

function endpointPortsKey(ports: RecordValue[]): string {
  const ordered = [...ports].sort((left, right) => JSON.stringify(left).localeCompare(JSON.stringify(right)));
  return JSON.stringify(ordered.map((port) => [
    stringValue(port.name) ?? "",
    typeof port.port === "number" ? port.port : null,
    stringValue(port.protocol) ?? "TCP",
    stringValue(port.appProtocol) ?? null,
  ]));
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
  const clusterIP = record(service.spec)?.clusterIP;
  return {
    ...serviceLabels(service),
    ...(clusterIP === undefined || clusterIP === null || clusterIP === "" || clusterIP === "None" ? { [HEADLESS_SERVICE_LABEL]: "" } : {}),
    [ENDPOINTS_MANAGED_BY_LABEL]: ENDPOINTS_CONTROLLER_NAME,
  };
}

function podTargetReference(pod: KubernetesObject): RecordValue {
  return {
    apiVersion: "v1",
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
  const distribution = stringValue(record(service.spec)?.trafficDistribution);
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

function endpointAddressKey(ip: string, uid: string | undefined): string {
  return ip + "\0" + (uid === undefined ? "0" : "1" + uid);
}

function endpointSubsets(service: KubernetesObject, pods: KubernetesObject[]): RecordValue[] {
  const spec = record(service.spec) ?? {};
  const publishNotReady = spec.publishNotReadyAddresses === true;
  const family = legacyAddressType(service, pods);
  const groups = new Map<string, {
    ports: RecordValue[];
    addresses: RecordValue[];
    notReadyAddresses: RecordValue[];
    addressKeys?: Set<string>;
    notReadyKeys?: Set<string>;
  }>();
  const rawPorts = Array.isArray(spec.ports) ? spec.ports : [];
  const headlessWithoutPorts = rawPorts.length === 0 && spec.clusterIP === "None";

  const addAddress = (ports: RecordValue[], pod: KubernetesObject, ip: string): void => {
    const key = endpointPortsKey(ports);
    let group = groups.get(key);
    if (group === undefined) {
      group = { ports, addresses: [], notReadyAddresses: [] };
      groups.set(key, group);
    }
    const address = legacyEndpointAddress(pod, service, ip);
    const ready = publishNotReady || podIsReady(pod) && !podIsTerminating(pod);
    const target = ready ? group.addresses : group.notReadyAddresses;
    let keys = ready ? group.addressKeys : group.notReadyKeys;
    if (keys === undefined && target.length >= 32) {
      keys = new Set(target.map((current) => endpointAddressKey(String(current.ip), stringValue(record(current.targetRef)?.uid))));
      if (ready) group.addressKeys = keys;
      else group.notReadyKeys = keys;
    }
    const uid = stringValue(record(address.targetRef)?.uid);
    if (keys !== undefined) {
      const key = endpointAddressKey(ip, uid);
      if (keys.has(key)) return;
      keys.add(key);
    } else if (target.some((current) => current.ip === ip && record(current.targetRef)?.uid === uid)) return;
    target.push(address);
  };

  for (const pod of pods) {
    if (!podShouldBeInEndpoints(pod, publishNotReady)) continue;
    const ip = podAddresses(pod).find((address) => address.addressType === family)?.ip;
    if (ip === undefined) continue;
    if (headlessWithoutPorts) {
      addAddress([], pod, ip);
      continue;
    }
    for (const rawPort of rawPorts) {
      const servicePort = record(rawPort);
      if (servicePort === undefined) continue;
      const port = servicePortNumber(servicePort, pod);
      if (port === undefined) continue;
      addAddress([endpointPort(servicePort, port)], pod, ip);
    }
  }

  return [...groups.values()]
    .filter((group) => group.addresses.length > 0 || group.notReadyAddresses.length > 0)
    .map((group) => ({
      addresses: group.addresses,
      notReadyAddresses: group.notReadyAddresses,
      ports: group.ports,
    }));
}

function endpointSlices(
  service: KubernetesObject,
  pods: KubernetesObject[],
  nodesByName: ReadonlyMap<string, KubernetesObject>,
): KubernetesObject[] {
  const name = objectName(service);
  const namespace = objectNamespace(service);
  if (name === undefined || namespace === undefined) return [];
  const desired: KubernetesObject[] = [];

  for (const addressType of serviceAddressTypes(service)) {
    const groups = new Map<string, { ports: RecordValue[]; endpoints: RecordValue[] }>();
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
      const key = endpointPortsKey(ports);
      let group = groups.get(key);
      if (group === undefined) {
        group = { ports, endpoints: [] };
        groups.set(key, group);
      }
      group.endpoints.push(endpointSliceEndpoint(pod, service, ips, nodesByName));
    }

    if (groups.size === 0) {
      groups.set(endpointPortsKey([]), { ports: [], endpoints: [] });
    }

    const orderedGroups = [...groups.entries()].sort(([left], [right]) => left.localeCompare(right));
    for (const [portsKey, group] of orderedGroups) {
      for (let offset = 0, sliceIndex = 0; offset < Math.max(group.endpoints.length, 1); offset += MAX_ENDPOINTS_PER_SLICE, sliceIndex += 1) {
        const endpoints = group.endpoints.slice(offset, offset + MAX_ENDPOINTS_PER_SLICE);
        const identity = `${namespace}/${name}/${addressType}/${portsKey}/${sliceIndex}`;
        const generatedName = `eps-${createHash("sha256").update(identity).digest("hex").slice(0, 32)}`;
        desired.push({
          apiVersion: "discovery.k8s.io/v1",
          kind: "EndpointSlice",
          metadata: {
            name: generatedName,
            namespace,
            labels: endpointSliceLabels(service),
            ownerReferences: serviceOwnerReferences(service),
          },
          addressType,
          ports: group.ports,
          endpoints,
        });
      }
    }
  }
  return desired;
}

function desiredEndpoints(service: KubernetesObject, pods: KubernetesObject[]): KubernetesObject | undefined {
  const name = objectName(service);
  const namespace = objectNamespace(service);
  if (name === undefined || namespace === undefined) return undefined;
  return {
    apiVersion: "v1",
    kind: "Endpoints",
    metadata: {
      name,
      namespace,
      labels: endpointsLabels(service),
    },
    subsets: endpointSubsets(service, pods),
  };
}

export interface ServiceEndpointControllerOptions {
  concurrentServiceEndpointSyncs?: number;
  onError?: (error: unknown) => void;
}

export class ServiceEndpointController {
  private readonly onError: (error: unknown) => void;
  private readonly concurrentServiceEndpointSyncs: number;

  constructor(
    private readonly store: ObjectStore,
    private readonly registry: ResourceRegistry,
    options: ServiceEndpointControllerOptions = {},
  ) {
    this.onError = options.onError ?? ((error) => console.error("service endpoint reconciliation failed", error));
    this.concurrentServiceEndpointSyncs = options.concurrentServiceEndpointSyncs ?? 5;
    if (!Number.isSafeInteger(this.concurrentServiceEndpointSyncs) || this.concurrentServiceEndpointSyncs < 1 ||
      this.concurrentServiceEndpointSyncs > 50) throw new RangeError("concurrentServiceEndpointSyncs must be between 1 and 50");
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
      (key) => this.reconcileService(signal, key, indexes, podLabels), this.onError);
    const enqueue = (key: string | undefined): void => {
      if (key !== undefined && ready.size === watched.length) queue.request(key);
    };
    const enqueueAll = (): void => {
      for (const [key] of indexes.services.all()) enqueue(key);
      for (const [key, endpoint] of indexes.endpoints.all()) {
        if (stringMap(endpoint.metadata.labels)[ENDPOINTS_MANAGED_BY_LABEL] === ENDPOINTS_CONTROLLER_NAME) enqueue(key);
      }
      for (const slice of indexes.slices.all().values()) {
        if (stringMap(slice.metadata.labels)[ENDPOINT_SLICE_MANAGED_BY_LABEL] === ENDPOINT_SLICE_CONTROLLER_NAME) enqueue(sliceServiceKey(slice));
      }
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
        const zone = (node: KubernetesObject | undefined): string | undefined =>
          node === undefined ? undefined : stringValue(record(node.metadata.labels)?.["topology.kubernetes.io/zone"]);
        if (ready.size !== watched.length || (previous !== undefined && current !== undefined && zone(previous) === zone(current))) return;
        const node = objectName(change.object);
        if (node === undefined) return;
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
          if (slice !== undefined && stringMap(slice.metadata.labels)[ENDPOINT_SLICE_MANAGED_BY_LABEL] === ENDPOINT_SLICE_CONTROLLER_NAME) {
            enqueue(sliceServiceKey(slice));
          }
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
            if (kind === "pods") { podLabels.clear(); podNodes.clear(); }
            if (kind === "services") serviceSelectors.clear();
            index.clear();
            for (const change of changes) index.set(change.object);
            ready.add(kind);
            if (ready.size === watched.length) enqueueAll();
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
  }, podLabels: PodLabelIndex): Promise<void> {
    if (signal.aborted) return;
    const endpointResource = this.registry.getByPlural("endpoints");
    const sliceResource = this.registry.getByPlural("endpointslices", "discovery.k8s.io", "v1");
    const service = indexes.services.get(key);
    const desiredSlices = new Set<string>();
    const namespace = service === undefined ? undefined : objectNamespace(service);
    const selector = service === undefined ? undefined : serviceEndpointSelector(service);
    if (service !== undefined && namespace !== undefined && service.metadata.deletionTimestamp === undefined && selector !== undefined) {
      const pods = podLabels.matching(namespace, selector)
        .sort((left, right) => (objectName(left) ?? "").localeCompare(objectName(right) ?? ""));
      const endpoint = desiredEndpoints(service, pods);
      if (endpoint !== undefined && endpointResource !== undefined) await this.reconcileObject(endpointResource, endpoint);
      if (sliceResource !== undefined) {
        for (const slice of endpointSlices(service, pods, indexes.nodes.all())) {
          const sliceKey = metadataKey(slice);
          if (sliceKey === undefined) continue;
          desiredSlices.add(sliceKey);
          await this.reconcileObject(sliceResource, slice);
        }
      }
    }
    if (service === undefined && endpointResource !== undefined) {
      const endpoint = indexes.endpoints.get(key);
      if (endpoint !== undefined && stringMap(endpoint.metadata.labels)[ENDPOINTS_MANAGED_BY_LABEL] === ENDPOINTS_CONTROLLER_NAME) {
        await this.deleteObject(endpointResource, endpoint);
      }
    }
    if (sliceResource !== undefined) {
      for (const slice of indexes.slices.group(key)) {
        if (stringMap(slice.metadata.labels)[ENDPOINT_SLICE_MANAGED_BY_LABEL] !== ENDPOINT_SLICE_CONTROLLER_NAME) continue;
        const sliceKey = metadataKey(slice);
        if (sliceKey !== undefined && !desiredSlices.has(sliceKey)) await this.deleteObject(sliceResource, slice);
      }
    }
  }

  private async reconcileObject(
    resource: NonNullable<ReturnType<ResourceRegistry["getByPlural"]>>,
    desired: KubernetesObject,
  ): Promise<void> {
    const namespace = resource.namespaced ? objectNamespace(desired) : undefined;
    const name = objectName(desired);
    if (name === undefined) return;
    const current = await this.store.get(resource, namespace, name);
    if (current === undefined) {
      const created = structuredClone(desired);
      created.metadata.uid = randomUUID();
      created.metadata.creationTimestamp = new Date().toISOString();
      try {
        await this.store.create(resource, created);
      } catch (error) {
        const namespaces = this.registry.getByPlural("namespaces");
        if (error instanceof ApiError && error.reason === "Forbidden" && namespace !== undefined && namespaces !== undefined) {
          const currentNamespace = await this.store.get(namespaces, undefined, namespace);
          if (currentNamespace?.metadata.deletionTimestamp !== undefined || currentNamespace?.status?.phase === "Terminating") return;
        }
        throw error;
      }
      return;
    }

    const updated: KubernetesObject = {
      ...structuredClone(current),
      ...structuredClone(desired),
      metadata: {
        ...structuredClone(current.metadata),
        ...structuredClone(desired.metadata),
        uid: current.metadata.uid,
        creationTimestamp: current.metadata.creationTimestamp,
        resourceVersion: current.metadata.resourceVersion,
      },
    };
    if (isDeepStrictEqual(current, updated)) return;
    await this.store.update(resource, updated, current.metadata.resourceVersion);
  }

  private async deleteObject(
    resource: NonNullable<ReturnType<ResourceRegistry["getByPlural"]>>,
    object: KubernetesObject,
  ): Promise<void> {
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
