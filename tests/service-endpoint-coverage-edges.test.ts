import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry, type ResourceDefinition } from "../src/api/resources.js";
import type { KubernetesObject } from "../src/api/types.js";
import { ServiceEndpointController } from "../src/cluster/service-endpoint-controller.js";
import { PodLabelIndex } from "../src/cluster/pod-label-index.js";
import { MemoryObjectStore } from "../src/storage/memory-object-store.js";
import type { StoreChange, StoreWatchEvent, WatchOptions, WatchSubscription } from "../src/storage/object-store.js";

type IndexView = {
  get(key: string): KubernetesObject | undefined;
  all(): ReadonlyMap<string, KubernetesObject>;
  group(key: string): Iterable<KubernetesObject>;
};

type ReconciliationIndexes = {
  services: IndexView;
  pods: IndexView;
  nodes: IndexView;
  endpoints: IndexView;
  slices: IndexView;
};

type ControllerProbe = {
  reconcileService(signal: AbortSignal, key: string, indexes: unknown, podLabels: PodLabelIndex): Promise<void>;
  reconcileObject(resource: ResourceDefinition, desired: KubernetesObject): Promise<void>;
  deleteObject(resource: ResourceDefinition, object: KubernetesObject): Promise<void>;
};

function object(value: unknown): KubernetesObject {
  return value as KubernetesObject;
}

function nameOf(value: KubernetesObject): string | undefined {
  return typeof value.metadata.name === "string" ? value.metadata.name : undefined;
}

function namespaceOf(value: KubernetesObject): string | undefined {
  return typeof value.metadata.namespace === "string" ? value.metadata.namespace : undefined;
}

function metadataIdentity(value: KubernetesObject): string | undefined {
  const name = nameOf(value), namespace = namespaceOf(value);
  return name === undefined ? undefined : namespace === undefined ? name : `${namespace}/${name}`;
}

function indexView(
  values: readonly KubernetesObject[],
  identity: (value: KubernetesObject) => string | undefined,
  groupName: (value: KubernetesObject) => string | undefined,
): IndexView {
  const items = new Map<string, KubernetesObject>();
  const groups = new Map<string, KubernetesObject[]>();
  for (const value of values) {
    const key = identity(value);
    if (key !== undefined) items.set(key, value);
    const group = groupName(value);
    if (group !== undefined) {
      const valuesInGroup = groups.get(group) ?? [];
      valuesInGroup.push(value);
      groups.set(group, valuesInGroup);
    }
  }
  return {
    get: (key) => items.get(key),
    all: () => items,
    group: (key) => groups.get(key) ?? [],
  };
}

function indexState(input: {
  services?: KubernetesObject[];
  pods?: KubernetesObject[];
  nodes?: KubernetesObject[];
  endpoints?: KubernetesObject[];
  slices?: KubernetesObject[];
}): ReconciliationIndexes {
  const serviceSliceKey = (value: KubernetesObject): string | undefined => {
    const namespace = namespaceOf(value);
    const name = value.metadata.labels?.["kubernetes.io/service-name"];
    return namespace === undefined || typeof name !== "string" ? undefined : `${namespace}/${name}`;
  };
  return {
    services: indexView(input.services ?? [], metadataIdentity, namespaceOf),
    pods: indexView(input.pods ?? [], metadataIdentity, namespaceOf),
    nodes: indexView(input.nodes ?? [], nameOf, () => undefined),
    endpoints: indexView(input.endpoints ?? [], metadataIdentity, () => undefined),
    slices: indexView(input.slices ?? [], metadataIdentity, serviceSliceKey),
  };
}

function controllerProbe(controller: ServiceEndpointController): ControllerProbe {
  return controller as unknown as ControllerProbe;
}

async function reconcile(
  controller: ServiceEndpointController,
  key: string,
  indexes: ReconciliationIndexes,
  signal = new AbortController().signal,
): Promise<void> {
  const podLabels = new PodLabelIndex((namespace) => indexes.pods.group(namespace),
    (namespace) => [...indexes.pods.group(namespace)].length);
  await controllerProbe(controller).reconcileService(signal, key, indexes, podLabels);
}

test("endpoint reconciliation handles IPv6, malformed ports, duplicate addresses, and projections", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const endpoints = registry.getByPlural("endpoints")!;
  const slices = registry.getByPlural("endpointslices", "discovery.k8s.io", "v1")!;
  const controller = new ServiceEndpointController(store, registry);
  const service = object({
    apiVersion: "v1", kind: "Service",
    metadata: {
      name: "v6", namespace: "ns",
      labels: {
        app: "web", "kubernetes.io/service-name": "spoofed",
        "endpointslice.kubernetes.io/managed-by": "spoofed", "service.kubernetes.io/headless": "spoofed",
        ignored: 42,
      },
    },
    spec: {
      selector: { app: "web" }, clusterIP: "2001:db8::1", ipFamilies: ["unexpected"],
      publishNotReadyAddresses: true, trafficDistribution: "PreferClose",
      ports: [
        { name: "fallback", port: 443, targetPort: null },
        { port: 444, targetPort: null },
        { name: "invalid-number", port: 80, targetPort: 0 },
        { name: "invalid-fallback", port: 0, targetPort: "" },
        { name: "invalid-type", port: 81, targetPort: true },
        { name: "unmatched", port: 82, targetPort: "http" },
        null,
      ],
    },
  });
  const ready = object({
    apiVersion: "v1", kind: "Pod", metadata: { name: "v6-a", namespace: "ns", uid: "shared", labels: { app: "web", ignored: 42 } },
    spec: { hostname: "edge", subdomain: "v6" },
    status: { phase: "Running", podIP: "2001:db8::5", podIPs: [{ ip: "2001:db8::5" }, { ip: 9 }], conditions: [{ type: "Ready", status: "False" }] },
  });
  const duplicate = object({
    apiVersion: "v1", kind: "Pod", metadata: { name: "v6-b", namespace: "ns", uid: "shared", labels: { app: "web" } },
    spec: { containers: [{ ports: "malformed" }], initContainers: [{ restartPolicy: "Always", ports: "malformed" }] },
    status: { phase: "Running", podIP: "2001:db8::5", conditions: "malformed" },
  });
  const noSpec = object({
    apiVersion: "v1", kind: "Pod", metadata: { name: "v6-c", namespace: "ns", uid: "v6-c", labels: { app: "web" } },
    status: { phase: "Running", podIP: "2001:db8::6", conditions: [] },
  });
  const terminal = object({
    apiVersion: "v1", kind: "Pod", metadata: { name: "finished", namespace: "ns", labels: { app: "web" } },
    spec: {}, status: { phase: "Succeeded", podIP: "2001:db8::7" },
  });
  const noAddress = object({
    apiVersion: "v1", kind: "Pod", metadata: { name: "no-address", namespace: "ns", labels: { app: "web" } },
    status: { phase: "Running", podIPs: [null, { address: "2001:db8::8" }] },
  });
  const noStatus = object({
    apiVersion: "v1", kind: "Pod", metadata: { name: "no-status", namespace: "ns", labels: { app: "web" } },
  });
  const otherFamily = object({
    apiVersion: "v1", kind: "Pod", metadata: { name: "ipv4", namespace: "ns", labels: { app: "web" } },
    status: { phase: "Running", podIP: "10.0.0.5" },
  });
  const nameless = object({
    apiVersion: "v1", kind: "Pod", metadata: { namespace: "ns", labels: { app: "web" } },
    status: { phase: "Running", podIP: "2001:db8::9" },
  });

  try {
    await reconcile(controller, "ns/v6", indexState({
      services: [service], pods: [ready, duplicate, noSpec, terminal, noAddress, noStatus, otherFamily, nameless],
    }));
    const endpoint = await store.get(endpoints, "ns", "v6");
    assert.ok(endpoint);
    const subsets = endpoint.subsets as Array<{ addresses: Array<Record<string, unknown>>; notReadyAddresses: unknown[]; ports: Array<Record<string, unknown>> }>;
    assert.equal(subsets.length, 2);
    const fallbackSubset = subsets.find((subset) => subset.ports[0]?.name === "fallback");
    const unnamedSubset = subsets.find((subset) => subset.ports[0]?.name === "");
    assert.ok(fallbackSubset && unnamedSubset);
    assert.deepEqual(fallbackSubset.addresses.map((address) => address.ip), ["2001:db8::9", "2001:db8::5", "2001:db8::6"]);
    assert.deepEqual(fallbackSubset.notReadyAddresses, []);
    assert.deepEqual(fallbackSubset.ports, [{ name: "fallback", protocol: "TCP", port: 443 }]);
    assert.deepEqual(unnamedSubset.ports, [{ name: "", protocol: "TCP", port: 444 }]);
    assert.deepEqual(fallbackSubset.addresses.find((address) => (address.targetRef as Record<string, unknown>)?.name === "v6-a")?.targetRef, {
      apiVersion: "v1", kind: "Pod", name: "v6-a", namespace: "ns", uid: "shared",
    });
    const endpointSlices = (await store.list(slices, "ns")).items;
    assert.equal(endpointSlices.length, 1);
    const fallbackSlice = endpointSlices.find((slice) =>
      (slice.ports as Array<Record<string, unknown>>).some((port) => port.name === "fallback"));
    assert.ok(fallbackSlice);
    assert.equal(fallbackSlice.addressType, "IPv6");
    assert.deepEqual(fallbackSlice.metadata.labels, {
      app: "web", "kubernetes.io/service-name": "v6",
      "endpointslice.kubernetes.io/managed-by": "endpointslice-controller.k8s.io",
    });
    const sliceEndpoints = fallbackSlice.endpoints as Array<Record<string, unknown>>;
    assert.equal(sliceEndpoints.length, 4);
    const edgeEndpoint = sliceEndpoints.find((entry) => (entry.targetRef as Record<string, unknown>)?.name === "v6-a");
    assert.equal(edgeEndpoint?.hostname, "edge");
    assert.deepEqual(edgeEndpoint?.hints, undefined);
    assert.deepEqual(fallbackSlice.metadata.ownerReferences, []);

    const fallbackService = object({ apiVersion: "v1", kind: "Service", metadata: { name: "fallback", namespace: "ns" },
      spec: { selector: { app: "fallback" }, clusterIP: "invalid", ipFamilies: ["unexpected"], ports: "malformed" } });
    const fallbackPod = object({ apiVersion: "v1", kind: "Pod", metadata: { name: "fallback", namespace: "ns", labels: { app: "fallback" } },
      spec: { nodeName: "worker" }, status: { phase: "Running", podIP: "2001:db8::10" } });
    const worker = object({ apiVersion: "v1", kind: "Node", metadata: { name: "worker" } });
    await reconcile(controller, "ns/fallback", indexState({ services: [fallbackService], pods: [fallbackPod], nodes: [worker] }));
    const fallbackSlices = (await store.list(slices, "ns")).items.filter((slice) =>
      slice.metadata.labels?.["kubernetes.io/service-name"] === "fallback");
    assert.deepEqual(fallbackSlices.map((slice) => slice.addressType).sort(), ["IPv4", "IPv6"]);
    assert.deepEqual(fallbackSlices.find((slice) => slice.addressType === "IPv6")?.endpoints?.length, 1);
  } finally {
    await store.close();
  }
});

test("headless reconciliation emits empty-family slices and removes only managed stale objects", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const endpoints = registry.getByPlural("endpoints")!;
  const slices = registry.getByPlural("endpointslices", "discovery.k8s.io", "v1")!;
  const service = object({ apiVersion: "v1", kind: "Service", metadata: { name: "headless", namespace: "ns" },
    spec: { selector: { app: "web" }, clusterIP: "None", trafficDistribution: "PreferClose", ports: [] } });
  const ready = object({ apiVersion: "v1", kind: "Pod", metadata: { name: "ready", namespace: "ns", uid: "ready", labels: { app: "web" } },
    spec: { nodeName: "worker" }, status: { phase: "Running", podIP: "10.0.0.1", conditions: [{ type: "Ready", status: "True" }] } });
  const terminating = object({ apiVersion: "v1", kind: "Pod", metadata: { name: "terminating", namespace: "ns", uid: "ending", labels: { app: "web" },
    deletionTimestamp: "2026-12-01T00:00:00Z" }, spec: { nodeName: "worker" },
    status: { phase: "Running", podIP: "10.0.0.2", conditions: [{ type: "Ready", status: "True" }] } });
  const terminal = object({ apiVersion: "v1", kind: "Pod", metadata: { name: "terminal", namespace: "ns", labels: { app: "web" } }, spec: { nodeName: "worker" },
    status: { phase: "Failed", podIP: "10.0.0.3" } });
  const node = object({ apiVersion: "v1", kind: "Node", metadata: { name: "worker", labels: { "topology.kubernetes.io/zone": "" } } });
  const stale = object({ apiVersion: "discovery.k8s.io/v1", kind: "EndpointSlice", metadata: { name: "stale", namespace: "ns",
    labels: { "kubernetes.io/service-name": "headless", "endpointslice.kubernetes.io/managed-by": "endpointslice-controller.k8s.io" } },
    addressType: "IPv4", endpoints: [] });
  const foreign = object({ apiVersion: "discovery.k8s.io/v1", kind: "EndpointSlice", metadata: { name: "foreign", namespace: "ns",
    labels: { "kubernetes.io/service-name": "headless", "endpointslice.kubernetes.io/managed-by": "other" } },
    addressType: "IPv4", endpoints: [] });

  try {
    const storedEndpoint = await store.create(endpoints, object({ apiVersion: "v1", kind: "Endpoints", metadata: {
      name: "headless", namespace: "ns", uid: "keep", creationTimestamp: "2026-12-01T00:00:00Z",
    }, subsets: [] }));
    await store.create(slices, stale);
    await store.create(slices, foreign);
    const controller = new ServiceEndpointController(store, registry);
    const cancelled = new AbortController();
    cancelled.abort();
    await reconcile(controller, "ns/headless", indexState({ services: [service] }), cancelled.signal);
    await reconcile(controller, "ns/headless", indexState({
      services: [service], pods: [object({ apiVersion: "v1", kind: "Pod", metadata: { name: "missing", namespace: "ns", labels: { app: "web" } } }),
        ready, terminating, terminal], nodes: [node],
      endpoints: [storedEndpoint], slices: [stale, foreign],
    }));
    const endpoint = await store.get(endpoints, "ns", "headless");
    assert.ok(endpoint);
    assert.equal(endpoint.metadata.uid, "keep");
    assert.equal(endpoint.metadata.creationTimestamp, "2026-12-01T00:00:00Z");
    const subsets = endpoint.subsets as Array<{ addresses: Array<Record<string, unknown>>; notReadyAddresses: Array<Record<string, unknown>> }>;
    assert.deepEqual(subsets[0]?.addresses.map((address) => address.ip), ["10.0.0.1"]);
    assert.deepEqual(subsets[0]?.notReadyAddresses, []);
    const currentSlices = (await store.list(slices, "ns")).items;
    assert.equal(currentSlices.some((slice) => slice.metadata.name === "stale"), false);
    assert.equal(currentSlices.some((slice) => slice.metadata.name === "foreign"), true);
    assert.equal(currentSlices.filter((slice) => slice.metadata.labels?.["kubernetes.io/service-name"] === "headless").length, 3);
    const ipv4 = currentSlices.find((slice) => slice.addressType === "IPv4" && slice.metadata.name !== "foreign");
    const ipv6 = currentSlices.find((slice) => slice.addressType === "IPv6");
    assert.ok(ipv4 && ipv6);
    const v4Endpoints = ipv4.endpoints as Array<{ conditions: { ready: boolean; serving: boolean; terminating: boolean }; hints?: unknown }>;
    assert.equal(v4Endpoints.length, 2);
    assert.deepEqual(v4Endpoints[0]?.conditions, { ready: true, serving: true, terminating: false });
    assert.equal(v4Endpoints[0]?.hints, undefined);
    assert.deepEqual(v4Endpoints[1]?.conditions, { ready: false, serving: true, terminating: true });
    assert.deepEqual(ipv6.endpoints, []);

    const probe = controllerProbe(controller);
    const unchangedResourceVersion = endpoint.metadata.resourceVersion;
    await probe.reconcileObject(endpoints, endpoint);
    assert.equal((await store.get(endpoints, "ns", "headless"))?.metadata.resourceVersion, unchangedResourceVersion);
    const nodesResource = registry.getByPlural("nodes")!;
    const nodeDesired = object({ apiVersion: "v1", kind: "Node", metadata: { name: "new-node" } });
    await probe.reconcileObject(nodesResource, nodeDesired);
    assert.ok(await store.get(nodesResource, undefined, "new-node"));
    await probe.deleteObject(nodesResource, nodeDesired);
    assert.equal(await store.get(nodesResource, undefined, "new-node"), undefined);
    await probe.reconcileObject(endpoints, object({ apiVersion: "v1", kind: "Endpoints", metadata: { namespace: "ns" } }));
    await probe.deleteObject(slices, object({ apiVersion: "discovery.k8s.io/v1", kind: "EndpointSlice", metadata: { namespace: "ns" } }));
  } finally {
    await store.close();
  }
});

test("removed services clean managed objects and missing resources stop safely", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const endpoints = registry.getByPlural("endpoints")!;
  const slices = registry.getByPlural("endpointslices", "discovery.k8s.io", "v1")!;
  const endpoint = await store.create(endpoints, object({ apiVersion: "v1", kind: "Endpoints", metadata: {
    name: "gone", namespace: "ns", labels: { "endpoints.kubernetes.io/managed-by": "endpoint-controller" },
  }, subsets: [] }));
  const slice = await store.create(slices, object({ apiVersion: "discovery.k8s.io/v1", kind: "EndpointSlice", metadata: {
    name: "gone-slice", namespace: "ns", labels: {
      "kubernetes.io/service-name": "gone", "endpointslice.kubernetes.io/managed-by": "endpointslice-controller.k8s.io",
    },
  }, addressType: "IPv4", endpoints: [] }));
  const controller = new ServiceEndpointController(store, registry);
  try {
    await reconcile(controller, "ns/gone", indexState({ endpoints: [endpoint], slices: [slice] }));
    assert.equal(await store.get(endpoints, "ns", "gone"), undefined);
    assert.equal(await store.get(slices, "ns", "gone-slice"), undefined);
    await assert.doesNotReject(controllerProbe(controller).deleteObject(endpoints, endpoint));
    const namelessEndpoint = object({ apiVersion: "v1", kind: "Endpoints", metadata: { namespace: "ns" } });
    await controllerProbe(controller).deleteObject(endpoints, namelessEndpoint);
  } finally {
    await store.close();
  }
});

test("controller startup tolerates omitted API resources and malformed initial identities", async () => {
  const registry = new ResourceRegistry(), backing = new MemoryObjectStore();
  const stop = new AbortController();
  let watchCalls = 0;
  class InitialWatchStore extends MemoryObjectStore {
    override async watch(options: WatchOptions): Promise<WatchSubscription> {
      watchCalls++;
      const pod = object({ apiVersion: "v1", kind: "Pod", metadata: { name: "quiet", namespace: "ns", labels: { app: "web" } } });
      const initial: StoreChange[] = options.resource.plural === "services"
        ? [
            { type: "ADDED", revision: "1", object: object({ apiVersion: "v1", kind: "Service", metadata: { name: "no-selector", namespace: "ns" } }) },
            { type: "ADDED", revision: "1", object: object({ apiVersion: "v1", kind: "Service", metadata: { namespace: "ns" } }) },
          ]
        : options.resource.plural === "pods"
          ? [{ type: "ADDED", revision: "1", object: pod }]
          : [{ type: "ADDED", revision: "1", object: object({ apiVersion: "discovery.k8s.io/v1", kind: "EndpointSlice",
              metadata: { name: "no-service-name", namespace: "ns" } }) }];
      const event: StoreChange | undefined = options.resource.plural === "services"
        ? { type: "ADDED", revision: "2", object: object({ apiVersion: "v1", kind: "Service", metadata: { namespace: "ns" } }) }
        : options.resource.plural === "pods"
          ? { type: "MODIFIED", revision: "2", object: pod, previous: pod }
          : undefined;
      let release!: () => void;
      let closed = false;
      const done = new Promise<void>((resolve) => { release = resolve; });
      return {
        initial,
        resourceVersion: "1",
        events: {
          [Symbol.asyncIterator](): AsyncIterator<StoreWatchEvent> {
            let delivered = false;
            return {
              next: async () => {
                if (event !== undefined && !delivered) {
                  delivered = true;
                  return { done: false, value: event };
                }
                await done;
                return { done: true, value: undefined } as IteratorResult<StoreWatchEvent>;
              },
            };
          },
        },
        close: () => { if (!closed) { closed = true; release(); } },
      };
    }
  }
  const store = new InitialWatchStore();
  const partialRegistry = {
    getByPlural: (plural: string, group?: string, version?: string) =>
      plural === "services" || plural === "pods" || plural === "endpointslices"
        ? registry.getByPlural(plural, group, version) : undefined,
  } as unknown as ResourceRegistry;
  try {
    const running = new ServiceEndpointController(store, partialRegistry).run(stop.signal);
    const deadline = Date.now() + 1_000;
    while (watchCalls < 3 && Date.now() < deadline) await new Promise((resolve) => setTimeout(resolve, 1));
    assert.equal(watchCalls, 3);
    await new Promise((resolve) => setTimeout(resolve, 5));
    stop.abort();
    await running;

    const missingCoreRegistry = { getByPlural: () => undefined } as unknown as ResourceRegistry;
    await new ServiceEndpointController(backing, missingCoreRegistry).run(new AbortController().signal);
  } finally {
    stop.abort();
    await store.close();
    await backing.close();
  }
});
