import assert from "node:assert/strict";
import test from "node:test";
import { setImmediate as yieldToEventLoop, setTimeout as delay } from "node:timers/promises";
import { ApiError } from "../../src/api/errors.js";
import { ResourceRegistry, type ResourceDefinition } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { ServiceEndpointController } from "../../src/cluster/service-endpoint-controller.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";
import type { WatchOptions, WatchSubscription } from "../../src/storage/object-store.js";

test("endpoint creation tolerates a terminating namespace", async () => {
  const registry = new ResourceRegistry();
  const namespaces = registry.getByPlural("namespaces")!;
  const endpoints = registry.getByPlural("endpoints")!;
  class ForbiddenEndpointStore extends MemoryObjectStore {
    override async create(resource: ResourceDefinition, object: KubernetesObject): Promise<KubernetesObject> {
      if (resource.plural === "endpoints") throw new ApiError("Forbidden", "creation forbidden");
      return super.create(resource, object);
    }
  }
  const store = new ForbiddenEndpointStore();
  await store.create(namespaces, { apiVersion: "v1", kind: "Namespace", metadata: { name: "ending", deletionTimestamp: new Date().toISOString() } });
  await store.create(namespaces, { apiVersion: "v1", kind: "Namespace", metadata: { name: "active" }, status: { phase: "Active" } });
  const controller = new ServiceEndpointController(store, registry) as unknown as {
    reconcileObject(resource: ResourceDefinition, object: KubernetesObject): Promise<void>;
  };
  const endpoint = (namespace: string): KubernetesObject => ({ apiVersion: "v1", kind: "Endpoints", metadata: { name: "web", namespace } });
  await controller.reconcileObject(endpoints, endpoint("ending"));
  await assert.rejects(controller.reconcileObject(endpoints, endpoint("active")), /creation forbidden/);
});

test("endpoint deletion ignores missing objects and propagates other store errors", async () => {
  const registry = new ResourceRegistry();
  const endpoints = registry.getByPlural("endpoints")!;
  class FailingDeleteStore extends MemoryObjectStore {
    constructor(private readonly failure: ApiError) { super(); }
    override async delete(): Promise<KubernetesObject> { throw this.failure; }
  }
  const object: KubernetesObject = { apiVersion: "v1", kind: "Endpoints", metadata: { name: "missing", namespace: "default" } };
  const reconcile = (failure: ApiError) => {
    const controller = new ServiceEndpointController(new FailingDeleteStore(failure), registry) as unknown as {
      deleteObject(resource: ResourceDefinition, object: KubernetesObject): Promise<void>;
    };
    return controller.deleteObject(endpoints, object);
  };

  await assert.doesNotReject(reconcile(new ApiError("NotFound", "endpoint no longer exists")));
  await assert.rejects(reconcile(new ApiError("InternalError", "store is unavailable")), /store is unavailable/);
});

test("endpoint reconciliation uses five workers by default and validates its limits", async () => {
  const registry = new ResourceRegistry();
  const services = registry.getByPlural("services")!;
  let release!: () => void;
  const blocked = new Promise<void>((resolve) => { release = resolve; });
  class BlockingEndpointStore extends MemoryObjectStore {
    readonly reads: string[] = [];
    override async get(resource: ResourceDefinition, namespace: string | undefined, name: string): Promise<KubernetesObject | undefined> {
      if (resource.plural === "endpoints") {
        this.reads.push(name);
        await blocked;
      }
      return super.get(resource, namespace, name);
    }
  }
  const store = new BlockingEndpointStore();
  for (let index = 0; index < 7; index++) {
    await store.create(services, { apiVersion: "v1", kind: "Service", metadata: { name: `service-${index}`, namespace: "test" },
      spec: { selector: { app: "web" }, ports: [{ port: 80 }] } });
  }
  for (const count of [0, 51, 1.5]) {
    assert.throws(() => new ServiceEndpointController(store, registry, { concurrentServiceEndpointSyncs: count }), RangeError);
  }
  const stop = new AbortController();
  const errors: unknown[] = [];
  const running = new ServiceEndpointController(store, registry, { onError: (error) => errors.push(error) }).run(stop.signal);
  try {
    const deadline = Date.now() + 3_000;
    while (store.reads.length < 5 && Date.now() < deadline) await delay(10);
    assert.equal(store.reads.length, 5);
    await delay(20);
    assert.equal(store.reads.length, 5);
    release();
    while (new Set(store.reads).size < 7 && Date.now() < deadline) await delay(10);
    assert.equal(new Set(store.reads).size, 7);
    assert.deepEqual(errors, []);
  } finally {
    release();
    stop.abort();
    await running;
    await store.close();
  }
});

test("endpoint reconciliation follows affected services and removes only managed slices", async () => {
  const registry = new ResourceRegistry();
  const services = registry.getByPlural("services")!, pods = registry.getByPlural("pods")!;
  const nodes = registry.getByPlural("nodes")!, endpoints = registry.getByPlural("endpoints")!;
  const slices = registry.getByPlural("endpointslices", "discovery.k8s.io", "v1")!;
  class TrackingStore extends MemoryObjectStore {
    readonly endpointReads: string[] = [];
    override async get(resource: ResourceDefinition, namespace: string | undefined, name: string): Promise<KubernetesObject | undefined> {
      if (resource.plural === "endpoints") this.endpointReads.push(name);
      return super.get(resource, namespace, name);
    }
    peek(resource: ResourceDefinition, namespace: string, name: string): Promise<KubernetesObject | undefined> {
      return super.get(resource, namespace, name);
    }
  }
  const store = new TrackingStore();
  const service = (name: string, app: string): KubernetesObject => ({
    apiVersion: "v1", kind: "Service", metadata: { name, namespace: "test" },
    spec: { selector: { app }, ports: [{ port: 80 }], trafficDistribution: "PreferClose" },
  });
  const node = await store.create(nodes, { apiVersion: "v1", kind: "Node",
    metadata: { name: "worker", labels: { "topology.kubernetes.io/zone": "zone-a" } } });
  const pod = await store.create(pods, { apiVersion: "v1", kind: "Pod",
    metadata: { name: "pod", namespace: "test", labels: { app: "a" }, uid: "pod-uid" },
    spec: { nodeName: "worker", containers: [{ name: "web" }] },
    status: { phase: "Running", podIP: "10.0.0.1", conditions: [{ type: "Ready", status: "True" }] } });
  for (let index = 0; index < 40; index++) {
    await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: {
      name: `other-${index}`, namespace: "test", labels: { app: "other" },
    } });
  }
  await store.create(services, service("a", "a"));
  const b = await store.create(services, service("b", "b"));
  await store.create(slices, { apiVersion: "discovery.k8s.io/v1", kind: "EndpointSlice", metadata: {
    name: "foreign", namespace: "test", labels: { "kubernetes.io/service-name": "b", "endpointslice.kubernetes.io/managed-by": "other" },
  }, addressType: "IPv4", endpoints: [] });
  const errors: unknown[] = [];
  const stop = new AbortController();
  const running = new ServiceEndpointController(store, registry, { onError: (error) => errors.push(error) }).run(stop.signal);
  const wait = async (check: () => Promise<boolean>): Promise<void> => {
    const deadline = Date.now() + 3_000;
    while (!(await check())) {
      if (Date.now() > deadline) assert.fail("endpoint reconciliation timed out: " + errors.map(String).join(", "));
      await delay(10);
    }
  };
  const sliceFor = async (name: string): Promise<KubernetesObject | undefined> =>
    (await store.list(slices, "test")).items.find((slice) =>
      slice.metadata.labels?.["kubernetes.io/service-name"] === name &&
      slice.metadata.labels?.["endpointslice.kubernetes.io/managed-by"] === "endpointslice-controller.k8s.io");
  const drainReconciliations = async (): Promise<void> => {
    let previous = -1, stableTurns = 0;
    for (let turn = 0; turn < 100 && stableTurns < 4; turn++) {
      await yieldToEventLoop();
      const count = store.endpointReads.length;
      stableTurns = count === previous ? stableTurns + 1 : 0;
      previous = count;
    }
    assert.ok(stableTurns >= 4, "endpoint reconciliations did not settle");
  };
  try {
    await wait(async () => (await sliceFor("a")) !== undefined && (await sliceFor("b")) !== undefined);
    await drainReconciliations();
    store.endpointReads.length = 0;
    await store.create(services, service("c", "a"));
    await wait(async () => (await sliceFor("c")) !== undefined);
    await drainReconciliations();
    assert.deepEqual([...new Set(store.endpointReads)], ["c"]);

    store.endpointReads.length = 0;
    const refreshed = await store.update(pods, { ...pod, status: {
      ...pod.status, containerStatuses: [{ name: "web", restartCount: 1 }],
    } });
    await drainReconciliations();
    assert.deepEqual(store.endpointReads, []);
    await store.update(pods, { ...refreshed, metadata: { ...refreshed.metadata, labels: { app: "b" } } });
    await wait(async () => {
      const a = await store.peek(endpoints, "test", "a"), bEndpoint = await store.peek(endpoints, "test", "b");
      return JSON.stringify(a?.subsets) === "[]" && JSON.stringify(bEndpoint?.subsets).includes("10.0.0.1");
    });
    await store.update(nodes, { ...node, metadata: { ...node.metadata, labels: { "topology.kubernetes.io/zone": "zone-b" } } });
    // The Service has a slice for each address type and only the IPv4 one has endpoints.
    await wait(async () => (await store.list(slices, "test")).items.some((slice) =>
      slice.metadata.labels?.["kubernetes.io/service-name"] === "b" && JSON.stringify(slice.endpoints).includes("zone-b")));
    await store.delete(services, "test", "b", b.metadata.resourceVersion);
    await wait(async () => (await store.peek(endpoints, "test", "b")) === undefined && (await sliceFor("b")) === undefined);
    assert.ok(await store.peek(slices, "test", "foreign"));
    assert.deepEqual(errors, []);
  } finally {
    stop.abort();
    await running;
    await store.close();
  }
});

test("dual-stack endpoints follow named ports, readiness and traffic hints", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const services = registry.getByPlural("services")!, pods = registry.getByPlural("pods")!, nodes = registry.getByPlural("nodes")!;
  const slices = registry.getByPlural("endpointslices", "discovery.k8s.io", "v1")!;
  const endpoints = registry.getByPlural("endpoints")!;
  const errors: unknown[] = [], stop = new AbortController();
  const node = { apiVersion: "v1", kind: "Node", metadata: { name: "worker", labels: { "topology.kubernetes.io/zone": "zone-a" } } };
  const pod = (name: string, index: number, ready: boolean, terminating = false, nodeName = "worker"): KubernetesObject => ({
    apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "ns", uid: name, labels: { app: "web" },
      ...(terminating ? { deletionTimestamp: "2026-01-01T00:00:00Z" } : {}) },
    spec: { nodeName, hostname: name, subdomain: "web", containers: [{ name: "app", ports: [
      { name: "http", containerPort: 8080 + index }, { name: "dns", protocol: "UDP", containerPort: 5353 },
    ] }], initContainers: [{ name: "sidecar", restartPolicy: "Always", ports: [{ name: "metrics", containerPort: 9090 }] }] },
    status: { phase: "Running", podIP: `10.0.0.${index}`, podIPs: [{ ip: `10.0.0.${index}` }, { ip: `2001:db8::${index}` }],
      conditions: [{ type: "Ready", status: ready ? "True" : "False" }] },
  });
  try {
    await store.create(nodes, node);
    const service = await store.create(services, { apiVersion: "v1", kind: "Service", metadata: { name: "web", namespace: "ns", uid: "service" },
      spec: { selector: { app: "web" }, clusterIP: "10.96.0.10", ipFamilies: ["IPv4", "IPv6"], trafficDistribution: "PreferSameNode",
        ports: [{ name: "http", port: 80, targetPort: "http", appProtocol: "http" },
          { name: "dns", port: 53, targetPort: "dns", protocol: "UDP" }, { name: "metrics", port: 90, targetPort: "metrics" }] } });
    for (const value of [pod("ready", 1, true), pod("pending", 2, false), pod("ending", 3, true, true),
      pod("unassigned", 4, true, false, "missing"), { ...pod("finished", 5, true), status: { phase: "Succeeded", podIP: "10.0.0.5" } }]) {
      await store.create(pods, value);
    }
    const running = new ServiceEndpointController(store, registry, { onError: (error) => errors.push(error) }).run(stop.signal);
    type SliceEndpoint = { targetRef: { name: string }; conditions: { ready: boolean; serving: boolean; terminating: boolean };
      hostname?: string; hints?: unknown; zone?: string };
    const list = async () => (await store.list(slices, "ns")).items;
    const entries = (values: KubernetesObject[]) => values.flatMap((slice) =>
      (slice.endpoints as SliceEndpoint[]).map((endpoint) => ({ slice, endpoint })));
    const wait = async (check: (values: KubernetesObject[]) => boolean) => {
      const deadline = Date.now() + 5_000;
      while (!check(await list())) {
        if (Date.now() > deadline) assert.fail("endpoint slices did not converge: " + errors.map(String).join(", "));
        await delay(10);
      }
    };
    try {
      await wait((values) => entries(values).length === 6);
      let current = await list();
      for (const family of ["IPv4", "IPv6"]) {
        const familyEntries = entries(current.filter((slice) => slice.addressType === family));
        assert.deepEqual(familyEntries.map(({ endpoint }) => endpoint.targetRef.name).sort(), ["ending", "pending", "ready"]);
        const ready = familyEntries.find(({ endpoint }) => endpoint.targetRef.name === "ready")!;
        assert.deepEqual(ready.endpoint.conditions, { ready: true, serving: true, terminating: false });
        assert.equal(ready.endpoint.hostname, "ready");
        assert.equal(ready.endpoint.zone, "zone-a");
        assert.deepEqual(ready.endpoint.hints, { forZones: [{ name: "zone-a" }], forNodes: [{ name: "worker" }] });
        assert.deepEqual((ready.slice.ports as Array<{ name: string; port: number }>).map(({ name, port }) => [name, port]),
          [["http", 8081], ["dns", 5353], ["metrics", 9090]]);
        const ending = familyEntries.find(({ endpoint }) => endpoint.targetRef.name === "ending")!;
        assert.deepEqual(ending.endpoint.conditions, { ready: false, serving: true, terminating: true });
        assert.equal(ending.endpoint.hints, undefined);
      }
      const legacy = (await store.get(endpoints, "ns", "web"))!;
      assert.ok(JSON.stringify(legacy.subsets).includes("10.0.0.1"));
      assert.equal(JSON.stringify(legacy.subsets).includes("10.0.0.3"), false);
      await store.update(services, { ...service, spec: { ...service.spec, publishNotReadyAddresses: true } });
      await wait((values) => entries(values).length === 8 && entries(values).every(({ endpoint }) => endpoint.conditions.ready));
      current = await list();
      const unassigned = entries(current).find(({ endpoint }) => endpoint.targetRef.name === "unassigned")!;
      assert.equal(unassigned.endpoint.zone, undefined);
      assert.deepEqual(unassigned.endpoint.conditions, { ready: true, serving: true, terminating: false });
      assert.deepEqual(errors, []);
    } finally { stop.abort(); await running; }
  } finally { stop.abort(); await store.close(); }
});

test("EndpointSlice port resolution skips invalid targets and honors init-container ports", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const services = registry.getByPlural("services", "", "v1")!;
  const pods = registry.getByPlural("pods", "", "v1")!;
  const nodes = registry.getByPlural("nodes", "", "v1")!;
  const slices = registry.getByPlural("endpointslices", "discovery.k8s.io", "v1")!;
  const stop = new AbortController();
  const errors: unknown[] = [];
  const expected = [
    ["default", 80, "TCP"], ["null", 81, "TCP"], ["empty", 82, "TCP"],
    ["number", 8083, "TCP"], ["http", 8080, "TCP"], ["dns", 5353, "UDP"], ["metrics", 9090, "TCP"],
  ];
  try {
    await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "worker" } });
    await store.create(services, { apiVersion: "v1", kind: "Service", metadata: { name: "ports", namespace: "test" }, spec: {
      selector: { app: "ports" }, clusterIP: "10.96.0.20", ports: [
        { name: "default", port: 80 },
        { name: "null", port: 81, targetPort: null },
        { name: "empty", port: 82, targetPort: "" },
        { name: "number", port: 83, targetPort: 8083 },
        { name: "invalid-number", port: 84, targetPort: 65_536 },
        { name: "wrong-type", port: 85, targetPort: true },
        { name: "http", port: 80, targetPort: "http" },
        { name: "dns", port: 53, targetPort: "dns", protocol: "UDP" },
        { name: "metrics", port: 90, targetPort: "metrics" },
        { name: "ignored", port: 91, targetPort: "ignored" },
        { name: "missing", port: 92, targetPort: "missing" },
        { name: "invalid-container", port: 93, targetPort: "invalid" },
        { name: "protocol-mismatch", port: 94, targetPort: "udp" },
      ],
    } });
    await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "ports", namespace: "test", labels: { app: "ports" } },
      spec: { nodeName: "worker", containers: [{ name: "app", ports: [
        { name: "http", containerPort: 8080 }, { name: "dns", protocol: "UDP", containerPort: 5353 },
        { name: "invalid", containerPort: 0 }, { name: "udp", protocol: "UDP", containerPort: 5354 },
      ] }], initContainers: [
        { name: "always", restartPolicy: "Always", ports: [{ name: "metrics", containerPort: 9090 }] },
        { name: "regular", restartPolicy: "OnFailure", ports: [{ name: "ignored", containerPort: 9898 }] },
      ] }, status: { phase: "Running", podIP: "10.0.0.20", conditions: [{ type: "Ready", status: "True" }] } });
    const running = new ServiceEndpointController(store, registry, { onError: (error) => errors.push(error) }).run(stop.signal);
    try {
      let slice: KubernetesObject | undefined;
      const deadline = Date.now() + 3_000;
      while (slice === undefined) {
        slice = (await store.list(slices, "test")).items.find((item) =>
          item.metadata.labels?.["kubernetes.io/service-name"] === "ports" && item.addressType === "IPv4");
        if (slice === undefined) {
          if (Date.now() > deadline) assert.fail("EndpointSlice port resolution did not finish");
          await delay(10);
        }
      }
      assert.deepEqual((slice.ports as Array<Record<string, unknown>>).map((port) => [port.name, port.port, port.protocol]), expected);
      assert.deepEqual(errors, []);
    } finally {
      stop.abort();
      await running;
    }
  } finally { await store.close(); }
});

test("large endpoint subsets deduplicate addresses separately by readiness and Pod UID", { timeout: 10_000 }, async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const services = registry.getByPlural("services")!, pods = registry.getByPlural("pods")!, endpoints = registry.getByPlural("endpoints")!;
  const stop = new AbortController();
  let running: Promise<void> | undefined;
  try {
    await store.create(services, { apiVersion: "v1", kind: "Service", metadata: { name: "web", namespace: "ns" },
      spec: { selector: { app: "web" }, clusterIP: "10.96.0.1", ports: [{ port: 80 }] } });
    for (let i = 0; i < 86; i++) {
      const duplicate = i >= 80;
      const ready = duplicate ? i % 2 === 0 : i < 40;
      const number = duplicate ? (i % 2 === 0 ? 0 : 40) : i;
      await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: {
        name: `pod-${i}`, namespace: "ns", uid: i >= 84 ? "" : i >= 82 ? undefined : `uid-${number}`, labels: { app: "web" },
      }, status: { phase: "Running", podIP: `10.0.0.${number + 1}`, conditions: [{ type: "Ready", status: ready ? "True" : "False" }] } });
    }
    const errors: unknown[] = [];
    running = new ServiceEndpointController(store, registry, { onError: (error) => errors.push(error) }).run(stop.signal);
    const deadline = Date.now() + 5_000;
    for (;;) {
      const result = await store.get(endpoints, "ns", "web");
      const subsets = result?.subsets as Array<{ addresses: unknown[]; notReadyAddresses: unknown[] }> | undefined;
      if (subsets?.[0]?.addresses.length === 41 && subsets[0].notReadyAddresses.length === 41) break;
      if (Date.now() > deadline) assert.fail("Large endpoint subsets did not reconcile");
      await delay(10);
    }
    assert.deepEqual(errors, []);
  } finally {
    stop.abort();
    await running;
    await store.close();
  }
});

test("Pod changes follow indexed Service selectors after selector updates", { timeout: 10_000 }, async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const services = registry.getByPlural("services")!, pods = registry.getByPlural("pods")!, endpoints = registry.getByPlural("endpoints")!;
  const stop = new AbortController();
  let running: Promise<void> | undefined;
  const errors: unknown[] = [];
  const addresses = async (name: string): Promise<string[]> => {
    const endpoint = await store.get(endpoints, "ns", name);
    const subsets = endpoint?.subsets as Array<{ addresses: Array<{ ip: string }> }> | undefined;
    return subsets?.flatMap((subset) => subset.addresses.map((address) => address.ip)).sort() ?? [];
  };
  const wait = async (check: () => Promise<boolean>): Promise<void> => {
    const deadline = Date.now() + 5_000;
    while (!await check()) {
      if (Date.now() > deadline) assert.fail("Indexed Service selectors did not reconcile");
      await delay(10);
    }
  };
  try {
    for (let i = 0; i < 40; i++) await store.create(services, { apiVersion: "v1", kind: "Service",
      metadata: { name: `svc-${i}`, namespace: "ns" },
      spec: { selector: { app: `svc-${i}` }, clusterIP: "10.96.0.1", ports: [{ port: 80 }] } });
    const first = await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "first", namespace: "ns", labels: { app: "svc-0" } },
      status: { phase: "Running", podIP: "10.0.0.1", conditions: [{ type: "Ready", status: "True" }] } });
    await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "second", namespace: "ns", labels: { app: "svc-1" } },
      status: { phase: "Running", podIP: "10.0.0.2", conditions: [{ type: "Ready", status: "True" }] } });
    running = new ServiceEndpointController(store, registry, { onError: (error) => errors.push(error) }).run(stop.signal);
    await wait(async () => (await addresses("svc-0")).join() === "10.0.0.1" && (await addresses("svc-1")).join() === "10.0.0.2");
    const moved = await store.update(pods, { ...first, metadata: { ...first.metadata, labels: { app: "svc-1" } } });
    await wait(async () => (await addresses("svc-0")).length === 0 && (await addresses("svc-1")).join() === "10.0.0.1,10.0.0.2");
    const service = (await store.get(services, "ns", "svc-0"))!;
    await store.update(services, { ...service, spec: { ...service.spec, selector: { app: "svc-2" } } });
    await store.update(pods, { ...moved, metadata: { ...moved.metadata, labels: { app: "svc-2" } } });
    await wait(async () => (await addresses("svc-0")).join() === "10.0.0.1" && (await addresses("svc-1")).join() === "10.0.0.2");
    assert.deepEqual(errors, []);
  } finally { stop.abort(); await running; await store.close(); }
});

test("Node changes reconcile only Services with Pods on that Node", { timeout: 15_000 }, async () => {
  const registry = new ResourceRegistry();
  const services = registry.getByPlural("services")!, pods = registry.getByPlural("pods")!;
  const nodes = registry.getByPlural("nodes")!, slices = registry.getByPlural("endpointslices", "discovery.k8s.io", "v1")!;
  class TrackingStore extends MemoryObjectStore {
    readonly endpointReads: string[] = [];
    readonly nodeRevisions = new Set<string>();
    override async get(resource: ResourceDefinition, namespace: string | undefined, name: string): Promise<KubernetesObject | undefined> {
      if (resource.plural === "endpoints") this.endpointReads.push(name);
      return super.get(resource, namespace, name);
    }
    override async watch(options: WatchOptions): Promise<WatchSubscription> {
      const subscription = await super.watch(options);
      if (options.resource.plural !== "nodes") return subscription;
      const revisions = this.nodeRevisions;
      return { ...subscription, events: { async *[Symbol.asyncIterator]() {
        for await (const event of subscription.events) {
          if (event.type !== "BOOKMARK" && event.object.metadata.resourceVersion !== undefined) revisions.add(event.object.metadata.resourceVersion);
          yield event;
        }
      } } };
    }
  }
  const store = new TrackingStore(0), stop = new AbortController(), errors: unknown[] = [];
  const wait = async (check: () => boolean | Promise<boolean>): Promise<void> => {
    const deadline = Date.now() + 5_000;
    while (!await check()) {
      if (Date.now() > deadline) assert.fail("Node endpoint reconciliation did not finish");
      await delay(5);
    }
  };
  const settle = async (): Promise<void> => {
    let previous = -1, stable = 0;
    while (stable < 10) {
      await yieldToEventLoop();
      stable = previous === store.endpointReads.length ? stable + 1 : 0;
      previous = store.endpointReads.length;
    }
  };
  const endpoints = async (service: string): Promise<Array<{ zone?: string }>> => {
    const items = (await store.list(slices, "ns")).items;
    return items.filter((item) => item.metadata.labels?.["kubernetes.io/service-name"] === service)
      .flatMap((item) => Array.isArray(item.endpoints) ? item.endpoints as Array<{ zone?: string }> : []);
  };
  const node = (name: string, zone: string): KubernetesObject => ({ apiVersion: "v1", kind: "Node",
    metadata: { name, labels: { "topology.kubernetes.io/zone": zone } } });
  let running: Promise<void> | undefined;
  try {
    const a = await store.create(nodes, node("a", "east"));
    const b = await store.create(nodes, node("b", "west"));
    for (const [name, nodeName, ip] of [["alpha", "a", "10.0.0.1"], ["beta", "b", "10.0.0.2"]] as const) {
      await store.create(services, { apiVersion: "v1", kind: "Service", metadata: { name, namespace: "ns" },
        spec: { selector: { app: name }, ipFamilies: ["IPv4"], ports: [{ port: 80 }] } });
      await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "ns", labels: { app: name } },
        spec: { nodeName }, status: { phase: "Running", podIP: ip, conditions: [{ type: "Ready", status: "True" }] } });
    }
    running = new ServiceEndpointController(store, registry, { onError: (error) => errors.push(error) }).run(stop.signal);
    await wait(async () => (await endpoints("alpha"))[0]?.zone === "east" && (await endpoints("beta"))[0]?.zone === "west");
    await settle();
    store.endpointReads.length = 0;
    const unused = await store.create(nodes, node("unused", "elsewhere"));
    await wait(() => store.nodeRevisions.has(unused.metadata.resourceVersion!));
    await settle();
    assert.deepEqual(store.endpointReads, []);

    const updatedA = await store.update(nodes, { ...a, metadata: { ...a.metadata, labels: { "topology.kubernetes.io/zone": "north" } } });
    await wait(async () => (await endpoints("alpha"))[0]?.zone === "north");
    await settle();
    assert.deepEqual([...new Set(store.endpointReads)], ["alpha"]);

    const alphaPod = (await store.get(pods, "ns", "alpha"))!;
    await store.update(pods, { ...alphaPod, spec: { ...alphaPod.spec, nodeName: "b" } });
    await wait(async () => (await endpoints("alpha"))[0]?.zone === "west");
    await settle();
    store.endpointReads.length = 0;
    const changedA = await store.update(nodes, { ...updatedA, metadata: { ...updatedA.metadata, labels: { "topology.kubernetes.io/zone": "south" } } });
    await wait(() => store.nodeRevisions.has(changedA.metadata.resourceVersion!));
    await settle();
    assert.deepEqual(store.endpointReads, []);

    await store.delete(nodes, undefined, "b", b.metadata.resourceVersion);
    await wait(async () => (await endpoints("alpha")).length === 0 && (await endpoints("beta")).length === 0);
    await settle();
    assert.deepEqual(new Set(store.endpointReads), new Set(["alpha", "beta"]));
    await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "b" } });
    await wait(async () => (await endpoints("alpha")).length === 1 && (await endpoints("beta")).length === 1);
    assert.deepEqual(errors, []);
  } finally { stop.abort(); await running; await store.close(); }
});
