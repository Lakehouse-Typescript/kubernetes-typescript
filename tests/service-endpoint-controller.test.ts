import assert from "node:assert/strict";
import test from "node:test";
import { setImmediate as yieldToEventLoop, setTimeout as delay } from "node:timers/promises";
import { ApiError } from "../src/api/errors.js";
import { ResourceRegistry, type ResourceDefinition } from "../src/api/resources.js";
import type { KubernetesObject } from "../src/api/types.js";
import { ServiceEndpointController } from "../src/cluster/service-endpoint-controller.js";
import { MemoryObjectStore } from "../src/storage/memory-object-store.js";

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
    override async delete(): Promise<void> { throw this.failure; }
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

    await store.update(pods, { ...pod, metadata: { ...pod.metadata, labels: { app: "b" } } });
    await wait(async () => {
      const a = await store.peek(endpoints, "test", "a"), bEndpoint = await store.peek(endpoints, "test", "b");
      return JSON.stringify(a?.subsets) === "[]" && JSON.stringify(bEndpoint?.subsets).includes("10.0.0.1");
    });
    await store.update(nodes, { ...node, metadata: { ...node.metadata, labels: { "topology.kubernetes.io/zone": "zone-b" } } });
    await wait(async () => JSON.stringify((await sliceFor("b"))?.endpoints).includes("zone-b"));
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
