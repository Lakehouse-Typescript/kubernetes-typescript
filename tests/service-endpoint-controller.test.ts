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
