import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry, type ResourceDefinition } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { DefaultScheduler } from "../../../src/scheduler/default-scheduler.js";
import { PodSnapshotCache } from "../../../src/scheduler/pod-snapshot-cache.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";
import type { StoreGetOptions, StoreList, StoreListOptions, StoreListProjection } from "../../../src/storage/object-store.js";

const pods = new ResourceRegistry().getByPlural("pods")!;

function pod(name: string, uid = name): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "default", uid },
    spec: { containers: [{ name: "app", env: [{ name: "VALUE", value: "original" }] }] } };
}

class ObservedStore extends MemoryObjectStore {
  fullLists = 0;
  projectedLists = 0;
  gets = 0;
  omitVersion = false;
  duplicate = false;
  race = false;

  override async list(resource: ResourceDefinition, namespace?: string, projection?: StoreListProjection,
    options?: StoreListOptions): Promise<StoreList> {
    const result = await super.list(resource, namespace, projection, options);
    if (resource === pods) {
      if (projection === undefined) this.fullLists++;
      else {
        this.projectedLists++;
        if (this.omitVersion && result.items[0] !== undefined) delete result.items[0].metadata.resourceVersion;
        if (this.duplicate && result.items[0] !== undefined) result.items.push(result.items[0]);
      }
    }
    return result;
  }

  override async get(resource: ResourceDefinition, namespace: string | undefined, name: string,
    options?: StoreGetOptions): Promise<KubernetesObject | undefined> {
    this.gets++;
    if (this.race) {
      this.race = false;
      const current = await super.get(resource, namespace, name);
      assert.ok(current);
      current.status = { phase: "Running" };
      await super.update(resource, current);
    }
    return super.get(resource, namespace, name, options);
  }
}

class CircularReadStore extends ObservedStore {
  circularNextRead = false;

  override async get(resource: ResourceDefinition, namespace: string | undefined, name: string,
    options?: StoreGetOptions): Promise<KubernetesObject | undefined> {
    const result = await super.get(resource, namespace, name, options);
    if (resource === pods && this.circularNextRead && result !== undefined) {
      this.circularNextRead = false;
      Object.assign(result, { extra: { self: result } });
    }
    return result;
  }
}

test("Pod snapshots reuse versions and refresh changed, removed and recreated Pods", async () => {
  const store = new ObservedStore(), cache = new PodSnapshotCache(store);
  try {
    await store.create(pods, pod("a"));
    await store.create(pods, pod("b"));
    const first = await cache.list(pods);
    const second = await cache.list(pods);
    assert.equal(first[0], second[0]);
    assert.notEqual(first, second);
    second.pop();
    const current = await MemoryObjectStore.prototype.get.call(store, pods, "default", "a");
    assert.ok(current);
    await store.update(pods, { ...current, status: { phase: "Pending" } });
    await store.delete(pods, "default", "b");
    await store.create(pods, pod("b", "replacement"));
    const third = await cache.list(pods);
    assert.equal(third[0]?.status?.phase, "Pending");
    assert.equal(third[1]?.metadata.uid, "replacement");
    assert.equal(store.fullLists, 1);
    assert.equal(store.gets, 2);
  } finally { cache.clear(); await store.close(); }
});

test("observed Pod changes refresh cached versions without reads", async () => {
  const store = new ObservedStore(), cache = new PodSnapshotCache(store);
  try {
    const original = await store.create(pods, pod("a"));
    await cache.list(pods);
    const updated = await store.update(pods, { ...original, status: { phase: "Running" } });
    cache.observe({ type: "MODIFIED", revision: updated.metadata.resourceVersion!, object: updated, previous: original });
    assert.equal((await cache.list(pods))[0], updated);
    await store.delete(pods, "default", "a");
    cache.observe({ type: "DELETED", revision: updated.metadata.resourceVersion!, object: updated });
    assert.deepEqual(await cache.list(pods), []);
    assert.equal(store.gets, 0);
    assert.equal(store.fullLists, 1);
  } finally { cache.clear(); await store.close(); }
});

test("initial watch snapshots seed the cache and still check later versions", async () => {
  const store = new ObservedStore(), cache = new PodSnapshotCache(store);
  await store.create(pods, pod("a"));
  const watch = await store.watch({ resource: pods, includeInitialState: true });
  try {
    const initialFullLists = store.fullLists;
    cache.seed(pods, watch.initial);
    const original = (await cache.list(pods))[0]!;
    assert.equal(original, watch.initial[0]?.object);
    assert.equal(store.fullLists, initialFullLists);
    await store.update(pods, { ...original, status: { phase: "Running" } });
    assert.equal((await cache.list(pods))[0]?.status?.phase, "Running");
    assert.equal(store.gets, 1);
  } finally { cache.clear(); watch.close(); await store.close(); }
});

test("a changed version during a snapshot refresh falls back to a full list", async () => {
  const store = new ObservedStore(), cache = new PodSnapshotCache(store);
  try {
    const original = await store.create(pods, pod("a"));
    await cache.list(pods);
    await store.update(pods, { ...original, status: { phase: "Pending" } });
    store.race = true;
    const result = await cache.list(pods);
    assert.equal(result[0]?.status?.phase, "Running");
    assert.equal(store.fullLists, 2);
    assert.equal(store.gets, 1);
  } finally { cache.clear(); await store.close(); }
});

test("large changes and incomplete identities use a full snapshot", async () => {
  const store = new ObservedStore(), cache = new PodSnapshotCache(store, { pods: 10, bytes: 10_000, changed: 1 });
  try {
    const first = await store.create(pods, pod("a"));
    await cache.list(pods);
    await store.update(pods, { ...first, status: { phase: "Pending" } });
    await store.create(pods, pod("b"));
    await cache.list(pods);
    assert.equal(store.fullLists, 2);
    assert.equal(store.gets, 0);
    store.omitVersion = true;
    await cache.list(pods);
    store.omitVersion = false;
    store.duplicate = true;
    await cache.list(pods);
    assert.equal(store.fullLists, 4);
  } finally { cache.clear(); await store.close(); }
});

test("full snapshots retain unchanged Pod versions after a burst", async () => {
  const store = new ObservedStore(), cache = new PodSnapshotCache(store);
  try {
    for (let index = 0; index < 40; index++) await store.create(pods, pod(`pod-${String(index).padStart(2, "0")}`));
    const first = await cache.list(pods);
    for (let index = 0; index < 20; index++) {
      const name = `pod-${String(index).padStart(2, "0")}`;
      const current = await store.get(pods, "default", name);
      assert.ok(current);
      await store.update(pods, { ...current, status: { phase: "Running" } });
    }
    store.gets = 0;
    const next = await cache.list(pods);
    assert.equal(store.fullLists, 2);
    assert.equal(store.gets, 0);
    assert.notEqual(next[0], first[0]);
    assert.equal(next[0]?.status?.phase, "Running");
    assert.equal(next[39], first[39]);
  } finally { cache.clear(); await store.close(); }
});

test("snapshot limits release cached versions and allow a fresh start", async () => {
  const store = new ObservedStore(), cache = new PodSnapshotCache(store, { pods: 2, bytes: 500, changed: 2 });
  try {
    await store.create(pods, pod("a"));
    await cache.list(pods);
    const large = await store.create(pods, { ...pod("b"), extra: "x".repeat(600) });
    cache.observe({ type: "ADDED", revision: large.metadata.resourceVersion!, object: large });
    await cache.list(pods);
    await cache.list(pods);
    assert.equal(store.fullLists, 3);
    assert.equal(store.projectedLists, 0);
    await store.delete(pods, "default", "b");
    cache.clear();
    await cache.list(pods);
    await cache.list(pods);
    assert.equal(store.fullLists, 4);
    assert.equal(store.projectedLists, 1);
  } finally { cache.clear(); await store.close(); }
});

test("snapshot cache disables retention when count and byte limits are exceeded", async () => {
  const store = new ObservedStore();
  const cache = new PodSnapshotCache(store, { pods: 2, bytes: 1_000, changed: 1 });
  const oversizedCache = new PodSnapshotCache(store, { pods: 2, bytes: 1, changed: 1 });
  try {
    const first = await store.create(pods, pod("a"));
    const second = await store.create(pods, pod("b"));
    const third = await store.create(pods, pod("c"));
    const change = (object: KubernetesObject) => ({
      type: "ADDED" as const,
      revision: object.metadata.resourceVersion!,
      object,
    });

    assert.equal(cache.canRetain(0), false);
    cache.seed(pods, [change(first)]);
    assert.equal(cache.canRetain(1), true);
    assert.equal(cache.canRetain(3), false);

    oversizedCache.seed(pods, [change(first)]);
    assert.equal(oversizedCache.canRetain(1), false);

    cache.seed(pods, [change(first), change(second), change(third)]);
    assert.equal(cache.canRetain(0), false);
    cache.clear();
    assert.equal((await cache.list(pods)).length, 3);
    assert.equal(cache.canRetain(0), false);
  } finally {
    cache.clear();
    oversizedCache.clear();
    await store.close();
  }
});

test("snapshot cache abandons projected reads when the identity list exceeds its limit", async () => {
  const store = new ObservedStore();
  const cache = new PodSnapshotCache(store, { pods: 2, bytes: 10_000, changed: 1 });
  try {
    const first = await store.create(pods, pod("a"));
    cache.seed(pods, [{ type: "ADDED", revision: first.metadata.resourceVersion!, object: first }]);
    assert.equal(cache.canRetain(1), true);

    await store.create(pods, pod("b"));
    await store.create(pods, pod("c"));
    assert.equal((await cache.list(pods)).length, 3);
    assert.equal(cache.canRetain(1), false);
    assert.equal(store.fullLists, 1);
    assert.equal(store.projectedLists, 1);
  } finally { cache.clear(); await store.close(); }
});

test("snapshot cache disables itself when a refreshed Pod cannot be serialized", async () => {
  const store = new CircularReadStore();
  const cache = new PodSnapshotCache(store);
  try {
    const original = await store.create(pods, pod("a"));
    cache.seed(pods, [{ type: "ADDED", revision: original.metadata.resourceVersion!, object: original }]);
    const updated = await store.update(pods, { ...original, status: { phase: "Running" } });
    store.circularNextRead = true;

    const result = await cache.list(pods);
    assert.equal(result[0]?.metadata.resourceVersion, updated.metadata.resourceVersion);
    assert.equal(cache.canRetain(0), false);
  } finally { cache.clear(); await store.close(); }
});

test("resize callbacks receive independent Pod objects", async () => {
  const store = new MemoryObjectStore();
  let calls = 0;
  const scheduler = new DefaultScheduler(store, new ResourceRegistry(), {
    resizePreemption: true,
    async onPreemptResize(incoming, _node, victims) {
      calls++;
      incoming.spec!.priority = 0;
      victims[0]!.spec!.nodeName = "changed";
    },
  });
  const internal = scheduler as unknown as {
    podSnapshots: PodSnapshotCache;
    scheduleDeferredResize(pod: KubernetesObject, snapshot: unknown, budgets: KubernetesObject[], attempt: number): Promise<void>;
  };
  const container = (cpu: string) => [{ name: "app", resources: { requests: { cpu } } }];
  try {
    await store.create(pods, { ...pod("incoming"), spec: { nodeName: "node", priority: 100, containers: container("3") },
      status: { phase: "Running", conditions: [{ type: "PodResizePending", reason: "Deferred" }],
        containerStatuses: [{ name: "app", allocatedResources: { cpu: "1" }, resources: { requests: { cpu: "1" } } }] } });
    await store.create(pods, { ...pod("victim"), spec: { nodeName: "node", priority: 10, containers: container("2") } });
    const snapshotPods = await internal.podSnapshots.list(pods);
    const incoming = snapshotPods.find((item) => item.metadata.name === "incoming")!;
    const node: KubernetesObject = { apiVersion: "v1", kind: "Node", metadata: { name: "node" },
      status: { allocatable: { cpu: "4", pods: "100" } } };
    await internal.scheduleDeferredResize(incoming, { pods: snapshotPods, nodes: [node], namespaces: [], usage: new Map(),
      hostPorts: new Map(), storage: {}, dynamic: {}, selectors: {}, groups: new Map(), composites: new Map() }, [], 0);
    assert.equal(calls, 1);
    const refreshed = await internal.podSnapshots.list(pods);
    assert.equal(refreshed.find((item) => item.metadata.name === "incoming")?.spec?.priority, 100);
    assert.equal(refreshed.find((item) => item.metadata.name === "victim")?.spec?.nodeName, "node");
  } finally { internal.podSnapshots.clear(); await store.close(); }
});

test("assigned Pod request vectors are cached and returned independently", async () => {
  const store = new MemoryObjectStore();
  const scheduler = new DefaultScheduler(store, new ResourceRegistry());
  const internal = scheduler as unknown as {
    schedulingRequests(pod: KubernetesObject): Map<string, bigint>;
    schedulingRequestCache: WeakMap<KubernetesObject, Map<string, bigint>>;
  };
  const assigned = { ...pod("assigned"), spec: { nodeName: "node",
    containers: [{ name: "app", resources: { requests: { cpu: "100m" } } }] } };
  try {
    const first = internal.schedulingRequests(assigned);
    assert.equal(first.get("cpu"), 100n);
    assert.equal(internal.schedulingRequestCache.has(assigned), true);
    first.set("cpu", 0n);
    assert.equal(internal.schedulingRequests(assigned).get("cpu"), 100n);
    const updated = structuredClone(assigned);
    updated.spec.containers[0]!.resources.requests.cpu = "200m";
    assert.equal(internal.schedulingRequests(updated).get("cpu"), 200n);
  } finally { await store.close(); }
});

test("host port reservations are reused for each Pod version", async () => {
  const store = new MemoryObjectStore(), scheduler = new DefaultScheduler(store, new ResourceRegistry());
  const internal = scheduler as unknown as { hostPorts(pod: KubernetesObject): Array<{ port: number }> };
  const assigned = { ...pod("assigned"), spec: { containers: [{ name: "app", ports: [{ hostPort: 8080 }] }] } };
  try {
    const first = internal.hostPorts(assigned);
    assert.equal(first[0]?.port, 8080);
    assert.equal(internal.hostPorts(assigned), first);
    const updated = structuredClone(assigned);
    updated.spec.containers[0]!.ports[0]!.hostPort = 9090;
    assert.equal(internal.hostPorts(updated)[0]?.port, 9090);
    assert.equal(first[0]?.port, 8080);
  } finally { await store.close(); }
});
