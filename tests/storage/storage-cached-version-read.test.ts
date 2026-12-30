import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry, type ResourceDefinition } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { PodSnapshotCache } from "../../src/scheduler/pod-snapshot-cache.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";
import type { StoreGetOptions, StoreList, StoreListOptions, StoreListProjection, WatchOptions, WatchSubscription } from "../../src/storage/object-store.js";
import { ReadCachingObjectStore } from "../../src/storage/read-caching-object-store.js";

const pods = new ResourceRegistry().getByPlural("pods")!;

class CountingStore extends MemoryObjectStore {
  reads = 0;

  override get(resource: ResourceDefinition, namespace: string | undefined, name: string,
    options?: StoreGetOptions): Promise<KubernetesObject | undefined> {
    this.reads++;
    return super.get(resource, namespace, name, options);
  }
}

class ObservedCache extends ReadCachingObjectStore {
  fullLists = 0;
  projectedLists = 0;
  localReads = 0;
  miss: string | undefined;
  wrongUid: string | undefined;

  override list(resource: ResourceDefinition, namespace?: string, projection?: StoreListProjection,
    options?: StoreListOptions): Promise<StoreList> {
    if (resource === pods) {
      if (projection === undefined) this.fullLists++;
      else this.projectedLists++;
    }
    return super.list(resource, namespace, projection, options);
  }

  override getCachedVersion(resource: ResourceDefinition, namespace: string | undefined, name: string,
    version: string): KubernetesObject | undefined {
    this.localReads++;
    if (name === this.miss) return undefined;
    const result = super.getCachedVersion(resource, namespace, name, version);
    if (name === this.wrongUid && result !== undefined) result.metadata.uid = "other";
    return result;
  }
}

function pod(name: string): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "default", uid: name, labels: { app: "web" } },
    spec: { containers: [{ name: "app" }] } };
}

test("cached versions are independent and normal reads retain their semantics", async () => {
  const backing = new CountingStore(), store = new ReadCachingObjectStore(backing);
  try {
    const original = await backing.create(pods, pod("a"));
    const version = original.metadata.resourceVersion!;
    assert.equal(store.getCachedVersion(pods, "default", "a", version), undefined);
    await store.list(pods);
    const cached = store.getCachedVersion(pods, "default", "a", version);
    assert.ok(cached);
    cached.metadata.labels!.app = "changed";
    const again = store.getCachedVersion(pods, "default", "a", version);
    assert.equal(again?.metadata.labels?.app, "web");
    again!.metadata.labels!.app = "changed again";
    assert.equal(store.getCachedVersion(pods, "other", "a", version), undefined);
    assert.equal(store.getCachedVersion(pods, "default", "a", "other"), undefined);
    assert.equal(backing.reads, 0);

    const updated = await store.update(pods, { ...original, status: { phase: "Running" } });
    assert.equal(store.getCachedVersion(pods, "default", "a", version), undefined);
    assert.equal(store.getCachedVersion(pods, "default", "a", updated.metadata.resourceVersion!)?.status?.phase, "Running");
    const projected = await store.get(pods, "default", "a", { projection: { metadataFields: ["labels"] } });
    assert.equal(projected?.metadata.labels?.app, "web");
    assert.equal(backing.reads, 1);
    await assert.rejects(store.get(pods, "default", "a", { minimumRevision: "999999" }));
    assert.equal(backing.reads, 2);

    const controller = new AbortController();
    controller.abort(new Error("cancelled"));
    await assert.rejects(store.get(pods, "default", "a", { signal: controller.signal }), /cancelled/);
    assert.equal(backing.reads, 3);
  } finally { await store.close(); await backing.close(); }
});

test("Pod snapshot refreshes use matching cached versions", async () => {
  const backing = new CountingStore(), store = new ObservedCache(backing), cache = new PodSnapshotCache(store);
  try {
    const original = await backing.create(pods, pod("a"));
    await cache.list(pods);
    const updated = await store.update(pods, { ...original, status: { phase: "Running" } });
    const snapshot = await cache.list(pods);
    assert.equal(snapshot[0]?.metadata.resourceVersion, updated.metadata.resourceVersion);
    assert.equal(snapshot[0]?.status?.phase, "Running");
    assert.equal(store.fullLists, 1);
    assert.equal(store.localReads, 1);
    assert.equal(backing.reads, 0);
  } finally { cache.clear(); await store.close(); await backing.close(); }
});

test("large Pod bursts use local versions and fall back on a miss or identity mismatch", async () => {
  const backing = new CountingStore(), store = new ObservedCache(backing), cache = new PodSnapshotCache(store);
  try {
    const originals: KubernetesObject[] = [];
    for (let index = 0; index < 40; index++) originals.push(await backing.create(pods, pod(`pod-${String(index).padStart(2, "0")}`)));
    const first = await cache.list(pods);
    async function updateBurst(phase: string): Promise<void> {
      for (let index = 0; index < 24; index++) {
        originals[index] = await store.update(pods, { ...originals[index]!, status: { phase } });
      }
    }
    await updateBurst("Running");
    const second = await cache.list(pods);
    assert.equal(store.fullLists, 1);
    assert.equal(store.localReads, 24);
    assert.equal(backing.reads, 0);
    assert.equal(second[0]?.status?.phase, "Running");
    assert.equal(second[39], first[39]);

    await updateBurst("Pending");
    store.miss = "pod-10";
    const third = await cache.list(pods);
    assert.equal(store.fullLists, 2);
    assert.equal(backing.reads, 0);
    assert.equal(third[10]?.status?.phase, "Pending");

    store.miss = undefined;
    await updateBurst("Running");
    store.wrongUid = "pod-10";
    const fourth = await cache.list(pods);
    assert.equal(store.fullLists, 3);
    assert.equal(backing.reads, 0);
    assert.equal(fourth[10]?.metadata.uid, "pod-10");
  } finally { cache.clear(); await store.close(); await backing.close(); }
});

test("bursts beyond the local read bound use a full list", async () => {
  const backing = new CountingStore(), store = new ObservedCache(backing), cache = new PodSnapshotCache(store);
  try {
    const originals: KubernetesObject[] = [];
    for (let index = 0; index < 129; index++) originals.push(await backing.create(pods, pod(`pod-${String(index).padStart(3, "0")}`)));
    await cache.list(pods);
    for (const original of originals) await store.update(pods, { ...original, status: { phase: "Running" } });
    const result = await cache.list(pods);
    assert.equal(result.length, 129);
    assert.ok(result.every((item) => item.status?.phase === "Running"));
    assert.equal(store.fullLists, 2);
    assert.equal(store.localReads, 0);
    assert.equal(backing.reads, 0);
  } finally { cache.clear(); await store.close(); await backing.close(); }
});

test("unchanged local collections reuse independent snapshot arrays", async () => {
  const backing = new CountingStore(), store = new ObservedCache(backing), cache = new PodSnapshotCache(store);
  try {
    const original = await backing.create(pods, pod("a"));
    await store.list(pods);
    const version = store.getCachedCollectionVersion(pods);
    assert.equal(typeof version, "symbol");
    const first = await cache.list(pods);
    first.pop();
    const second = await cache.list(pods);
    assert.equal(second[0]?.metadata.name, "a");
    assert.equal(store.fullLists, 2);
    assert.equal(store.projectedLists, 0);

    await store.update(pods, { ...original, status: { phase: "Running" } });
    assert.notEqual(store.getCachedCollectionVersion(pods), version);
    const third = await cache.list(pods);
    assert.equal(third[0]?.status?.phase, "Running");
    assert.equal(second[0]?.status, undefined);
    assert.equal(store.projectedLists, 1);
    await cache.list(pods);
    assert.equal(store.projectedLists, 1);

    await store.delete(pods, "default", "a");
    assert.deepEqual(await cache.list(pods), []);
    assert.equal(store.projectedLists, 2);
    await store.create(pods, pod("b"));
    assert.equal((await cache.list(pods))[0]?.metadata.name, "b");
  } finally { cache.clear(); await store.close(); await backing.close(); }
});

test("a collection change during a list cannot cache an older snapshot as current", async () => {
  class RacingCache extends ObservedCache {
    race = false;

    override async list(resource: ResourceDefinition, namespace?: string, projection?: StoreListProjection,
      options?: StoreListOptions): Promise<StoreList> {
      const result = await super.list(resource, namespace, projection, options);
      if (this.race && resource === pods && projection === undefined) {
        this.race = false;
        const current = result.items[0];
        assert.ok(current);
        await this.update(resource, { ...current, status: { phase: "Running" } });
      }
      return result;
    }
  }
  const backing = new CountingStore(), store = new RacingCache(backing), cache = new PodSnapshotCache(store);
  try {
    await backing.create(pods, pod("a"));
    await store.list(pods);
    store.race = true;
    assert.equal((await cache.list(pods))[0]?.status, undefined);
    assert.equal((await cache.list(pods))[0]?.status?.phase, "Running");
    assert.equal(store.projectedLists, 1);
    await cache.list(pods);
    assert.equal(store.projectedLists, 1);
  } finally { cache.clear(); await store.close(); await backing.close(); }
});

test("events sharing a storage revision each invalidate the local collection version", async () => {
  class DelayedFirstWatchStore extends CountingStore {
    watchCount = 0;

    override async watch(options: WatchOptions): Promise<WatchSubscription> {
      const delayed = this.watchCount++ === 0;
      const subscription = await super.watch(options);
      if (!delayed) return subscription;
      let release!: () => void;
      const gate = new Promise<void>((resolve) => { release = resolve; });
      return { ...subscription, events: { async *[Symbol.asyncIterator]() {
        await gate;
        yield* subscription.events;
      } }, close() { release(); subscription.close(); } };
    }
  }
  const backing = new DelayedFirstWatchStore(), store = new ObservedCache(backing), cache = new PodSnapshotCache(store);
  try {
    await cache.list(pods);
    const subscription = await store.watch({ resource: pods, includeInitialState: false });
    try {
      const events = subscription.events[Symbol.asyncIterator]();
      const initial = store.getCachedCollectionVersion(pods);
      await backing.transact(["a", "b"].map((name) => ({ type: "create" as const, resource: pods, object: pod(name) })));
      const first = (await events.next()).value;
      const firstVersion = store.getCachedCollectionVersion(pods);
      assert.notEqual(firstVersion, initial);
      assert.equal((await cache.list(pods)).length, 1);
      const second = (await events.next()).value;
      assert.equal(first?.revision, second?.revision);
      assert.notEqual(store.getCachedCollectionVersion(pods), firstVersion);
      assert.equal((await cache.list(pods)).length, 2);
    } finally { subscription.close(); }
  } finally { cache.clear(); await store.close(); await backing.close(); }
});

test("cached versions follow the snapshot while watch delivery is paused", async () => {
  class PausedWatchStore extends CountingStore {
    override async watch(options: WatchOptions): Promise<WatchSubscription> {
      const subscription = await super.watch(options);
      let release!: () => void;
      const gate = new Promise<void>((resolve) => { release = resolve; });
      return { ...subscription, events: { async *[Symbol.asyncIterator]() {
        await gate;
        yield* subscription.events;
      } }, close() { release(); subscription.close(); } };
    }
  }
  const backing = new PausedWatchStore(), store = new ReadCachingObjectStore(backing);
  try {
    const original = await backing.create(pods, pod("a"));
    await store.list(pods);
    const updated = await backing.update(pods, { ...original, status: { phase: "Running" } });
    const snapshot = store.getCachedVersion(pods, "default", "a", original.metadata.resourceVersion!);
    assert.equal(snapshot?.metadata.resourceVersion, original.metadata.resourceVersion);
    assert.equal(backing.reads, 0);
    assert.equal((await store.get(pods, "default", "a"))?.metadata.resourceVersion, updated.metadata.resourceVersion);
    assert.equal(backing.reads, 1);
  } finally { await store.close(); await backing.close(); }
});

test("disabled collection caches use the backing read", async () => {
  const backing = new CountingStore(), store = new ReadCachingObjectStore(backing, false, false);
  try {
    const original = await backing.create(pods, pod("a"));
    await store.list(pods);
    assert.equal(store.getCachedVersion(pods, "default", "a", original.metadata.resourceVersion!), undefined);
    assert.equal((await store.get(pods, "default", "a"))?.metadata.name, "a");
    assert.equal(backing.reads, 1);
  } finally { await store.close(); await backing.close(); }
});
