import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry, type ResourceDefinition } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";
import { ReadCachingObjectStore } from "../../../src/storage/read-caching-object-store.js";
import type { StoreChange, StoreList, WatchOptions, WatchSubscription } from "../../../src/storage/object-store.js";

class CountingStore extends MemoryObjectStore {
  listCalls = 0;

  override async list(resource: ResourceDefinition, namespace?: string): Promise<StoreList> {
    this.listCalls += 1;
    return super.list(resource, namespace);
  }
}

class DeferredCountStore extends MemoryObjectStore {
  countCalls = 0;
  private resolveFirstCount: ((value: number) => void) | undefined;
  private readonly firstCount = new Promise<number>((resolve) => { this.resolveFirstCount = resolve; });

  releaseFirstCount(value: number): void {
    this.resolveFirstCount?.(value);
    this.resolveFirstCount = undefined;
  }

  override count(resource: ResourceDefinition): Promise<number> {
    this.countCalls += 1;
    return this.countCalls === 1 ? this.firstCount : super.count(resource);
  }
}

class DelayedWatchStore extends MemoryObjectStore {
  private releaseGate: () => void = () => undefined;
  private readonly gate = new Promise<void>((resolve) => { this.releaseGate = resolve; });

  release(): void {
    this.releaseGate();
  }

  override async watch(options: WatchOptions): Promise<WatchSubscription> {
    const subscription = await super.watch(options);
    const gate = this.gate;
    return {
      ...subscription,
      events: {
        async *[Symbol.asyncIterator]() {
          await gate;
          yield* subscription.events;
        },
      },
    };
  }
}

class DelayedCacheWatchStore extends MemoryObjectStore {
  private releaseGate: () => void = () => undefined;
  private readonly gate = new Promise<void>((resolve) => { this.releaseGate = resolve; });
  private watchCount = 0;

  release(): void {
    this.releaseGate();
  }

  override async watch(options: WatchOptions): Promise<WatchSubscription> {
    const first = this.watchCount++ === 0;
    const subscription = await super.watch(options);
    if (!first) return subscription;
    const gate = this.gate;
    return {
      ...subscription,
      events: {
        async *[Symbol.asyncIterator]() {
          await gate;
          yield* subscription.events;
        },
      },
    };
  }
}

test("controller list snapshots are reused and follow local writes", async () => {
  const registry = new ResourceRegistry();
  const resource = registry.getByPlural("configmaps");
  assert.ok(resource);
  const backingStore = new CountingStore();
  const store = new ReadCachingObjectStore(backingStore);
  const initial: KubernetesObject = {
    apiVersion: resource.apiVersion,
    kind: resource.kind,
    metadata: { name: "existing", namespace: "default" },
    data: { value: "old" },
  };
  await backingStore.create(resource, initial);

  try {
    assert.equal((await store.list(resource)).items.length, 1);
    const firstListCount = backingStore.listCalls;
    assert.equal((await store.list(resource, "default")).items.length, 1);
    assert.equal(backingStore.listCalls, firstListCount);

    await store.create(resource, {
      ...initial,
      metadata: { name: "created", namespace: "default" },
    });
    assert.deepEqual((await store.list(resource, "default")).items.map((object) => object.metadata.name), ["created", "existing"]);
    assert.equal(backingStore.listCalls, firstListCount);
  } finally {
    await store.close();
  }
});

test("namespace list snapshots use an isolated namespace index", async () => {
  const registry = new ResourceRegistry();
  const resource = registry.getByPlural("configmaps");
  assert.ok(resource);
  const backingStore = new CountingStore();
  const store = new ReadCachingObjectStore(backingStore);
  await backingStore.create(resource, {
    apiVersion: resource.apiVersion,
    kind: resource.kind,
    metadata: { name: "one", namespace: "first" },
  });
  await backingStore.create(resource, {
    apiVersion: resource.apiVersion,
    kind: resource.kind,
    metadata: { name: "two", namespace: "second" },
  });

  try {
    assert.deepEqual((await store.list(resource, "second")).items.map((object) => object.metadata.name), ["two"]);
    assert.deepEqual((await store.list(resource, "missing")).items, []);
    assert.equal(backingStore.listCalls, 1);
  } finally {
    await store.close();
  }
});

test("a local delete is reflected immediately in cached collection listings", async () => {
  const resource = new ResourceRegistry().getByPlural("configmaps");
  assert.ok(resource);
  const backingStore = new MemoryObjectStore();
  const store = new ReadCachingObjectStore(backingStore);
  try {
    await backingStore.create(resource, {
      apiVersion: resource.apiVersion,
      kind: resource.kind,
      metadata: { name: "temporary", namespace: "default" },
    });
    assert.equal((await store.list(resource, "default")).items.length, 1);
    await store.delete(resource, "default", "temporary");
    assert.deepEqual((await store.list(resource, "default")).items, []);
  } finally {
    await store.close();
  }
});

test("local writes preserve earlier external changes while the cache watch catches up", async () => {
  const resource = new ResourceRegistry().getByPlural("configmaps");
  assert.ok(resource);
  const backing = new DelayedWatchStore();
  const store = new ReadCachingObjectStore(backing);
  const initial = await backing.create(resource, {
    apiVersion: resource.apiVersion, kind: resource.kind,
    metadata: { name: "shared", namespace: "default" }, data: { value: "initial" },
  });
  try {
    await store.list(resource);
    const external = await backing.update(resource, { ...initial, data: { value: "external" } }, initial.metadata.resourceVersion);
    await backing.create(resource, {
      apiVersion: resource.apiVersion, kind: resource.kind, metadata: { name: "remote", namespace: "default" },
    });
    await store.update(resource, { ...external, data: { value: "local" } }, external.metadata.resourceVersion);
    backing.release();

    let snapshot: StoreList = await store.list(resource);
    for (let attempt = 0; attempt < 100 && !snapshot.items.some((item) => item.metadata.name === "remote"); attempt += 1) {
      await new Promise<void>((resolve) => setImmediate(resolve));
      snapshot = await store.list(resource);
    }
    assert.deepEqual(snapshot.items.map((item) => item.metadata.name), ["remote", "shared"]);
    assert.deepEqual(snapshot.items.find((item) => item.metadata.name === "shared")?.data, { value: "local" });
  } finally {
    backing.release();
    await store.close();
  }
});

test("a watch event is visible to lists before the cache watch catches up", async () => {
  const resource = new ResourceRegistry().getByPlural("pods");
  assert.ok(resource);
  const backing = new DelayedCacheWatchStore();
  const store = new ReadCachingObjectStore(backing);
  try {
    await store.list(resource);
    const subscription = await store.watch({ resource, includeInitialState: false });
    try {
      await backing.create(resource, {
        apiVersion: resource.apiVersion, kind: resource.kind,
        metadata: { name: "new-pod", namespace: "default" }, spec: {},
      });
      const events = subscription.events[Symbol.asyncIterator]();
      const event = await events.next();
      assert.equal(event.value?.type, "ADDED");
      assert.deepEqual((await store.list(resource)).items.map((object) => object.metadata.name), ["new-pod"]);
      const current = await backing.get(resource, "default", "new-pod");
      assert.ok(current);
      await backing.update(resource, { ...current, status: { phase: "Running" } }, current.metadata.resourceVersion);
      assert.equal((await events.next()).value?.type, "MODIFIED");
      assert.equal((await store.list(resource)).items[0]?.status?.phase, "Running");
      await backing.delete(resource, "default", "new-pod");
      assert.equal((await events.next()).value?.type, "DELETED");
      assert.deepEqual((await store.list(resource)).items, []);
    } finally {
      subscription.close();
    }
  } finally {
    backing.release();
    await store.close();
  }
});

test("initial watch snapshots are visible to lists while the cache watch is behind", async () => {
  const resource = new ResourceRegistry().getByPlural("pods");
  assert.ok(resource);
  const backing = new DelayedCacheWatchStore();
  const store = new ReadCachingObjectStore(backing);
  try {
    await store.list(resource);
    await backing.create(resource, {
      apiVersion: resource.apiVersion, kind: resource.kind, metadata: { name: "snapshot", namespace: "default" },
    });
    const subscription = await store.watch({ resource, includeInitialState: true });
    try {
      assert.equal(subscription.initial[0]?.object.metadata.name, "snapshot");
      assert.deepEqual((await store.list(resource)).items.map((object) => object.metadata.name), ["snapshot"]);
    } finally {
      subscription.close();
    }
  } finally {
    backing.release();
    await store.close();
  }
});

test("late watch events cannot restore a deleted cached object", async () => {
  const resource = new ResourceRegistry().getByPlural("pods");
  assert.ok(resource);
  const backing = new DelayedCacheWatchStore();
  const store = new ReadCachingObjectStore(backing);
  try {
    await store.list(resource);
    const subscription = await store.watch({ resource, includeInitialState: false });
    try {
      const pod = { apiVersion: resource.apiVersion, kind: resource.kind, metadata: { name: "old", namespace: "default" } };
      await backing.create(resource, pod);
      await backing.delete(resource, "default", "old");
      await backing.create(resource, { ...pod, metadata: { name: "marker", namespace: "default" } });
      backing.release();
      for (let attempt = 0; attempt < 100 && !(await store.list(resource)).items.some((item) => item.metadata.name === "marker"); attempt += 1) {
        await new Promise<void>((resolve) => setImmediate(resolve));
      }
      assert.deepEqual((await store.list(resource)).items.map((item) => item.metadata.name), ["marker"]);
      const events = subscription.events[Symbol.asyncIterator]();
      assert.equal((await events.next()).value?.type, "ADDED");
      assert.deepEqual((await store.list(resource)).items.map((item) => item.metadata.name), ["marker"]);
    } finally {
      subscription.close();
    }
  } finally {
    backing.release();
    await store.close();
  }
});

test("count loads are shared, cached, and invalidated by local writes", async () => {
  const resource = new ResourceRegistry().getByPlural("configmaps");
  assert.ok(resource);
  const backing = new DeferredCountStore();
  const store = new ReadCachingObjectStore(backing);
  try {
    const first = store.count(resource);
    const concurrent = store.count(resource);
    assert.equal(backing.countCalls, 1);

    await store.create(resource, {
      apiVersion: resource.apiVersion, kind: resource.kind,
      metadata: { name: "counted", namespace: "default" },
    });
    backing.releaseFirstCount(0);
    assert.deepEqual(await Promise.all([first, concurrent]), [0, 0]);

    assert.equal(await store.count(resource), 1);
    assert.equal(await store.count(resource), 1);
    assert.equal(backing.countCalls, 2);
    await store.list(resource);
    assert.equal(await store.count(resource), 1);
    assert.equal(backing.countCalls, 2);
  } finally {
    backing.releaseFirstCount(0);
    await store.close();
    await backing.close();
  }
});

test("size estimates share loads and discard an empty estimate after a write", async () => {
  class CountingSizeStore extends MemoryObjectStore {
    sizeCalls = 0;
    override async estimatedAverageObjectSize(resource: ResourceDefinition): Promise<number> {
      this.sizeCalls += 1;
      return super.estimatedAverageObjectSize(resource);
    }
  }
  const resource = new ResourceRegistry().getByPlural("configmaps");
  assert.ok(resource);
  const backing = new CountingSizeStore();
  const store = new ReadCachingObjectStore(backing);
  try {
    assert.deepEqual(await Promise.all([
      store.estimatedAverageObjectSize(resource),
      store.estimatedAverageObjectSize(resource),
    ]), [0, 0]);
    assert.equal(await store.estimatedAverageObjectSize(resource), 0);
    assert.equal(backing.sizeCalls, 1);

    await store.list(resource);
    await store.create(resource, {
      apiVersion: resource.apiVersion, kind: resource.kind,
      metadata: { name: "sized", namespace: "default" }, data: { content: "some stored data" },
    });
    assert.ok(await store.estimatedAverageObjectSize(resource) > 0);
    assert.equal(backing.sizeCalls, 1);

    const emptyBacking = new MemoryObjectStore();
    const emptyStore = new ReadCachingObjectStore(emptyBacking);
    try {
      await emptyStore.list(resource);
      assert.equal(await emptyStore.estimatedAverageObjectSize(resource), 0);
    } finally {
      await emptyStore.close();
      await emptyBacking.close();
    }
  } finally {
    await store.close();
    await backing.close();
  }
});

test("uncached mode delegates reads and forwards projected watches", async () => {
  class CloseTrackingStore extends CountingStore {
    closed = false;
    override async close(): Promise<void> {
      this.closed = true;
      await super.close();
    }
  }
  const resource = new ResourceRegistry().getByPlural("configmaps");
  assert.ok(resource);
  const backing = new CloseTrackingStore();
  const store = new ReadCachingObjectStore(backing, true, false);
  try {
    await store.initialize();
    assert.equal(await store.currentRevision(), await backing.currentRevision());
    await store.list(resource);
    await store.list(resource);
    assert.equal(backing.listCalls, 2);
    assert.equal(await store.count(resource), 0);
    const subscription = await store.watch({ resource, includeInitialState: false, metadataFields: ["name"] });
    subscription.close();
  } finally {
    await store.close();
    assert.equal(backing.closed, true);
  }
});

test("initialization delegates when the backing store provides it", async () => {
  class InitializingStore extends MemoryObjectStore {
    initializeCalls = 0;
    async initialize(): Promise<void> { this.initializeCalls += 1; }
  }
  const backing = new InitializingStore();
  const store = new ReadCachingObjectStore(backing);
  try {
    await store.initialize();
    assert.equal(backing.initializeCalls, 1);
  } finally {
    await store.close();
    await backing.close();
  }
});

test("cache snapshots are rebuilt after the background watch fails", async () => {
  class FailingFirstWatchStore extends CountingStore {
    watchCalls = 0;
    firstWatchClosed = false;
    override async watch(options: WatchOptions): Promise<WatchSubscription> {
      const subscription = await super.watch(options);
      if (this.watchCalls++ !== 0) return subscription;
      return {
        ...subscription,
        events: {
          [Symbol.asyncIterator]() {
            return { next: async () => { throw new Error("synthetic watch failure"); } };
          },
        },
        close: () => {
          this.firstWatchClosed = true;
          subscription.close();
        },
      };
    }
  }
  const resource = new ResourceRegistry().getByPlural("configmaps");
  assert.ok(resource);
  const backing = new FailingFirstWatchStore();
  const store = new ReadCachingObjectStore(backing);
  const state = store as unknown as { collections: Map<string, unknown> };
  try {
    await backing.create(resource, {
      apiVersion: resource.apiVersion, kind: resource.kind,
      metadata: { name: "recoverable", namespace: "default" },
    });
    assert.equal((await store.list(resource)).items.length, 1);
    for (let attempt = 0; attempt < 100 && state.collections.size !== 0; attempt += 1) {
      await new Promise<void>((resolve) => setImmediate(resolve));
    }
    assert.equal(backing.firstWatchClosed, true);
    assert.equal(state.collections.size, 0);

    assert.deepEqual((await store.list(resource)).items.map((object) => object.metadata.name), ["recoverable"]);
    assert.equal(backing.listCalls, 2);
    assert.ok(backing.watchCalls >= 2);
  } finally {
    await store.close();
    await backing.close();
  }
});

test("malformed initial cache events close their delegated subscription", async () => {
  class MalformedInitialWatchStore extends MemoryObjectStore {
    watchCalls = 0;
    malformedWatchClosed = false;
    override async watch(options: WatchOptions): Promise<WatchSubscription> {
      const subscription = await super.watch(options);
      if (this.watchCalls++ === 0) return subscription;
      const malformed = {
        type: "ADDED", revision: "1", object: { apiVersion: "v1", kind: "ConfigMap", metadata: null },
      } as unknown as StoreChange;
      return {
        ...subscription,
        initial: [malformed],
        close: () => {
          this.malformedWatchClosed = true;
          subscription.close();
        },
      };
    }
  }
  const resource = new ResourceRegistry().getByPlural("configmaps");
  assert.ok(resource);
  const backing = new MalformedInitialWatchStore();
  const store = new ReadCachingObjectStore(backing);
  try {
    await backing.create(resource, {
      apiVersion: resource.apiVersion, kind: resource.kind,
      metadata: { name: "watch-source", namespace: "default" },
    });
    await store.list(resource);
    await assert.rejects(store.watch({ resource, includeInitialState: true }));
    assert.equal(backing.malformedWatchClosed, true);
  } finally {
    await store.close();
    await backing.close();
  }
});

test("cache watch subscriptions pass bookmarks without changing the snapshot", async () => {
  class BookmarkStore extends MemoryObjectStore {
    watchCalls = 0;
    override async watch(options: WatchOptions): Promise<WatchSubscription> {
      const subscription = await super.watch(options);
      if (this.watchCalls++ === 0) return subscription;
      return {
        ...subscription,
        events: {
          async *[Symbol.asyncIterator]() {
            yield { type: "BOOKMARK", revision: "0" } as const;
          },
        },
      };
    }
  }
  const resource = new ResourceRegistry().getByPlural("configmaps");
  assert.ok(resource);
  const backing = new BookmarkStore();
  const store = new ReadCachingObjectStore(backing);
  try {
    await store.list(resource);
    const subscription = await store.watch({ resource, includeInitialState: false, allowBookmarks: true });
    try {
      assert.deepEqual(await subscription.events[Symbol.asyncIterator]().next(), {
        value: { type: "BOOKMARK", revision: "0" }, done: false,
      });
      assert.deepEqual((await store.list(resource)).items, []);
    } finally {
      subscription.close();
    }
  } finally {
    await store.close();
    await backing.close();
  }
});

test("count and size report unsupported backing capabilities clearly", async () => {
  const resource = new ResourceRegistry().getByPlural("configmaps");
  assert.ok(resource);
  const noCount = new MemoryObjectStore();
  Object.defineProperty(noCount, "count", { value: undefined });
  const noCountCache = new ReadCachingObjectStore(noCount);
  try {
    await assert.rejects(noCountCache.count(resource), /does not provide inexpensive resource counts/);
  } finally {
    await noCountCache.close();
    await noCount.close();
  }

  const noEstimate = new MemoryObjectStore();
  Object.defineProperty(noEstimate, "estimatedAverageObjectSize", { value: undefined });
  const noEstimateCache = new ReadCachingObjectStore(noEstimate);
  try {
    assert.equal(await noEstimateCache.estimatedAverageObjectSize(resource), 0);
  } finally {
    await noEstimateCache.close();
    await noEstimate.close();
  }
});

test("concurrent collection initialization shares one backing snapshot", async () => {
  const resource = new ResourceRegistry().getByPlural("configmaps");
  assert.ok(resource);
  const backing = new CountingStore();
  const store = new ReadCachingObjectStore(backing);
  try {
    const snapshots = await Promise.all(Array.from({ length: 8 }, () => store.list(resource)));
    assert.equal(backing.listCalls, 1);
    assert.ok(snapshots.every((snapshot) => snapshot.revision === snapshots[0]?.revision));
  } finally {
    await store.close();
    await backing.close();
  }
});

test("cached transactions apply creates, updates, and deletes to the same snapshot", async () => {
  const resource = new ResourceRegistry().getByPlural("configmaps");
  assert.ok(resource);
  const backing = new MemoryObjectStore();
  const store = new ReadCachingObjectStore(backing);
  try {
    const existing = await backing.create(resource, {
      apiVersion: resource.apiVersion, kind: resource.kind,
      metadata: { name: "existing", namespace: "default" }, data: { value: "old" },
    });
    await backing.create(resource, {
      apiVersion: resource.apiVersion, kind: resource.kind,
      metadata: { name: "removed", namespace: "default" },
    });
    await store.list(resource);

    const results = await store.transact([
      { type: "update", resource, object: { ...existing, data: { value: "new" } },
        expectedResourceVersion: existing.metadata.resourceVersion! },
      { type: "delete", resource, object: { apiVersion: resource.apiVersion, kind: resource.kind, metadata: { name: "removed", namespace: "default" } },
        expectedResourceVersion: "2" },
      { type: "create", resource, object: {
        apiVersion: resource.apiVersion, kind: resource.kind,
        metadata: { name: "added", namespace: "default" },
      } },
    ]);
    assert.equal(results.length, 3);
    assert.deepEqual((await store.list(resource)).items.map((object) => object.metadata.name), ["added", "existing"]);
    assert.equal((await store.list(resource)).items.find((object) => object.metadata.name === "existing")?.data?.value, "new");
  } finally {
    await store.close();
    await backing.close();
  }
});

test("cluster-scoped collections maintain their ordered cache without namespace indexes", async () => {
  const resource = new ResourceRegistry().getByPlural("nodes");
  assert.ok(resource);
  const backing = new MemoryObjectStore();
  const store = new ReadCachingObjectStore(backing);
  try {
    await store.create(resource, { apiVersion: "v1", kind: "Node", metadata: { name: "node-b" } });
    await store.create(resource, { apiVersion: "v1", kind: "Node", metadata: { name: "node-a" } });
    assert.deepEqual((await store.list(resource)).items.map((object) => object.metadata.name), ["node-a", "node-b"]);
    assert.equal(await store.count(resource), 2);
    await store.delete(resource, undefined, "node-a");
    assert.deepEqual((await store.list(resource)).items.map((object) => object.metadata.name), ["node-b"]);
  } finally {
    await store.close();
    await backing.close();
  }
});
