import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry, type ResourceDefinition } from "../src/api/resources.js";
import type { KubernetesObject } from "../src/api/types.js";
import { MemoryObjectStore } from "../src/storage/memory-object-store.js";
import { ReadCachingObjectStore } from "../src/storage/read-caching-object-store.js";
import type { StoreList, WatchOptions, WatchSubscription } from "../src/storage/object-store.js";

class CountingStore extends MemoryObjectStore {
  listCalls = 0;

  override async list(resource: ResourceDefinition, namespace?: string): Promise<StoreList> {
    this.listCalls += 1;
    return super.list(resource, namespace);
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
