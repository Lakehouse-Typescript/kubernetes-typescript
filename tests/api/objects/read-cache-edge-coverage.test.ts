import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry, type ResourceDefinition } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";
import { ReadCachingObjectStore } from "../../../src/storage/read-caching-object-store.js";
import type {
  StoreChange,
  StoreList,
  StoreTransactionOperation,
  StoreWatchEvent,
  WatchOptions,
  WatchSubscription,
} from "../../../src/storage/object-store.js";

class ManualWatchEvents implements AsyncIterable<StoreWatchEvent> {
  private readonly queued: StoreWatchEvent[] = [];
  private readonly waiters: Array<(value: IteratorResult<StoreWatchEvent>) => void> = [];
  private finished = false;

  push(event: StoreWatchEvent): void {
    const waiter = this.waiters.shift();
    if (waiter !== undefined) waiter({ done: false, value: event });
    else this.queued.push(event);
  }

  finish(): void {
    this.finished = true;
    for (const waiter of this.waiters.splice(0)) waiter({ done: true, value: undefined });
  }

  [Symbol.asyncIterator](): AsyncIterator<StoreWatchEvent> {
    return {
      next: () => {
        const event = this.queued.shift();
        if (event !== undefined) return Promise.resolve({ done: false, value: event });
        if (this.finished) return Promise.resolve({ done: true, value: undefined });
        return new Promise((resolve) => this.waiters.push(resolve));
      },
    };
  }
}

class ControlledWatchStore extends MemoryObjectStore {
  snapshot: StoreList | undefined;
  nextInitial: StoreChange[] = [];
  createdObject: KubernetesObject | undefined;
  readonly opened: Array<{ options: WatchOptions; events: ManualWatchEvents }> = [];

  override async list(resource: ResourceDefinition, namespace?: string): Promise<StoreList> {
    return this.snapshot ?? super.list(resource, namespace);
  }

  override async watch(options: WatchOptions): Promise<WatchSubscription> {
    const events = new ManualWatchEvents();
    const initial = options.includeInitialState ? this.nextInitial.splice(0) : [];
    this.opened.push({ options, events });
    return {
      initial,
      resourceVersion: this.snapshot?.revision ?? await this.currentRevision(),
      events,
      close: () => events.finish(),
    };
  }

  override async create(_resource: ResourceDefinition, _object: KubernetesObject): Promise<KubernetesObject> {
    assert.ok(this.createdObject, "a test create result is configured");
    return this.createdObject;
  }
}

class DelayedWatchOpenStore extends ControlledWatchStore {
  private releaseGate: () => void = () => undefined;
  private announceStart: () => void = () => undefined;
  private readonly gate = new Promise<void>((resolve) => { this.releaseGate = resolve; });
  readonly started = new Promise<void>((resolve) => { this.announceStart = resolve; });

  release(): void {
    this.releaseGate();
  }

  override async watch(options: WatchOptions): Promise<WatchSubscription> {
    this.announceStart();
    await this.gate;
    return super.watch(options);
  }
}

function item(name: string | undefined, namespace = "ns", resourceVersion?: string): KubernetesObject {
  return {
    apiVersion: "v1",
    kind: "ConfigMap",
    metadata: {
      ...(name === undefined ? {} : { name }),
      ...(namespace === "" ? {} : { namespace }),
      ...(resourceVersion === undefined ? {} : { resourceVersion }),
    },
  };
}

async function waitForSubscriptions(store: ControlledWatchStore, count: number): Promise<void> {
  for (let attempt = 0; attempt < 30 && store.opened.length < count; attempt += 1) {
    await new Promise<void>((resolve) => setImmediate(resolve));
  }
  assert.ok(store.opened.length >= count, `expected ${count} watch subscriptions`);
}

test("cache initialization sorts snapshots and handles missing object metadata", async () => {
  const registry = new ResourceRegistry();
  const configMaps = registry.getByPlural("configmaps");
  const nodes = registry.getByPlural("nodes");
  assert.ok(configMaps && nodes);

  const backing = new ControlledWatchStore();
  backing.snapshot = {
    revision: "7",
    items: [item(undefined, "", undefined), item("a", "ns", "6"), item("z", "ns", "6")],
  };
  const store = new ReadCachingObjectStore(backing);
  try {
    const list = await store.list(configMaps);
    assert.deepEqual(list.items.map((object) => object.metadata.name), [undefined, "a", "z"]);
    await waitForSubscriptions(backing, 1);
  } finally {
    await store.close();
  }

  const clusterBacking = new ControlledWatchStore();
  clusterBacking.snapshot = { revision: "1", items: [{ apiVersion: "v1", kind: "Node", metadata: { name: "node" } }] };
  const clusterStore = new ReadCachingObjectStore(clusterBacking);
  try {
    assert.equal((await clusterStore.list(nodes)).items[0]?.metadata.name, "node");
  } finally {
    await clusterStore.close();
  }
});

test("cache watch applies initial revisions and ignores stale or absent objects", async () => {
  const resource = new ResourceRegistry().getByPlural("configmaps");
  assert.ok(resource);
  const backing = new ControlledWatchStore();
  backing.snapshot = { revision: "1", items: [] };
  const store = new ReadCachingObjectStore(backing);
  let subscription: WatchSubscription | undefined;
  try {
    await store.list(resource);
    await waitForSubscriptions(backing, 1);
    backing.opened[0]?.events.push({ type: "BOOKMARK", revision: "7" });
    await new Promise<void>((resolve) => setImmediate(resolve));

    backing.nextInitial = [{ type: "ADDED", revision: "5", object: item("seed") }];
    subscription = await store.watch({ resource, includeInitialState: true });
    assert.equal(subscription.initial[0]?.object.metadata.name, "seed");
    assert.equal((await store.list(resource)).items[0]?.metadata.name, "seed");
    const queue = backing.opened[1]?.events;
    assert.ok(queue);
    const events = subscription.events[Symbol.asyncIterator]();
    const nextEvent = async (change: StoreChange) => {
      const pending = events.next();
      queue.push(change);
      return pending;
    };

    assert.equal((await nextEvent({ type: "MODIFIED", revision: "1", object: item("seed") })).value?.type, "MODIFIED");
    assert.equal((await nextEvent({ type: "MODIFIED", revision: "4", object: item("seed") })).value?.type, "MODIFIED");
    assert.equal((await store.list(resource)).items[0]?.metadata.name, "seed");
    assert.equal((await nextEvent({ type: "MODIFIED", revision: "6", object: item("seed", "ns", "6") })).value?.type, "MODIFIED");
    assert.equal((await nextEvent({ type: "MODIFIED", revision: "invalid", object: item("seed") })).value?.type, "MODIFIED");

    assert.equal((await nextEvent({ type: "ADDED", revision: "5", object: item("same-revision", "ns", "5") })).value?.type, "ADDED");
    assert.equal((await nextEvent({ type: "DELETED", revision: "7", object: item("not-cached") })).value?.type, "DELETED");
    assert.equal((await nextEvent({ type: "ADDED", revision: "invalid", object: item("invalid-revision") })).value?.type, "ADDED");
    assert.deepEqual((await store.list(resource)).items.map((object) => object.metadata.name), ["invalid-revision", "same-revision", "seed"]);
  } finally {
    subscription?.close();
    await store.close();
  }
});

test("cache updates objects without resource versions from their fallback revision", async () => {
  const resource = new ResourceRegistry().getByPlural("configmaps");
  assert.ok(resource);
  const backing = new ControlledWatchStore();
  backing.snapshot = { revision: "7", items: [item(undefined, "", undefined)] };
  const store = new ReadCachingObjectStore(backing);
  let subscription: WatchSubscription | undefined;
  try {
    await store.list(resource);
    await waitForSubscriptions(backing, 1);
    backing.nextInitial = [{ type: "MODIFIED", revision: "8", object: item(undefined, "", undefined) }];
    subscription = await store.watch({ resource, includeInitialState: true });
    assert.equal(subscription.initial[0]?.type, "MODIFIED");
    assert.equal((await store.list(resource)).items.length, 1);
  } finally {
    subscription?.close();
    await store.close();
  }
});

test("a watch opened before the first list does not initialize a cache", async () => {
  const resource = new ResourceRegistry().getByPlural("configmaps");
  assert.ok(resource);
  const backing = new ControlledWatchStore();
  backing.snapshot = { revision: "0", items: [] };
  const store = new ReadCachingObjectStore(backing);
  const subscription = await store.watch({ resource, includeInitialState: false });
  try {
    const queue = backing.opened[0]?.events;
    assert.ok(queue);
    const pending = subscription.events[Symbol.asyncIterator]().next();
    queue.push({ type: "ADDED", revision: "1", object: item("not-cached") });
    assert.equal((await pending).value?.type, "ADDED");
    assert.deepEqual((await store.list(resource)).items, []);
  } finally {
    subscription.close();
    await store.close();
  }
});

test("count results are cached when no write invalidates the load", async () => {
  const resource = new ResourceRegistry().getByPlural("configmaps");
  assert.ok(resource);
  const store = new ReadCachingObjectStore(new MemoryObjectStore());
  try {
    assert.equal(await store.count(resource), 0);
    assert.equal(await store.count(resource), 0);
  } finally {
    await store.close();
  }
});

test("write-through ignores missing and already-processed object revisions", async () => {
  const resource = new ResourceRegistry().getByPlural("configmaps");
  assert.ok(resource);
  const backing = new ControlledWatchStore();
  backing.snapshot = { revision: "1", items: [] };
  const store = new ReadCachingObjectStore(backing);
  try {
    await store.list(resource);
    await waitForSubscriptions(backing, 1);
    backing.createdObject = item("unversioned");
    await store.create(resource, item("input"));
    backing.createdObject = item("stale", "ns", "1");
    await store.create(resource, item("input-2"));
    backing.createdObject = item("invalid-write", "ns", "invalid");
    await store.create(resource, item("input-3"));
    assert.deepEqual((await store.list(resource)).items.map((object) => object.metadata.name), ["invalid-write"]);
  } finally {
    await store.close();
  }
});

test("cache updates reindex an object whose stored ordering metadata changes", async () => {
  const resource = new ResourceRegistry().getByPlural("nodes");
  assert.ok(resource);
  const backing = new ControlledWatchStore();
  backing.snapshot = {
    revision: "1",
    items: [{ apiVersion: "v1", kind: "Node", metadata: { name: "node", namespace: "old", resourceVersion: "1" } }],
  };
  const store = new ReadCachingObjectStore(backing);
  let subscription: WatchSubscription | undefined;
  try {
    await store.list(resource);
    await waitForSubscriptions(backing, 1);
    backing.nextInitial = [{ type: "MODIFIED", revision: "2", object: {
      apiVersion: "v1", kind: "Node", metadata: { name: "node", namespace: "new" },
    } }];
    subscription = await store.watch({ resource, includeInitialState: true });
    assert.equal((await store.list(resource)).items[0]?.metadata.namespace, "new");
  } finally {
    subscription?.close();
    await store.close();
  }
});

test("an aborted cache watch open closes after its backing subscription arrives", async () => {
  const resource = new ResourceRegistry().getByPlural("configmaps");
  assert.ok(resource);
  const backing = new DelayedWatchOpenStore();
  backing.snapshot = { revision: "1", items: [] };
  const store = new ReadCachingObjectStore(backing);
  await store.list(resource);
  await backing.started;
  await store.close();
  backing.release();
  await waitForSubscriptions(backing, 1);
  await new Promise<void>((resolve) => setImmediate(resolve));
});

test("cache transactions skip backing results without an object", async () => {
  class EmptyTransactionStore extends MemoryObjectStore {
    override async transact(_operations: StoreTransactionOperation[]): Promise<KubernetesObject[]> {
      return [undefined as unknown as KubernetesObject];
    }
  }

  const resource = new ResourceRegistry().getByPlural("configmaps");
  assert.ok(resource);
  const store = new ReadCachingObjectStore(new EmptyTransactionStore());
  const object = item("missing-result");
  const results = await store.transact([{ type: "create", resource, object }]);
  assert.equal(results[0], undefined);
  await store.close();
});
