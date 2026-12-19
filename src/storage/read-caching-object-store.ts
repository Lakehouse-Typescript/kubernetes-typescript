import type { ResourceDefinition } from "../api/resources.js";
import type { KubernetesObject } from "../api/types.js";
import { storageResourceKey as resourceKey } from "./resource-key.js";
import { averageSerializedObjectSize } from "./object-size.js";
import type {
  ObjectStore,
  StoreChange,
  StoreGetOptions,
  StoreList,
  StoreListPage,
  StoreListPageOptions,
  StoreTransactionOperation,
  WatchOptions,
  WatchSubscription,
} from "./object-store.js";
import { compareListObjects } from "./object-store.js";

interface CachedCollection {
  revision: string;
  processedRevision: string;
  lastWatchRevision: string;
  objects: Map<string, KubernetesObject>;
  namespaceObjects: Map<string, Map<string, KubernetesObject>>;
  objectRevisions: Map<string, string>;
  deletedRevisions: Map<string, string>;
}

interface CachedCount {
  value: number;
  expiresAt: number;
}

const countCacheLifetimeMs = 1_000;
const sizeCacheLifetimeMs = 30_000;

function objectKey(resource: ResourceDefinition, object: KubernetesObject): string {
  return (resource.namespaced ? (object.metadata.namespace ?? "") + "/" : "") + (object.metadata.name ?? "");
}

function compareRevision(left: string, right: string): number | undefined {
  try {
    const a = BigInt(left);
    const b = BigInt(right);
    return a < b ? -1 : a > b ? 1 : 0;
  } catch {
    return undefined;
  }
}

export class ReadCachingObjectStore implements ObjectStore {
  private readonly collections = new Map<string, CachedCollection>();
  private readonly initialization = new Map<string, Promise<CachedCollection>>();
  private readonly counts = new Map<string, CachedCount>();
  private readonly countLoads = new Map<string, Promise<number>>();
  private readonly countGenerations = new Map<string, number>();
  private readonly sizeEstimates = new Map<string, CachedCount>();
  private readonly sizeEstimateLoads = new Map<string, Promise<number>>();
  private readonly subscriptions = new Set<WatchSubscription>();
  private readonly watchAbort = new AbortController();

  constructor(
    private readonly backingStore: ObjectStore,
    private readonly closeBackingStore = false,
  ) {}

  initialize(): Promise<void> {
    return this.backingStore.initialize?.() ?? Promise.resolve();
  }

  currentRevision(): Promise<string> {
    return this.backingStore.currentRevision();
  }

  get(resource: ResourceDefinition, namespace: string | undefined, name: string, options?: StoreGetOptions): Promise<KubernetesObject | undefined> {
    return this.backingStore.get(resource, namespace, name, options);
  }

  async list(resource: ResourceDefinition, namespace?: string): Promise<StoreList> {
    const collection = await this.collection(resource);
    const candidates = namespace === undefined
      ? collection.objects.values()
      : (collection.namespaceObjects.get(namespace)?.values() ?? []);
    const items = [...candidates].sort(compareListObjects).map((object) => structuredClone(object));
    return { revision: collection.revision, items };
  }

  listAtRevision(resource: ResourceDefinition, namespace: string | undefined, revision: string): Promise<StoreList> {
    return this.backingStore.listAtRevision(resource, namespace, revision);
  }

  listPage(resource: ResourceDefinition, namespace: string | undefined, options: StoreListPageOptions): Promise<StoreListPage> {
    return this.backingStore.listPage(resource, namespace, options);
  }

  async count(resource: ResourceDefinition): Promise<number> {
    const key = resourceKey(resource);
    const collection = this.collections.get(key);
    if (collection !== undefined) return collection.objects.size;
    const now = Date.now();
    const cached = this.counts.get(key);
    if (cached !== undefined && cached.expiresAt > now) return cached.value;
    const pending = this.countLoads.get(key);
    if (pending !== undefined) return pending;

    const generation = this.countGenerations.get(key) ?? 0;
    const count = this.backingStore.count;
    if (count === undefined) throw new Error("object store does not provide inexpensive resource counts");
    const loading = count.call(this.backingStore, resource)
      .then((value) => {
        if ((this.countGenerations.get(key) ?? 0) === generation) {
          this.counts.set(key, { value, expiresAt: Date.now() + countCacheLifetimeMs });
        }
        return value;
      })
      .finally(() => {
        if (this.countLoads.get(key) === loading) this.countLoads.delete(key);
      });
    this.countLoads.set(key, loading);
    return loading;
  }

  async estimatedAverageObjectSize(resource: ResourceDefinition): Promise<number> {
    const key = resourceKey(resource);
    const collection = this.collections.get(key);
    if (collection?.objects.size === 0) return 0;
    const cached = this.sizeEstimates.get(key);
    if (cached !== undefined && cached.expiresAt > Date.now()) return cached.value;
    const pending = this.sizeEstimateLoads.get(key);
    if (pending !== undefined) return pending;

    const loading = Promise.resolve().then(async () => {
      if (collection !== undefined) return averageSerializedObjectSize(collection.objects.values());
      return await this.backingStore.estimatedAverageObjectSize?.(resource) ?? 0;
    }).then((value) => {
      if (!this.watchAbort.signal.aborted) this.sizeEstimates.set(key, { value, expiresAt: Date.now() + sizeCacheLifetimeMs });
      return value;
    }).finally(() => {
      if (this.sizeEstimateLoads.get(key) === loading) this.sizeEstimateLoads.delete(key);
    });
    this.sizeEstimateLoads.set(key, loading);
    return loading;
  }

  async create(resource: ResourceDefinition, object: KubernetesObject): Promise<KubernetesObject> {
    const created = await this.backingStore.create(resource, object);
    this.writeThrough(resource, created, "ADDED");
    return created;
  }

  async update(
    resource: ResourceDefinition,
    object: KubernetesObject,
    expectedResourceVersion?: string,
  ): Promise<KubernetesObject> {
    const updated = await this.backingStore.update(resource, object, expectedResourceVersion);
    this.writeThrough(resource, updated, "MODIFIED");
    return updated;
  }

  async delete(
    resource: ResourceDefinition,
    namespace: string | undefined,
    name: string,
    expectedResourceVersion?: string,
  ): Promise<KubernetesObject> {
    const deleted = await this.backingStore.delete(resource, namespace, name, expectedResourceVersion);
    this.writeThrough(resource, deleted, "DELETED");
    return deleted;
  }

  async transact(operations: StoreTransactionOperation[]): Promise<KubernetesObject[]> {
    const results = await this.backingStore.transact(operations);
    operations.forEach((operation, index) => {
      const object = results[index];
      if (object === undefined) return;
      this.writeThrough(operation.resource, object, operation.type === "delete" ? "DELETED" : operation.type === "create" ? "ADDED" : "MODIFIED");
    });
    return results;
  }

  watch(options: WatchOptions): Promise<WatchSubscription> {
    return this.watchWithCache(options);
  }

  private async watchWithCache(options: WatchOptions): Promise<WatchSubscription> {
    const subscription = await this.backingStore.watch(options);
    try {
      for (const change of subscription.initial) await this.observeWatchChange(options.resource, change);
    } catch (error) {
      subscription.close();
      throw error;
    }
    const observe = (change: StoreChange): Promise<void> => this.observeWatchChange(options.resource, change);
    return {
      ...subscription,
      events: {
        async *[Symbol.asyncIterator]() {
          for await (const event of subscription.events) {
            if (event.type !== "BOOKMARK") await observe(event);
            yield event;
          }
        },
      },
    };
  }

  private async observeWatchChange(resource: ResourceDefinition, change: StoreChange): Promise<void> {
    const key = resourceKey(resource);
    const collection = this.collections.get(key) ?? await this.initialization.get(key);
    if (collection === undefined || this.collections.get(key) !== collection) return;
    // Consumers may receive a watch event before the cache's own watch or a local write returns.
    // Make the event visible to subsequent lists before notifying the consumer.
    if ((compareRevision(change.revision, collection.processedRevision) ?? 1) <= 0) return;
    const objectRevision = collection.objectRevisions.get(objectKey(resource, change.object));
    if (objectRevision !== undefined && (compareRevision(change.revision, objectRevision) ?? 1) <= 0) return;
    this.applyChange(resource, collection, change);
  }

  async close(): Promise<void> {
    this.watchAbort.abort();
    for (const subscription of this.subscriptions) subscription.close();
    this.subscriptions.clear();
    this.collections.clear();
    this.counts.clear();
    this.countLoads.clear();
    this.countGenerations.clear();
    this.sizeEstimates.clear();
    this.sizeEstimateLoads.clear();
    if (this.closeBackingStore) await this.backingStore.close?.();
  }

  private async collection(resource: ResourceDefinition): Promise<CachedCollection> {
    const key = resourceKey(resource);
    const cached = this.collections.get(key);
    if (cached !== undefined) return cached;
    const pending = this.initialization.get(key);
    if (pending !== undefined) return pending;
    const loading = this.backingStore.list(resource).then((snapshot) => {
      const collection: CachedCollection = {
        revision: snapshot.revision,
        processedRevision: snapshot.revision,
        lastWatchRevision: snapshot.revision,
        objects: new Map(),
        namespaceObjects: new Map(),
        objectRevisions: new Map(),
        deletedRevisions: new Map(),
      };
      for (const object of snapshot.items) {
        const key = objectKey(resource, object);
        this.setCachedObject(resource, collection, key, object);
        collection.objectRevisions.set(key, object.metadata.resourceVersion ?? snapshot.revision);
      }
      this.collections.set(key, collection);
      // Watching from the snapshot revision replays writes that race with the initial list.
      void this.follow(resource, key, collection).catch(() => this.collections.delete(key));
      return collection;
    }).finally(() => this.initialization.delete(key));
    this.initialization.set(key, loading);
    return loading;
  }

  private async follow(resource: ResourceDefinition, key: string, collection: CachedCollection): Promise<void> {
    const signal = this.watchAbort.signal;
    let subscription: WatchSubscription | undefined;
    const closeOnAbort = (): void => subscription?.close();
    try {
      subscription = await this.backingStore.watch({ resource, resourceVersion: collection.revision, includeInitialState: false });
      if (signal.aborted) return;
      this.subscriptions.add(subscription);
      signal.addEventListener("abort", closeOnAbort, { once: true });
      for await (const change of subscription.events) {
        if (signal.aborted || this.collections.get(key) !== collection) return;
        this.advanceWatchRevision(collection, change.revision);
        if (change.type === "BOOKMARK") continue;
        this.applyChange(resource, collection, change);
      }
    } catch {
      // A fresh snapshot restores the cache after a watch failure.
    } finally {
      signal.removeEventListener("abort", closeOnAbort);
      if (subscription !== undefined) {
        this.subscriptions.delete(subscription);
        subscription.close();
      }
      if (this.collections.get(key) === collection) this.collections.delete(key);
    }
  }

  private advanceWatchRevision(collection: CachedCollection, revision: string): void {
    if (revision === collection.lastWatchRevision) return;
    // A transaction may contain several events at the same revision.
    collection.processedRevision = collection.lastWatchRevision;
    collection.lastWatchRevision = revision;
    for (const [key, deletedRevision] of collection.deletedRevisions) {
      const order = compareRevision(deletedRevision, collection.processedRevision);
      if (order === undefined || order > 0) continue;
      collection.deletedRevisions.delete(key);
      if (collection.objectRevisions.get(key) === deletedRevision) collection.objectRevisions.delete(key);
    }
  }

  private applyChange(resource: ResourceDefinition, collection: CachedCollection, change: StoreChange): void {
    const key = objectKey(resource, change.object);
    this.invalidateCount(resourceKey(resource));
    const previousRevision = collection.objectRevisions.get(key);
    if (previousRevision !== undefined && (compareRevision(change.revision, previousRevision) ?? 0) < 0) return;
    if ((compareRevision(change.revision, collection.revision) ?? 0) > 0) collection.revision = change.revision;
    collection.objectRevisions.set(key, change.revision);
    if (change.type === "DELETED") {
      this.deleteCachedObject(resource, collection, key);
      collection.deletedRevisions.set(key, change.revision);
    } else {
      collection.deletedRevisions.delete(key);
      this.setCachedObject(resource, collection, key, change.object);
    }
  }

  private writeThrough(resource: ResourceDefinition, object: KubernetesObject, type: StoreChange["type"]): void {
    const collectionKey = resourceKey(resource);
    if (this.sizeEstimates.get(collectionKey)?.value === 0) this.sizeEstimates.delete(collectionKey);
    const collection = this.collections.get(collectionKey);
    if (collection === undefined) {
      this.invalidateCount(collectionKey);
      return;
    }
    const revision = object.metadata.resourceVersion;
    if (revision === undefined) return;
    if ((compareRevision(revision, collection.processedRevision) ?? 1) <= 0) return;
    this.applyChange(resource, collection, { type, revision, object });
  }

  private invalidateCount(key: string): void {
    this.counts.delete(key);
    this.countGenerations.set(key, (this.countGenerations.get(key) ?? 0) + 1);
    this.countLoads.delete(key);
  }

  private setCachedObject(resource: ResourceDefinition, collection: CachedCollection, key: string, object: KubernetesObject): void {
    this.deleteCachedObject(resource, collection, key);
    const stored = structuredClone(object);
    collection.objects.set(key, stored);
    if (!resource.namespaced) return;
    const namespace = stored.metadata.namespace ?? "";
    let objects = collection.namespaceObjects.get(namespace);
    if (objects === undefined) {
      objects = new Map();
      collection.namespaceObjects.set(namespace, objects);
    }
    objects.set(key, stored);
  }

  private deleteCachedObject(resource: ResourceDefinition, collection: CachedCollection, key: string): void {
    const previous = collection.objects.get(key);
    collection.objects.delete(key);
    if (!resource.namespaced || previous === undefined) return;
    const namespace = previous.metadata.namespace ?? "";
    const objects = collection.namespaceObjects.get(namespace);
    objects?.delete(key);
    if (objects?.size === 0) collection.namespaceObjects.delete(namespace);
  }
}
