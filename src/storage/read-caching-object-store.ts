import type { ResourceDefinition } from "../api/resources.js";
import type { KubernetesObject } from "../api/types.js";
import { storageResourceKey as resourceKey } from "./resource-key.js";
import { cloneIncomingObject, cloneStoredObject } from "./clone-stored-object.js";
import { mapInSlices } from "./map-in-slices.js";
import { averageSerializedObjectSize, clonePageObject } from "./object-size.js";
import { withAbortSignal } from "./abortable.js";
import { openWatch } from "./watch-loop.js";
import type {
  ObjectStore,
  StoreChange,
  StoreGetOptions,
  StoreList,
  StoreListOptions,
  StoreListPage,
  StoreListPageOptions,
  StoreListProjection,
  StoreTransactionOperation,
  StoreUpdateOptions,
  WatchOptions,
  WatchSubscription,
} from "./object-store.js";
import { compareListKeys, compareListObjects, encodedListKey, orderedIndexWriteLimit, orderedListKeyIndex, parseStorageRevision, projectStoreObject, updatePodNodeIndex, validateListPage, validatePodNodeSelector } from "./object-store.js";

interface CachedCollection {
  cacheVersion: symbol;
  revision: string;
  processedRevision: string;
  lastWatchRevision: string;
  pageRevision?: string;
  objects: Map<string, KubernetesObject>;
  namespaceObjects: Map<string, Map<string, KubernetesObject>>;
  podNodeKeys?: Map<string, Set<string>>;
  orderedKeys: Map<string | undefined, string[]>;
  indexWrites: number;
  fallbackRevisions: Map<string, string>;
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
  private pageBarrier: Promise<string> | undefined;
  private readonly pageValidations = new Map<string, Promise<void>>();
  private readonly subscriptions = new Set<WatchSubscription>();
  private readonly watchAbort = new AbortController();

  constructor(
    private readonly backingStore: ObjectStore,
    private readonly closeBackingStore = false,
    private readonly cacheCollections = true,
  ) {}

  initialize(): Promise<void> {
    return this.backingStore.initialize?.() ?? Promise.resolve();
  }

  currentRevision(signal?: AbortSignal): Promise<string> {
    return this.backingStore.currentRevision(signal);
  }

  get(resource: ResourceDefinition, namespace: string | undefined, name: string, options?: StoreGetOptions): Promise<KubernetesObject | undefined> {
    return this.backingStore.get(resource, namespace, name, options);
  }

  getCachedVersion(resource: ResourceDefinition, namespace: string | undefined, name: string, version: string): KubernetesObject | undefined {
    if (!this.cacheCollections) return undefined;
    const key = (resource.namespaced ? (namespace ?? "") + "/" : "") + name;
    const cached = this.collections.get(resourceKey(resource))?.objects.get(key);
    return cached !== undefined && cached.metadata.resourceVersion === version ? cloneStoredObject(cached) : undefined;
  }

  getCachedCollectionVersion(resource: ResourceDefinition): symbol | undefined {
    return this.cacheCollections ? this.collections.get(resourceKey(resource))?.cacheVersion : undefined;
  }

  async list(resource: ResourceDefinition, namespace?: string, projection?: StoreListProjection, options?: StoreListOptions): Promise<StoreList> {
    options?.signal?.throwIfAborted();
    validatePodNodeSelector(resource, options?.podNodeName);
    if (!this.cacheCollections) return this.backingStore.list(resource, namespace, projection, options);
    const loading = this.collection(resource);
    const collection = await (options?.signal === undefined ? loading : withAbortSignal(loading, options.signal));
    if (options?.podNodeName !== undefined) {
      return this.cachedList(collection, this.podNodeObjects(collection, namespace, options.podNodeName), projection, options);
    }
    const candidates = namespace === undefined ? collection.objects : collection.namespaceObjects.get(namespace);
    if (candidates === undefined) return this.cachedList(collection, [], projection, options);
    collection.indexWrites = 0;
    let keys = collection.orderedKeys.get(namespace);
    if (keys === undefined) {
      keys = [...candidates].map(([key, object]) => ({
        key, order: encodedListKey(object.metadata.namespace ?? "", object.metadata.name ?? ""),
      })).sort((left, right) => left.order < right.order ? -1 : left.order > right.order ? 1 : 0)
        .map((entry) => entry.key);
      collection.orderedKeys.set(namespace, keys);
    }
    return this.cachedList(collection, keys.map((key) => candidates.get(key)!), projection, options);
  }

  private async cachedList(
    collection: CachedCollection, objects: KubernetesObject[], projection?: StoreListProjection, options?: StoreListOptions,
  ): Promise<StoreList> {
    // A local write can appear before older changes from other writers. Report the revision through
    // which every change has arrived, so a watch that starts there cannot miss one.
    const { pageRevision, processedRevision } = collection;
    const revision = pageRevision !== undefined && (compareRevision(pageRevision, processedRevision) ?? -1) > 0 ? pageRevision : processedRevision;
    // Cached versions are replaced, never changed, so these references stay a consistent snapshot.
    const items = await mapInSlices(objects, projection === undefined ? cloneStoredObject :
      (object) => projectStoreObject(object, projection), options?.signal);
    return { revision, items };
  }

  listAtRevision(resource: ResourceDefinition, namespace: string | undefined, revision: string, options?: StoreListOptions): Promise<StoreList> {
    return this.backingStore.listAtRevision(resource, namespace, revision, options);
  }

  async listPage(resource: ResourceDefinition, namespace: string | undefined, options: StoreListPageOptions): Promise<StoreListPage> {
    options.signal?.throwIfAborted();
    const fallback = (): Promise<StoreListPage> => this.backingStore.listPage(resource, namespace, options);
    if (!this.cacheCollections || options.podNodeName === undefined) return fallback();
    validateListPage(resource, namespace, options);
    const key = resourceKey(resource);
    const collection = this.collections.get(key);
    if (collection?.pageRevision === undefined || (compareRevision(collection.pageRevision, collection.revision) ?? -1) < 0) return fallback();

    // A current read uses a linearizable revision as its barrier. Exact reads already have one.
    const barrier = options.revision === undefined ? this.currentPageRevision() : undefined;
    const version = options.revision ?? await (options.signal === undefined ? barrier! : withAbortSignal(barrier!, options.signal));
    let revision: bigint;
    try { revision = parseStorageRevision(version); } catch { return fallback(); }
    const matches = (): boolean => this.collections.get(key) === collection && revision !== 0n &&
      collection.pageRevision !== undefined && (compareRevision(collection.pageRevision, version) ?? -1) >= 0 &&
      (compareRevision(collection.revision, version) ?? 1) <= 0;
    if (!matches()) return fallback();
    if (options.revision !== undefined) {
      // Confirm that storage still retains the requested revision.
      const validation = this.validatePageRevision(resource, namespace, revision.toString());
      await (options.signal === undefined ? validation : withAbortSignal(validation, options.signal));
      if (!matches()) return fallback();
    }

    const objects = this.podNodeObjects(collection, namespace, options.podNodeName);
    let start = 0, end = objects.length;
    const after = options.after;
    if (after !== undefined) {
      while (start < end) {
        const middle = Math.floor((start + end) / 2);
        const object = objects[middle]!;
        if (compareListKeys(object.metadata.namespace ?? "", object.metadata.name ?? "", after.namespace, after.name) <= 0) start = middle + 1;
        else end = middle;
      }
    }
    return {
      revision: revision.toString(),
      items: objects.slice(start, start + options.limit).map(clonePageObject),
      more: objects.length - start > options.limit,
    };
  }

  async count(resource: ResourceDefinition): Promise<number> {
    if (!this.cacheCollections && this.backingStore.count !== undefined) return this.backingStore.count(resource);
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
    options?: StoreUpdateOptions,
  ): Promise<KubernetesObject> {
    const updated = await this.backingStore.update(resource, object, expectedResourceVersion, options);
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
    // A projected event cannot update the full object cache.
    if (!this.cacheCollections || options.metadataFields !== undefined || options.projectLiveChange !== undefined) return this.backingStore.watch(options);
    return this.watchWithCache(options);
  }

  private async watchWithCache(options: WatchOptions): Promise<WatchSubscription> {
    options.signal?.throwIfAborted();
    const key = resourceKey(options.resource);
    const project = options.projectInitialObject;
    const unversioned: KubernetesObject[] = [];
    let watchOptions = options;
    if (project !== undefined) {
      const initializing = this.initialization.get(key);
      if (initializing !== undefined) await (options.signal === undefined ? initializing : withAbortSignal(initializing, options.signal));
      watchOptions = { ...options, projectInitialObject: (object) => {
        const collection = this.collections.get(key), revision = object.metadata.resourceVersion;
        if (collection !== undefined && revision !== undefined) {
          this.observeCollectionChange(options.resource, collection, { type: "ADDED", revision, object });
        } else if (collection !== undefined) unversioned.push(cloneIncomingObject(object));
        return project(object);
      } };
    }
    options.signal?.throwIfAborted();
    const opening = this.backingStore.watch(watchOptions);
    const subscription = await (options.signal === undefined ? opening : withAbortSignal(opening, options.signal, (late) => late.close()));
    try {
      const initializing = this.collections.get(key) ?? this.initialization.get(key);
      const collection = initializing === undefined ? undefined : initializing instanceof Promise && options.signal !== undefined
        ? await withAbortSignal(initializing, options.signal) : await initializing;
      options.signal?.throwIfAborted();
      // Projected snapshots are observed before projection when a cache exists.
      if (project === undefined && collection !== undefined && this.collections.get(key) === collection) {
        for (const change of subscription.initial) {
          // Initial events carry the snapshot revision, while each object retains its own revision.
          const revision = change.object.metadata.resourceVersion ?? change.revision;
          this.observeCollectionChange(options.resource, collection, revision === change.revision ? change : { ...change, revision });
        }
      } else if (collection !== undefined && this.collections.get(key) === collection) {
        for (const object of unversioned) {
          this.observeCollectionChange(options.resource, collection, { type: "ADDED", revision: subscription.resourceVersion, object });
        }
      }
    } catch (error) {
      subscription.close();
      throw error;
    }
    const observe = (change: StoreChange): Promise<void> => this.observeWatchChange(options.resource, change);
    const initial = subscription.initial;
    const events = subscription.events;
    subscription.initial = [];
    return {
      ...subscription,
      initial,
      events: {
        async *[Symbol.asyncIterator]() {
          for await (const event of events) {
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
    this.observeCollectionChange(resource, collection, change);
  }

  private observeCollectionChange(resource: ResourceDefinition, collection: CachedCollection, change: StoreChange): void {
    // Consumers may receive a watch event before the cache's own watch or a local write returns.
    // Make the event visible to subsequent lists before notifying the consumer.
    if ((compareRevision(change.revision, collection.processedRevision) ?? 1) <= 0) return;
    const objectRevision = this.cachedRevision(collection, objectKey(resource, change.object));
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

  private currentPageRevision(): Promise<string> {
    if (this.pageBarrier !== undefined) return this.pageBarrier;
    const barrier: Promise<string> = Promise.resolve().then(() => {
      // Later callers must start a new barrier after this read has begun.
      if (this.pageBarrier === barrier) this.pageBarrier = undefined;
      return this.backingStore.currentRevision();
    });
    this.pageBarrier = barrier;
    return barrier;
  }

  private validatePageRevision(resource: ResourceDefinition, namespace: string | undefined, revision: string): Promise<void> {
    const key = JSON.stringify([resourceKey(resource), namespace ?? null, revision]);
    const pending = this.pageValidations.get(key);
    if (pending !== undefined) return pending;
    const validation: Promise<void> = Promise.resolve().then(async () => {
      if (this.pageValidations.get(key) === validation) this.pageValidations.delete(key);
      await this.backingStore.listPage(resource, namespace, { revision, limit: 1 });
    });
    this.pageValidations.set(key, validation);
    return validation;
  }

  private podNodeObjects(collection: CachedCollection, namespace: string | undefined, node: string): KubernetesObject[] {
    if (collection.podNodeKeys === undefined) {
      collection.podNodeKeys = new Map();
      for (const [key, object] of collection.objects) updatePodNodeIndex(collection.podNodeKeys, key, undefined, object);
    }
    const matches: KubernetesObject[] = [];
    for (const key of collection.podNodeKeys.get(node) ?? []) {
      const object = collection.objects.get(key);
      if (object !== undefined && (namespace === undefined || (object.metadata.namespace ?? "") === namespace)) matches.push(object);
    }
    return matches.sort(compareListObjects);
  }

  private async collection(resource: ResourceDefinition): Promise<CachedCollection> {
    const key = resourceKey(resource);
    const cached = this.collections.get(key);
    if (cached !== undefined) return cached;
    const pending = this.initialization.get(key);
    if (pending !== undefined) return pending;
    const loading = this.backingStore.list(resource).then((snapshot) => {
      const collection: CachedCollection = {
        cacheVersion: Symbol(),
        revision: snapshot.revision,
        processedRevision: snapshot.revision,
        lastWatchRevision: snapshot.revision,
        pageRevision: snapshot.revision,
        objects: new Map(),
        namespaceObjects: new Map(),
        orderedKeys: new Map(),
        indexWrites: 0,
        fallbackRevisions: new Map(),
        deletedRevisions: new Map(),
      };
      for (const object of snapshot.items) {
        const key = objectKey(resource, object);
        // The snapshot belongs to this cache; no caller can mutate it.
        this.setCachedObject(resource, collection, key, object, true);
        if (object.metadata.resourceVersion === undefined) collection.fallbackRevisions.set(key, snapshot.revision);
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
      subscription = await openWatch(this.backingStore, { resource, resourceVersion: collection.revision, includeInitialState: false,
        allowBookmarks: true, bookmarkCompleteRevisions: true }, signal);
      if (signal.aborted) return;
      this.subscriptions.add(subscription);
      signal.addEventListener("abort", closeOnAbort, { once: true });
      for await (const change of subscription.events) {
        if (signal.aborted || this.collections.get(key) !== collection) return;
        this.advanceWatchRevision(collection, change.revision, change.type === "BOOKMARK");
        if (change.type === "BOOKMARK") continue;
        this.applyChange(resource, collection, change, true);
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

  private advanceWatchRevision(collection: CachedCollection, revision: string, complete: boolean): void {
    const changed = revision !== collection.lastWatchRevision;
    if (changed) {
      // A transaction may contain several events at the same revision.
      collection.processedRevision = collection.lastWatchRevision;
      collection.lastWatchRevision = revision;
    }
    // A bookmark confirms that every event through this revision was delivered.
    if (collection.pageRevision !== undefined) {
      const completed = complete ? revision : collection.processedRevision;
      const order = compareRevision(completed, collection.pageRevision);
      if (order === undefined) collection.pageRevision = undefined;
      else if (order > 0) collection.pageRevision = completed;
    }
    if (!changed) return;
    for (const [key, deletedRevision] of collection.deletedRevisions) {
      const order = compareRevision(deletedRevision, collection.processedRevision);
      if (order === undefined || order > 0) continue;
      collection.deletedRevisions.delete(key);
    }
  }

  private cachedRevision(collection: CachedCollection, key: string): string | undefined {
    return collection.deletedRevisions.get(key) ?? collection.fallbackRevisions.get(key) ??
      collection.objects.get(key)?.metadata.resourceVersion;
  }

  private applyChange(resource: ResourceDefinition, collection: CachedCollection, change: StoreChange, owned = false): void {
    const key = objectKey(resource, change.object);
    const previousRevision = this.cachedRevision(collection, key);
    const order = previousRevision === undefined ? undefined : compareRevision(change.revision, previousRevision);
    if (order !== undefined && order <= 0) return;
    if (collection.pageRevision !== undefined && (compareRevision(change.revision, collection.pageRevision) ?? 0) <= 0) {
      // An older independent watch may add an object absent from the completed snapshot.
      collection.pageRevision = undefined;
    }
    this.invalidateCount(resourceKey(resource));
    // Separate changes can share a storage revision or arrive out of order.
    collection.cacheVersion = Symbol();
    if ((compareRevision(change.revision, collection.revision) ?? 0) > 0) collection.revision = change.revision;
    collection.fallbackRevisions.delete(key);
    if (change.type === "DELETED") {
      this.deleteCachedObject(resource, collection, key);
      collection.deletedRevisions.set(key, change.revision);
    } else {
      collection.deletedRevisions.delete(key);
      this.setCachedObject(resource, collection, key, change.object, owned);
      if (change.object.metadata.resourceVersion !== change.revision) collection.fallbackRevisions.set(key, change.revision);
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

  private setCachedObject(
    resource: ResourceDefinition, collection: CachedCollection, key: string, object: KubernetesObject, owned = false,
  ): void {
    const stored = owned ? object : cloneIncomingObject(object);
    const previous = collection.objects.get(key);
    const sameOrder = previous !== undefined &&
      (previous.metadata.namespace ?? "") === (stored.metadata.namespace ?? "") &&
      (previous.metadata.name ?? "") === (stored.metadata.name ?? "");
    if (previous !== undefined && !sameOrder) this.deleteCachedObject(resource, collection, key);
    if (collection.podNodeKeys !== undefined) updatePodNodeIndex(collection.podNodeKeys, key, sameOrder ? previous : undefined, stored);
    const updateIndexes = !sameOrder && this.prepareIndexWrite(collection);
    collection.objects.set(key, stored);
    const namespace = stored.metadata.namespace ?? "";
    if (resource.namespaced) {
      let objects = collection.namespaceObjects.get(namespace);
      if (objects === undefined) {
        objects = new Map();
        collection.namespaceObjects.set(namespace, objects);
      }
      objects.set(key, stored);
    }
    if (updateIndexes) {
      this.insertOrderedKey(collection, undefined, key, stored);
      if (resource.namespaced) this.insertOrderedKey(collection, namespace, key, stored);
    }
  }

  private prepareIndexWrite(collection: CachedCollection): boolean {
    if (collection.orderedKeys.size === 0) return false;
    if (++collection.indexWrites <= orderedIndexWriteLimit) return true;
    collection.orderedKeys.clear();
    collection.indexWrites = 0;
    return false;
  }

  private insertOrderedKey(collection: CachedCollection, namespace: string | undefined, key: string, object: KubernetesObject): void {
    const keys = collection.orderedKeys.get(namespace);
    if (keys === undefined) return;
    keys.splice(orderedListKeyIndex(keys, collection.objects, object), 0, key);
  }

  private removeOrderedKey(collection: CachedCollection, namespace: string | undefined, key: string, object: KubernetesObject): void {
    const keys = collection.orderedKeys.get(namespace);
    if (keys === undefined) return;
    const position = orderedListKeyIndex(keys, collection.objects, object);
    const index = keys[position] === key ? position : keys.indexOf(key);
    if (index >= 0) keys.splice(index, 1);
  }

  private deleteCachedObject(resource: ResourceDefinition, collection: CachedCollection, key: string): void {
    const previous = collection.objects.get(key);
    if (previous === undefined) return;
    if (collection.podNodeKeys !== undefined) updatePodNodeIndex(collection.podNodeKeys, key, previous, undefined);
    const namespace = previous.metadata.namespace ?? "";
    if (this.prepareIndexWrite(collection)) {
      this.removeOrderedKey(collection, undefined, key, previous);
      if (resource.namespaced) this.removeOrderedKey(collection, namespace, key, previous);
    }
    collection.objects.delete(key);
    if (!resource.namespaced) return;
    const objects = collection.namespaceObjects.get(namespace);
    objects?.delete(key);
    if (objects?.size === 0) {
      collection.namespaceObjects.delete(namespace);
      collection.orderedKeys.delete(namespace);
    }
  }
}
