import { setImmediate as nextTurn } from "node:timers/promises";
import { ApiError, notFound, objectModified, resourceExpired, tooLargeResourceVersion } from "../api/errors.js";
import type { ResourceDefinition } from "../api/resources.js";
import { matchesLabels, parseLabelSelector } from "../api/selectors.js";
import type { KubernetesObject } from "../api/types.js";
import { cloneIncomingObject, cloneStoredObject } from "./clone-stored-object.js";
import { storageResourceKey } from "./resource-key.js";
import { averageSerializedObjectSize, clonePageObject, objectSizeSampleLimit, storedChangeByteSize } from "./object-size.js";
import { mapInSlices } from "./map-in-slices.js";
import { copyWatchEvent, createWatchQueue, type WatchQueueLimits } from "./watch-queue.js";
import type { AsyncQueue } from "./async-queue.js";
import { defaultEventTtlSeconds, eventTtlSeconds as validateEventTtlSeconds, isExpiringEvent } from "./event-ttl.js";
import { EventExpirationQueue } from "./event-expiration-queue.js";
import { compareListKeys, compareListObjects, encodedListKey, isCorePodResource, orderedIndexWriteLimit, orderedListKeyIndex, parseStorageRevision, podNodeNameFor, projectObjectMetadata, projectStoreObject, projectWatchChange, storedObjectsEqual, updatePodNodeIndex, validateListPage, validatePodNodeSelector, validateWatchProjection, watchMatchesPodNode, watchMetadataChanged } from "./object-store.js";
import type {
  ObjectStore,
  StoreChange,
  StoreGetOptions,
  StoreList,
  StoreListOptions,
  StoreListPage,
  StoreListPageOptions,
  StoreListSnapshot,
  StoreListSnapshotOptions,
  StoreListProjection,
  StoreTransactionOperation,
  StoreWatchEvent,
  WatchOptions,
  WatchSubscription,
} from "./object-store.js";

interface HistoryEntry {
  change: StoreChange;
  collection: string;
  bytes: number;
}

interface ReplayCursor {
  next: number;
  end: number;
  started: number;
}

class ChangeHistory {
  private readonly entries: Array<HistoryEntry | undefined> = [];
  private first = 0;
  private evicted = 0;
  private count = 0;
  private bytes = 0;

  constructor(private readonly limit: number, private readonly byteLimit: number) {
    if (!Number.isSafeInteger(limit) || limit < 0) throw new RangeError("history limit must be a nonnegative integer");
    if (!Number.isSafeInteger(byteLimit) || byteLimit < 0) throw new RangeError("history byte limit must be a nonnegative integer");
  }

  get length(): number { return this.count; }

  at(index: number): HistoryEntry | undefined {
    if (index < 0 || index >= this.count) return undefined;
    return this.entries[(this.first + index) % this.limit];
  }

  firstAfter(revision: bigint): number {
    let start = 0, end = this.length;
    while (start < end) {
      const middle = Math.floor((start + end) / 2);
      const change = this.at(middle)?.change;
      if (change !== undefined && BigInt(change.revision) <= revision) start = middle + 1;
      else end = middle;
    }
    return start;
  }

  // Absolute positions survive ring rotation and distinguish changes that
  // share one transaction revision. The cursor holds no object references.
  replayAfter(revision: bigint): ReplayCursor | undefined {
    const index = this.firstAfter(revision);
    if (index === this.count) return undefined;
    return { next: this.evicted + index, end: this.evicted + this.count, started: performance.now() };
  }

  read(cursor: ReplayCursor): HistoryEntry | undefined {
    return this.at(cursor.next++ - this.evicted);
  }

  push(change: StoreChange, collection: string): StoreChange | undefined {
    if (this.limit === 0 || this.byteLimit === 0) return change;
    const bytes = storedChangeByteSize(change);
    let removed: StoreChange | undefined;
    while (this.count > 0 && (this.count >= this.limit || this.bytes + bytes > this.byteLimit)) {
      const entry = this.entries[this.first]!;
      removed = entry.change;
      this.bytes -= entry.bytes;
      this.entries[this.first] = undefined;
      this.first = (this.first + 1) % this.limit;
      this.count--;
      this.evicted++;
    }
    if (this.limit === 0 || bytes > this.byteLimit) return change;
    this.entries[(this.first + this.count) % this.limit] = { change, collection, bytes };
    this.count++;
    this.bytes += bytes;
    return removed;
  }

}

interface MemoryCollection {
  objects: Map<string, KubernetesObject>;
  orderedKeys?: string[];
  namespaceKeys?: Map<string, string[]>;
  podNodeKeys?: Map<string, Set<string>>;
  indexWrites?: number;
}

interface RewoundKey {
  key: string;
  order: string;
  // Undefined when the object did not exist at the snapshot revision.
  previous: KubernetesObject | undefined;
}

// The keys changed since a snapshot revision, with their versions at that revision.
interface Rewind {
  revision: bigint;
  processedRevision: bigint;
  keys: Map<string, RewoundKey>;
  ordered: RewoundKey[];
}

// Clients page through a few snapshots at a time. An evicted entry is rebuilt from history.
const maxRewinds = 16;

interface StoreWatcher {
  resourceKey: string;
  namespace?: string;
  metadataFields?: readonly string[];
  metadataChangesOnly?: boolean;
  projectLiveChange?: WatchOptions["projectLiveChange"];
  projectedObjectsOwned?: boolean;
  podNodeName?: string;
  queue: AsyncQueue<StoreWatchEvent>;
  replay?: ReplayCursor;
  failure?: unknown;
  allowBookmarks: boolean;
}

const resourceKey = storageResourceKey;

function objectKey(resource: ResourceDefinition, namespace: string | undefined, name: string): string {
  return resourceKey(resource) + "\u0000" + (namespace ?? "") + "\u0000" + name;
}

function sameScope(
  object: KubernetesObject,
  namespace: string | undefined,
): boolean {
  return namespace === undefined || object.metadata.namespace === namespace;
}

export interface MemoryWatchMetrics {
  activeWatchers: number;
  bufferedEvents: number;
  bufferedBytes: number;
  pendingHistoryEntries: number;
  replayedEvents: number;
  completedReplays: number;
  replaySeconds: number;
  overflows: number;
  expired: number;
}

export class MemoryObjectStore implements ObjectStore {
  private readonly watchTotals = { replayedEvents: 0, completedReplays: 0, replaySeconds: 0, overflows: 0, expired: 0 };
  private readonly collections = new Map<string, MemoryCollection>();
  private readonly watchers = new Set<StoreWatcher>();
  private readonly completionWatchers = new Set<StoreWatcher>();
  private readonly watchersByResource = new Map<string, Set<StoreWatcher>>();
  private readonly podWatchersByNode = new Map<string, Set<StoreWatcher>>();
  private readonly history: ChangeHistory;
  private readonly watchQueueLimits: WatchQueueLimits;
  private readonly rewinds = new Map<string, Rewind>();
  private readonly eventExpirations = new EventExpirationQueue();
  private eventExpirationTimer?: NodeJS.Timeout;
  private eventExpirationDeadline?: number;
  private eventExpirationTimerVersion = 0;
  private bookmarkTimer?: NodeJS.Timeout;
  private bookmarkWatchers = 0;
  private revision = 0n;
  private compactedRevision = 0n;

  constructor(
    historyLimit = 10_000,
    private readonly eventTtlSeconds = defaultEventTtlSeconds,
    historyByteLimit = 64 * 1024 * 1024,
    watchQueueLimits: WatchQueueLimits = {},
  ) {
    const { maxBufferedEvents, maxBufferedBytes } = watchQueueLimits;
    for (const [name, limit] of Object.entries({ maxBufferedEvents, maxBufferedBytes })) {
      if (limit !== undefined && (!Number.isSafeInteger(limit) || limit <= 0)) {
        throw new RangeError(`${name} must be a positive integer`);
      }
    }
    this.watchQueueLimits = { maxBufferedEvents, maxBufferedBytes };
    this.history = new ChangeHistory(historyLimit, historyByteLimit);
    validateEventTtlSeconds(eventTtlSeconds);
  }

  /** Aggregate queue gauges at scrape time, keeping writes independent of the number of idle watchers. */
  watchMetrics(): MemoryWatchMetrics {
    let bufferedEvents = 0, bufferedBytes = 0, pendingHistoryEntries = 0;
    for (const { queue, replay } of this.watchers) {
      bufferedEvents += queue.queuedEvents;
      bufferedBytes += queue.queuedBytes;
      if (replay !== undefined) pendingHistoryEntries += replay.end - replay.next;
    }
    return { activeWatchers: this.watchers.size, bufferedEvents, bufferedBytes, pendingHistoryEntries, ...this.watchTotals };
  }

  async close(): Promise<void> {
    this.clearEventExpirationTimer();
    this.eventExpirations.clear();
    for (const watcher of this.watchers) this.closeWatcher(watcher);
  }

  async currentRevision(signal?: AbortSignal): Promise<string> {
    signal?.throwIfAborted();
    return this.revision.toString();
  }

  async get(
    resource: ResourceDefinition,
    namespace: string | undefined,
    name: string,
    options?: StoreGetOptions,
  ): Promise<KubernetesObject | undefined> {
    options?.signal?.throwIfAborted();
    if (options?.minimumRevision !== undefined) {
      const minimum = parseStorageRevision(options.minimumRevision);
      if (minimum > this.revision) throw tooLargeResourceVersion(minimum, this.revision);
    }
    const object = this.collection(resource)?.objects.get(objectKey(resource, namespace, name));
    if (object === undefined) return undefined;
    return options?.projection === undefined ? cloneStoredObject(object) : projectStoreObject(object, options.projection);
  }

  async list(resource: ResourceDefinition, namespace?: string, projection?: StoreListProjection, options?: StoreListOptions): Promise<StoreList> {
    options?.signal?.throwIfAborted();
    validatePodNodeSelector(resource, options?.podNodeName);
    if (options?.podNodeName !== undefined) {
      const items = this.podNodeObjects(this.collection(resource), namespace, options.podNodeName)
        .map((object) => projection === undefined ? cloneStoredObject(object) : projectStoreObject(object, projection));
      return { revision: this.revision.toString(), items };
    }
    // Stored versions are immutable. These references stay a consistent snapshot while they are copied.
    const revision = this.revision.toString();
    const items = await mapInSlices(this.orderedObjects(resource, namespace), projection === undefined ? cloneStoredObject :
      (object) => projectStoreObject(object, projection), options?.signal);
    return { revision, items };
  }

  async listAtRevision(resource: ResourceDefinition, namespace: string | undefined, revision: string, options?: StoreListOptions): Promise<StoreList> {
    options?.signal?.throwIfAborted();
    validatePodNodeSelector(resource, options?.podNodeName);
    const requested = parseStorageRevision(revision);
    if (requested > this.revision) throw tooLargeResourceVersion(requested, this.revision);
    if (requested < this.compactedRevision) throw resourceExpired("requested resourceVersion is older than the retained history");
    if (requested === this.revision) return this.list(resource, namespace, undefined, options);
    const objects = this.objectsAtRevision(resource, namespace, requested, options?.podNodeName);
    return { revision: requested.toString(), items: await mapInSlices(objects, cloneStoredObject, options?.signal) };
  }

  async listPage(resource: ResourceDefinition, namespace: string | undefined, options: StoreListPageOptions): Promise<StoreListPage> {
    options.signal?.throwIfAborted();
    validateListPage(resource, namespace, options);
    const requested = options.revision === undefined ? this.revision : parseStorageRevision(options.revision);
    if (requested > this.revision) throw tooLargeResourceVersion(requested, this.revision);
    if (requested < this.compactedRevision) throw resourceExpired("requested resourceVersion is older than the retained history");
    if (options.exactName !== undefined || options.labelSelector !== undefined) {
      const items: KubernetesObject[] = [];
      let more = false;
      this.visitSelected(resource, namespace, requested, options, (object) => {
        if (items.length === options.limit) { more = true; return false; }
        items.push(clonePageObject(object));
        return true;
      });
      return { revision: requested.toString(), items, more };
    }
    const after = options.after;
    if (options.podNodeName !== undefined) {
      const objects = requested === this.revision
        ? this.podNodeObjects(this.collection(resource), namespace, options.podNodeName)
        : this.objectsAtRevision(resource, namespace, requested, options.podNodeName);
      let start = 0, end = objects.length;
      if (after !== undefined) {
        while (start < end) {
          const middle = Math.floor((start + end) / 2);
          const object = objects[middle]!;
          if (compareListKeys(object.metadata.namespace ?? "", object.metadata.name ?? "", after.namespace, after.name) <= 0) start = middle + 1;
          else end = middle;
        }
      }
      const totalCount = objects.length - start;
      return { revision: requested.toString(), items: objects.slice(start, start + options.limit).map(clonePageObject),
        more: totalCount > options.limit, totalCount };
    }
    if (requested !== this.revision) return this.historicalPage(resource, namespace, requested, options);

    const collection = this.collection(resource);
    const items: KubernetesObject[] = [];
    let totalCount = 0;
    if (collection !== undefined) {
      const keys = this.orderedKeys(collection, namespace);
      const start = this.pageStart(collection, keys, after);
      totalCount = keys.length - start;
      for (let index = start; index < Math.min(keys.length, start + options.limit); index++) {
        const object = collection.objects.get(keys[index] ?? "");
        if (object !== undefined) items.push(clonePageObject(object));
      }
    }
    return { revision: requested.toString(), items, more: totalCount > options.limit, totalCount };
  }

  async openListSnapshot(resource: ResourceDefinition, namespace: string | undefined, options: StoreListSnapshotOptions): Promise<StoreListSnapshot> {
    options.signal?.throwIfAborted();
    validateListPage(resource, namespace, options);
    const requested = options.revision === undefined ? this.revision : parseStorageRevision(options.revision);
    if (requested > this.revision) throw tooLargeResourceVersion(requested, this.revision);
    if (requested < this.compactedRevision) throw resourceExpired("requested resourceVersion is older than the retained history");
    const objects: Array<KubernetesObject | undefined> = [];
    this.visitSelected(resource, namespace, requested, options, (object) => {
      objects.push(object);
      return true;
    });
    // Stored versions are immutable. Retain references while copying only the requested page.
    const limit = options.limit;
    const metadataOnly = options.metadataOnly === true;
    const pages = (async function* (): AsyncGenerator<KubernetesObject[]> {
      try {
        for (let offset = 0; offset < objects.length; offset += limit) {
          options.signal?.throwIfAborted();
          const items: KubernetesObject[] = [];
          for (let index = offset; index < Math.min(objects.length, offset + limit); index++) {
            const object = objects[index];
            if (object !== undefined) items.push(metadataOnly && !(object.kind === "Status" && object.apiVersion === "v1")
              ? { apiVersion: object.apiVersion, kind: object.kind, metadata: cloneStoredObject(object.metadata) }
              : cloneStoredObject(object));
            objects[index] = undefined;
          }
          yield items;
        }
      } finally { objects.length = 0; }
    })();
    return { revision: requested.toString(), pages };
  }

  // Filter immutable versions before copying them. A page stops at the first match beyond its limit.
  private visitSelected(
    resource: ResourceDefinition, namespace: string | undefined, requested: bigint, options: StoreListPageOptions,
    visit: (object: KubernetesObject) => boolean,
  ): void {
    const { after, exactName, podNodeName } = options;
    const labels = options.labelSelector === undefined ? undefined : parseLabelSelector(options.labelSelector);
    const select = (object: KubernetesObject): boolean => {
      if (exactName !== undefined && object.metadata.name !== exactName) return true;
      if (podNodeName !== undefined && podNodeNameFor(object) !== podNodeName) return true;
      if (labels !== undefined && !matchesLabels(object, labels)) return true;
      return visit(object);
    };
    const collection = this.collection(resource);
    // Across namespaces the same name can occur more than once.
    if (exactName !== undefined && (!resource.namespaced || namespace !== undefined)) {
      if (after !== undefined && compareListKeys(namespace ?? "", exactName, after.namespace, after.name) <= 0) return;
      const key = objectKey(resource, namespace, exactName);
      const changed = requested === this.revision ? undefined : this.rewind(resource, namespace, requested).keys.get(key);
      // A creation after the requested revision has no previous version.
      const object = changed === undefined ? collection?.objects.get(key) : changed.previous;
      if (object !== undefined && sameScope(object, namespace)) select(object);
    } else if (requested !== this.revision) {
      this.visitAtRevision(resource, namespace, requested, after, select);
    } else if (podNodeName !== undefined) {
      for (const object of this.podNodeObjects(collection, namespace, podNodeName)) {
        if (after !== undefined && compareListKeys(object.metadata.namespace ?? "", object.metadata.name ?? "", after.namespace, after.name) <= 0) continue;
        if (!select(object)) break;
      }
    } else if (collection !== undefined) {
      const keys = this.orderedKeys(collection, namespace);
      for (let index = this.pageStart(collection, keys, after); index < keys.length; index++) {
        const object = collection.objects.get(keys[index]!);
        if (object !== undefined && !select(object)) break;
      }
    }
  }

  async count(resource: ResourceDefinition): Promise<number> {
    return this.collection(resource)?.objects.size ?? 0;
  }

  async estimatedAverageObjectSize(resource: ResourceDefinition): Promise<number> {
    const sample: KubernetesObject[] = [];
    for (const object of this.collection(resource)?.objects.values() ?? []) {
      sample.push(object);
      if (sample.length >= objectSizeSampleLimit) break;
    }
    return averageSerializedObjectSize(sample);
  }

  async create(resource: ResourceDefinition, object: KubernetesObject): Promise<KubernetesObject> {
    const name = object.metadata.name;
    if (typeof name !== "string" || name.length === 0) {
      throw new ApiError("Invalid", "metadata.name is required");
    }
    const namespace = resource.namespaced ? object.metadata.namespace : undefined;
    const key = objectKey(resource, namespace, name);
    if (this.collection(resource)?.objects.has(key)) {
      throw new ApiError("AlreadyExists", resource.kind + " " + name + " already exists", {
        name,
        kind: resource.kind,
      });
    }
    const stored = cloneIncomingObject(object);
    const change = this.nextChange(resource, "ADDED", stored);
    stored.metadata.resourceVersion = change.revision;
    this.setObject(resource, key, stored);
    this.publish(resource, change);
    this.scheduleEventExpiration(resource, namespace, name, stored);
    return cloneStoredObject(stored);
  }

  async update(
    resource: ResourceDefinition,
    object: KubernetesObject,
    expectedResourceVersion?: string,
  ): Promise<KubernetesObject> {
    const name = object.metadata.name;
    if (typeof name !== "string" || name.length === 0) {
      throw new ApiError("Invalid", "metadata.name is required");
    }
    const namespace = resource.namespaced ? object.metadata.namespace : undefined;
    const key = objectKey(resource, namespace, name);
    const current = this.collection(resource)?.objects.get(key);
    if (current === undefined) throw notFound(resource.kind, name, namespace);
    const expected = expectedResourceVersion ?? object.metadata.resourceVersion;
    if (expected !== undefined && expected !== current.metadata.resourceVersion) {
      throw objectModified(resource.kind, name);
    }
    if (storedObjectsEqual(current, object)) return cloneStoredObject(current);

    const stored = cloneIncomingObject(object);
    const change = this.nextChange(resource, "MODIFIED", stored, current);
    stored.metadata.resourceVersion = change.revision;
    this.setObject(resource, key, stored);
    this.publish(resource, change);
    this.scheduleEventExpiration(resource, namespace, name, stored);
    return cloneStoredObject(stored);
  }

  async delete(
    resource: ResourceDefinition,
    namespace: string | undefined,
    name: string,
    expectedResourceVersion?: string,
  ): Promise<KubernetesObject> {
    const key = objectKey(resource, resource.namespaced ? namespace : undefined, name);
    const current = this.collection(resource)?.objects.get(key);
    if (current === undefined) throw notFound(resource.kind, name, namespace);
    if (expectedResourceVersion !== undefined && expectedResourceVersion !== current.metadata.resourceVersion) {
      throw objectModified(resource.kind, name);
    }
    const deleted = cloneStoredObject(current);
    const change = this.nextChange(resource, "DELETED", deleted, current);
    deleted.metadata.resourceVersion = change.revision;
    this.deleteObject(resource, key);
    this.cancelEventExpiration(key);
    this.publish(resource, change);
    return cloneStoredObject(change.object);
  }

  async transact(operations: StoreTransactionOperation[]): Promise<KubernetesObject[]> {
    if (operations.length === 0) return [];
    const keys = new Set<string>();
    // Updates that change nothing keep their version and emit no event.
    const unchanged = new Map<StoreTransactionOperation, KubernetesObject>();
    for (const operation of operations) {
      const name = operation.object.metadata.name;
      if (typeof name !== "string" || name.length === 0) {
        throw new ApiError("Invalid", "metadata.name is required");
      }
      const namespace = operation.resource.namespaced ? operation.object.metadata.namespace : undefined;
      if (operation.resource.namespaced && typeof namespace !== "string") {
        throw new ApiError("Invalid", "metadata.namespace is required");
      }
      const key = objectKey(operation.resource, namespace, name);
      if (keys.has(key)) throw new ApiError("Invalid", "a storage transaction cannot modify the same object more than once");
      keys.add(key);

      const current = this.collection(operation.resource)?.objects.get(key);
      if (operation.type === "create") {
        if (current !== undefined) {
          throw new ApiError("AlreadyExists", operation.resource.kind + " " + name + " already exists", {
            name,
            kind: operation.resource.kind,
          });
        }
      } else {
        if (current === undefined) throw notFound(operation.resource.kind, name, namespace);
        if (operation.expectedResourceVersion !== current.metadata.resourceVersion) {
          throw objectModified(operation.resource.kind, name);
        }
        if (operation.type === "update" && storedObjectsEqual(current, operation.object)) unchanged.set(operation, current);
      }
    }
    if (unchanged.size === operations.length) return [...unchanged.values()].map(cloneStoredObject);

    const transactionRevision = (this.revision + 1n).toString();
    this.revision += 1n;
    const results: KubernetesObject[] = [];
    const changedResources = new Set<string>();
    for (const operation of operations) {
      const kept = unchanged.get(operation);
      if (kept !== undefined) {
        results.push(cloneStoredObject(kept));
        continue;
      }
      changedResources.add(resourceKey(operation.resource));
      const name = operation.object.metadata.name as string;
      const namespace = operation.resource.namespaced ? operation.object.metadata.namespace : undefined;
      const key = objectKey(operation.resource, namespace, name);
      if (operation.type === "create") {
        const stored = cloneIncomingObject(operation.object);
        const change = this.nextChange(operation.resource, "ADDED", stored, undefined, transactionRevision);
        stored.metadata.resourceVersion = change.revision;
        this.setObject(operation.resource, key, stored);
        this.publish(operation.resource, change, false);
        this.scheduleEventExpiration(operation.resource, namespace, name, stored);
        results.push(cloneStoredObject(stored));
        continue;
      }

      const current = this.collection(operation.resource)?.objects.get(key);
      if (current === undefined) throw new Error("storage transaction precondition changed during synchronous commit");
      if (operation.type === "update") {
        const stored = cloneIncomingObject(operation.object);
        const change = this.nextChange(operation.resource, "MODIFIED", stored, current, transactionRevision);
        stored.metadata.resourceVersion = change.revision;
        this.setObject(operation.resource, key, stored);
        this.publish(operation.resource, change, false);
        this.scheduleEventExpiration(operation.resource, namespace, name, stored);
        results.push(cloneStoredObject(stored));
        continue;
      }

      const deleted = cloneStoredObject(current);
      const change = this.nextChange(operation.resource, "DELETED", deleted, current, transactionRevision);
      deleted.metadata.resourceVersion = change.revision;
      this.deleteObject(operation.resource, key);
      this.cancelEventExpiration(key);
      this.publish(operation.resource, change, false);
      results.push(cloneStoredObject(change.object));
    }
    if (this.completionWatchers.size > 0) {
      for (const key of changedResources) this.publishCompleted(key, transactionRevision);
    }
    return results;
  }

  async watch(options: WatchOptions): Promise<WatchSubscription> {
    options.signal?.throwIfAborted();
    validatePodNodeSelector(options.resource, options.podNodeName);
    validateWatchProjection(options);
    const fields = options.metadataFields === undefined ? undefined : [...options.metadataFields];
    const copyEvents = fields === undefined && options.projectLiveChange === undefined && options.sharedEvents !== true;
    const queue = createWatchQueue(copyEvents, this.watchQueueLimits);
    const watcher: StoreWatcher = {
      resourceKey: resourceKey(options.resource),
      namespace: options.namespace,
      metadataFields: fields,
      metadataChangesOnly: options.metadataChangesOnly,
      projectLiveChange: options.projectLiveChange,
      projectedObjectsOwned: options.projectedObjectsOwned,
      podNodeName: options.podNodeName,
      queue,
      allowBookmarks: options.allowBookmarks === true,
    };
    this.watchers.add(watcher);
    if (watcher.allowBookmarks && options.bookmarkCompleteRevisions) this.completionWatchers.add(watcher);
    const watchers = watcher.podNodeName === undefined ? this.watchersByResource : this.podWatchersByNode;
    const key = watcher.podNodeName ?? watcher.resourceKey;
    let matchingWatchers = watchers.get(key);
    if (matchingWatchers === undefined) { matchingWatchers = new Set(); watchers.set(key, matchingWatchers); }
    matchingWatchers.add(watcher);
    if (watcher.allowBookmarks) {
      this.bookmarkWatchers++;
      if (this.bookmarkTimer === undefined) {
        this.bookmarkTimer = setInterval(() => {
          if (this.revision === 0n) return;
          const revision = this.revision.toString();
          for (const active of this.watchers) if (active.allowBookmarks) this.enqueueEvent(active, { type: "BOOKMARK", revision });
        }, 60_000);
        this.bookmarkTimer.unref();
      }
    }
    const initial: StoreChange[] = [];
    let watchResourceVersion = this.revision.toString();

    if (options.includeInitialState) {
      try {
        if (options.projectInitialObject !== undefined) {
          const snapshot = await this.openListSnapshot(options.resource, options.namespace, {
            limit: 256, podNodeName: options.podNodeName, signal: options.signal,
          });
          watchResourceVersion = snapshot.revision;
          for await (const page of snapshot.pages) {
            for (const object of page) initial.push({ type: "ADDED", revision: snapshot.revision,
              object: options.projectInitialObject(fields === undefined ? object : projectObjectMetadata(object, fields)) });
          }
        } else {
          const snapshot = options.podNodeName !== undefined
            ? this.podNodeList(options.resource, options.namespace, options.podNodeName, fields)
            : fields === undefined ? await this.list(options.resource, options.namespace) :
              this.metadataList(options.resource, options.namespace, fields);
          watchResourceVersion = snapshot.revision;
          for (const object of snapshot.items) initial.push({ type: "ADDED", revision: snapshot.revision, object });
        }
      } catch (error) {
        this.closeWatcher(watcher);
        throw error;
      }
    } else if (options.resourceVersion !== undefined) {
      let requested: bigint;
      try {
        requested = parseStorageRevision(options.resourceVersion);
      } catch (error) {
        this.closeWatcher(watcher);
        throw error;
      }
      if (requested > this.revision) {
        this.closeWatcher(watcher);
        throw tooLargeResourceVersion(requested, this.revision);
      }
      watchResourceVersion = requested.toString();
      if (requested < this.compactedRevision) {
        this.watchTotals.expired++;
        this.closeWatcher(watcher);
        throw resourceExpired("requested resourceVersion is older than the retained watch history");
      }
      // Registration and this cutoff are synchronous. Later publications
      // enter only the live queue, even before the first call to next().
      watcher.replay = this.history.replayAfter(requested);
    }

    return {
      initial,
      resourceVersion: watchResourceVersion,
      events: watcher.replay === undefined ? queue : this.replayEvents(watcher, watcher.replay, copyEvents),
      close: () => this.closeWatcher(watcher),
    };
  }

  private async *replayEvents(watcher: StoreWatcher, cursor: ReplayCursor, copyEvents: boolean): AsyncGenerator<StoreWatchEvent> {
    try {
      let scanned = 0;
      while (cursor.next < cursor.end) {
        // Sparse selectors can scan many entries without yielding an event.
        if (++scanned % 256 === 0) await nextTurn();
        if (watcher.failure !== undefined) throw watcher.failure;
        if (!this.watchers.has(watcher)) return;
        const entry = this.history.read(cursor);
        if (entry === undefined) {
          this.watchTotals.expired++;
          throw resourceExpired("the watch fell behind the retained history; relist the resource");
        }
        const event = entry.collection === watcher.resourceKey && sameScope(entry.change.object, watcher.namespace)
          ? this.watchChange(watcher, entry.change) : undefined;
        if (cursor.next === cursor.end) {
          watcher.replay = undefined;
          this.watchTotals.completedReplays++;
          this.watchTotals.replaySeconds += (performance.now() - cursor.started) / 1_000;
        }
        if (event !== undefined) {
          this.watchTotals.replayedEvents++;
          yield copyEvents ? copyWatchEvent(event) : event;
        }
      }
      yield* watcher.queue;
    } finally {
      this.closeWatcher(watcher);
    }
  }

  private nextChange(
    resource: ResourceDefinition,
    type: StoreChange["type"],
    object: KubernetesObject,
    previous?: KubernetesObject,
    transactionRevision?: string,
  ): StoreChange {
    if (transactionRevision === undefined) this.revision += 1n;
    const change: StoreChange = {
      type,
      revision: transactionRevision ?? this.revision.toString(),
      // Stored versions are immutable after publication. History and watch queues
      // share them; callers receive copies at the store boundary.
      object,
      previous,
    };
    const removed = this.history.push(change, resourceKey(resource));
    if (removed !== undefined) {
      this.compactedRevision = BigInt(removed.revision);
      // Release the versions a compacted snapshot kept alive.
      for (const [key, rewind] of this.rewinds) if (rewind.revision < this.compactedRevision) this.rewinds.delete(key);
    }
    return change;
  }

  private publish(resource: ResourceDefinition, change: StoreChange, complete = true): void {
    const key = resourceKey(resource);
    this.publishToWatchers(this.watchersByResource.get(key), change);
    if (this.podWatchersByNode.size > 0 && isCorePodResource(resource)) {
      const node = podNodeNameFor(change.object);
      this.publishToWatchers(this.podWatchersByNode.get(node), change);
      if (change.previous !== undefined) {
        const previousNode = podNodeNameFor(change.previous);
        if (previousNode !== node) this.publishToWatchers(this.podWatchersByNode.get(previousNode), change);
      }
    }
    if (complete) this.publishCompleted(key, change.revision);
  }

  private publishCompleted(key: string, revision: string): void {
    for (const watcher of this.completionWatchers) {
      if (watcher.resourceKey === key) this.enqueueEvent(watcher, { type: "BOOKMARK", revision });
    }
  }

  private publishToWatchers(watchers: Set<StoreWatcher> | undefined, change: StoreChange): void {
    if (watchers === undefined) return;
    for (const watcher of watchers) if (sameScope(change.object, watcher.namespace)) this.enqueueChange(watcher, change);
  }

  private enqueueChange(watcher: StoreWatcher, change: StoreChange): void {
    try {
      const event = this.watchChange(watcher, change);
      if (event !== undefined) this.enqueueEvent(watcher, event);
    } catch (error) {
      this.closeWatcher(watcher, error);
    }
  }

  private watchChange(watcher: StoreWatcher, change: StoreChange): StoreChange | undefined {
    if (!watchMatchesPodNode(change, watcher.podNodeName)) return;
    if (watcher.projectLiveChange !== undefined) {
      return projectWatchChange(change, watcher.projectLiveChange, watcher.projectedObjectsOwned === true, watcher.podNodeName);
    }
    const fields = watcher.metadataFields;
    if (watcher.metadataChangesOnly && !watchMetadataChanged(change, fields)) return;
    if (fields === undefined) return change;
    return {
      type: change.type, revision: change.revision, object: projectObjectMetadata(change.object, fields),
      ...(change.previous === undefined ? {} : { previous: projectObjectMetadata(change.previous, fields) }),
    };
  }

  private enqueueEvent(watcher: StoreWatcher, event: StoreWatchEvent): void {
    if (watcher.queue.push(event)) return;
    this.watchTotals.overflows++;
    this.closeWatcher(watcher, new ApiError("Gone", "watch consumer fell behind; reconnect and relist the resource"));
  }

  private cancelEventExpiration(key: string): void {
    if (this.eventExpirations.delete(key)) this.armEventExpiration();
  }

  private scheduleEventExpiration(
    resource: ResourceDefinition,
    namespace: string | undefined,
    name: string,
    object: KubernetesObject,
  ): void {
    if (!isExpiringEvent(resource) || this.eventTtlSeconds === 0) return;
    const key = objectKey(resource, namespace, name);
    this.eventExpirations.set({ key, deadline: Date.now() + this.eventTtlSeconds * 1000, resource, namespace, name,
      resourceVersion: object.metadata.resourceVersion });
    this.armEventExpiration();
  }

  private clearEventExpirationTimer(): void {
    if (this.eventExpirationTimer !== undefined) clearTimeout(this.eventExpirationTimer);
    this.eventExpirationTimer = undefined;
    this.eventExpirationDeadline = undefined;
    this.eventExpirationTimerVersion++;
  }

  private armEventExpiration(): void {
    const next = this.eventExpirations.peek();
    if (next === undefined) {
      if (this.eventExpirationTimer !== undefined) this.clearEventExpirationTimer();
      return;
    }
    if (this.eventExpirationTimer !== undefined && this.eventExpirationDeadline === next.deadline) return;
    this.clearEventExpirationTimer();
    const version = this.eventExpirationTimerVersion;
    this.eventExpirationDeadline = next.deadline;
    this.eventExpirationTimer = setTimeout(() => {
      if (version !== this.eventExpirationTimerVersion) return;
      this.eventExpirationTimer = undefined;
      this.eventExpirationDeadline = undefined;
      this.eventExpirationTimerVersion++;
      this.expireEvents();
    }, Math.min(Math.max(0, next.deadline - Date.now()), 2_147_483_647));
    this.eventExpirationTimer.unref();
  }

  private expireEvents(): void {
    const now = Date.now();
    for (let count = 0; count < 256; count++) {
      const expiration = this.eventExpirations.peek();
      if (expiration === undefined || expiration.deadline > now) break;
      this.eventExpirations.delete(expiration.key);
      const current = this.collection(expiration.resource)?.objects.get(expiration.key);
      if (current === undefined || current.metadata.resourceVersion !== expiration.resourceVersion) continue;
      void this.delete(expiration.resource, expiration.namespace, expiration.name, expiration.resourceVersion).catch((error: unknown) => {
        console.error("Event expiration failed", error);
      });
    }
    this.armEventExpiration();
  }

  private collection(resource: ResourceDefinition): MemoryCollection | undefined {
    return this.collections.get(resourceKey(resource));
  }

  private metadataList(resource: ResourceDefinition, namespace: string | undefined, fields: readonly string[]): StoreList {
    const collection = this.collection(resource);
    const items: KubernetesObject[] = [];
    if (collection !== undefined) {
      for (const key of this.orderedKeys(collection, namespace)) {
        const object = collection.objects.get(key);
        if (object !== undefined) items.push(projectObjectMetadata(object, fields));
      }
    }
    return { revision: this.revision.toString(), items };
  }

  private podNodeList(resource: ResourceDefinition, namespace: string | undefined, nodeName: string, fields?: readonly string[]): StoreList {
    const items = this.podNodeObjects(this.collection(resource), namespace, nodeName)
      .map((object) => fields === undefined ? cloneStoredObject(object) : projectObjectMetadata(object, fields));
    return { revision: this.revision.toString(), items };
  }

  private podNodeObjects(collection: MemoryCollection | undefined, namespace: string | undefined, nodeName: string): KubernetesObject[] {
    const items: KubernetesObject[] = [];
    if (collection !== undefined) {
      if (collection.podNodeKeys === undefined) {
        collection.podNodeKeys = new Map();
        for (const [key, object] of collection.objects) updatePodNodeIndex(collection.podNodeKeys, key, undefined, object);
      }
      for (const key of collection.podNodeKeys.get(nodeName) ?? []) {
        const object = collection.objects.get(key);
        if (object !== undefined && sameScope(object, namespace)) items.push(object);
      }
      items.sort(compareListObjects);
    }
    return items;
  }

  private setObject(resource: ResourceDefinition, key: string, object: KubernetesObject): void {
    const collectionKey = resourceKey(resource);
    let collection = this.collections.get(collectionKey);
    if (collection === undefined) {
      collection = { objects: new Map() };
      this.collections.set(collectionKey, collection);
    }
    const previous = collection.objects.get(key);
    if (collection.podNodeKeys !== undefined) updatePodNodeIndex(collection.podNodeKeys, key, previous, object);
    const orderChanged = previous === undefined ||
      (previous.metadata.namespace ?? "") !== (object.metadata.namespace ?? "") ||
      previous.metadata.namespace !== object.metadata.namespace ||
      (previous.metadata.name ?? "") !== (object.metadata.name ?? "");
    const updateIndexes = orderChanged && this.prepareIndexWrite(collection);
    if (updateIndexes && previous !== undefined) {
      this.removeOrderedKey(collection, collection.orderedKeys, key, previous);
      const namespace = previous.metadata.namespace;
      if (namespace !== undefined) {
        const keys = collection.namespaceKeys?.get(namespace);
        this.removeOrderedKey(collection, keys, key, previous);
        if (keys?.length === 0) collection.namespaceKeys?.delete(namespace);
      }
    }
    collection.objects.set(key, object);
    if (updateIndexes) {
      this.insertOrderedKey(collection, collection.orderedKeys, key, object);
      const namespace = object.metadata.namespace;
      if (namespace !== undefined && collection.namespaceKeys !== undefined) {
        let keys = collection.namespaceKeys.get(namespace);
        if (keys === undefined) {
          keys = [];
          collection.namespaceKeys.set(namespace, keys);
        }
        this.insertOrderedKey(collection, keys, key, object);
      }
    }
  }

  private deleteObject(resource: ResourceDefinition, key: string): void {
    const collectionKey = resourceKey(resource);
    const collection = this.collections.get(collectionKey);
    const previous = collection?.objects.get(key);
    if (collection === undefined || previous === undefined) return;
    if (collection.podNodeKeys !== undefined) updatePodNodeIndex(collection.podNodeKeys, key, previous, undefined);
    const updateIndexes = this.prepareIndexWrite(collection);
    if (updateIndexes) this.removeOrderedKey(collection, collection.orderedKeys, key, previous);
    const namespace = previous.metadata.namespace;
    if (updateIndexes && namespace !== undefined) {
      const keys = collection.namespaceKeys?.get(namespace);
      this.removeOrderedKey(collection, keys, key, previous);
      if (keys?.length === 0) collection.namespaceKeys?.delete(namespace);
    }
    collection.objects.delete(key);
    if (collection.objects.size === 0) this.collections.delete(collectionKey);
  }

  private orderedKeys(collection: MemoryCollection, namespace?: string): string[] {
    collection.indexWrites = 0;
    if (namespace !== undefined) {
      if (collection.namespaceKeys === undefined) {
        // Build all scopes together so listing many namespaces scans the collection once.
        const groups = new Map<string, Array<{ key: string; order: string }>>();
        for (const [key, object] of collection.objects) {
          const scope = object.metadata.namespace;
          if (scope === undefined) continue;
          const entries = groups.get(scope) ?? [];
          entries.push({ key, order: encodedListKey(scope, object.metadata.name ?? "") });
          groups.set(scope, entries);
        }
        collection.namespaceKeys = new Map();
        for (const [scope, entries] of groups) {
          entries.sort((left, right) => left.order < right.order ? -1 : left.order > right.order ? 1 : 0);
          collection.namespaceKeys.set(scope, entries.map((entry) => entry.key));
        }
      }
      return collection.namespaceKeys.get(namespace) ?? [];
    }
    if (collection.orderedKeys !== undefined) return collection.orderedKeys;
    const keys = [...collection.objects].map(([key, object]) => ({
      key, order: encodedListKey(object.metadata.namespace ?? "", object.metadata.name ?? ""),
    })).sort((left, right) => left.order < right.order ? -1 : left.order > right.order ? 1 : 0)
      .map((entry) => entry.key);
    collection.orderedKeys = keys;
    return keys;
  }

  private prepareIndexWrite(collection: MemoryCollection): boolean {
    if (collection.orderedKeys === undefined && collection.namespaceKeys === undefined) return false;
    collection.indexWrites = (collection.indexWrites ?? 0) + 1;
    if (collection.indexWrites <= orderedIndexWriteLimit) return true;
    delete collection.orderedKeys;
    delete collection.namespaceKeys;
    collection.indexWrites = 0;
    return false;
  }

  private insertOrderedKey(
    collection: MemoryCollection, keys: string[] | undefined, key: string, object: KubernetesObject,
  ): void {
    if (keys === undefined) return;
    keys.splice(orderedListKeyIndex(keys, collection.objects, object), 0, key);
  }

  private removeOrderedKey(collection: MemoryCollection, keys: string[] | undefined, key: string, object: KubernetesObject): void {
    if (keys === undefined) return;
    const position = orderedListKeyIndex(keys, collection.objects, object);
    const index = keys[position] === key ? position : keys.indexOf(key);
    if (index >= 0) keys.splice(index, 1);
  }

  private orderedObjects(resource: ResourceDefinition, namespace: string | undefined): KubernetesObject[] {
    const collection = this.collection(resource);
    const objects: KubernetesObject[] = [];
    if (collection === undefined) return objects;
    for (const key of this.orderedKeys(collection, namespace)) {
      const object = collection.objects.get(key);
      if (object !== undefined) objects.push(object);
    }
    return objects;
  }

  private objectsAtRevision(
    resource: ResourceDefinition, namespace: string | undefined, requested: bigint, podNodeName?: string,
  ): KubernetesObject[] {
    const objects: KubernetesObject[] = [];
    this.visitAtRevision(resource, namespace, requested, undefined, (object) => {
      if (podNodeName === undefined || podNodeNameFor(object) === podNodeName) objects.push(object);
      return true;
    });
    return objects;
  }

  // Merge the changed keys into the current index instead of sorting the whole collection.
  // Returns the number of objects after the cursor.
  private visitAtRevision(
    resource: ResourceDefinition, namespace: string | undefined, requested: bigint, after: StoreListPageOptions["after"],
    visit: (object: KubernetesObject) => boolean,
  ): number {
    const collection = this.collection(resource);
    const keys = collection === undefined ? [] : this.orderedKeys(collection, namespace);
    let index = collection === undefined ? 0 : this.pageStart(collection, keys, after);
    const rewind = this.rewind(resource, namespace, requested);
    let changed = 0;
    if (after !== undefined) {
      const cursor = encodedListKey(after.namespace, after.name);
      let end = rewind.ordered.length;
      while (changed < end) {
        const middle = Math.floor((changed + end) / 2);
        if (rewind.ordered[middle]!.order <= cursor) changed = middle + 1;
        else end = middle;
      }
    }
    let count = keys.length - index;
    for (let position = changed; position < rewind.ordered.length; position++) {
      const entry = rewind.ordered[position]!;
      if (collection?.objects.has(entry.key)) count--;
      if (entry.previous !== undefined) count++;
    }
    while (true) {
      while (index < keys.length && rewind.keys.has(keys[index]!)) index++;
      while (changed < rewind.ordered.length && rewind.ordered[changed]!.previous === undefined) changed++;
      const current = index < keys.length ? collection?.objects.get(keys[index]!) : undefined;
      const old = rewind.ordered[changed];
      if (old?.previous !== undefined && (current === undefined ||
        old.order < encodedListKey(current.metadata.namespace ?? "", current.metadata.name ?? ""))) {
        if (!visit(old.previous)) return count;
        changed++;
      } else if (current !== undefined) {
        if (!visit(current)) return count;
        index++;
      } else return count;
    }
  }

  private rewind(resource: ResourceDefinition, namespace: string | undefined, requested: bigint): Rewind {
    const collectionKey = resourceKey(resource);
    const cacheKey = JSON.stringify([collectionKey, namespace ?? null, requested.toString()]);
    const rewind = this.rewinds.get(cacheKey) ??
      { revision: requested, processedRevision: requested, keys: new Map<string, RewoundKey>(), ordered: [] };
    this.rewinds.delete(cacheKey);
    this.rewinds.set(cacheKey, rewind);
    if (this.rewinds.size > maxRewinds) this.rewinds.delete(this.rewinds.keys().next().value!);
    if (rewind.processedRevision === this.revision) return rewind;
    const added: RewoundKey[] = [];
    for (let index = this.history.firstAfter(rewind.processedRevision); index < this.history.length; index++) {
      const entry = this.history.at(index);
      if (entry?.collection !== collectionKey || !sameScope(entry.change.object, namespace)) continue;
      const { metadata } = entry.change.object;
      const key = objectKey(resource, resource.namespaced ? metadata.namespace : undefined, metadata.name ?? "");
      // The first change after the snapshot replaced the version that the snapshot contains.
      if (rewind.keys.has(key)) continue;
      const rewound = { key, order: encodedListKey(metadata.namespace ?? "", metadata.name ?? ""), previous: entry.change.previous };
      rewind.keys.set(key, rewound);
      added.push(rewound);
    }
    rewind.processedRevision = this.revision;
    if (added.length > 0) {
      rewind.ordered = rewind.ordered.concat(added).sort((left, right) => left.order < right.order ? -1 : left.order > right.order ? 1 : 0);
    }
    return rewind;
  }

  private pageStart(collection: MemoryCollection, keys: string[], after: StoreListPageOptions["after"]): number {
    if (after === undefined) return 0;
    let start = 0, end = keys.length;
    while (start < end) {
      const middle = Math.floor((start + end) / 2);
      const object = collection.objects.get(keys[middle] ?? "");
      if (object !== undefined && compareListKeys(
        object.metadata.namespace ?? "", object.metadata.name ?? "", after.namespace, after.name,
      ) <= 0) start = middle + 1;
      else end = middle;
    }
    return start;
  }

  private historicalPage(
    resource: ResourceDefinition, namespace: string | undefined, requested: bigint, options: StoreListPageOptions,
  ): StoreListPage {
    const items: KubernetesObject[] = [];
    const totalCount = this.visitAtRevision(resource, namespace, requested, options.after, (object) => {
      items.push(clonePageObject(object));
      return items.length < options.limit;
    });
    return { revision: requested.toString(), items, more: totalCount > options.limit, totalCount };
  }

  private closeWatcher(watcher: StoreWatcher, error?: unknown): void {
    if (!this.watchers.delete(watcher)) return;
    this.completionWatchers.delete(watcher);
    const watchers = watcher.podNodeName === undefined ? this.watchersByResource : this.podWatchersByNode;
    const key = watcher.podNodeName ?? watcher.resourceKey;
    const matchingWatchers = watchers.get(key);
    matchingWatchers?.delete(watcher);
    if (matchingWatchers?.size === 0) watchers.delete(key);
    if (error === undefined) watcher.queue.close();
    else {
      watcher.failure = error;
      watcher.queue.fail(error);
    }
    if (watcher.allowBookmarks) this.bookmarkWatchers--;
    if (this.bookmarkTimer !== undefined && this.bookmarkWatchers === 0) {
      clearInterval(this.bookmarkTimer);
      this.bookmarkTimer = undefined;
    }
  }
}
