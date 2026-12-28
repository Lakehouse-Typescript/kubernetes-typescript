import { setImmediate as nextTurn } from "node:timers/promises";
import { ApiError, notFound, objectModified, resourceExpired, tooLargeResourceVersion } from "../api/errors.js";
import { getLabel } from "../api/label-selector-validation.js";
import type { ResourceDefinition } from "../api/resources.js";
import { matchesLabels, parseLabelSelector } from "../api/selectors.js";
import type { KubernetesObject } from "../api/types.js";
import { cloneIncomingObject, cloneStoredObject } from "./clone-stored-object.js";
import { withAbortSignal } from "./abortable.js";
import { storageResourceKey } from "./resource-key.js";
import { averageSerializedObjectSize, clonePageObject, objectSizeSampleLimit, storedChangeByteSize } from "./object-size.js";
import { mapInSlices } from "./map-in-slices.js";
import { copyWatchEvent, createWatchQueue, type WatchQueueLimits } from "./watch-queue.js";
import type { AsyncQueue } from "./async-queue.js";
import { defaultEventTtlSeconds, eventTtlSeconds as validateEventTtlSeconds, isExpiringEvent } from "./event-ttl.js";
import { EventExpirationQueue } from "./event-expiration-queue.js";
import { compareListKeys, encodedListKey, listPageStart, isCorePodResource, orderedIndexWriteLimit, orderedListKeyIndex, parseStorageRevision, podNodeNameFor, projectObjectMetadata, projectStoreObject, projectWatchChange, storedObjectsEqual, PodNodeIndex, validateListPage, validatePodNodeSelector, validateWatchProjection, watchMatchesPodNode, watchMetadataChanged } from "./object-store.js";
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
  podIndex?: PodNodeIndex;
  labelIndexes?: LabelIndex[];
  indexWrites?: number;
}

interface LabelIndex {
  namespace?: string;
  label: string;
  // Undefined until a second query. Null means too many distinct values to index.
  values?: Map<string, string[]> | null;
  writes: number;
}

const maxLabelIndexes = 4;
const maxLabelValues = 4096;
const minLabelIndexKeys = 128;

function groupLabelKeys(
  objects: ReadonlyMap<string, KubernetesObject>, keys: readonly string[], label: string,
): Map<string, string[]> | null {
  const groups = new Map<string, string[]>();
  for (const key of keys) {
    const value = getLabel(objects.get(key)!.metadata.labels, label);
    if (value === undefined) continue;
    const group = groups.get(value);
    if (group !== undefined) group.push(key);
    else if (groups.size === maxLabelValues) return null;
    else groups.set(value, [key]);
  }
  return groups;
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

interface MemoryWrite {
  resource: ResourceDefinition;
  key: string;
  change: StoreChange;
}

interface StoreWatcher {
  resourceKey: string;
  liveAfter?: bigint;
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
  private readonly publications: MemoryWrite[][] = [];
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
    // Stored versions are immutable. These references stay a consistent snapshot while they are copied.
    const revision = this.revision.toString();
    const items = await mapInSlices(this.orderedObjects(resource, namespace, options?.podNodeName), projection === undefined ? cloneStoredObject :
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
    if (requested !== this.revision) return this.historicalPage(resource, namespace, requested, options);

    const collection = this.collection(resource);
    const items: KubernetesObject[] = [];
    let totalCount = 0;
    if (collection !== undefined) {
      const keys = this.orderedKeys(collection, namespace, options.podNodeName);
      const start = listPageStart(keys, collection.objects, after);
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
      this.visitAtRevision(resource, namespace, requested, after, podNodeName, select);
    } else if (collection !== undefined) {
      let keys = this.orderedKeys(collection, namespace, podNodeName);
      const term = podNodeName === undefined && keys.length >= minLabelIndexKeys
        ? labels?.find(({ operator, values }) => operator === "equals" || operator === "in" && values.length === 1)
        : undefined;
      const cached = term && collection.labelIndexes?.find(entry => entry.namespace === namespace && entry.label === term.key);
      if (cached !== undefined && term !== undefined) {
        if (cached.values === undefined && after === undefined) {
          cached.values = groupLabelKeys(collection.objects, keys, cached.label);
        }
        if (cached.values) {
          cached.writes = 0;
          keys = cached.values.get(term.values[0]!) ?? [];
        }
      }
      let position = listPageStart(keys, collection.objects, after);
      while (position < keys.length) {
        const object = collection.objects.get(keys[position++]!);
        if (object !== undefined && !select(object)) break;
      }
      // Only consider an index after a query scanned at least half of this scope.
      if (term !== undefined && after === undefined && cached === undefined && position * 2 >= keys.length) {
        const indexes = collection.labelIndexes ??= [];
        if (indexes.length === maxLabelIndexes) indexes.shift();
        indexes.push({ namespace, label: term.key, writes: 0 });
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
    return this.commitSingle(resource, key, "ADDED", cloneIncomingObject(object));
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

    return this.commitSingle(resource, key, "MODIFIED", cloneIncomingObject(object), current);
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
    return this.commitSingle(resource, key, "DELETED", cloneStoredObject(current), current);
  }

  async transact(operations: StoreTransactionOperation[]): Promise<KubernetesObject[]> {
    if (operations.length === 0) return [];
    const keys = new Set<string>();
    const baseRevision = this.revision;
    const revision = (baseRevision + 1n).toString();
    const results: KubernetesObject[] = [];
    const writes: MemoryWrite[] = [];
    // Copy every input and result before changing the store. A later object may fail to clone.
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
        if (operation.type === "update" && storedObjectsEqual(current, operation.object)) {
          results.push(cloneStoredObject(current));
          continue;
        }
      }
      const type = operation.type === "create" ? "ADDED" : operation.type === "update" ? "MODIFIED" : "DELETED";
      const object = operation.type === "delete" ? cloneStoredObject(current!) : cloneIncomingObject(operation.object);
      writes.push(this.prepareWrite(operation.resource, key, type, object, current, revision));
      results.push(cloneStoredObject(object));
    }
    if (this.revision !== baseRevision) throw new Error("storage transaction precondition changed during synchronous commit");
    if (writes.length > 0) this.commit(writes);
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
      // A watch opened by a projection already covers committed writes via its snapshot or replay.
      liveAfter: this.publications.length === 0 ? undefined : this.revision,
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
      const { resource, namespace, podNodeName, signal, projectInitialObject } = options;
      try {
        if (projectInitialObject !== undefined) {
          const limit = 256;
          const snapshot = await this.openListSnapshot(resource, namespace, { limit, podNodeName, signal });
          watchResourceVersion = snapshot.revision;
          for await (const page of snapshot.pages) {
            for (const object of page) {
              signal?.throwIfAborted();
              initial.push({ type: "ADDED", revision: snapshot.revision,
                object: projectInitialObject(fields === undefined ? object : projectObjectMetadata(object, fields)) });
            }
            // The in-memory pages resolve immediately. Give pending disconnects a turn between them.
            if (signal !== undefined && page.length === limit) await nextTurn();
          }
          signal?.throwIfAborted();
        } else {
          const projection = fields === undefined ? undefined : { metadataFields: fields };
          const reading = this.list(resource, namespace, projection, { podNodeName, signal });
          const snapshot = await (signal === undefined ? reading : withAbortSignal(reading, signal));
          signal?.throwIfAborted();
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

  private prepareWrite(
    resource: ResourceDefinition, key: string, type: StoreChange["type"], object: KubernetesObject,
    previous: KubernetesObject | undefined, revision: string,
  ): MemoryWrite {
    const { name, namespace } = object.metadata;
    if (name === undefined || objectKey(resource, resource.namespaced ? namespace : undefined, name) !== key) {
      throw new Error("storage transaction precondition changed during synchronous commit");
    }
    // The ordered index encodes each key as UTF-8. A lone surrogate would fail during insertion.
    if (/\p{Surrogate}/u.test(name) || namespace !== undefined && /\p{Surrogate}/u.test(namespace)) {
      throw new ApiError("Invalid", "metadata.name and metadata.namespace must contain valid Unicode");
    }
    object.metadata.resourceVersion = revision;
    return { resource, key, change: { type, revision, object, previous } };
  }

  private commitSingle(
    resource: ResourceDefinition, key: string, type: StoreChange["type"], object: KubernetesObject, previous?: KubernetesObject,
  ): KubernetesObject {
    const write = this.prepareWrite(resource, key, type, object, previous, (this.revision + 1n).toString());
    const result = cloneStoredObject(object);
    this.commit([write]);
    return result;
  }

  private commit(writes: MemoryWrite[]): void {
    this.revision += 1n;
    for (const write of writes) this.commitChange(write);
    if (this.watchers.size === 0) return;

    // Live projections can read the store and trigger writes. Commit synchronously,
    // then deliver each complete revision before any writes triggered by it.
    this.publications.push(writes);
    if (this.publications.length > 1) return;
    try {
      for (const batch of this.publications) {
        for (const { resource, change } of batch) this.publish(resource, change, batch.length === 1);
        if (batch.length > 1 && this.completionWatchers.size > 0) {
          const changedResources = new Set(batch.map(({ resource }) => resourceKey(resource)));
          for (const key of changedResources) this.publishCompleted(key, batch[0]!.change.revision);
        }
      }
    } finally { this.publications.length = 0; }
  }

  private commitChange({ resource, key, change }: MemoryWrite): void {
    const removed = this.history.push(change, resourceKey(resource));
    if (removed !== undefined) {
      this.compactedRevision = BigInt(removed.revision);
      // Release the versions a compacted snapshot kept alive.
      for (const [key, rewind] of this.rewinds) if (rewind.revision < this.compactedRevision) this.rewinds.delete(key);
    }
    if (change.type === "DELETED") {
      this.deleteObject(resource, key);
      this.cancelEventExpiration(key);
    } else {
      this.setObject(resource, key, change.object);
      this.scheduleEventExpiration(resource, key, change.object);
    }
  }

  private publish(resource: ResourceDefinition, change: StoreChange, complete: boolean): void {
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
      if (watcher.resourceKey === key && (watcher.liveAfter === undefined || BigInt(revision) > watcher.liveAfter)) {
        this.enqueueEvent(watcher, { type: "BOOKMARK", revision });
      }
    }
  }

  private publishToWatchers(watchers: Set<StoreWatcher> | undefined, change: StoreChange): void {
    if (watchers === undefined) return;
    for (const watcher of watchers) {
      if (watcher.liveAfter !== undefined && BigInt(change.revision) <= watcher.liveAfter) continue;
      if (sameScope(change.object, watcher.namespace)) this.enqueueChange(watcher, change);
    }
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

  private scheduleEventExpiration(resource: ResourceDefinition, key: string, object: KubernetesObject): void {
    if (!isExpiringEvent(resource) || this.eventTtlSeconds === 0) return;
    const { namespace, name, resourceVersion } = object.metadata;
    this.eventExpirations.set({ key, deadline: Date.now() + this.eventTtlSeconds * 1000, resource, namespace,
      name: name!, resourceVersion });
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

  private setObject(resource: ResourceDefinition, key: string, object: KubernetesObject): void {
    const collectionKey = resourceKey(resource);
    let collection = this.collections.get(collectionKey);
    if (collection === undefined) {
      collection = { objects: new Map() };
      this.collections.set(collectionKey, collection);
    }
    const previous = collection.objects.get(key);
    collection.podIndex?.update(key, previous, object);
    const orderChanged = previous === undefined ||
      (previous.metadata.namespace ?? "") !== (object.metadata.namespace ?? "") ||
      previous.metadata.namespace !== object.metadata.namespace ||
      (previous.metadata.name ?? "") !== (object.metadata.name ?? "");
    if (collection.labelIndexes) this.updateLabelIndexes(collection, key, previous, object, orderChanged);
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
    collection.podIndex?.update(key, previous, undefined);
    if (collection.labelIndexes) this.updateLabelIndexes(collection, key, previous, undefined, true);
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

  // Only keys are cached. Status changes replace the stored version without touching its bucket.
  private updateLabelIndexes(
    collection: MemoryCollection, key: string, previous: KubernetesObject | undefined,
    current: KubernetesObject | undefined, orderChanged: boolean,
  ): void {
    for (const index of collection.labelIndexes!) {
      const groups = index.values;
      if (!groups) continue;
      const before = previous && sameScope(previous, index.namespace) ? getLabel(previous.metadata.labels, index.label) : undefined;
      const after = current && sameScope(current, index.namespace) ? getLabel(current.metadata.labels, index.label) : undefined;
      if (before === after && (!orderChanged || before === undefined)) continue;
      if (++index.writes > orderedIndexWriteLimit) {
        index.values = undefined;
        continue;
      }
      if (before !== undefined) {
        const group = groups.get(before)!;
        this.removeOrderedKey(collection, group, key, previous!);
        if (group.length === 0) groups.delete(before);
      }
      if (after !== undefined) {
        const group = groups.get(after);
        if (group !== undefined) this.insertOrderedKey(collection, group, key, current!);
        else if (groups.size === maxLabelValues) index.values = null;
        else groups.set(after, [key]);
      }
    }
  }

  private orderedKeys(collection: MemoryCollection, namespace?: string, podNodeName?: string): readonly string[] {
    if (podNodeName !== undefined) {
      collection.podIndex ??= new PodNodeIndex(collection.objects);
      return collection.podIndex.keys(podNodeName, namespace);
    }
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

  private orderedObjects(resource: ResourceDefinition, namespace: string | undefined, podNodeName?: string): KubernetesObject[] {
    const collection = this.collection(resource);
    const objects: KubernetesObject[] = [];
    if (collection === undefined) return objects;
    for (const key of this.orderedKeys(collection, namespace, podNodeName)) {
      const object = collection.objects.get(key);
      if (object !== undefined) objects.push(object);
    }
    return objects;
  }

  private objectsAtRevision(
    resource: ResourceDefinition, namespace: string | undefined, requested: bigint, podNodeName?: string,
  ): KubernetesObject[] {
    const objects: KubernetesObject[] = [];
    this.visitAtRevision(resource, namespace, requested, undefined, podNodeName, (object) => {
      objects.push(object);
      return true;
    });
    return objects;
  }

  // Merge the changed keys into the current index instead of sorting the whole collection.
  // Returns the number of objects after the cursor.
  private visitAtRevision(
    resource: ResourceDefinition, namespace: string | undefined, requested: bigint, after: StoreListPageOptions["after"],
    podNodeName: string | undefined, visit: (object: KubernetesObject) => boolean,
  ): number {
    const collection = this.collection(resource);
    const keys = collection === undefined ? [] : this.orderedKeys(collection, namespace, podNodeName);
    let index = collection === undefined ? 0 : listPageStart(keys, collection.objects, after);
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
    // A move can cross the requested node boundary in either direction.
    const matches = (object: KubernetesObject | undefined): boolean =>
      object !== undefined && (podNodeName === undefined || podNodeNameFor(object) === podNodeName);
    let count = keys.length - index;
    for (let position = changed; position < rewind.ordered.length; position++) {
      const entry = rewind.ordered[position]!;
      if (matches(collection?.objects.get(entry.key))) count--;
      if (matches(entry.previous)) count++;
    }
    while (true) {
      while (index < keys.length && rewind.keys.has(keys[index]!)) index++;
      while (changed < rewind.ordered.length && !matches(rewind.ordered[changed]!.previous)) changed++;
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

  private historicalPage(
    resource: ResourceDefinition, namespace: string | undefined, requested: bigint, options: StoreListPageOptions,
  ): StoreListPage {
    const items: KubernetesObject[] = [];
    const totalCount = this.visitAtRevision(resource, namespace, requested, options.after, options.podNodeName, (object) => {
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
