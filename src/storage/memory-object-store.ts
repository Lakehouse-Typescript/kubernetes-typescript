import { ApiError, notFound, resourceExpired, tooLargeResourceVersion } from "../api/errors.js";
import type { ResourceDefinition } from "../api/resources.js";
import { cloneObject, type KubernetesObject } from "../api/types.js";
import { storageResourceKey } from "./resource-key.js";
import { averageSerializedObjectSize, objectSizeSampleLimit } from "./object-size.js";
import { defaultEventTtlSeconds, eventTtlSeconds as validateEventTtlSeconds, isExpiringEvent } from "./event-ttl.js";
import { compareListKeys, compareListObjects, parseStorageRevision, validateListPage } from "./object-store.js";
import type {
  ObjectStore,
  StoreChange,
  StoreGetOptions,
  StoreList,
  StoreListPage,
  StoreListPageOptions,
  StoreTransactionOperation,
  StoreWatchEvent,
  WatchOptions,
  WatchSubscription,
} from "./object-store.js";

class AsyncQueue<T> implements AsyncIterable<T> {
  private static readonly maxBufferedEvents = 4_096;
  private readonly values: T[] = [];
  private readonly waiters: Array<(result: IteratorResult<T>) => void> = [];
  private ended = false;
  private failure: unknown;

  push(value: T): void {
    if (this.ended) return;
    const waiter = this.waiters.shift();
    if (waiter !== undefined) waiter({ value, done: false });
    else if (this.values.length >= AsyncQueue.maxBufferedEvents) this.fail(new ApiError("Gone", "watch consumer fell behind; reconnect and relist the resource"));
    else this.values.push(value);
  }

  private fail(error: unknown): void {
    if (this.ended) return;
    this.ended = true;
    this.failure = error;
  }

  close(): void {
    if (this.ended) return;
    this.ended = true;
    for (const waiter of this.waiters.splice(0)) waiter({ value: undefined, done: true });
  }

  [Symbol.asyncIterator](): AsyncIterator<T> {
    return {
      next: async () => {
        const value = this.values.shift();
        if (value !== undefined) return { value, done: false };
        if (this.failure !== undefined) throw this.failure;
        if (this.ended) return { value: undefined, done: true };
        return new Promise<IteratorResult<T>>((resolve) => this.waiters.push(resolve));
      },
    };
  }
}

interface StoreWatcher {
  resourceKey: string;
  namespace?: string;
  queue: AsyncQueue<StoreWatchEvent>;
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

export class MemoryObjectStore implements ObjectStore {
  private readonly objects = new Map<string, KubernetesObject>();
  private readonly objectCounts = new Map<string, number>();
  private readonly watchers = new Set<StoreWatcher>();
  private readonly history: StoreChange[] = [];
  private readonly historyResources = new WeakMap<StoreChange, string>();
  private readonly eventExpirations = new Map<string, { deadline: number; timer?: NodeJS.Timeout }>();
  private bookmarkTimer?: NodeJS.Timeout;
  private revision = 0n;
  private compactedRevision = 0n;

  constructor(private readonly historyLimit = 10_000, private readonly eventTtlSeconds = defaultEventTtlSeconds) {
    validateEventTtlSeconds(eventTtlSeconds);
  }

  async close(): Promise<void> {
    for (const key of this.eventExpirations.keys()) this.cancelEventExpiration(key);
    for (const watcher of this.watchers) this.closeWatcher(watcher);
  }

  async currentRevision(): Promise<string> {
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
    const object = this.objects.get(objectKey(resource, namespace, name));
    return object === undefined ? undefined : cloneObject(object);
  }

  async list(resource: ResourceDefinition, namespace?: string): Promise<StoreList> {
    const items: KubernetesObject[] = [];
    for (const [key, object] of this.objects) {
      if (!key.startsWith(resourceKey(resource) + "\u0000")) continue;
      if (sameScope(object, namespace)) items.push(cloneObject(object));
    }
    items.sort(compareListObjects);
    return { revision: this.revision.toString(), items };
  }

  async listAtRevision(resource: ResourceDefinition, namespace: string | undefined, revision: string): Promise<StoreList> {
    const requested = parseStorageRevision(revision);
    if (requested > this.revision) throw tooLargeResourceVersion(requested, this.revision);
    if (requested < this.compactedRevision) throw resourceExpired("requested resourceVersion is older than the retained history");
    const prefix = resourceKey(resource) + "\u0000";
    const objects = new Map<string, KubernetesObject>();
    for (const [key, object] of this.objects) {
      if (key.startsWith(prefix) && sameScope(object, namespace)) objects.set(key, object);
    }
    for (let index = this.history.length - 1; index >= 0; index--) {
      const change = this.history[index];
      if (change === undefined || BigInt(change.revision) <= requested) break;
      if (this.historyResources.get(change) !== resourceKey(resource) || !sameScope(change.object, namespace)) continue;
      const name = change.object.metadata.name;
      if (name === undefined) continue;
      const key = objectKey(resource, resource.namespaced ? change.object.metadata.namespace : undefined, name);
      if (change.type === "ADDED") objects.delete(key);
      else if (change.previous !== undefined) objects.set(key, change.previous);
    }
    return { revision: requested.toString(), items: [...objects.values()].sort(compareListObjects).map(cloneObject) };
  }

  async listPage(resource: ResourceDefinition, namespace: string | undefined, options: StoreListPageOptions): Promise<StoreListPage> {
    validateListPage(resource, namespace, options);
    const snapshot = options.revision === undefined
      ? await this.list(resource, namespace) : await this.listAtRevision(resource, namespace, options.revision);
    const after = options.after;
    const remaining = after === undefined ? snapshot.items : snapshot.items.filter((object) =>
      compareListKeys(object.metadata.namespace ?? "", object.metadata.name ?? "", after.namespace, after.name) > 0);
    return { revision: snapshot.revision, items: remaining.slice(0, options.limit),
      more: remaining.length > options.limit, totalCount: remaining.length };
  }

  async count(resource: ResourceDefinition): Promise<number> {
    return this.objectCounts.get(resourceKey(resource)) ?? 0;
  }

  async estimatedAverageObjectSize(resource: ResourceDefinition): Promise<number> {
    const prefix = resourceKey(resource) + "\u0000";
    const sample: KubernetesObject[] = [];
    for (const [key, object] of this.objects) {
      if (!key.startsWith(prefix)) continue;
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
    if (this.objects.has(key)) {
      throw new ApiError("AlreadyExists", resource.kind + " " + name + " already exists", {
        name,
        kind: resource.kind,
      });
    }
    const stored = cloneObject(object);
    const change = this.nextChange("ADDED", stored);
    stored.metadata.resourceVersion = change.revision;
    this.objects.set(key, stored);
    this.adjustObjectCount(resource, 1);
    change.object = cloneObject(stored);
    this.publish(resource, change);
    this.scheduleEventExpiration(resource, namespace, name, stored);
    return cloneObject(stored);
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
    const current = this.objects.get(key);
    if (current === undefined) throw notFound(resource.kind, name, namespace);
    const expected = expectedResourceVersion ?? object.metadata.resourceVersion;
    if (expected !== undefined && expected !== current.metadata.resourceVersion) {
      throw new ApiError("Conflict", "the object has been modified; fetch the latest version and try again", {
        name,
        kind: resource.kind,
      });
    }

    const stored = cloneObject(object);
    const previous = cloneObject(current);
    const change = this.nextChange("MODIFIED", stored, previous);
    stored.metadata.resourceVersion = change.revision;
    this.objects.set(key, stored);
    change.object = cloneObject(stored);
    change.previous = previous;
    this.publish(resource, change);
    this.scheduleEventExpiration(resource, namespace, name, stored);
    return cloneObject(stored);
  }

  async delete(
    resource: ResourceDefinition,
    namespace: string | undefined,
    name: string,
    expectedResourceVersion?: string,
  ): Promise<KubernetesObject> {
    const key = objectKey(resource, resource.namespaced ? namespace : undefined, name);
    const current = this.objects.get(key);
    if (current === undefined) throw notFound(resource.kind, name, namespace);
    if (expectedResourceVersion !== undefined && expectedResourceVersion !== current.metadata.resourceVersion) {
      throw new ApiError("Conflict", "the object has been modified; fetch the latest version and try again", {
        name,
        kind: resource.kind,
      });
    }
    const previous = cloneObject(current);
    const change = this.nextChange("DELETED", previous, previous);
    change.object.metadata.resourceVersion = change.revision;
    this.objects.delete(key);
    this.cancelEventExpiration(key);
    this.adjustObjectCount(resource, -1);
    this.publish(resource, change);
    return cloneObject(change.object);
  }

  async transact(operations: StoreTransactionOperation[]): Promise<KubernetesObject[]> {
    if (operations.length === 0) return [];
    const keys = new Set<string>();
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

      const current = this.objects.get(key);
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
          throw new ApiError("Conflict", "the object has been modified; fetch the latest version and try again", {
            name,
            kind: operation.resource.kind,
          });
        }
      }
    }

    const transactionRevision = (this.revision + 1n).toString();
    this.revision += 1n;
    const results: KubernetesObject[] = [];
    for (const operation of operations) {
      const name = operation.object.metadata.name as string;
      const namespace = operation.resource.namespaced ? operation.object.metadata.namespace : undefined;
      const key = objectKey(operation.resource, namespace, name);
      if (operation.type === "create") {
        const stored = cloneObject(operation.object);
        const change = this.nextChange("ADDED", stored, undefined, transactionRevision);
        stored.metadata.resourceVersion = change.revision;
        this.objects.set(key, stored);
        this.adjustObjectCount(operation.resource, 1);
        change.object = cloneObject(stored);
        this.publish(operation.resource, change);
        this.scheduleEventExpiration(operation.resource, namespace, name, stored);
        results.push(cloneObject(stored));
        continue;
      }

      const current = this.objects.get(key);
      if (current === undefined) throw new Error("storage transaction precondition changed during synchronous commit");
      if (operation.type === "update") {
        const stored = cloneObject(operation.object);
        const previous = cloneObject(current);
        const change = this.nextChange("MODIFIED", stored, previous, transactionRevision);
        stored.metadata.resourceVersion = change.revision;
        this.objects.set(key, stored);
        change.object = cloneObject(stored);
        change.previous = previous;
        this.publish(operation.resource, change);
        this.scheduleEventExpiration(operation.resource, namespace, name, stored);
        results.push(cloneObject(stored));
        continue;
      }

      const previous = cloneObject(current);
      const change = this.nextChange("DELETED", previous, previous, transactionRevision);
      change.object.metadata.resourceVersion = change.revision;
      this.objects.delete(key);
      this.cancelEventExpiration(key);
      this.adjustObjectCount(operation.resource, -1);
      this.publish(operation.resource, change);
      results.push(cloneObject(change.object));
    }
    return results;
  }

  async watch(options: WatchOptions): Promise<WatchSubscription> {
    const queue = new AsyncQueue<StoreWatchEvent>();
    const watcher: StoreWatcher = {
      resourceKey: resourceKey(options.resource),
      namespace: options.namespace,
      queue,
      allowBookmarks: options.allowBookmarks === true,
    };
    this.watchers.add(watcher);
    if (watcher.allowBookmarks && this.bookmarkTimer === undefined) {
      this.bookmarkTimer = setInterval(() => {
        if (this.revision === 0n) return;
        const revision = this.revision.toString();
        for (const active of this.watchers) if (active.allowBookmarks) active.queue.push({ type: "BOOKMARK", revision });
      }, 60_000);
      this.bookmarkTimer.unref();
    }
    const initial: StoreChange[] = [];
    let watchResourceVersion = this.revision.toString();

    if (options.includeInitialState) {
      const snapshot = await this.list(options.resource, options.namespace);
      watchResourceVersion = snapshot.revision;
      for (const object of snapshot.items) {
        initial.push({
          type: "ADDED",
          revision: snapshot.revision,
          object,
        });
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
        this.closeWatcher(watcher);
        throw resourceExpired("requested resourceVersion is older than the retained watch history");
      }
      for (const change of this.history) {
        if (
          BigInt(change.revision) > requested &&
          this.historyResources.get(change) === resourceKey(options.resource) &&
          sameScope(change.object, options.namespace)
        ) {
          queue.push(cloneObject(change));
        }
      }
    }

    return {
      initial,
      resourceVersion: watchResourceVersion,
      events: queue,
      close: () => this.closeWatcher(watcher),
    };
  }

  private nextChange(
    type: StoreChange["type"],
    object: KubernetesObject,
    previous?: KubernetesObject,
    transactionRevision?: string,
  ): StoreChange {
    if (transactionRevision === undefined) this.revision += 1n;
    const change: StoreChange = {
      type,
      revision: transactionRevision ?? this.revision.toString(),
      object: cloneObject(object),
      previous: previous === undefined ? undefined : cloneObject(previous),
    };
    this.history.push(change);
    while (this.history.length > this.historyLimit) {
      const removed = this.history.shift();
      if (removed !== undefined) this.compactedRevision = BigInt(removed.revision);
    }
    return change;
  }

  private publish(resource: ResourceDefinition, change: StoreChange): void {
    this.historyResources.set(change, resourceKey(resource));
    for (const watcher of this.watchers) {
      if (watcher.resourceKey !== resourceKey(resource) || !sameScope(change.object, watcher.namespace)) continue;
      watcher.queue.push(cloneObject(change));
    }
  }

  private cancelEventExpiration(key: string): void {
    const expiration = this.eventExpirations.get(key);
    if (expiration?.timer !== undefined) clearTimeout(expiration.timer);
    this.eventExpirations.delete(key);
  }

  private scheduleEventExpiration(
    resource: ResourceDefinition,
    namespace: string | undefined,
    name: string,
    object: KubernetesObject,
  ): void {
    if (!isExpiringEvent(resource) || this.eventTtlSeconds === 0) return;
    const key = objectKey(resource, namespace, name);
    this.cancelEventExpiration(key);
    const expiration = { deadline: Date.now() + this.eventTtlSeconds * 1000, timer: undefined as NodeJS.Timeout | undefined };
    this.eventExpirations.set(key, expiration);
    const check = (): void => {
      if (this.eventExpirations.get(key) !== expiration) return;
      const remaining = expiration.deadline - Date.now();
      if (remaining > 0) {
        expiration.timer = setTimeout(check, Math.min(remaining, 2_147_483_647));
        expiration.timer.unref();
        return;
      }
      this.eventExpirations.delete(key);
      const current = this.objects.get(key);
      if (current?.metadata.resourceVersion !== object.metadata.resourceVersion) return;
      void this.delete(resource, namespace, name, object.metadata.resourceVersion).catch((error: unknown) => {
        console.error("Event expiration failed", error);
      });
    };
    check();
  }

  private adjustObjectCount(resource: ResourceDefinition, delta: number): void {
    const key = resourceKey(resource);
    this.objectCounts.set(key, Math.max(0, (this.objectCounts.get(key) ?? 0) + delta));
  }

  private closeWatcher(watcher: StoreWatcher): void {
    this.watchers.delete(watcher);
    watcher.queue.close();
    if (this.bookmarkTimer !== undefined && ![...this.watchers].some((active) => active.allowBookmarks)) {
      clearInterval(this.bookmarkTimer);
      this.bookmarkTimer = undefined;
    }
  }
}
