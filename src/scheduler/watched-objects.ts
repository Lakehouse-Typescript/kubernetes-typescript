import type { ResourceDefinition } from "../api/resources.js";
import type { KubernetesObject } from "../api/types.js";
import type { StoreChange } from "../storage/object-store.js";

interface Collection {
  objects: Map<string, KubernetesObject>;
  items: KubernetesObject[] | undefined;
  // The newest revision that the watch has reported.
  revision: string | undefined;
  state: "waiting" | "synced" | "failed";
}

interface QueuedChange {
  resource: ResourceDefinition;
  key: string;
  revision: string | undefined;
  object: KubernetesObject | undefined;
  own: boolean;
}

export type ObjectChangeListener = (
  resource: ResourceDefinition, previous: KubernetesObject | undefined, next: KubernetesObject | undefined, key: string,
) => void;

export function watchedObjectKey(resource: ResourceDefinition, namespace: string | undefined, name: string): string {
  return resource.namespaced ? (namespace ?? "default") + "/" + name : name;
}

// Revisions are decimal numbers without leading zeros.
function olderRevision(left: string | undefined, right: string | undefined): boolean {
  if (left === undefined || right === undefined || left.length !== right.length) return (left?.length ?? 0) < (right?.length ?? 0);
  return left < right;
}

/**
 * The cluster as the scheduler's watches and its own writes describe it, so that
 * a scheduling pass does not read everything again. Changes wait until flush(),
 * because the snapshot must not change while a Pod is being placed.
 * The objects are read-only.
 */
export class WatchedObjects {
  private readonly collections = new Map<ResourceDefinition, Collection>();
  private queue: QueuedChange[] = [];

  constructor(resources: readonly ResourceDefinition[], private readonly onChange: ObjectChangeListener) {
    for (const resource of resources) this.collections.set(resource, {
      objects: new Map(), items: undefined, revision: undefined, state: "waiting",
    });
  }

  failedAny(): boolean {
    for (const { state } of this.collections.values()) if (state === "failed") return true;
    return false;
  }

  /** True once each watch has delivered its first state. */
  synced(): boolean {
    for (const { state } of this.collections.values()) if (state !== "synced") return false;
    return true;
  }

  failed(resource: ResourceDefinition): void {
    const collection = this.collections.get(resource);
    if (collection !== undefined) collection.state = "failed";
  }

  /** Replaces the objects of a resource with the first state of a new watch. The caller derives its state again. */
  seed(resource: ResourceDefinition, changes: StoreChange[], revision = changes[0]?.revision): void {
    const collection = this.collections.get(resource);
    if (collection === undefined) return;
    collection.objects = new Map();
    for (const { object } of changes) {
      const name = object.metadata.name;
      if (typeof name === "string") collection.objects.set(watchedObjectKey(resource, object.metadata.namespace, name), object);
    }
    collection.items = undefined;
    collection.revision = revision;
    collection.state = "synced";
    // The new state contains the events of the old watch. An own write may be newer.
    this.queue = this.queue.filter((change) => change.resource !== resource || change.own && collection.objects.has(change.key));
  }

  record(resource: ResourceDefinition, change: StoreChange): void {
    this.enqueue(resource, change.object, change.type === "DELETED" ? undefined : change.object, change.revision, false);
  }

  /** An object as a write or a read of the scheduler returned it, which can be before the watch reports it. */
  written(resource: ResourceDefinition, object: KubernetesObject): void {
    this.enqueue(resource, object, object, object.metadata.resourceVersion, true);
  }

  /** The scheduler looked for the object and found that it no longer exists. */
  gone(resource: ResourceDefinition, object: KubernetesObject): void {
    this.flush();
    const collection = this.collections.get(resource);
    const key = watchedObjectKey(resource, object.metadata.namespace, object.metadata.name ?? "");
    const previous = collection?.objects.get(key);
    if (collection === undefined || previous === undefined || previous.metadata.uid !== object.metadata.uid) return;
    collection.objects.delete(key);
    collection.items = undefined;
    this.onChange(resource, previous, undefined, key);
  }

  private enqueue(
    resource: ResourceDefinition, identity: KubernetesObject, object: KubernetesObject | undefined, revision: string | undefined, own: boolean,
  ): void {
    const name = identity.metadata.name;
    if (typeof name !== "string" || !this.collections.has(resource)) return;
    this.queue.push({ resource, key: watchedObjectKey(resource, identity.metadata.namespace, name), revision, object, own });
  }

  flush(): void {
    if (this.queue.length === 0) return;
    const queue = this.queue;
    this.queue = [];
    for (const { resource, key, revision, object, own } of queue) {
      const collection = this.collections.get(resource);
      if (collection === undefined) continue;
      if (own) {
        // The watch has reported this version already, and possibly that the object is gone.
        if (!olderRevision(collection.revision, revision)) continue;
      } else collection.revision = revision;
      const previous = collection.objects.get(key);
      if (previous === undefined && object === undefined) continue;
      const known = previous?.metadata.resourceVersion;
      // The scheduler saw its own write before the watch did.
      if (known !== undefined && (olderRevision(revision, known) || object !== undefined && revision === known)) continue;
      if (object === undefined) collection.objects.delete(key);
      else collection.objects.set(key, object);
      collection.items = undefined;
      this.onChange(resource, previous, object, key);
    }
  }

  get(resource: ResourceDefinition | undefined, key: string): KubernetesObject | undefined {
    return resource === undefined ? undefined : this.collections.get(resource)?.objects.get(key);
  }

  objects(resource: ResourceDefinition | undefined): Map<string, KubernetesObject> {
    return (resource === undefined ? undefined : this.collections.get(resource)?.objects) ?? new Map<string, KubernetesObject>();
  }

  /** The objects as an array, which is the same one until an object changes. */
  list(resource: ResourceDefinition | undefined): KubernetesObject[] {
    const collection = resource === undefined ? undefined : this.collections.get(resource);
    if (collection === undefined) return [];
    return collection.items ??= [...collection.objects.values()];
  }
}
