import type { ResourceDefinition } from "../api/resources.js";
import type { KubernetesObject } from "../api/types.js";
import { objectIdentityProjection, type ObjectStore, type StoreChange } from "../storage/object-store.js";

interface SnapshotLimits {
  pods: number;
  bytes: number;
  // Maximum number of changed Pods read from backing storage per refresh.
  changed: number;
}

const defaultLimits: SnapshotLimits = { pods: 20_000, bytes: 64 * 1024 * 1024, changed: 16 };
const maxCachedChanges = 128;

interface CachedPod {
  pod: KubernetesObject;
  bytes: number;
}

function objectKey(pod: KubernetesObject): string | undefined {
  const { name, namespace } = pod.metadata;
  return typeof name === "string" && name !== "" && typeof namespace === "string" &&
    !name.includes("\0") && !namespace.includes("\0") ? namespace + "\0" + name : undefined;
}

function versionedKey(pod: KubernetesObject): string | undefined {
  const version = pod.metadata.resourceVersion;
  return typeof version === "string" && version !== "" ? objectKey(pod) : undefined;
}

function cachedPod(pod: KubernetesObject): CachedPod | undefined {
  try {
    return { pod, bytes: Buffer.byteLength(JSON.stringify(pod)) };
  } catch {
    return undefined;
  }
}

// Cached Pods are read-only inside the scheduler. Each list returns its own array.
export class PodSnapshotCache {
  private entries: Map<string, CachedPod> | undefined;
  private fastList: { resource: ResourceDefinition; version: symbol; pods: KubernetesObject[] } | undefined;
  private resource: ResourceDefinition | undefined;
  private bytes = 0;
  private enabled = true;

  constructor(private readonly store: ObjectStore, private readonly limits: SnapshotLimits = defaultLimits) {}

  canRetain(podCount: number): boolean {
    return this.enabled && this.entries !== undefined && podCount <= this.limits.pods;
  }

  clear(): void {
    this.fastList = undefined;
    this.entries = undefined;
    this.resource = undefined;
    this.bytes = 0;
    this.enabled = true;
  }

  private disable(): void {
    this.fastList = undefined;
    this.entries = undefined;
    this.bytes = 0;
    this.enabled = false;
  }

  observe(change: StoreChange): void {
    this.fastList = undefined;
    const entries = this.entries;
    if (entries === undefined) return;
    const previousKey = change.previous === undefined ? undefined : objectKey(change.previous);
    const key = objectKey(change.object);
    for (const removed of new Set([previousKey, key])) {
      if (removed === undefined) continue;
      const previous = entries.get(removed);
      if (previous !== undefined) {
        this.bytes -= previous.bytes;
        entries.delete(removed);
      }
    }
    if (change.type === "DELETED") return;
    const entry = key === undefined || versionedKey(change.object) === undefined ? undefined : cachedPod(change.object);
    if (key === undefined || entry === undefined || entries.size >= this.limits.pods ||
      this.bytes + entry.bytes > this.limits.bytes) {
      this.disable();
      return;
    }
    entries.set(key, entry);
    this.bytes += entry.bytes;
  }

  private remember(resource: ResourceDefinition, items: KubernetesObject[]): void {
    if (!this.enabled) return;
    if (items.length > this.limits.pods) {
      this.disable();
      return;
    }
    const entries = new Map<string, CachedPod>();
    let bytes = 0;
    for (let index = 0; index < items.length; index++) {
      const pod = items[index]!;
      const key = versionedKey(pod);
      const previous = key === undefined || this.resource !== resource ? undefined : this.entries?.get(key);
      const entry = previous !== undefined && previous.pod.metadata.resourceVersion === pod.metadata.resourceVersion &&
        previous.pod.metadata.uid === pod.metadata.uid ? previous :
        key === undefined ? undefined : cachedPod(pod);
      if (key === undefined || entry === undefined || entries.has(key) || bytes + entry.bytes > this.limits.bytes) {
        this.disable();
        return;
      }
      // A full list can still reuse unchanged Pod versions after a burst.
      items[index] = entry.pod;
      entries.set(key, entry);
      bytes += entry.bytes;
    }
    this.entries = entries;
    this.resource = resource;
    this.bytes = bytes;
  }

  seed(resource: ResourceDefinition, changes: StoreChange[]): void {
    this.clear();
    if (changes.length > this.limits.pods) {
      this.disable();
      return;
    }
    this.remember(resource, changes.map((change) => change.object));
  }

  private async full(resource: ResourceDefinition): Promise<KubernetesObject[]> {
    const version = this.store.getCachedCollectionVersion?.(resource);
    const { items } = await this.store.list(resource);
    this.remember(resource, items);
    this.rememberList(resource, version, items);
    return items;
  }

  private rememberList(resource: ResourceDefinition, version: symbol | undefined, pods: KubernetesObject[]): void {
    if (this.enabled && this.resource === resource && version !== undefined &&
      this.store.getCachedCollectionVersion?.(resource) === version) {
      this.fastList = { resource, version, pods: pods.slice() };
    }
  }

  async list(resource: ResourceDefinition): Promise<KubernetesObject[]> {
    const version = this.store.getCachedCollectionVersion?.(resource);
    if (version !== undefined && this.fastList?.resource === resource && this.fastList.version === version) {
      return this.fastList.pods.slice();
    }
    const previous = this.entries;
    if (previous === undefined || this.resource !== resource) {
      if (this.resource !== undefined && this.resource !== resource) this.clear();
      return this.full(resource);
    }

    // The identity list defines the snapshot. Changed versions are fetched and
    // checked against it before any cached objects are returned.
    const { items: identities } = await this.store.list(resource, undefined, objectIdentityProjection);
    if (identities.length > this.limits.pods) {
      this.disable();
      return this.full(resource);
    }
    const entries = new Map<string, CachedPod>();
    const pods = new Array<KubernetesObject>(identities.length);
    const changed: Array<{ index: number; key: string; identity: KubernetesObject }> = [];
    const changedLimit = this.store.getCachedVersion === undefined ? this.limits.changed : Math.max(this.limits.changed, maxCachedChanges);
    let bytes = 0;
    for (let index = 0; index < identities.length; index++) {
      const identity = identities[index]!;
      const key = versionedKey(identity);
      if (key === undefined || entries.has(key)) return this.full(resource);
      const cached = previous.get(key);
      if (cached !== undefined && cached.pod.metadata.resourceVersion === identity.metadata.resourceVersion &&
        cached.pod.metadata.uid === identity.metadata.uid) {
        pods[index] = cached.pod;
        entries.set(key, cached);
        bytes += cached.bytes;
      } else {
        if (changed.length >= changedLimit) return this.full(resource);
        changed.push({ index, key, identity });
        // Reserve the key to detect duplicate identities.
        entries.set(key, { pod: identity, bytes: 0 });
      }
    }
    const local: Array<KubernetesObject | undefined> = [];
    for (const { identity } of changed) {
      const cached = this.store.getCachedVersion?.(resource, identity.metadata.namespace, identity.metadata.name!, identity.metadata.resourceVersion!);
      // A large burst uses the local cache only. Any miss takes the full-list path.
      if (cached === undefined && changed.length > this.limits.changed) return this.full(resource);
      local.push(cached);
    }
    const updates = local.every((pod) => pod !== undefined) ? local :
      await Promise.all(changed.map(({ identity }, index) => local[index] ??
        this.store.get(resource, identity.metadata.namespace, identity.metadata.name!)));
    for (let index = 0; index < changed.length; index++) {
      const change = changed[index]!, pod = updates[index];
      if (pod === undefined || versionedKey(pod) !== change.key ||
        pod.metadata.resourceVersion !== change.identity.metadata.resourceVersion ||
        pod.metadata.uid !== change.identity.metadata.uid) return this.full(resource);
      const entry = cachedPod(pod);
      if (entry === undefined) {
        this.disable();
      } else {
        entries.set(change.key, entry);
        bytes += entry.bytes;
      }
      pods[change.index] = pod;
    }
    if (bytes > this.limits.bytes) this.disable();
    if (this.enabled) {
      this.entries = entries;
      this.bytes = bytes;
    }
    this.rememberList(resource, version, pods);
    return pods;
  }
}
