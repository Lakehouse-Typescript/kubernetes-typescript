import { isDeepStrictEqual } from "node:util";
import { ApiError } from "../api/errors.js";
import { foregroundDeletionFinalizer, orphanDependentsFinalizer } from "../api/finalizers.js";
import type { ResourceDefinition, ResourceRegistry } from "../api/resources.js";
import type { KubernetesObject, OwnerReference } from "../api/types.js";
import type { ObjectStore, StoreChange, StoreListProjection } from "../storage/object-store.js";
import { storageResourceKey as storageKey, storageKeyGroup, storageKeyVersion } from "../storage/resource-key.js";
import { runWatchLoop, waitForAbort } from "../storage/watch-loop.js";
import { RetryBackoff } from "./retry-backoff.js";

const resyncIntervalMs = 30_000;
const workerCount = 20;
const ownershipFields = ["name", "namespace", "uid", "deletionTimestamp", "ownerReferences", "finalizers"] as const;
const ownershipProjection: StoreListProjection = { metadataFields: [...ownershipFields, "resourceVersion"] };
const ownerStateProjection: StoreListProjection = { metadataFields: ["uid", "deletionTimestamp", "finalizers"] };

type DeletionPropagationPolicy = "Background" | "Foreground" | "Orphan";

interface StoredObject {
  resource: ResourceDefinition;
  object: KubernetesObject;
}

interface ResourceWatcher {
  controller: AbortController;
}

type OwnerResolution =
  | { state: "solid" | "waiting" }
  | { state: "dangling" }
  | { state: "unknown" };

type OtherOwnerState = "solid" | "waiting" | "unknown" | "none";

function canonicalResources(resources: ResourceDefinition[]): ResourceDefinition[] {
  const result = new Map<string, ResourceDefinition>();
  for (const resource of resources) {
    const key = storageKey(resource);
    const current = result.get(key);
    if (current === undefined || (resource.group === storageKeyGroup(resource) &&
      (resource.version === resource.storageVersion || resource.version === storageKeyVersion(resource)))) result.set(key, resource);
  }
  return [...result.values()].sort((left, right) => storageKey(left).localeCompare(storageKey(right)));
}

function apiGroupAndVersion(apiVersion: string): { group: string; version: string } | undefined {
  const separator = apiVersion.indexOf("/");
  if (separator === -1) return apiVersion === "" ? undefined : { group: "", version: apiVersion };
  const group = apiVersion.slice(0, separator);
  const version = apiVersion.slice(separator + 1);
  return group === "" || version === "" ? undefined : { group, version };
}

function references(object: KubernetesObject): OwnerReference[] {
  return Array.isArray(object.metadata.ownerReferences) ? object.metadata.ownerReferences : [];
}

function finalizers(object: KubernetesObject): string[] {
  return Array.isArray(object.metadata.finalizers) ? object.metadata.finalizers : [];
}

function hasReferenceTo(
  reference: OwnerReference,
  dependent: StoredObject,
  owner: StoredObject,
  registry: ResourceRegistry,
): boolean {
  if (reference.name !== owner.object.metadata.name || reference.uid !== owner.object.metadata.uid) return false;
  const groupVersion = apiGroupAndVersion(reference.apiVersion);
  if (groupVersion === undefined) return false;
  const referenceResource = registry.getByKind(reference.kind, groupVersion.group, groupVersion.version);
  if (referenceResource === undefined || storageKey(referenceResource) !== storageKey(owner.resource)) return false;
  if (referenceResource.namespaced) {
    if (!dependent.resource.namespaced) return false;
    return dependent.object.metadata.namespace === owner.object.metadata.namespace;
  }
  return true;
}

function isForegroundDeleting(object: KubernetesObject): boolean {
  return object.metadata.deletionTimestamp !== undefined && finalizers(object).includes(foregroundDeletionFinalizer);
}

function relevantChange(change: StoreChange): boolean {
  if (change.type !== "MODIFIED" || change.previous === undefined) return true;
  return change.object.metadata.uid !== change.previous.metadata.uid ||
    change.object.metadata.deletionTimestamp !== change.previous.metadata.deletionTimestamp ||
    !isDeepStrictEqual(change.object.metadata.ownerReferences ?? [], change.previous.metadata.ownerReferences ?? []) ||
    !isDeepStrictEqual(change.object.metadata.finalizers ?? [], change.previous.metadata.finalizers ?? []);
}

function ownerReferenceKey(reference: OwnerReference): string {
  return [reference.apiVersion, reference.kind, reference.name, reference.uid].join("\u0000");
}

function entryKey(resource: ResourceDefinition, object: KubernetesObject): string {
  return [storageKey(resource), object.metadata.namespace ?? "", object.metadata.name ?? ""].join("\u0000");
}

function metadataEntry(resource: ResourceDefinition, object: KubernetesObject): StoredObject {
  const { name, namespace, uid, deletionTimestamp, ownerReferences, finalizers } = object.metadata;
  return {
    resource,
    object: {
      apiVersion: object.apiVersion, kind: object.kind,
      metadata: { name, namespace, uid, deletionTimestamp, ownerReferences: structuredClone(ownerReferences),
        finalizers: structuredClone(finalizers) },
    },
  };
}

class OwnershipGraph {
  private readonly entries = new Map<string, StoredObject>();
  private readonly resources = new Map<string, Set<string>>();
  private readonly owners = new Map<string, string>();
  private readonly dependents = new Map<string, Set<string>>();

  get(key: string): StoredObject | undefined {
    return this.entries.get(key);
  }

  values(): IterableIterator<StoredObject> {
    return this.entries.values();
  }

  replace(resource: ResourceDefinition, changes: StoreChange[]): void {
    for (const key of [...this.resources.get(storageKey(resource)) ?? []]) this.remove(key);
    for (const change of changes) if (change.type !== "DELETED") this.add(metadataEntry(resource, change.object));
  }

  removeResource(resource: ResourceDefinition): void {
    for (const key of [...this.resources.get(storageKey(resource)) ?? []]) this.remove(key);
  }

  change(resource: ResourceDefinition, change: StoreChange): Set<string> {
    const key = entryKey(resource, change.object);
    const previous = this.entries.get(key);
    const affected = new Set<string>([key]);
    if (previous !== undefined) this.related(previous, affected);
    if (change.type === "DELETED" && previous !== undefined &&
      previous.object.metadata.uid !== change.object.metadata.uid) return affected;
    this.remove(key);
    if (change.type !== "DELETED") {
      const entry = metadataEntry(resource, change.object);
      this.add(entry);
      this.related(entry, affected);
    } else {
      this.related({ resource, object: change.object }, affected);
    }
    return affected;
  }

  children(owner: StoredObject): StoredObject[] {
    const uid = owner.object.metadata.uid;
    if (uid === undefined) return [];
    return [...this.dependents.get(uid) ?? []].flatMap((key) => {
      const entry = this.entries.get(key);
      return entry === undefined || entryKey(entry.resource, entry.object) === entryKey(owner.resource, owner.object) ? [] : [entry];
    });
  }

  owner(reference: OwnerReference, dependent: StoredObject, registry: ResourceRegistry): StoredObject | undefined {
    const key = this.owners.get(reference.uid);
    const owner = key === undefined ? undefined : this.entries.get(key);
    return owner !== undefined && hasReferenceTo(reference, dependent, owner, registry) ? owner : undefined;
  }

  private related(entry: StoredObject, affected: Set<string>): void {
    for (const reference of references(entry.object)) {
      const key = this.owners.get(reference.uid);
      if (key !== undefined) affected.add(key);
    }
    for (const child of this.children(entry)) affected.add(entryKey(child.resource, child.object));
  }

  private add(entry: StoredObject): void {
    const key = entryKey(entry.resource, entry.object), resource = storageKey(entry.resource);
    this.entries.set(key, entry);
    const keys = this.resources.get(resource) ?? new Set<string>();
    keys.add(key);
    this.resources.set(resource, keys);
    if (entry.object.metadata.uid !== undefined) this.owners.set(entry.object.metadata.uid, key);
    for (const reference of references(entry.object)) {
      const children = this.dependents.get(reference.uid) ?? new Set<string>();
      children.add(key);
      this.dependents.set(reference.uid, children);
    }
  }

  private remove(key: string): void {
    const entry = this.entries.get(key);
    if (entry === undefined) return;
    this.entries.delete(key);
    const resource = storageKey(entry.resource), keys = this.resources.get(resource);
    keys?.delete(key);
    if (keys?.size === 0) this.resources.delete(resource);
    const uid = entry.object.metadata.uid;
    if (uid !== undefined && this.owners.get(uid) === key) this.owners.delete(uid);
    for (const reference of references(entry.object)) {
      const children = this.dependents.get(reference.uid);
      children?.delete(key);
      if (children?.size === 0) this.dependents.delete(reference.uid);
    }
  }
}

interface GraphWatcher extends ResourceWatcher {
  resource: ResourceDefinition;
  synced: boolean;
  unsyncedSince: number;
}

export interface GarbageCollectorOptions {
  // A resource whose watch keeps failing holds up the collection of the others only for this long.
  syncTimeoutMs?: number;
}

export class GarbageCollectorController {
  private readonly graph = new OwnershipGraph();
  private readonly pending = new Set<string>();
  private readonly active = new Set<string>();
  private readonly repeated = new Set<string>();
  private readonly retries = new Map<string, number>();
  private readonly backoff = new RetryBackoff(1_000, 60_000);
  private readonly syncTimeoutMs: number;
  private retryTimer: NodeJS.Timeout | undefined;
  private reconcilePromise: Promise<void> | undefined;
  private synced = false;
  private fullySynced = false;
  private stopping = false;
  private registryRevision = -1;

  constructor(
    private readonly store: ObjectStore,
    private readonly registry: ResourceRegistry,
    private readonly updateObject: (resource: ResourceDefinition, object: KubernetesObject) => Promise<void>,
    private readonly deleteObject: (
      resource: ResourceDefinition,
      object: KubernetesObject,
      policy: DeletionPropagationPolicy,
    ) => Promise<void>,
    options: GarbageCollectorOptions = {},
  ) {
    this.syncTimeoutMs = options.syncTimeoutMs ?? 30_000;
  }

  async run(signal: AbortSignal): Promise<void> {
    const watchers = new Map<string, GraphWatcher>();
    const tasks = new Set<Promise<void>>();
    let nextResync = 0;
    const refreshSync = (): void => {
      const current = this.registryRevision === this.registry.openApiV3Revision && watchers.size > 0;
      const overdue = performance.now() - this.syncTimeoutMs;
      this.fullySynced = current && [...watchers.values()].every((watcher) => watcher.synced);
      const synced = current && [...watchers.values()].every((watcher) => watcher.synced || watcher.unsyncedSince <= overdue);
      if (synced === this.synced) return;
      this.synced = synced;
      if (synced) this.enqueueAll();
    };
    try {
      while (!signal.aborted) {
        const revision = this.registry.openApiV3Revision;
        const resync = Date.now() >= nextResync;
        if (revision === this.registryRevision && !resync) {
          refreshSync();
          await waitForAbort(signal, 1_000);
          continue;
        }
        if (revision !== this.registryRevision) this.synced = false;
        this.registryRevision = revision;
        if (resync) nextResync = Date.now() + resyncIntervalMs;
        const resources = canonicalResources(this.registry.list());
        const wanted = new Map(resources.map((resource) => [storageKey(resource), resource]));
        for (const [key, watcher] of watchers) {
          const resource = wanted.get(key);
          if (resource === watcher.resource) continue;
          watcher.controller.abort();
          watchers.delete(key);
          this.graph.removeResource(watcher.resource);
        }
        for (const resource of resources) {
          const key = storageKey(resource);
          if (watchers.has(key)) continue;
          const watcher: GraphWatcher = { controller: new AbortController(), resource, synced: false, unsyncedSince: performance.now() };
          watchers.set(key, watcher);
          const lost = (): void => {
            if (watcher.synced) watcher.unsyncedSince = performance.now();
            watcher.synced = false;
            refreshSync();
          };
          const active = (): boolean => watchers.get(key) === watcher && !watcher.controller.signal.aborted;
          const task = runWatchLoop(this.store, {
            resource, includeInitialState: true, metadataFields: ownershipFields, metadataChangesOnly: true,
          }, watcher.controller.signal, {
            onInitial: (changes) => {
              if (!active()) return;
              this.graph.replace(resource, changes);
              watcher.synced = true;
              refreshSync();
            },
            onChange: (change) => {
              if (!active() || !relevantChange(change)) return;
              this.enqueue(this.graph.change(resource, change));
            },
            onReconnect: () => {
              if (active()) lost();
            },
            onError: (error) => {
              if (!active()) return;
              lost();
              console.error("garbage collector watch failed", error);
            },
          }).catch((error: unknown) => {
            if (!watcher.controller.signal.aborted) console.error("garbage collector watch stopped", error);
          }).finally(() => {
            tasks.delete(task);
          });
          tasks.add(task);
        }
        refreshSync();
        if (this.synced) this.enqueueAll();
        await waitForAbort(signal, 1_000);
      }
    } finally {
      this.stopping = true;
      this.synced = false;
      if (this.retryTimer !== undefined) clearTimeout(this.retryTimer);
      for (const watcher of watchers.values()) watcher.controller.abort();
      await Promise.all(tasks);
      await this.reconcilePromise;
    }
  }

  private graphIsCurrent(): boolean {
    return this.synced && this.registryRevision === this.registry.openApiV3Revision;
  }

  private enqueueAll(): void {
    const keys: string[] = [];
    for (const entry of this.graph.values()) {
      if (this.needsReconciliation(entry)) keys.push(entryKey(entry.resource, entry.object));
    }
    this.enqueue(keys);
  }

  private needsReconciliation(snapshot: StoredObject): boolean {
    const deleting = snapshot.object.metadata.deletionTimestamp !== undefined;
    if (deleting && (finalizers(snapshot.object).includes(orphanDependentsFinalizer) || isForegroundDeleting(snapshot.object))) return true;
    return references(snapshot.object).some((reference) => {
      const owner = this.graph.owner(reference, snapshot, this.registry);
      return owner === undefined || isForegroundDeleting(owner.object);
    });
  }

  private enqueue(keys: Iterable<string>): void {
    for (const key of keys) this.pending.add(key);
    if (!this.graphIsCurrent() || this.stopping || this.reconcilePromise !== undefined || this.pending.size === 0) return;
    const task = Promise.resolve().then(() => this.drain()).finally(() => {
      if (this.reconcilePromise === task) this.reconcilePromise = undefined;
      if (this.graphIsCurrent() && !this.stopping && this.pending.size > 0) this.enqueue([]);
    });
    this.reconcilePromise = task;
  }

  private async drain(): Promise<void> {
    await Promise.all(Array.from({ length: Math.min(workerCount, this.pending.size) }, () => this.work()));
  }

  private async work(): Promise<void> {
    let processed = 0;
    while (this.graphIsCurrent() && !this.stopping && this.pending.size > 0) {
      const key = this.pending.values().next().value;
      if (key === undefined) break;
      this.pending.delete(key);
      if (this.active.has(key)) {
        // The worker that holds this object repeats it, so that no object is handled twice at a time.
        this.repeated.add(key);
        continue;
      }
      this.active.add(key);
      try {
        const entry = this.graph.get(key);
        if (entry !== undefined) await this.reconcile(entry);
        this.retries.delete(key);
        this.backoff.forget(key);
      } catch (error) {
        if (!(error instanceof ApiError) || (error.reason !== "Conflict" && error.reason !== "NotFound")) {
          console.error("garbage collector reconciliation failed", error);
        }
        this.retry(key);
      } finally {
        this.active.delete(key);
        if (this.repeated.delete(key)) this.pending.add(key);
      }
      if (++processed % 100 === 0) await new Promise<void>((resolve) => setImmediate(resolve));
    }
  }

  private retry(key: string): void {
    this.retries.set(key, performance.now() + this.backoff.next(key));
    this.scheduleRetries();
  }

  private scheduleRetries(): void {
    if (this.retryTimer !== undefined || this.stopping || this.retries.size === 0) return;
    this.retryTimer = setTimeout(() => {
      this.retryTimer = undefined;
      const now = performance.now(), due: string[] = [];
      for (const [key, time] of this.retries) if (time <= now + 1) due.push(key);
      for (const key of due) this.retries.delete(key);
      this.enqueue(due);
      this.scheduleRetries();
    }, 1_000);
    this.retryTimer.unref();
  }

  private async reconcile(snapshot: StoredObject): Promise<void> {
    if (!this.needsReconciliation(snapshot)) return;

    const entry = await this.current(snapshot);
    if (entry === undefined || !this.graphIsCurrent()) return;
    if (entry.object.metadata.deletionTimestamp !== undefined && finalizers(entry.object).includes(orphanDependentsFinalizer)) {
      // A dependent that is not in the graph yet would keep its reference and be deleted later.
      if (!this.fullySynced) throw new Error("dependents cannot be orphaned until every resource is watched");
      for (const child of this.graph.children(entry)) {
        if (references(child.object).some((reference) => hasReferenceTo(reference, child, entry, this.registry))) {
          await this.removeOwnerReferences(child, entry);
        }
      }
      for (const child of this.graph.children(entry)) {
        const current = await this.current(child, ownershipProjection);
        if (current !== undefined && references(current.object).some((reference) => hasReferenceTo(reference, current, entry, this.registry))) {
          throw new Error("orphaned owner reference is still present");
        }
      }
      await this.removeFinalizer(entry, orphanDependentsFinalizer);
      return;
    }
    if (isForegroundDeleting(entry.object)) {
      for (const child of this.graph.children(entry)) {
        const current = await this.current(child);
        if (current === undefined) continue;
        const blocking = references(current.object).some((reference) =>
          reference.blockOwnerDeletion === true && hasReferenceTo(reference, current, entry, this.registry));
        if (!blocking) continue;
        if (this.hasOwnerPath(entry, current)) {
          const unblocked = references(current.object).map((reference) =>
            reference.blockOwnerDeletion === true && hasReferenceTo(reference, current, entry, this.registry)
              ? { ...reference, blockOwnerDeletion: false } : reference);
          await this.updateMetadata(current, unblocked, finalizers(current.object));
          continue;
        }
        const other = await this.otherOwnerState(current, entry);
        if (other === "solid") await this.removeOwnerReferences(current, entry);
        else if (other === "none" || other === "waiting") {
          const policy = this.dependentsOf(current).length > 0 ? "Foreground" : this.policyFromFinalizers(current.object);
          if (this.graphIsCurrent()) await this.deleteObject(current.resource, current.object, policy);
        }
      }
      for (const child of this.graph.children(entry)) {
        const current = await this.current(child, ownershipProjection);
        if (current !== undefined && references(current.object).some((reference) =>
          reference.blockOwnerDeletion === true && hasReferenceTo(reference, current, entry, this.registry))) return;
      }
      await this.removeFinalizer(entry, foregroundDeletionFinalizer);
    }

    const current = isForegroundDeleting(entry.object) ? await this.current(entry) : entry;
    if (current === undefined || !this.graphIsCurrent()) return;
    const refs = references(current.object);
    if (refs.length === 0) return;
    const resolutions = await Promise.all(refs.map((reference) => this.resolveCurrentOwner(reference, current)));
    if (!this.graphIsCurrent()) return;
    if (resolutions.some((resolution) => resolution.state === "solid" || resolution.state === "unknown")) {
      const removable = refs.filter((_reference, index) => {
        const state = resolutions[index]?.state;
        return state === "dangling" || state === "waiting";
      });
      if (removable.length > 0) await this.removeReferences(current, removable);
      return;
    }
    if (resolutions.some((resolution) => resolution.state === "dangling" || resolution.state === "waiting")) {
      const waiting = resolutions.some((resolution) => resolution.state === "waiting");
      const policy = waiting && this.dependentsOf(current).length > 0 ? "Foreground" : this.policyFromFinalizers(current.object);
      await this.deleteObject(current.resource, current.object, policy);
    }
  }

  private async otherOwnerState(dependent: StoredObject, ignoredOwner: StoredObject): Promise<OtherOwnerState> {
    let waiting = false, unknown = false;
    for (const reference of references(dependent.object)) {
      if (hasReferenceTo(reference, dependent, ignoredOwner, this.registry)) continue;
      const resolution = await this.resolveCurrentOwner(reference, dependent);
      if (resolution.state === "solid") return "solid";
      if (resolution.state === "unknown") unknown = true;
      if (resolution.state === "waiting") waiting = true;
    }
    return unknown ? "unknown" : waiting ? "waiting" : "none";
  }

  private dependentsOf(owner: StoredObject): StoredObject[] {
    return this.graph.children(owner).filter((child) =>
      references(child.object).some((reference) => hasReferenceTo(reference, child, owner, this.registry)));
  }

  private async resolveCurrentOwner(reference: OwnerReference, dependent: StoredObject): Promise<OwnerResolution> {
    const groupVersion = apiGroupAndVersion(reference.apiVersion);
    if (groupVersion === undefined) return { state: "unknown" };
    const resource = this.registry.getByKind(reference.kind, groupVersion.group, groupVersion.version);
    if (resource === undefined || resource.namespaced && !dependent.resource.namespaced) return { state: "unknown" };
    const namespace = resource.namespaced ? dependent.object.metadata.namespace : undefined;
    if (resource.namespaced && (typeof namespace !== "string" || namespace === "")) return { state: "unknown" };
    const object = await this.store.get(resource, namespace, reference.name, { projection: ownerStateProjection });
    if (object === undefined || object.metadata.uid !== reference.uid) return { state: "dangling" };
    return { state: isForegroundDeleting(object) ? "waiting" : "solid" };
  }

  private hasOwnerPath(start: StoredObject, target: StoredObject): boolean {
    const visited = new Set<string>(), pending = [start];
    while (pending.length > 0) {
      const entry = pending.pop()!;
      const key = entryKey(entry.resource, entry.object);
      if (visited.has(key)) continue;
      visited.add(key);
      for (const reference of references(entry.object)) {
        if (hasReferenceTo(reference, entry, target, this.registry)) return true;
        const owner = this.graph.owner(reference, entry, this.registry);
        if (owner !== undefined) pending.push(owner);
      }
    }
    return false;
  }

  private policyFromFinalizers(object: KubernetesObject): DeletionPropagationPolicy {
    if (finalizers(object).includes(orphanDependentsFinalizer)) return "Orphan";
    if (finalizers(object).includes(foregroundDeletionFinalizer)) return "Foreground";
    return "Background";
  }

  private async current(entry: StoredObject, projection?: StoreListProjection): Promise<StoredObject | undefined> {
    const name = entry.object.metadata.name;
    if (typeof name !== "string") return undefined;
    const namespace = entry.resource.namespaced ? entry.object.metadata.namespace : undefined;
    const object = await this.store.get(entry.resource, namespace, name, projection === undefined ? undefined : { projection });
    if (object === undefined || object.metadata.uid !== entry.object.metadata.uid) return undefined;
    return { resource: entry.resource, object };
  }

  private async removeOwnerReferences(dependent: StoredObject, owner: StoredObject): Promise<void> {
    const current = await this.current(dependent);
    if (current === undefined) return;
    const retained = references(current.object).filter((reference) => !hasReferenceTo(reference, current, owner, this.registry));
    if (retained.length !== references(current.object).length) await this.updateMetadata(current, retained, finalizers(current.object));
  }

  private async removeReferences(dependent: StoredObject, removable: OwnerReference[]): Promise<void> {
    const current = await this.current(dependent);
    if (current === undefined) return;
    const removableKeys = new Set(removable.map(ownerReferenceKey));
    const retained = references(current.object).filter((reference) => !removableKeys.has(ownerReferenceKey(reference)));
    if (retained.length !== references(current.object).length) await this.updateMetadata(current, retained, finalizers(current.object));
  }

  private async removeFinalizer(entry: StoredObject, target: string): Promise<void> {
    const current = await this.current(entry);
    if (current === undefined) return;
    const next = finalizers(current.object).filter((finalizer) => finalizer !== target);
    if (next.length !== finalizers(current.object).length) await this.updateMetadata(current, references(current.object), next);
  }

  private async updateMetadata(entry: StoredObject, ownerReferences: OwnerReference[], nextFinalizers: string[]): Promise<void> {
    if (!this.graphIsCurrent()) return;
    const updated = structuredClone(entry.object);
    if (ownerReferences.length === 0) delete updated.metadata.ownerReferences;
    else updated.metadata.ownerReferences = ownerReferences;
    if (nextFinalizers.length === 0) delete updated.metadata.finalizers;
    else updated.metadata.finalizers = nextFinalizers;
    await this.updateObject(entry.resource, updated);
    const current = await this.current(entry);
    if (current !== undefined && (!isDeepStrictEqual(references(current.object), ownerReferences) ||
      !isDeepStrictEqual(finalizers(current.object), nextFinalizers))) {
      throw new ApiError("Conflict", "ownership metadata changed concurrently");
    }
  }
}
