import type { ResourceDefinition } from "../api/resources.js";
import { isRecord, type KubernetesObject } from "../api/types.js";
import { ApiError } from "../api/errors.js";
import { isDeepStrictEqual } from "node:util";
import { clonePlainObject } from "../util/clone.js";

export function parseStorageRevision(value: string): bigint {
  if (value.length > 20 || !/^\d+$/.test(value)) throw new ApiError("BadRequest", "resourceVersion must be an opaque version value");
  const revision = BigInt(value);
  if (revision > 9_223_372_036_854_775_807n) throw new ApiError("BadRequest", "resourceVersion is out of range");
  return revision;
}

export function encodedListKey(namespace: string, name: string): string {
  return encodeURIComponent(namespace) + "/" + encodeURIComponent(name);
}

// Rebuild ordered indexes after a write burst instead of shifting large arrays repeatedly.
export const orderedIndexWriteLimit = 256;

export function compareListKeys(leftNamespace: string, leftName: string, rightNamespace: string, rightName: string): number {
  // Encoded components are ASCII, so string order matches UTF-8 byte order.
  const left = encodedListKey(leftNamespace, leftName);
  const right = encodedListKey(rightNamespace, rightName);
  return left < right ? -1 : left > right ? 1 : 0;
}

export function compareListObjects(left: KubernetesObject, right: KubernetesObject): number {
  return compareListKeys(left.metadata.namespace ?? "", left.metadata.name ?? "", right.metadata.namespace ?? "", right.metadata.name ?? "");
}

export function orderedListKeyIndex(keys: readonly string[], objects: ReadonlyMap<string, KubernetesObject>, object: KubernetesObject): number {
  return orderedKeyBound(keys, objects, encodedListKey(object.metadata.namespace ?? "", object.metadata.name ?? ""), false);
}

export function listPageStart(
  keys: readonly string[], objects: ReadonlyMap<string, KubernetesObject>, after: StoreListPageOptions["after"],
): number {
  return after === undefined ? 0 : orderedKeyBound(keys, objects, encodedListKey(after.namespace, after.name), true);
}

function orderedKeyBound(
  keys: readonly string[], objects: ReadonlyMap<string, KubernetesObject>, order: string, exclusive: boolean,
): number {
  let start = 0, end = keys.length;
  while (start < end) {
    const middle = Math.floor((start + end) / 2);
    const other = objects.get(keys[middle] ?? "");
    const otherOrder = other === undefined ? "" : encodedListKey(other.metadata.namespace ?? "", other.metadata.name ?? "");
    if (otherOrder < order || (exclusive && otherOrder === order)) start = middle + 1;
    else end = middle;
  }
  return start;
}

function sameStoredValue(left: unknown, right: unknown): boolean {
  if (left === right) return true;
  if (left === null || right === null || typeof left !== "object" || typeof right !== "object") return false;
  if (Array.isArray(left) || Array.isArray(right)) {
    if (!Array.isArray(left) || !Array.isArray(right) || left.length !== right.length) return false;
    for (let index = 0; index < left.length; index++) if (!sameStoredValue(left[index], right[index])) return false;
    return true;
  }
  return sameStoredFields(left as Record<string, unknown>, right as Record<string, unknown>);
}

function sameStoredFields(left: Record<string, unknown>, right: Record<string, unknown>, ignored?: string): boolean {
  for (const value of [left, right]) {
    const prototype = Object.getPrototypeOf(value) as unknown;
    // Values such as dates have no fields to compare. Treat them as changed.
    if (prototype !== Object.prototype && prototype !== null) return false;
  }
  let fields = 0;
  for (const key of Object.keys(left)) {
    if (key === ignored || left[key] === undefined) continue;
    fields++;
    if (!Object.hasOwn(right, key) || !sameStoredValue(left[key], right[key])) return false;
  }
  for (const key of Object.keys(right)) if (key !== ignored && right[key] !== undefined) fields--;
  return fields === 0;
}

// Compare the JSON two versions would be stored as. Field order and the
// resourceVersion, which storage assigns, do not make a version different.
export function storedObjectsEqual(left: KubernetesObject, right: KubernetesObject): boolean {
  if (left === right) return true;
  const { metadata: leftMetadata, ...leftFields } = left;
  const { metadata: rightMetadata, ...rightFields } = right;
  try {
    return sameStoredFields(leftMetadata, rightMetadata, "resourceVersion") && sameStoredFields(leftFields, rightFields);
  } catch (error) {
    // A cyclic value is never equal to stored JSON.
    if (error instanceof RangeError) return false;
    throw error;
  }
}

export type ChangeType = "ADDED" | "MODIFIED" | "DELETED";

export interface StoreChange {
  type: ChangeType;
  revision: string;
  object: KubernetesObject;
  previous?: KubernetesObject;
}

export interface StoreList {
  revision: string;
  items: KubernetesObject[];
}

export interface StoreListProjection {
  metadataFields: readonly string[];
  specFields?: readonly string[];
  statusFields?: readonly string[];
}

export const objectIdentityProjection: StoreListProjection = Object.freeze({
  metadataFields: Object.freeze(["name", "namespace", "uid", "resourceVersion"]),
});

export function projectStoreObject(object: KubernetesObject, projection: StoreListProjection): KubernetesObject {
  if (projection === objectIdentityProjection) {
    const metadata = object.metadata;
    const { name, namespace, uid, resourceVersion } = metadata;
    if (typeof object.apiVersion === "string" && typeof object.kind === "string" && typeof name === "string" &&
      typeof namespace === "string" && typeof uid === "string" && typeof resourceVersion === "string" &&
      Object.hasOwn(metadata, "name") && Object.hasOwn(metadata, "namespace") &&
      Object.hasOwn(metadata, "uid") && Object.hasOwn(metadata, "resourceVersion")) {
      return { apiVersion: object.apiVersion, kind: object.kind, metadata: { name, namespace, uid, resourceVersion } };
    }
  }
  let scalar = typeof object.apiVersion === "string" && typeof object.kind === "string";
  const fieldsFrom = (source: Record<string, unknown>, fields: readonly string[]): Record<string, unknown> => {
    const result: Record<string, unknown> = {};
    for (const field of fields) {
      if (!Object.hasOwn(source, field)) continue;
      const value = source[field];
      const type = typeof value;
      if (value !== null && (type === "object" || type === "function" || type === "symbol")) scalar = false;
      if (field === "__proto__") Object.defineProperty(result, field, { value, writable: true, enumerable: true, configurable: true });
      else result[field] = value;
    }
    return result;
  };
  const metadata = fieldsFrom(object.metadata, projection.metadataFields);
  const spec = isRecord(object.spec) ? object.spec : undefined;
  const status = isRecord(object.status) ? object.status : undefined;
  const projected = {
    apiVersion: object.apiVersion,
    kind: object.kind,
    metadata,
    ...(spec === undefined || projection.specFields === undefined ? {} : { spec: fieldsFrom(spec, projection.specFields) }),
    ...(status === undefined || projection.statusFields === undefined ? {} : { status: fieldsFrom(status, projection.statusFields) }),
  };
  // Scalar fields already belong to the new projection. Nested values need a deep copy.
  return scalar ? projected : clonePlainObject(projected);
}

export interface StoreListOptions {
  // Restrict Pod lists to Pods assigned to this node.
  podNodeName?: string;
  signal?: AbortSignal;
}

export interface StoreListPageOptions extends StoreListOptions {
  revision?: string;
  after?: { namespace: string; name: string };
  limit: number;
  // Optional hints. Stores may skip nonmatching objects. Callers still check the full selectors.
  exactName?: string;
  labelSelector?: string;
}

export interface StoreListSnapshotOptions extends StoreListPageOptions {
  // A store may return only apiVersion, kind and metadata for these pages.
  metadataOnly?: boolean;
}

export interface StoreListPage extends StoreList {
  more: boolean;
  totalCount?: number;
}

export interface StoreListSnapshot {
  revision: string;
  pages: AsyncIterable<KubernetesObject[]>;
}

export function validateListPage(resource: ResourceDefinition, namespace: string | undefined, options: StoreListPageOptions): void {
  if (!Number.isSafeInteger(options.limit) || options.limit < 1) throw new ApiError("BadRequest", "list page limit must be positive");
  validatePodNodeSelector(resource, options.podNodeName);
  const after = options.after;
  if (after === undefined) return;
  if (after.name === "" || after.name === "." || after.name === ".." || after.name.includes("\0") || after.name.includes("/") ||
    after.namespace.includes("\0") || after.namespace.includes("/") || after.namespace === "." || after.namespace === ".." ||
    (resource.namespaced ? after.namespace === "" || namespace !== undefined && after.namespace !== namespace : after.namespace !== "")) {
    throw new ApiError("BadRequest", "list page cursor does not match the resource scope");
  }
}

export interface WatchOptions {
  resource: ResourceDefinition;
  // Cancel opening the watch or reading its initial snapshot.
  signal?: AbortSignal;
  namespace?: string;
  resourceVersion?: string;
  includeInitialState: boolean;
  allowBookmarks?: boolean;
  // Request a bookmark after each complete upstream batch when supported.
  bookmarkCompleteRevisions?: boolean;
  // Project each object and its previous version to these metadata fields.
  metadataFields?: readonly string[];
  // Skip modifications that leave the projected metadata unchanged.
  metadataChangesOnly?: boolean;
  // Project caller-owned initial objects as the snapshot is read. Live events retain their full shape.
  projectInitialObject?: (object: KubernetesObject) => KubernetesObject;
  // Project or filter live changes before queuing. Preserve node membership changes for scoped watches.
  // The function must leave its input unchanged and must not retain it.
  projectLiveChange?: (change: StoreChange, podNodeName?: string) => Pick<StoreChange, "object" | "previous"> | undefined;
  // Set when the projection returns independently owned objects.
  projectedObjectsOwned?: boolean;
  // Deliver live changes without copying them. Watches of one resource then receive the same
  // object for a change, so its encoding can be reused. The consumer must not modify them.
  sharedEvents?: boolean;
  // Optional storage hint for metadata.name equality. Callers still check their full selectors.
  exactName?: string;
  // Limit Pod snapshots and changes to this node. Changes include both versions
  // when a Pod moves into or out of the selected node.
  podNodeName?: string;
}

export function isCorePodResource(resource: ResourceDefinition): boolean {
  return resource.group === "" && resource.kind === "Pod" && resource.plural === "pods" &&
    resource.customResourceDefinition === undefined;
}

export function podNodeNameFor(object: KubernetesObject): string {
  const spec = isRecord(object.spec) ? object.spec : undefined;
  const value = spec !== undefined && Object.hasOwn(spec, "nodeName") ? spec.nodeName : undefined;
  return typeof value === "string" || typeof value === "number" || typeof value === "boolean" ? String(value) : "";
}

interface NodePodKeys {
  members: Set<string>;
  ordered?: string[];
  namespaces?: Map<string, string[]>;
}

// Cache keys only. Status and label updates replace the stored object without
// changing the order. A move invalidates just the two affected nodes.
export class PodNodeIndex {
  private readonly nodes = new Map<string, NodePodKeys>();

  constructor(private readonly objects: ReadonlyMap<string, KubernetesObject>) {
    for (const [key, object] of objects) this.update(key, undefined, object);
  }

  update(key: string, previous: KubernetesObject | undefined, current: KubernetesObject | undefined): void {
    const oldNode = previous === undefined ? undefined : podNodeNameFor(previous);
    const newNode = current === undefined ? undefined : podNodeNameFor(current);
    if (oldNode === newNode) return;
    if (oldNode !== undefined) {
      const group = this.nodes.get(oldNode)!;
      group.members.delete(key);
      group.ordered = undefined;
      group.namespaces = undefined;
      if (group.members.size === 0) this.nodes.delete(oldNode);
    }
    if (newNode !== undefined) {
      let group = this.nodes.get(newNode);
      if (group === undefined) {
        group = { members: new Set() };
        this.nodes.set(newNode, group);
      }
      group.members.add(key);
      group.ordered = undefined;
      group.namespaces = undefined;
    }
  }

  keys(nodeName: string, namespace?: string): readonly string[] {
    const group = this.nodes.get(nodeName);
    if (group === undefined) return [];
    if (group.ordered === undefined) {
      group.ordered = Array.from(group.members, key => {
        const { metadata } = this.objects.get(key)!;
        return { key, order: encodedListKey(metadata.namespace ?? "", metadata.name ?? "") };
      }).sort((a, b) => a.order < b.order ? -1 : a.order > b.order ? 1 : 0).map(entry => entry.key);
    }
    if (namespace === undefined) return group.ordered;
    if (group.namespaces === undefined) {
      // Keys sort by encoded namespace first, so equal endpoints imply a single scope.
      const first = this.objects.get(group.ordered[0]!)!.metadata.namespace;
      const last = this.objects.get(group.ordered.at(-1)!)!.metadata.namespace;
      if (first === last) return namespace === first ? group.ordered : [];
      group.namespaces = new Map();
      for (const key of group.ordered) {
        const scope = this.objects.get(key)!.metadata.namespace ?? "";
        const keys = group.namespaces.get(scope);
        if (keys === undefined) group.namespaces.set(scope, [key]);
        else keys.push(key);
      }
    }
    return group.namespaces.get(namespace) ?? [];
  }
}

export function validatePodNodeSelector(resource: ResourceDefinition, nodeName: string | undefined): void {
  if (nodeName !== undefined && (!isCorePodResource(resource) || typeof nodeName !== "string")) {
    throw new ApiError("BadRequest", "a Pod node selector requires a core Pod resource and a string node name");
  }
}

export function watchMatchesPodNode(change: StoreChange, nodeName: string | undefined): boolean {
  return nodeName === undefined || podNodeNameFor(change.object) === nodeName ||
    (change.previous !== undefined && podNodeNameFor(change.previous) === nodeName);
}

export function projectObjectMetadata(object: KubernetesObject, fields: readonly string[]): KubernetesObject {
  return projectStoreObject(object, { metadataFields: fields });
}

export function watchMetadataChanged(change: StoreChange, fields: readonly string[] | undefined): boolean {
  return fields === undefined || change.type !== "MODIFIED" || change.previous === undefined ||
    fields.some((field) => !isDeepStrictEqual(change.object.metadata[field], change.previous?.metadata[field]));
}

/** @internal */
export class WatchProjectionError extends Error {
  constructor(cause: unknown) { super("watch projection failed", { cause }); }
}

export function validateWatchProjection(options: WatchOptions): void {
  if (options.projectLiveChange !== undefined && (options.metadataFields !== undefined || options.metadataChangesOnly)) {
    throw new ApiError("BadRequest", "live object projection cannot be combined with metadata projection");
  }
  if (options.projectedObjectsOwned && options.projectLiveChange === undefined) {
    throw new ApiError("BadRequest", "owned objects require a live change projection");
  }
}

export function projectWatchChange(
  change: StoreChange, project: NonNullable<WatchOptions["projectLiveChange"]>, objectsOwned: boolean, podNodeName?: string,
): StoreChange | undefined {
  try {
    const projected = project(change, podNodeName);
    if (projected === undefined) return undefined;
    const { object, previous } = projected;
    return { type: change.type, revision: change.revision, object: objectsOwned ? object : clonePlainObject(object),
      ...(previous === undefined ? {} : { previous: objectsOwned ? previous : clonePlainObject(previous) }) };
  } catch (error) { throw new WatchProjectionError(error); }
}

export interface StoreBookmark {
  type: "BOOKMARK";
  revision: string;
}

export type StoreWatchEvent = StoreChange | StoreBookmark;

export interface WatchSubscription {
  initial: StoreChange[];
  resourceVersion: string;
  events: AsyncIterable<StoreWatchEvent>;
  close(): void;
}

export type StoreTransactionOperation =
  | { type: "create"; resource: ResourceDefinition; object: KubernetesObject }
  | {
    type: "update"; resource: ResourceDefinition; object: KubernetesObject; expectedResourceVersion: string;
    // The stored version this update replaces, as read from this store. See StoreUpdateOptions.
    previous?: KubernetesObject;
  }
  | { type: "delete"; resource: ResourceDefinition; object: KubernetesObject; expectedResourceVersion: string };

export interface StoreUpdateOptions {
  subresource?: string;
  // The stored version this update replaces, as read from this store. An update that changes
  // nothing is then recognized without an extra read. The store confirms the stored value
  // before it skips a write, so an outdated hint only costs a round trip.
  previous?: KubernetesObject;
}

export interface StoreGetOptions {
  minimumRevision?: string;
  signal?: AbortSignal;
  // Return an independent object containing only the requested fields.
  projection?: StoreListProjection;
}

export interface ObjectStore {
  // Backends can opt into bounded transactions for initial RBAC creation.
  readonly preferredBootstrapBatchSize?: number;
  // Returned objects and watch events belong to the caller and may be mutated.
  initialize?(): Promise<void>;
  close?(): Promise<void>;
  currentRevision(signal?: AbortSignal): Promise<string>;
  get(resource: ResourceDefinition, namespace: string | undefined, name: string, options?: StoreGetOptions): Promise<KubernetesObject | undefined>;
  // Return an independent copy of an exact local version, or undefined on a cache miss.
  getCachedVersion?(resource: ResourceDefinition, namespace: string | undefined, name: string, version: string): KubernetesObject | undefined;
  // Changes whenever the local list changes or is rebuilt. Undefined means no local list is available.
  getCachedCollectionVersion?(resource: ResourceDefinition): symbol | undefined;
  // Projected lists contain only the selected fields.
  list(resource: ResourceDefinition, namespace?: string, projection?: StoreListProjection, options?: StoreListOptions): Promise<StoreList>;
  listAtRevision(resource: ResourceDefinition, namespace: string | undefined, revision: string, options?: StoreListOptions): Promise<StoreList>;
  listPage(resource: ResourceDefinition, namespace: string | undefined, options: StoreListPageOptions): Promise<StoreListPage>;
  // Open a stable snapshot whose caller-owned objects are copied a page at a time.
  openListSnapshot?(resource: ResourceDefinition, namespace: string | undefined, options: StoreListSnapshotOptions): Promise<StoreListSnapshot>;
  count?(resource: ResourceDefinition): Promise<number>;
  estimatedAverageObjectSize?(resource: ResourceDefinition): Promise<number>;
  create(resource: ResourceDefinition, object: KubernetesObject): Promise<KubernetesObject>;
  // An update that changes nothing returns the stored version without a new revision or watch event.
  // It still writes when the stored value uses an outdated encryption key.
  update(resource: ResourceDefinition, object: KubernetesObject, expectedResourceVersion?: string, options?: StoreUpdateOptions): Promise<KubernetesObject>;
  delete(resource: ResourceDefinition, namespace: string | undefined, name: string, expectedResourceVersion?: string): Promise<KubernetesObject>;
  transact(operations: StoreTransactionOperation[]): Promise<KubernetesObject[]>;
  watch(options: WatchOptions): Promise<WatchSubscription>;
}
