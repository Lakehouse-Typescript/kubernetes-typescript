import type { ResourceDefinition } from "../api/resources.js";
import type { KubernetesObject } from "../api/types.js";
import { ApiError } from "../api/errors.js";

export function parseStorageRevision(value: string): bigint {
  if (value.length > 20 || !/^\d+$/.test(value)) throw new ApiError("BadRequest", "resourceVersion must be an opaque version value");
  const revision = BigInt(value);
  if (revision > 9_223_372_036_854_775_807n) throw new ApiError("BadRequest", "resourceVersion is out of range");
  return revision;
}

export function compareListKeys(leftNamespace: string, leftName: string, rightNamespace: string, rightName: string): number {
  const key = (namespace: string, name: string): string => encodeURIComponent(namespace) + "/" + encodeURIComponent(name);
  return Buffer.compare(Buffer.from(key(leftNamespace, leftName)), Buffer.from(key(rightNamespace, rightName)));
}

export function compareListObjects(left: KubernetesObject, right: KubernetesObject): number {
  return compareListKeys(left.metadata.namespace ?? "", left.metadata.name ?? "", right.metadata.namespace ?? "", right.metadata.name ?? "");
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

export interface StoreListPageOptions {
  revision?: string;
  after?: { namespace: string; name: string };
  limit: number;
}

export interface StoreListPage extends StoreList {
  more: boolean;
  totalCount?: number;
}

export function validateListPage(resource: ResourceDefinition, namespace: string | undefined, options: StoreListPageOptions): void {
  if (!Number.isSafeInteger(options.limit) || options.limit < 1) throw new ApiError("BadRequest", "list page limit must be positive");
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
  namespace?: string;
  resourceVersion?: string;
  includeInitialState: boolean;
  allowBookmarks?: boolean;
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
  | { type: "update"; resource: ResourceDefinition; object: KubernetesObject; expectedResourceVersion: string }
  | { type: "delete"; resource: ResourceDefinition; object: KubernetesObject; expectedResourceVersion: string };

export interface StoreUpdateOptions {
  subresource?: string;
}

export interface StoreGetOptions {
  minimumRevision?: string;
  signal?: AbortSignal;
}

export interface ObjectStore {
  initialize?(): Promise<void>;
  close?(): Promise<void>;
  currentRevision(): Promise<string>;
  get(resource: ResourceDefinition, namespace: string | undefined, name: string, options?: StoreGetOptions): Promise<KubernetesObject | undefined>;
  list(resource: ResourceDefinition, namespace?: string): Promise<StoreList>;
  listAtRevision(resource: ResourceDefinition, namespace: string | undefined, revision: string): Promise<StoreList>;
  listPage(resource: ResourceDefinition, namespace: string | undefined, options: StoreListPageOptions): Promise<StoreListPage>;
  count?(resource: ResourceDefinition): Promise<number>;
  estimatedAverageObjectSize?(resource: ResourceDefinition): Promise<number>;
  create(resource: ResourceDefinition, object: KubernetesObject): Promise<KubernetesObject>;
  update(resource: ResourceDefinition, object: KubernetesObject, expectedResourceVersion?: string, options?: StoreUpdateOptions): Promise<KubernetesObject>;
  delete(resource: ResourceDefinition, namespace: string | undefined, name: string, expectedResourceVersion?: string): Promise<KubernetesObject>;
  transact(operations: StoreTransactionOperation[]): Promise<KubernetesObject[]>;
  watch(options: WatchOptions): Promise<WatchSubscription>;
}
