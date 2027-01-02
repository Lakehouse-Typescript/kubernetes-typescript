/// <reference lib="esnext.disposable" preserve="true" />
import { ApiError, notFound, objectModified, resourceExpired, tooLargeResourceVersion } from "../api/errors.js";
import type { ResourceDefinition } from "../api/resources.js";
import { storageKeyGroup, storageKeyVersion } from "./resource-key.js";
import { cloneObject, isKubernetesObject, type KubernetesObject } from "../api/types.js";
import { cloneStoredObject, markDecodedObject } from "./clone-stored-object.js";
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
  StoreWatchEvent,
  WatchOptions,
  WatchSubscription,
} from "./object-store.js";
import { compareListKeys, compareListObjects, encodedListKey, parseStorageRevision, podNodeNameFor, projectObjectMetadata, projectStoreObject, projectWatchChange, storedObjectsEqual, validateListPage, validatePodNodeSelector, validateWatchProjection, watchMatchesPodNode, watchMetadataChanged, WatchProjectionError } from "./object-store.js";
import type { StorageValueTransformer } from "./storage-encryption.js";
import { EtcdEndpointPool } from "./etcd-endpoints.js";
import { EtcdHttpTransport, etcdRequestFailure, type EtcdTlsFiles } from "./etcd-http-transport.js";
import { eventTtlSeconds as validateEventTtlSeconds, isExpiringEvent } from "./event-ttl.js";
import { clonePageObject, objectSizeSampleLimit, rememberObjectByteSize } from "./object-size.js";
import { EtcdCompactor } from "./etcd-compactor.js";
import { createWatchQueue } from "./watch-queue.js";
import { ResourceWatchHub } from "./resource-watch-hub.js";
import { waitForAbort } from "./watch-loop.js";

interface EtcdHeader {
  revision?: string;
}

interface EtcdKeyValue {
  key?: string;
  value?: string;
  create_revision?: string;
  mod_revision?: string;
}

interface EtcdRangeResponse {
  header?: EtcdHeader;
  kvs?: EtcdKeyValue[];
  more?: boolean;
  count?: string;
}

interface EtcdWatchEvent {
  type?: "PUT" | "DELETE";
  kv?: EtcdKeyValue;
  prev_kv?: EtcdKeyValue;
}

interface EtcdWatchResponse {
  header?: EtcdHeader;
  created?: boolean;
  canceled?: boolean;
  // More events of the same revision follow in the next response.
  fragment?: boolean;
  compact_revision?: string;
  cancel_reason?: string;
  events?: EtcdWatchEvent[];
}

interface EtcdTransactionResponse {
  header?: EtcdHeader;
  succeeded?: boolean;
  responses?: Array<{ response_range?: EtcdRangeResponse }>;
}

interface StorageWrite {
  type: StoreTransactionOperation["type"];
  resource: ResourceDefinition;
  namespace: string | undefined;
  name: string;
  key: string;
  object: KubernetesObject;
  // The mod revision an update or deletion replaces.
  expected?: string;
  // The value to store. Deletions and unchanged updates have none.
  encoded?: string;
  // The stored version of an update that changes nothing.
  unchanged?: KubernetesObject;
}

type WriteOutcome = { state: "applied"; revision: string } | { state: "rejected" | "pending" | "unknown" };

// The events already delivered from the newest revision. A reconnect replays that revision from its start.
interface WatchPosition {
  revision: bigint;
  delivered: number;
  seen: number;
  // Consecutive attempts that could not read the next event.
  failures: number;
}

const maxCachedWatchValueLength = 64 * 1024;
const maxCachedWatchValues = 1_024;
const maxCachedWatchLength = 4 * 1024 * 1024;

// An event repeats the previous value of its object. Reuse the version decoded for the event before it.
export class WatchDecodeCache {
  private readonly values = new Map<string, { revision: string; object: KubernetesObject; length: number }>();
  private length = 0;

  get({ key, mod_revision: modRevision }: EtcdKeyValue): KubernetesObject | undefined {
    const cached = key === undefined ? undefined : this.values.get(key);
    return cached !== undefined && cached.revision === modRevision ? cached.object : undefined;
  }

  set({ key, mod_revision: modRevision, value }: EtcdKeyValue, object: KubernetesObject): void {
    this.delete(key);
    if (key === undefined || modRevision === undefined || value === undefined || value.length > maxCachedWatchValueLength) return;
    this.values.set(key, { revision: modRevision, object, length: value.length });
    this.length += value.length;
    while (this.values.size > maxCachedWatchValues || this.length > maxCachedWatchLength) this.delete(this.values.keys().next().value);
  }

  delete(key: string | undefined): void {
    const cached = key === undefined ? undefined : this.values.get(key);
    if (key === undefined || cached === undefined) return;
    this.values.delete(key);
    this.length -= cached.length;
  }
}

interface WatchEventSink {
  push(event: StoreWatchEvent): boolean;
  completeRevision?(revision: string): boolean;
}

interface PodSnapshotOptions {
  projection?: StoreListProjection;
  limit?: number;
  after?: StoreListPageOptions["after"];
  revision?: string;
  signal?: AbortSignal;
}

interface PodSnapshotRequest extends Pick<PodSnapshotOptions, "projection" | "limit" | "after"> {
  node: string;
  more: boolean;
  items: KubernetesObject[];
  resolve: (snapshot: StoreListPage) => void;
  reject: (error: unknown) => void;
}

interface PodSnapshotBatch {
  resource: ResourceDefinition;
  namespace?: string;
  revision?: string;
  requests: Set<PodSnapshotRequest>;
  remaining: number;
  controller: AbortController;
  scheduled?: NodeJS.Immediate;
}

export interface EtcdV3ObjectStoreOptions {
  endpoints?: string[];
  prefix?: string;
  authorization?: string;
  requestTimeoutMs?: number;
  transformer?: StorageValueTransformer;
  tls?: EtcdTlsFiles;
  eventTtlSeconds?: number;
  compactionIntervalMs?: number;
  // How often an endpoint with open watches is checked while it serves no other requests.
  watchProbeIntervalMs?: number;
  watchProbeTimeoutMs?: number;
}

class MissingEtcdLeaseError extends Error {}

// The connection failed after a write was sent, so etcd may or may not have applied it.
class UnknownWriteOutcomeError extends Error {}

const connectTimeoutMs = 5_000;
const outcomeTimeoutMs = 10_000;
const maxWriteAttempts = 3;
const maxDeleteAttempts = 16;
// etcd reports progress on idle watches every ten minutes. Replace a stream that misses it.
const watchIdleTimeoutMs = 15 * 60 * 1_000;
// Retry a value that cannot be read for about three seconds, then report it to the watch client.
const maxUnreadableWatchAttempts = 6;
const watchHeadersTimeoutMs = 10_000;
const maxSharedReplayRevisions = 2_000n;

type EventLease = { id: string; expiresAt: number; uses: number };
const storageRangePageSize = 1_000;

function encodeBytes(value: string | Buffer): string {
  return Buffer.from(value).toString("base64");
}

function decodeBytes(value: string): string {
  return Buffer.from(value, "base64").toString("utf8");
}

function decodeBytesBuffer(value: string): Buffer {
  return Buffer.from(value, "base64");
}

function prefixRangeEnd(prefix: string): string {
  const bytes = Buffer.from(prefix, "utf8");
  for (let index = bytes.length - 1; index >= 0; index -= 1) {
    const byte = bytes[index];
    if (byte === undefined || byte === 0xff) continue;
    bytes[index] = byte + 1;
    return bytes.subarray(0, index + 1).toString("base64");
  }
  return Buffer.from([0]).toString("base64");
}

function safeSegment(value: string): string {
  return encodeURIComponent(value);
}

function revision(value: string | undefined, fallback = "0"): string {
  return value === undefined || value === "" ? fallback : value;
}

function parseErrorText(text: string): string {
  try {
    const parsed = JSON.parse(text) as { message?: unknown; error?: unknown };
    if (typeof parsed.message === "string") return parsed.message;
    if (typeof parsed.error === "string") return parsed.error;
  } catch {
    // The gateway can return plain text while starting or shutting down.
  }
  return text || "etcd returned an empty error response";
}

function mapEtcdError(message: string, status = 503): ApiError {
  if (/compacted|required revision has been compacted/i.test(message)) {
    return resourceExpired("requested resourceVersion is older than etcd watch history");
  }
  if (/future revision/i.test(message)) {
    return new ApiError("Timeout", "resourceVersion is not available", {}, 504);
  }
  if (/request is too large|message larger than max/i.test(message)) {
    return new ApiError("RequestEntityTooLarge", "the object is too large to store: " + message);
  }
  if (/no space|database space exceeded/i.test(message)) {
    return new EtcdStorageQuotaError();
  }
  if (/too many operations/i.test(message)) {
    return new ApiError("ServiceUnavailable", "etcd cannot accept the request", {}, status);
  }
  if (/permission denied|authentication failed|unauthenticated/i.test(message)) {
    return new ApiError("Forbidden", "etcd rejected the storage credentials", {}, 503);
  }
  return new ApiError("ServiceUnavailable", "etcd request failed: " + message, {}, status);
}

// Whether an error response shows that etcd did not apply the request. Timeouts, leader
// changes and shutdowns can interrupt a proposal that is committed afterward.
function rejectedByEtcd(message: string, status: number): boolean {
  return status < 500 && status !== 408 && status !== 499 || /no leader|no space|space exceeded/i.test(message);
}

function watchOverflow(): ApiError {
  return new ApiError("Gone", "watch consumer fell behind; reconnect and relist the resource");
}

class EtcdStorageQuotaError extends ApiError {
  constructor() { super("ServiceUnavailable", "etcd storage quota exceeded"); }
}

function alreadyExists({ resource, name }: StorageWrite): ApiError {
  return new ApiError("AlreadyExists", resource.kind + " " + name + " already exists", { name, kind: resource.kind });
}

function storageRevision(value: string | undefined, resource: ResourceDefinition, name: string): string {
  // etcd treats MOD=0 as a match for an absent key. Only creates may match absence.
  if (typeof value === "string") {
    try {
      const parsed = parseStorageRevision(value);
      if (parsed > 0n) return parsed.toString();
    } catch (error) {
      if (!(error instanceof ApiError)) throw error;
    }
  }
  throw new ApiError("Conflict", "metadata.resourceVersion must be a positive etcd revision", { name, kind: resource.kind });
}

function storedVersion(object: KubernetesObject, resourceVersion: string): KubernetesObject {
  const stored = cloneObject(object);
  stored.metadata.resourceVersion = resourceVersion;
  return stored;
}

function precondition(write: StorageWrite): Record<string, unknown> {
  return write.type === "create"
    ? { key: encodeBytes(write.key), target: "CREATE", create_revision: "0", result: "EQUAL" }
    : { key: encodeBytes(write.key), target: "MOD", mod_revision: write.expected, result: "EQUAL" };
}

export class EtcdV3ObjectStore implements ObjectStore {
  readonly preferredBootstrapBatchSize = 32;
  private readonly endpoints: string[];
  private readonly prefix: string;
  private readonly authorization: string | undefined;
  private readonly requestTimeoutMs: number;
  private readonly transformer: StorageValueTransformer | undefined;
  private readonly transport: EtcdHttpTransport;
  private readonly eventTtlSeconds: number;
  private readonly compactor: EtcdCompactor;
  private readonly resourceWatches = new Map<string, ResourceWatchHub>();
  private readonly directWatches = new Set<() => void>();
  private readonly podSnapshotBatches = new Map<string, PodSnapshotBatch>();
  private eventLease: EventLease | undefined;
  private eventLeaseQueue: Promise<void> = Promise.resolve();
  private readonly pool: EtcdEndpointPool;
  private initialized = false;
  private closed = false;
  private lastWatchErrorLoggedAt = Number.NEGATIVE_INFINITY;

  constructor(options: EtcdV3ObjectStoreOptions = {}) {
    const endpoints = options.endpoints ?? ["http://127.0.0.1:2379"];
    this.endpoints = endpoints.map((endpoint) => endpoint.replace(/\/+$/, ""));
    if (this.endpoints.length === 0 || this.endpoints.some((endpoint) => endpoint === "")) {
      throw new Error("at least one etcd endpoint is required");
    }
    this.prefix = (options.prefix ?? "/kubernetes-typescript/registry").replace(/\/+$/, "");
    if (this.prefix === "") throw new Error("etcd storage prefix must not be empty");
    this.authorization = options.authorization;
    this.requestTimeoutMs = options.requestTimeoutMs ?? 30_000;
    if (!Number.isSafeInteger(this.requestTimeoutMs) || this.requestTimeoutMs <= 0 || this.requestTimeoutMs > 2_147_483_647) {
      throw new Error("etcd request timeout must be a positive timer interval in milliseconds");
    }
    this.transformer = options.transformer;
    this.eventTtlSeconds = validateEventTtlSeconds(options.eventTtlSeconds);
    this.transport = new EtcdHttpTransport(this.endpoints, options.tls);
    this.pool = new EtcdEndpointPool(this.endpoints, {
      probe: (endpoint, signal) => this.probe(endpoint, signal),
      probeIntervalMs: options.watchProbeIntervalMs ?? 30_000, probeTimeoutMs: options.watchProbeTimeoutMs ?? 10_000,
    });
    this.compactor = new EtcdCompactor((path, body, signal) => this.request(path, body, signal), options.compactionIntervalMs);
  }

  async initialize(): Promise<void> {
    if (this.initialized) return;
    await this.transformer?.initialize?.();
    if (this.transformer !== undefined) await this.migrateStoredObjects();
    this.initialized = true;
    this.compactor.start();
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    for (const batch of this.podSnapshotBatches.values()) {
      if (batch.scheduled !== undefined) clearImmediate(batch.scheduled);
      for (const request of batch.requests) request.reject(new ApiError("ServiceUnavailable", "storage is closing"));
    }
    this.podSnapshotBatches.clear();
    for (const hub of this.resourceWatches.values()) hub.close();
    for (const close of this.directWatches) close();
    this.pool.close();
    await this.compactor.close();
    await this.transport.close();
    await this.transformer?.close?.();
  }

  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }

  async currentRevision(signal?: AbortSignal): Promise<string> {
    const key = this.prefix + "/";
    const response = await this.request<EtcdRangeResponse>("/v3/kv/range", {
      key: encodeBytes(key),
      range_end: prefixRangeEnd(key),
      limit: "1",
      keys_only: true,
    }, signal);
    return revision(response.header?.revision);
  }

  async get(
    resource: ResourceDefinition,
    namespace: string | undefined,
    name: string,
    options?: StoreGetOptions,
  ): Promise<KubernetesObject | undefined> {
    const minimum = options?.minimumRevision === undefined ? undefined : parseStorageRevision(options.minimumRevision);
    const response = await this.request<EtcdRangeResponse>("/v3/kv/range", {
      key: encodeBytes(this.objectKey(resource, namespace, name)),
    }, options?.signal);
    if (minimum !== undefined) {
      const current = parseStorageRevision(revision(response.header?.revision));
      if (minimum > current) throw tooLargeResourceVersion(minimum, current);
    }
    const keyValue = response.kvs?.[0];
    if (keyValue === undefined) return undefined;
    const object = await this.decodeObject(keyValue);
    return options?.projection === undefined ? object : projectStoreObject(object, options.projection);
  }

  async list(resource: ResourceDefinition, namespace?: string, projection?: StoreListProjection, options?: StoreListOptions): Promise<StoreList> {
    options?.signal?.throwIfAborted();
    validatePodNodeSelector(resource, options?.podNodeName);
    if (options?.podNodeName !== undefined) {
      const { revision, items } = await this.podSnapshot(resource, namespace, options.podNodeName, { projection, signal: options.signal });
      return { revision, items };
    }
    return this.listRange(resource, namespace, undefined, projection, options?.signal);
  }

  async listAtRevision(resource: ResourceDefinition, namespace: string | undefined, revision: string, options?: StoreListOptions): Promise<StoreList> {
    options?.signal?.throwIfAborted();
    validatePodNodeSelector(resource, options?.podNodeName);
    const requested = parseStorageRevision(revision);
    if (requested === 0n) throw new ApiError("BadRequest", "an exact resourceVersion must be greater than zero");
    if (options?.podNodeName !== undefined) {
      const { revision: snapshotRevision, items } = await this.podSnapshot(resource, namespace, options.podNodeName, {
        revision: requested.toString(), signal: options.signal,
      });
      return { revision: snapshotRevision, items };
    }
    return this.listRange(resource, namespace, requested.toString(), undefined, options?.signal);
  }

  async listPage(resource: ResourceDefinition, namespace: string | undefined, options: StoreListPageOptions): Promise<StoreListPage> {
    options.signal?.throwIfAborted();
    validateListPage(resource, namespace, options);
    const requested = options.revision === undefined ? undefined : parseStorageRevision(options.revision);
    if (requested === 0n) throw new ApiError("BadRequest", "an exact resourceVersion must be greater than zero");
    // A single-key range still returns the list revision on a miss and honors exact historical reads.
    if (options.exactName !== undefined && (!resource.namespaced || namespace !== undefined) && options.after === undefined) {
      const response = await this.listRangeRequest({
        key: encodeBytes(this.objectKey(resource, namespace, options.exactName)),
        ...(requested === undefined ? {} : { revision: requested.toString() }),
      }, requested?.toString(), options.signal);
      const value = response.kvs?.[0];
      const object = value === undefined ? undefined : await this.decodeObject(value, true);
      const items = object !== undefined && (options.podNodeName === undefined || podNodeNameFor(object) === options.podNodeName)
        ? [object] : [];
      return { revision: requested?.toString() ?? revision(response.header?.revision), items, more: false, totalCount: items.length };
    }
    if (options.podNodeName !== undefined) {
      return this.podSnapshot(resource, namespace, options.podNodeName, {
        revision: requested?.toString(), limit: options.limit, after: options.after, signal: options.signal,
      });
    }
    const prefix = this.collectionPrefix(resource, namespace);
    let start = prefix;
    if (options.after !== undefined) {
      const { name, namespace: lastNamespace } = options.after;
      const relative = resource.namespaced ? (namespace === undefined ? safeSegment(lastNamespace) + "/" : "") : "_cluster/";
      start += relative + safeSegment(name) + "\0";
    }
    const response = await this.listRangeRequest({
      key: encodeBytes(start), range_end: prefixRangeEnd(prefix), limit: String(options.limit),
      sort_order: "ASCEND", sort_target: "KEY",
      ...(requested === undefined ? {} : { revision: requested.toString() }),
    }, requested?.toString(), options.signal);
    const items = await Promise.all((response.kvs ?? []).map((keyValue) => this.decodeObject(keyValue, true)));
    items.sort(compareListObjects);
    const count = response.count === undefined ? undefined : Number(response.count);
    return {
      revision: requested?.toString() ?? revision(response.header?.revision), items, more: response.more === true,
      ...(count === undefined || !Number.isSafeInteger(count) || count < 0 ? {} : { totalCount: count }),
    };
  }

  private async listRange(
    resource: ResourceDefinition, namespace?: string, requested?: string, projection?: StoreListProjection, signal?: AbortSignal,
  ): Promise<StoreList> {
    // A current read can start again if compaction removes its snapshot while
    // pages are being fetched. Exact historical reads retain their requested revision.
    for (let attempt = 0; ; attempt++) {
      try {
        return await this.readRange(resource, namespace, requested, projection, signal);
      } catch (error) {
        if (requested !== undefined || attempt > 0 || !(error instanceof ApiError) || error.reason !== "Gone") throw error;
      }
    }
  }

  private async readRange(
    resource: ResourceDefinition, namespace?: string, requested?: string, projection?: StoreListProjection, signal?: AbortSignal,
  ): Promise<StoreList> {
    const prefix = this.collectionPrefix(resource, namespace);
    const rangeEnd = prefixRangeEnd(prefix);
    const items: KubernetesObject[] = [];
    const entries: Array<{ order: string; object: KubernetesObject }> = [];
    let snapshotRevision = requested;
    const read = (key: string): Promise<EtcdRangeResponse> => {
      const page = this.listRangeRequest({
        key, range_end: rangeEnd, limit: String(storageRangePageSize), sort_order: "ASCEND", sort_target: "KEY",
        ...(snapshotRevision === undefined ? {} : { revision: snapshotRevision }),
      }, snapshotRevision, signal);
      // Decoding the page before it may fail first.
      page.catch(() => undefined);
      return page;
    };
    let next: Promise<EtcdRangeResponse> | undefined = read(encodeBytes(prefix));
    while (next !== undefined) {
      const response: EtcdRangeResponse = await next;
      next = undefined;
      snapshotRevision ??= revision(response.header?.revision);
      const values = response.kvs ?? [];
      if (response.more) {
        const lastKey = values.at(-1)?.key;
        if (lastKey === undefined || snapshotRevision === "0") throw mapEtcdError("etcd returned an incomplete list page");
        // Use the stored key so pagination remains correct even if metadata differs.
        // etcd reads the next page while this one is decoded.
        next = read(Buffer.concat([decodeBytesBuffer(lastKey), Buffer.from([0])]).toString("base64"));
      }
      const objects = await Promise.all(values.map((value) => this.decodeObject(value)));
      for (const object of objects) {
        if (projection === undefined) items.push(object);
        else entries.push({ order: encodedListKey(object.metadata.namespace ?? "", object.metadata.name ?? ""),
          object: projectStoreObject(object, projection) });
      }
    }
    snapshotRevision ??= "0";
    if (projection !== undefined) {
      entries.sort((left, right) => left.order < right.order ? -1 : left.order > right.order ? 1 : 0);
      return { revision: snapshotRevision, items: entries.map((entry) => entry.object) };
    }
    items.sort(compareListObjects);
    return { revision: snapshotRevision, items };
  }

  private async listRangeRequest(body: Record<string, unknown>, requested?: string, signal?: AbortSignal): Promise<EtcdRangeResponse> {
    try {
      return await this.request<EtcdRangeResponse>("/v3/kv/range", body, signal);
    } catch (error) {
      if (requested === undefined || !(error instanceof ApiError) || error.reason !== "Timeout" ||
        error.message !== "resourceVersion is not available") throw error;
      throw tooLargeResourceVersion(parseStorageRevision(requested), parseStorageRevision(await this.currentRevision(signal)));
    }
  }

  async count(resource: ResourceDefinition): Promise<number> {
    const prefix = this.collectionPrefix(resource);
    const response = await this.request<EtcdRangeResponse>("/v3/kv/range", {
      key: encodeBytes(prefix),
      range_end: prefixRangeEnd(prefix),
      count_only: true,
      serializable: true,
    });
    const count = Number(response.count ?? 0);
    return Number.isSafeInteger(count) && count >= 0 ? count : Number.MAX_SAFE_INTEGER;
  }

  async estimatedAverageObjectSize(resource: ResourceDefinition): Promise<number> {
    const prefix = this.collectionPrefix(resource);
    const response = await this.request<EtcdRangeResponse>("/v3/kv/range", {
      key: encodeBytes(prefix),
      range_end: prefixRangeEnd(prefix),
      limit: String(objectSizeSampleLimit),
      serializable: true,
    });
    const values = (response.kvs ?? []).flatMap((entry) => entry.value === undefined ? [] : [entry.value]);
    if (values.length === 0) return 0;
    return Math.floor(values.reduce((sum, value) => sum + Buffer.byteLength(value, "base64"), 0) / values.length);
  }

  async create(resource: ResourceDefinition, object: KubernetesObject): Promise<KubernetesObject> {
    const write = this.storageWrite("create", resource, object);
    write.encoded = await this.encodeObject(object, write.key);
    const committed = await this.commit([write]);
    if (committed === undefined) throw alreadyExists(write);
    return storedVersion(object, committed);
  }

  async update(
    resource: ResourceDefinition,
    object: KubernetesObject,
    expectedResourceVersion?: string,
    options?: StoreUpdateOptions,
  ): Promise<KubernetesObject> {
    const write = this.storageWrite("update", resource, object);
    let expected = expectedResourceVersion ?? object.metadata.resourceVersion;
    let previous = options?.previous;
    if (expected === undefined) {
      const { namespace, name } = write;
      previous = await this.get(resource, namespace, name);
      if (previous === undefined) throw notFound(resource.kind, name, namespace);
      expected = previous.metadata.resourceVersion;
    }
    write.expected = storageRevision(expected, resource, write.name);
    const [updated] = await this.write([write], [previous]);
    if (updated !== undefined) return updated;
    if (await this.get(resource, write.namespace, write.name) === undefined) throw notFound(resource.kind, write.name, write.namespace);
    throw objectModified(resource.kind, write.name);
  }

  async delete(
    resource: ResourceDefinition,
    namespace: string | undefined,
    name: string,
    expectedResourceVersion?: string,
  ): Promise<KubernetesObject> {
    for (let attempt = 1; ; attempt++) {
      const current = await this.get(resource, namespace, name);
      if (current === undefined) throw notFound(resource.kind, name, namespace);
      const expected = expectedResourceVersion ?? current.metadata.resourceVersion;
      const committed = await this.commit([{
        type: "delete", resource, namespace, name, key: this.objectKey(resource, namespace, name), object: current,
        expected: storageRevision(expected, resource, name),
      }]);
      if (committed !== undefined) {
        current.metadata.resourceVersion = committed;
        return current;
      }
      // Without a requested version, another writer changing the object does not stop its deletion.
      if (expectedResourceVersion !== undefined || attempt === maxDeleteAttempts) throw objectModified(resource.kind, name);
    }
  }

  async transact(operations: StoreTransactionOperation[]): Promise<KubernetesObject[]> {
    if (operations.length === 0) return [];
    const keys = new Set<string>();
    const writes = operations.map((operation) => {
      const write = this.storageWrite(operation.type, operation.resource, operation.object);
      if (operation.type !== "create") {
        write.expected = storageRevision(operation.expectedResourceVersion, operation.resource, write.name);
      }
      if (operation.resource.namespaced && typeof write.namespace !== "string") {
        throw new ApiError("Invalid", "metadata.namespace is required");
      }
      if (keys.has(write.key)) throw new ApiError("Invalid", "a storage transaction cannot modify the same object more than once");
      keys.add(write.key);
      return write;
    });
    const results = await this.write(writes, operations.map((operation) => operation.type === "update" ? operation.previous : undefined));
    if (results.length > 0) return results;
    for (const write of writes) {
      const current = await this.get(write.resource, write.namespace, write.name);
      if (write.type === "create") {
        if (current !== undefined) throw alreadyExists(write);
        continue;
      }
      if (current === undefined) throw notFound(write.resource.kind, write.name, write.namespace);
      if (current.metadata.resourceVersion !== write.expected) throw objectModified(write.resource.kind, write.name);
    }
    throw new ApiError("Conflict", "storage transaction preconditions changed; retry the request");
  }

  private storageWrite(
    type: StorageWrite["type"], resource: ResourceDefinition, object: KubernetesObject,
  ): StorageWrite {
    const name = object.metadata.name;
    if (typeof name !== "string" || name.length === 0) throw new ApiError("Invalid", "metadata.name is required");
    const namespace = resource.namespaced ? object.metadata.namespace : undefined;
    return { type, resource, namespace, name, key: this.objectKey(resource, namespace, name), object };
  }

  // Returns no results when a precondition no longer holds.
  private async write(writes: StorageWrite[], previous: Array<KubernetesObject | undefined>): Promise<KubernetesObject[]> {
    if (!await this.confirmUnchanged(writes, previous)) return [];
    const changed = writes.filter((write) => write.unchanged === undefined);
    let committed = "0";
    if (changed.length > 0) {
      await Promise.all(changed.map(async (write) => {
        if (write.type !== "delete") write.encoded = await this.encodeObject(write.object, write.key);
      }));
      const revision = await this.commit(writes);
      if (revision === undefined) return [];
      committed = revision;
    }
    return writes.map((write) => write.unchanged ?? storedVersion(write.object, committed));
  }

  // A known change can go directly to commit. Check all other updates in one read
  // so a caller without a previous object also gets the stored version on a no-op.
  private async confirmUnchanged(writes: StorageWrite[], previous: Array<KubernetesObject | undefined>): Promise<boolean> {
    const candidates = writes.filter((write, index) => {
      const hint = previous[index];
      return write.type === "update" &&
        (hint === undefined || hint.metadata.resourceVersion !== write.expected || storedObjectsEqual(hint, write.object));
    });
    if (candidates.length === 0) return true;
    const response = await this.request<EtcdTransactionResponse>("/v3/kv/txn", {
      compare: writes.map(precondition),
      success: candidates.map((write) => ({ request_range: { key: encodeBytes(write.key) } })),
      failure: [],
    });
    if (response.succeeded !== true) return false;
    await Promise.all(candidates.map(async (write, index) => {
      const stored = response.responses?.[index]?.response_range?.kvs?.[0];
      if (stored?.value === undefined || await this.usesOutdatedEncryption(stored.value, write.key)) return;
      const object = await this.decodeObject(stored);
      if (storedObjectsEqual(object, write.object)) write.unchanged = object;
    }));
    return true;
  }

  private async usesOutdatedEncryption(value: string, key: string): Promise<boolean> {
    const transformer = this.transformer;
    if (transformer === undefined) return false;
    const encoded = decodeBytesBuffer(value);
    return await (transformer.isStale?.(encoded, key) ?? transformer.requiresMigration(encoded, key));
  }

  // Returns the committed revision, or undefined when a precondition no longer holds.
  private async commit(writes: StorageWrite[]): Promise<string | undefined> {
    // An object version is replaced only once, so repeating a transaction that names one cannot
    // apply it twice. Repeating a creation could restore an object that was deleted in between.
    const repeatable = writes.some((write) => write.type !== "create");
    const started = Date.now();
    for (let attempt = 1; ; attempt++) {
      let failure: unknown;
      try {
        const response = await this.eventTransaction(writes);
        if (response.succeeded === true) return revision(response.header?.revision);
        if (attempt === 1) return undefined;
      } catch (error) {
        if (attempt === 1 && !(error instanceof UnknownWriteOutcomeError)) throw error;
        failure = error;
      }
      // An earlier attempt may have been applied. Ask storage instead of reporting its result as a conflict.
      const outcome = await this.writeOutcome(writes);
      if (outcome.state === "applied") return outcome.revision;
      if (outcome.state === "rejected") return undefined;
      if (outcome.state === "unknown" || !repeatable || attempt === maxWriteAttempts || Date.now() - started >= this.requestTimeoutMs) {
        throw new ApiError("Timeout", "etcd did not confirm the write, which may still have been applied; read the object before retrying" +
          (failure instanceof Error ? ": " + failure.message : ""));
      }
    }
  }

  private async writeOutcome(writes: StorageWrite[]): Promise<WriteOutcome> {
    const signal = AbortSignal.timeout(Math.min(this.requestTimeoutMs, outcomeTimeoutMs));
    let pending = false;
    try {
      // The transaction is atomic, so one conclusive write decides for all of them. A missing
      // object says little about who deleted it, so look at deletions last.
      for (const write of [...writes].sort((left, right) => Number(left.type === "delete") - Number(right.type === "delete"))) {
        if (write.unchanged !== undefined) continue;
        const outcome = await this.singleWriteOutcome(write, signal);
        if (outcome.state === "applied" || outcome.state === "rejected") return outcome;
        pending ||= outcome.state === "pending";
      }
    } catch {
      return { state: "unknown" };
    }
    return { state: pending ? "pending" : "unknown" };
  }

  private async singleWriteOutcome(write: StorageWrite, signal: AbortSignal): Promise<WriteOutcome> {
    const latest = await this.readKey(write.key, signal);
    let stored = latest.stored;
    if (write.type === "create") {
      // A missing object may have been created and deleted already, or its creation may still be in flight.
      if (stored === undefined) return { state: "unknown" };
      const applied: WriteOutcome = { state: "applied", revision: revision(stored.create_revision) };
      if (stored.value === write.encoded) return applied;
      if (stored.create_revision === stored.mod_revision) return { state: "rejected" };
      const uid = write.object.metadata.uid;
      if (typeof uid !== "string" || uid === "") return { state: "unknown" };
      return (await this.decodeObject(stored)).metadata.uid === uid ? applied : { state: "rejected" };
    }
    if (stored?.mod_revision === write.expected) return { state: "pending" };
    if (write.type === "delete") {
      if (stored === undefined) return { state: "applied", revision: latest.revision };
      return { state: BigInt(revision(stored.create_revision)) > BigInt(write.expected ?? 0) ? "unknown" : "rejected" };
    }
    // Another writer may have replaced the object since. Its first version after the expected one is decisive.
    for (let step = 0; stored?.mod_revision !== undefined && step < 16; step++) {
      if (stored.value === write.encoded) return { state: "applied", revision: stored.mod_revision };
      const before: { stored?: EtcdKeyValue } = await this.readKey(write.key, signal, (BigInt(stored.mod_revision) - 1n).toString());
      if (before.stored?.mod_revision === write.expected) return { state: "rejected" };
      stored = before.stored;
    }
    return { state: "unknown" };
  }

  private async readKey(key: string, signal: AbortSignal, atRevision?: string): Promise<{ stored?: EtcdKeyValue; revision: string }> {
    const response = await this.request<EtcdRangeResponse>("/v3/kv/range", {
      key: encodeBytes(key), ...(atRevision === undefined ? {} : { revision: atRevision }),
    }, signal);
    return { stored: response.kvs?.[0], revision: revision(response.header?.revision) };
  }

  async watch(options: WatchOptions): Promise<WatchSubscription> {
    options.signal?.throwIfAborted();
    if (this.closed) throw new ApiError("ServiceUnavailable", "storage is closing");
    validatePodNodeSelector(options.resource, options.podNodeName);
    validateWatchProjection(options);
    const initial: StoreChange[] = [];
    let lastRevision: bigint | undefined;
    let canStartSharedWatch = true;

    if (options.includeInitialState) {
      const snapshot = await this.watchSnapshot(options);
      lastRevision = BigInt(snapshot.revision);
      for (const object of snapshot.items) {
        initial.push({ type: "ADDED", revision: snapshot.revision, object });
      }
    } else if (options.resourceVersion !== undefined && options.resourceVersion !== "") {
      lastRevision = parseStorageRevision(options.resourceVersion);
      const currentRevision = BigInt(await this.currentRevision(options.signal));
      if (lastRevision > currentRevision) {
        throw tooLargeResourceVersion(lastRevision, currentRevision);
      }
      // A shared watch may replay a short gap. A long one would delay the watches that join it.
      canStartSharedWatch = lastRevision === currentRevision ||
        lastRevision > 0n && currentRevision - lastRevision <= maxSharedReplayRevisions &&
        !this.resourceWatches.has(this.collectionPrefix(options.resource)) && await this.isRetained(lastRevision, options.signal);
    } else {
      lastRevision = BigInt(await this.currentRevision(options.signal));
    }
    const watchResourceVersion = lastRevision.toString();
    options.signal?.throwIfAborted();
    if (this.closed) throw new ApiError("ServiceUnavailable", "storage is closing");

    {
      const key = this.collectionPrefix(options.resource);
      let hub = this.resourceWatches.get(key);
      if (hub === undefined && canStartSharedWatch) {
        const created = new ResourceWatchHub(lastRevision, () => {
          if (this.resourceWatches.get(key) === created) this.resourceWatches.delete(key);
        });
        hub = created;
        this.resourceWatches.set(key, hub);
        const upstream = hub;
        let upstreamRevision = lastRevision;
        void this.consumeWatch(
          { resource: options.resource, includeInitialState: false,
            allowBookmarks: true, bookmarkCompleteRevisions: true },
          upstream, upstream.signal, () => upstream.isClosed,
          (nextRevision) => { if (nextRevision > upstreamRevision) upstreamRevision = nextRevision; },
          () => upstreamRevision, (error) => upstream.fail(error), true,
        );
      }
      const subscription = hub?.subscribe(options, lastRevision);
      if (subscription !== undefined) return { initial, resourceVersion: watchResourceVersion, ...subscription };
    }

    const queue = createWatchQueue();
    const controller = new AbortController();
    let closed = false;
    const close = (): void => {
      if (closed) return;
      closed = true;
      this.directWatches.delete(close);
      controller.abort();
      queue.close();
    };
    const fail = (error: unknown): void => {
      if (closed) return;
      closed = true;
      this.directWatches.delete(close);
      controller.abort();
      queue.fail(error);
    };

    this.directWatches.add(close);

    // Progress moves the resume point of a quiet watch forward, even when the client does not ask for bookmarks.
    // It stays ahead of compaction when etcd sends progress more often than the history is compacted.
    const sink: WatchEventSink = options.allowBookmarks ? queue : { push: (event) => event.type === "BOOKMARK" || queue.push(event) };
    void this.consumeWatch({ ...options, allowBookmarks: true,
      bookmarkCompleteRevisions: options.allowBookmarks === true && options.bookmarkCompleteRevisions === true,
    }, sink, controller.signal, () => closed, (nextRevision) => {
      if (lastRevision === undefined || nextRevision > lastRevision) lastRevision = nextRevision;
    }, () => lastRevision, fail);

    return { initial, resourceVersion: watchResourceVersion, events: queue, close };
  }

  // Whether etcd still has the events after this revision.
  private async isRetained(atRevision: bigint, signal?: AbortSignal): Promise<boolean> {
    try {
      await this.request("/v3/kv/range", {
        key: encodeBytes(this.prefix + "/"), revision: atRevision.toString(), limit: "1", keys_only: true,
      }, signal);
      return true;
    } catch (error) {
      if (error instanceof ApiError && error.reason === "Gone") return false;
      throw error;
    }
  }

  private watchSnapshot(options: WatchOptions): Promise<StoreList> {
    const node = options.podNodeName;
    const project = (object: KubernetesObject): KubernetesObject => {
      options.signal?.throwIfAborted();
      return options.projectInitialObject?.(object) ?? object;
    };
    const { exactName, resource, namespace, signal } = options;
    const projectSnapshot = (object: KubernetesObject) =>
      project(options.metadataFields === undefined ? object : projectObjectMetadata(object, options.metadataFields));
    if (exactName !== undefined && (!resource.namespaced || namespace !== undefined)) {
      return this.listPage(resource, namespace, { limit: 1, exactName, podNodeName: node, signal })
        .then(({ revision, items }) => ({ revision, items: items.map(projectSnapshot) }));
    }
    if (node === undefined || exactName !== undefined) {
      const items: KubernetesObject[] = [];
      return this.scanSnapshot(resource, namespace, (object) => {
        if (exactName !== undefined && object.metadata.name !== exactName) {
          return;
        }
        if (node !== undefined && podNodeNameFor(object) !== node) {
          return;
        }
        items.push(projectSnapshot(object));
      }, () => { items.length = 0; }, undefined, undefined, options.signal).then((snapshotRevision) => ({ revision: snapshotRevision, items }));
    }
    return this.podSnapshot(options.resource, options.namespace, node, {
      signal: options.signal,
      projection: options.metadataFields === undefined ? undefined : { metadataFields: options.metadataFields },
    }).then((snapshot) => options.projectInitialObject === undefined ? snapshot : { ...snapshot, items: snapshot.items.map(project) });
  }

  private podSnapshot(
    resource: ResourceDefinition, namespace: string | undefined, node: string,
    { projection, revision, limit, after, signal }: PodSnapshotOptions,
  ): Promise<StoreListPage> {
    const key = JSON.stringify([this.collectionPrefix(resource, namespace), revision ?? null]);
    let batch = this.podSnapshotBatches.get(key);
    if (batch === undefined) {
      const created: PodSnapshotBatch = { resource, namespace, revision, requests: new Set(), remaining: 0, controller: new AbortController() };
      batch = created;
      this.podSnapshotBatches.set(key, created);
      // Collect requests arriving in this turn before choosing the snapshot revision.
      created.scheduled = setImmediate(() => {
        created.scheduled = undefined;
        this.podSnapshotBatches.delete(key);
        void this.readPodSnapshots(created).catch((error: unknown) => {
          for (const request of created.requests) request.reject(error);
        });
      });
    }
    const fields = projection === undefined ? undefined : {
      metadataFields: [...projection.metadataFields],
      ...(projection.specFields === undefined ? {} : { specFields: [...projection.specFields] }),
      ...(projection.statusFields === undefined ? {} : { statusFields: [...projection.statusFields] }),
    };
    return new Promise<StoreListPage>((resolve, reject) => {
      const request: PodSnapshotRequest = {
        node, projection: fields, limit, after: after === undefined ? undefined : { ...after }, more: false, items: [],
        resolve: page => { signal?.removeEventListener("abort", cancel); resolve(page); },
        reject: error => { signal?.removeEventListener("abort", cancel); reject(error); },
      };
      const cancel = (): void => {
        batch.requests.delete(request);
        if (!request.more) batch.remaining--;
        request.items.length = 0;
        request.reject(signal?.reason);
        // The range request belongs to every caller sharing this snapshot.
        if (batch.requests.size > 0) return;
        if (batch.scheduled !== undefined) {
          clearImmediate(batch.scheduled);
          this.podSnapshotBatches.delete(key);
        }
        batch.controller.abort(signal?.reason);
      };
      batch.requests.add(request);
      batch.remaining++;
      signal?.addEventListener("abort", cancel, { once: true });
    });
  }

  private async readPodSnapshots(batch: PodSnapshotBatch): Promise<void> {
    const nodes = new Map<string, { requests: PodSnapshotRequest[]; lastFull?: PodSnapshotRequest }>();
    let start: StoreListPageOptions["after"];
    let startsAtBeginning = false;
    for (const request of batch.requests) {
      const node = nodes.get(request.node) ?? { requests: [] };
      node.requests.push(request);
      if (request.projection === undefined) node.lastFull = request;
      nodes.set(request.node, node);
      const after = request.after;
      if (after === undefined) startsAtBeginning = true;
      else if (start === undefined || compareListKeys(after.namespace, after.name, start.namespace, start.name) < 0) start = after;
    }
    // Each request keeps its cursor while the shared scan starts at the earliest one.
    if (startsAtBeginning) start = undefined;
    const revision = await this.scanSnapshot(batch.resource, batch.namespace, (object) => {
      if (batch.remaining === 0) return false;
      const node = nodes.get(podNodeNameFor(object));
      if (node === undefined) return;
      for (const request of node.requests) {
        if (request.more || !batch.requests.has(request)) continue;
        const after = request.after;
        if (after !== undefined && compareListKeys(object.metadata.namespace ?? "", object.metadata.name ?? "", after.namespace, after.name) <= 0) continue;
        if (request.limit !== undefined && request.items.length === request.limit) {
          request.more = true;
          batch.remaining--;
          continue;
        }
        const projection = request.projection;
        request.items.push(projection !== undefined ? projectStoreObject(object, projection) :
          request === node.lastFull ? object : clonePageObject(object));
      }
      if (batch.remaining === 0) return false;
    }, () => {
      batch.remaining = batch.requests.size;
      for (const request of batch.requests) {
        request.items.length = 0;
        request.more = false;
      }
    }, batch.revision, start, batch.controller.signal);
    for (const request of batch.requests) request.resolve({ revision, items: request.items, more: request.more });
  }

  private async scanSnapshot(
    resource: ResourceDefinition, namespace: string | undefined, visit: (object: KubernetesObject) => boolean | void,
    reset: () => void, requested?: string, start?: StoreListPageOptions["after"], signal?: AbortSignal,
  ): Promise<string> {
    for (let attempt = 0; ; attempt++) {
      let snapshotRevision = requested;
      let after = start;
      try {
        while (true) {
          const page = await this.listPage(resource, namespace, {
            revision: snapshotRevision, after, limit: storageRangePageSize, signal,
          });
          snapshotRevision ??= page.revision;
          for (const object of page.items) if (visit(object) === false) return snapshotRevision;
          if (!page.more) return snapshotRevision;
          const last = page.items.at(-1);
          if (last?.metadata.name === undefined) throw mapEtcdError("etcd returned an empty snapshot page");
          after = { namespace: last.metadata.namespace ?? "", name: last.metadata.name };
          page.items.length = 0;
        }
      } catch (error) {
        // Current scans can restart at a newer revision after compaction.
        if (requested !== undefined || attempt > 0 || !(error instanceof ApiError) || error.reason !== "Gone") throw error;
        reset();
      }
    }
  }

  private async consumeWatch(
    options: WatchOptions,
    queue: WatchEventSink,
    signal: AbortSignal,
    isClosed: () => boolean,
    saveRevision: (revision: bigint) => void,
    getLastRevision: () => bigint | undefined,
    fail: (error: unknown) => void,
    copiesEvents = false,
  ): Promise<void> {
    let delayMs = 100;
    const key = this.collectionPrefix(options.resource, options.namespace);
    const position: WatchPosition = { revision: 0n, delivered: 0, seen: 0, failures: 0 };
    while (!isClosed()) {
      const attempt = new AbortController();
      const idle = setTimeout(() => attempt.abort(new Error("etcd watch received no progress")), watchIdleTimeoutMs);
      idle.unref();
      const startRevision = getLastRevision();
      const { revision: startPosition, delivered: startDelivered } = position;
      const progressed = (): boolean => getLastRevision() !== startRevision ||
        position.revision !== startPosition || position.delivered !== startDelivered;
      const openedAt = Date.now();
      try {
        let reader: ReadableStreamDefaultReader<Uint8Array> | undefined;
        try {
          position.seen = 0;
          const response = await this.openWatch(key, startRevision, AbortSignal.any([signal, attempt.signal]), options.allowBookmarks === true, attempt);
          if (response.body === null) throw mapEtcdError("etcd watch response has no body");
          reader = response.body.getReader();
          // Reusing a decoded version is safe only when consumers cannot change it.
          const decodeCache = this.transformer === undefined && (options.projectedObjectsOwned === true || copiesEvents) ?
            new WatchDecodeCache() : undefined;
          // Search only new bytes for the end of a line. Large events arrive in many chunks.
          const partial: Buffer[] = [];
          const processLine = async (): Promise<void> => {
            const line = (partial.length === 1 ? partial[0]! : Buffer.concat(partial)).toString("utf8").trim();
            partial.length = 0;
            if (line !== "") await this.processWatchMessage(line, options, queue, saveRevision, getLastRevision, decodeCache, position);
          };
          while (!isClosed()) {
            const { done, value } = await reader.read();
            if (done) break;
            idle.refresh();
            const chunk = Buffer.from(value.buffer, value.byteOffset, value.byteLength);
            let start = 0;
            for (let end = chunk.indexOf(10); end >= 0 && !isClosed(); end = chunk.indexOf(10, start)) {
              partial.push(chunk.subarray(start, end));
              start = end + 1;
              await processLine();
            }
            if (start < chunk.length) partial.push(chunk.subarray(start));
          }
          if (partial.length > 0 && !isClosed()) await processLine();
          if (!isClosed()) throw new Error("etcd watch stream ended");
        } finally {
          clearTimeout(idle);
          // A decode, projection, or queue error may leave the response unread.
          // Abort this attempt before reconnecting so its socket is released.
          attempt.abort();
          if (reader !== undefined) {
            try { await reader.cancel(); } catch { /* The aborted stream may already be closed. */ }
            reader.releaseLock();
          }
        }
      } catch (error) {
        if (isClosed() || signal.aborted) return;
        if (error instanceof WatchProjectionError || error instanceof ApiError && error.reason === "Gone") {
          fail(error);
          return;
        }
        if (position.failures >= maxUnreadableWatchAttempts) {
          fail(new ApiError("InternalError", "the watch cannot read a stored event: " + (error instanceof Error ? error.message : String(error))));
          return;
        }
        const now = Date.now();
        if (!(error instanceof Error && error.name === "AbortError") && now - this.lastWatchErrorLoggedAt >= 60_000) {
          this.lastWatchErrorLoggedAt = now;
          const cause = error instanceof Error ? error.cause : undefined;
          const code = typeof cause === "object" && cause !== null && "code" in cause
            && typeof cause.code === "string" && /^[A-Z0-9_]+$/.test(cause.code) ? cause.code : undefined;
          console.error("etcd watch failed; retrying", {
            resource: options.resource.plural,
            error: error instanceof ApiError ? error.reason : error instanceof Error ? error.name : "UnknownError",
            ...(code === undefined ? {} : { code }),
          });
        }
        // An endpoint that accepts a watch and then drops it must not be retried without a pause.
        if (progressed() || now - openedAt >= 5_000) delayMs = 100;
        await waitForAbort(signal, delayMs);
        delayMs = Math.min(delayMs * 2, 5_000);
      }
    }
  }

  private async processWatchMessage(
    line: string,
    options: WatchOptions,
    queue: WatchEventSink,
    saveRevision: (revision: bigint) => void,
    getLastRevision: () => bigint | undefined,
    decodeCache?: WatchDecodeCache,
    position: WatchPosition = { revision: 0n, delivered: 0, seen: 0, failures: 0 },
  ): Promise<void> {
    let envelope: { result?: EtcdWatchResponse } & EtcdWatchResponse;
    try {
      envelope = JSON.parse(line) as { result?: EtcdWatchResponse } & EtcdWatchResponse;
    } catch {
      throw mapEtcdError("etcd returned an invalid watch response");
    }
    const result = envelope.result ?? envelope;
    if (result.canceled) {
      const compactRevision = BigInt(revision(result.compact_revision));
      if (compactRevision > 0n) {
        throw resourceExpired("requested resourceVersion is older than etcd watch history");
      }
      throw mapEtcdError(result.cancel_reason ?? "etcd canceled the watch");
    }
    if (options.allowBookmarks && !result.created && (result.events?.length ?? 0) === 0 && result.header?.revision !== undefined) {
      const progress = BigInt(result.header.revision);
      const last = getLastRevision();
      if (progress > 0n && (last === undefined || progress >= last)) {
        if (!queue.push({ type: "BOOKMARK", revision: progress.toString() })) {
          throw watchOverflow();
        }
        saveRevision(progress);
      }
    }
    // A transaction can emit several events at one revision. Move the resume point only past
    // complete revisions, and count the events delivered from the newest one. A replay then
    // neither misses nor repeats an event.
    let completed: bigint | undefined;
    try {
      for (const event of result.events ?? []) {
        const eventRevision = BigInt(revision(event.kv?.mod_revision, result.header?.revision ?? "0"));
        if (eventRevision < position.revision) continue;
        if (eventRevision > position.revision) {
          if (position.seen > 0) completed = position.revision;
          position.revision = eventRevision;
          position.delivered = position.seen = 0;
        }
        if (++position.seen <= position.delivered) continue;
        try {
          await this.deliverWatchEvent(event, eventRevision, options, queue, decodeCache);
        } catch (error) {
          position.failures++;
          throw error;
        }
        position.delivered = position.seen;
        position.failures = 0;
      }
      if (!result.fragment && position.seen > 0 && (result.events?.length ?? 0) > 0) completed = position.revision;
    } finally {
      if (completed !== undefined) saveRevision(completed);
    }
    if (completed !== undefined && options.allowBookmarks && options.bookmarkCompleteRevisions &&
      !(queue.completeRevision?.(completed.toString()) ?? queue.push({ type: "BOOKMARK", revision: completed.toString() }))) {
      throw watchOverflow();
    }
  }

  private async deliverWatchEvent(
    event: EtcdWatchEvent, eventRevision: bigint, options: WatchOptions, queue: WatchEventSink, decodeCache: WatchDecodeCache | undefined,
  ): Promise<void> {
    const project = (object: KubernetesObject): KubernetesObject => options.metadataFields === undefined ? object :
      projectObjectMetadata(object, options.metadataFields);
    const previousKv = event.prev_kv;
    if (event.type === "DELETE") {
      if (previousKv === undefined) {
        throw new ApiError("Gone", "watch deletion is missing its previous object; reconnect and relist the resource");
      }
      const original = decodeCache?.get(previousKv) ?? await this.decodeWatchedObject(previousKv);
      decodeCache?.delete(previousKv.key);
      if (options.exactName !== undefined && original.metadata.name !== options.exactName) {
        return;
      }
      if (options.podNodeName !== undefined && podNodeNameFor(original) !== options.podNodeName) return;
      const previous = project(original);
      // A live projector reads its input and returns owned output or receives
      // a copy at the projection boundary. Only the revision needs a copy here.
      const object = options.projectLiveChange === undefined ? cloneStoredObject(previous) :
        { ...previous, metadata: { ...previous.metadata } };
      if (options.metadataFields === undefined || options.metadataFields.includes("resourceVersion")) {
        object.metadata.resourceVersion = eventRevision.toString();
      }
      const change: StoreChange = { type: "DELETED", revision: eventRevision.toString(), object, previous };
      const projected = options.projectLiveChange === undefined ? change :
        projectWatchChange(change, options.projectLiveChange, options.projectedObjectsOwned === true, options.podNodeName);
      if (projected !== undefined && !queue.push(projected)) throw watchOverflow();
      return;
    }
    // The JSON gateway may omit PUT, the default value of the protobuf enum.
    if ((event.type !== undefined && event.type !== "PUT") || event.kv === undefined) {
      throw mapEtcdError("etcd returned an invalid watch event");
    }
    const created = event.kv.create_revision === event.kv.mod_revision;
    // Filters need the previous version to report objects that leave a selection.
    if (!created && previousKv === undefined) {
      throw new ApiError("Gone", "watch update is missing its previous object; reconnect and relist the resource");
    }
    const previous = previousKv === undefined ? undefined : decodeCache?.get(previousKv) ?? await this.decodeWatchedObject(previousKv);
    const object = await this.decodeWatchedObject(event.kv);
    decodeCache?.set(event.kv, object);
    const change: StoreChange = {
      type: created ? "ADDED" : "MODIFIED", revision: eventRevision.toString(), object, ...(previous === undefined ? {} : { previous }),
    };
    if (options.exactName !== undefined && object.metadata.name !== options.exactName) {
      return;
    }
    if (!watchMatchesPodNode(change, options.podNodeName) ||
      options.metadataChangesOnly && !watchMetadataChanged(change, options.metadataFields)) return;
    let projected: StoreChange | undefined = change;
    if (options.projectLiveChange !== undefined) {
      projected = projectWatchChange(change, options.projectLiveChange, options.projectedObjectsOwned === true, options.podNodeName);
    } else {
      change.object = project(object);
      if (previous !== undefined) change.previous = project(previous);
    }
    if (projected !== undefined && !queue.push(projected)) throw watchOverflow();
  }

  private async openWatch(
    key: string, startRevision: bigint | undefined, signal: AbortSignal, progressNotify: boolean, attempt?: AbortController,
  ): Promise<Response> {
    const request: Record<string, unknown> = {
      key: encodeBytes(key),
      range_end: prefixRangeEnd(key),
      prev_kv: true,
      // One response can otherwise hold more events than a string can store.
      fragment: true,
      ...(progressNotify ? { progress_notify: true } : {}),
    };
    if (startRevision !== undefined) request.start_revision = (startRevision + 1n).toString();
    const endpoint = this.pool.watchCandidate();
    // Register first, so an endpoint that stops answering also ends requests that are still waiting for it.
    const stream = attempt === undefined ? undefined : this.pool.watch(endpoint, (error) => attempt.abort(error));
    if (stream !== undefined) attempt?.signal.addEventListener("abort", stream.release, { once: true });
    try {
      const response = await this.transport.fetch(endpoint + "/v3/watch", {
        method: "POST",
        // Ask a member that loses its leader to end the watch instead of leaving it silent.
        headers: { ...this.headers(), "grpc-metadata-hasleader": "true" },
        body: JSON.stringify({ create_request: request }),
        signal,
        connectTimeoutMs,
        headersTimeoutMs: Math.min(this.requestTimeoutMs, watchHeadersTimeoutMs),
      }, true);
      if (!response.ok) {
        throw mapEtcdError(parseErrorText(await response.text()), response.status);
      }
      stream?.opened();
      return response;
    } catch (error) {
      if (!signal.aborted && (!(error instanceof ApiError) || error.reason === "ServiceUnavailable")) this.pool.failed(endpoint);
      if (error instanceof Error && error.name === "AbortError") throw error;
      throw error instanceof ApiError ? error : mapEtcdError(String(error));
    }
  }

  private async putRequest(resource: ResourceDefinition, key: string, encoded: string) {
    const lease = isExpiringEvent(resource) && this.eventTtlSeconds > 0 ? await this.getEventLease() : undefined;
    return { request_put: { key: encodeBytes(key), value: encoded, ...(lease === undefined ? {} : { lease }) } };
  }

  private getEventLease(): Promise<string> {
    const operation = this.eventLeaseQueue.then(async () => {
      const now = Date.now();
      const ttl = this.eventTtlSeconds;
      const reuse = Math.min(60, Math.floor(ttl * 0.05), 9_223_372_036 - ttl);
      const current = this.eventLease;
      // Include the grant millisecond, but reject a clock rollback or a lease with no spare lifetime.
      if (current !== undefined && current.uses < 1000 && now + ttl * 1000 < current.expiresAt &&
        now + (ttl + reuse) * 1000 >= current.expiresAt) {
        current.uses += 1;
        return current.id;
      }
      const response = await this.request<{ ID?: string | number; id?: string | number }>("/v3/lease/grant", {
        TTL: String(ttl + reuse),
      });
      const raw = response.ID ?? response.id;
      const id = typeof raw === "string" ? raw : typeof raw === "number" && Number.isSafeInteger(raw) ? String(raw) : "";
      if (!/^-?\d+$/.test(id) || id === "0") throw mapEtcdError("etcd returned an invalid Event lease");
      this.eventLease = { id, expiresAt: now + (ttl + reuse) * 1000, uses: 1 };
      return id;
    });
    this.eventLeaseQueue = operation.then(() => undefined, () => undefined);
    return operation;
  }

  private async eventTransaction(writes: StorageWrite[]): Promise<EtcdTransactionResponse> {
    const compare = writes.map(precondition);
    const changed = writes.filter((write) => write.unchanged === undefined);
    for (let attempt = 0; ; attempt += 1) {
      const success = await Promise.all(changed.map((write) => write.encoded === undefined
        ? { request_delete_range: { key: encodeBytes(write.key), prev_kv: true } }
        : this.putRequest(write.resource, write.key, write.encoded)));
      try {
        return await this.request<EtcdTransactionResponse>("/v3/kv/txn", { compare, success, failure: [] }, undefined, true);
      } catch (error) {
        if (!(error instanceof MissingEtcdLeaseError)) throw error;
        // Another writer may already have replaced the rejected lease while this request was in flight.
        const current = this.eventLease;
        if (current && success.some(op => "request_put" in op && op.request_put.lease === current.id)) {
          this.eventLease = undefined;
        }
        if (attempt >= 2) throw error;
      }
    }
  }

  private async request<T>(path: string, body: Record<string, unknown>, signal?: AbortSignal, write = false): Promise<T> {
    let lastError: unknown;
    const endpoints = this.pool.candidates();
    const encodedBody = JSON.stringify(body);
    for (let attempt = 0; attempt < endpoints.length; attempt += 1) {
      signal?.throwIfAborted();
      const endpoint = endpoints[attempt]!;
      let rejected = false;
      try {
        const { status, text } = await this.transport.send(endpoint + path, {
          headers: this.headers(), body: encodedBody, signal, timeoutMs: this.requestTimeoutMs, connectTimeoutMs,
        });
        if (status > 299) {
          const message = parseErrorText(text);
          rejected = rejectedByEtcd(message, status);
          if (/requested lease not found/i.test(message)) throw new MissingEtcdLeaseError(message);
          throw mapEtcdError(message, status);
        }
        const result = JSON.parse(text) as T;
        // A member without a quorum still answers serializable reads.
        if (body.serializable !== true) this.pool.succeeded(endpoint);
        return result;
      } catch (error) {
        signal?.throwIfAborted();
        if (error instanceof MissingEtcdLeaseError) throw error;
        if (error instanceof ApiError && error.reason !== "ServiceUnavailable") throw error;
        if (!rejected || error instanceof Error && /no leader/i.test(error.message)) this.pool.failed(endpoint);
        const failure = etcdRequestFailure(error);
        if (write && !rejected && failure?.sent !== false) {
          throw new UnknownWriteOutcomeError(error instanceof Error ? error.message : String(error), { cause: error });
        }
        // etcd can close an idle connection just before a request reuses it.
        if (!write && endpoints.length === 1 && failure?.reusedConnection && (error as NodeJS.ErrnoException).code === "ECONNRESET") {
          endpoints.push(endpoint);
        }
        lastError = error;
      }
    }
    const message = lastError instanceof Error ? lastError.message : String(lastError ?? "no etcd endpoint is available");
    if (lastError instanceof EtcdStorageQuotaError) throw lastError;
    throw new ApiError("ServiceUnavailable", "etcd is unavailable: " + message);
  }

  private async probe(endpoint: string, signal: AbortSignal): Promise<void> {
    const { status, text } = await this.transport.send(endpoint + "/v3/kv/range", {
      headers: this.headers(), signal, timeoutMs: this.requestTimeoutMs, connectTimeoutMs,
      body: JSON.stringify({ key: encodeBytes(this.prefix + "/"), limit: "1", keys_only: true }),
    });
    if (status >= 500) throw mapEtcdError(parseErrorText(text), status);
  }

  private headers(): Record<string, string> {
    return {
      "content-type": "application/json",
      ...(this.authorization === undefined ? {} : { authorization: this.authorization }),
    };
  }

  private objectKey(resource: ResourceDefinition, namespace: string | undefined, name: string): string {
    return this.collectionPrefix(resource) + safeSegment(resource.namespaced ? namespace ?? "" : "_cluster") + "/" + safeSegment(name);
  }

  private collectionPrefix(resource: ResourceDefinition, namespace?: string): string {
    const storageGroup = storageKeyGroup(resource);
    const group = storageGroup === "" ? "core" : storageGroup;
    const base = this.prefix + "/" + safeSegment(group) + "/" + safeSegment(storageKeyVersion(resource)) + "/" + safeSegment(resource.plural) + "/";
    return namespace === undefined ? base : base + safeSegment(namespace) + "/";
  }

  private async encodeObject(object: KubernetesObject, key: string): Promise<string> {
    const stored = { ...object, metadata: { ...object.metadata } };
    delete stored.metadata.resourceVersion;
    const plaintext = Buffer.from(JSON.stringify(stored), "utf8");
    const encoded = this.transformer === undefined ? plaintext : await this.transformer.encode(plaintext, key);
    return encodeBytes(encoded);
  }

  private async decodeObject(keyValue: EtcdKeyValue, measured = false): Promise<KubernetesObject> {
    if (keyValue.value === undefined) throw mapEtcdError("etcd returned a key without an object value");
    if (this.transformer !== undefined && keyValue.key === undefined) {
      throw mapEtcdError("etcd returned an encrypted object without its key");
    }
    const key = keyValue.key === undefined ? "" : decodeBytes(keyValue.key);
    let object: KubernetesObject;
    try {
      const stored = decodeBytesBuffer(keyValue.value);
      const plaintext = this.transformer === undefined ? stored : await this.transformer.decode(stored, key);
      const decoded: unknown = JSON.parse(plaintext.toString("utf8"));
      if (!isKubernetesObject(decoded)) throw new Error("stored value is not a Kubernetes object");
      object = decoded;
      if (measured) rememberObjectByteSize(object, plaintext.byteLength);
    } catch (error) {
      const detail = error instanceof Error ? ": " + error.message : "";
      throw mapEtcdError("etcd contains an unreadable Kubernetes object" + detail);
    }
    object.metadata.resourceVersion = revision(keyValue.mod_revision);
    return object;
  }

  // Watched objects are measured by every queue and copied for every consumer.
  // Record what decoding already shows about them.
  private async decodeWatchedObject(keyValue: EtcdKeyValue): Promise<KubernetesObject> {
    const object = await this.decodeObject(keyValue, true);
    markDecodedObject(object);
    return object;
  }

  private async migrateStoredObjects(): Promise<void> {
    const transformer = this.transformer;
    if (transformer === undefined) return;
    const prefix = this.prefix + "/";
    const rangeEnd = prefixRangeEnd(prefix);
    let startKey = prefix;
    while (true) {
      const response = await this.request<EtcdRangeResponse>("/v3/kv/range", {
        key: encodeBytes(startKey),
        range_end: rangeEnd,
        sort_order: "ASCEND",
        sort_target: "KEY",
        limit: "256",
      });
      const values = response.kvs ?? [];
      for (const keyValue of values) {
        if (keyValue.key === undefined || keyValue.value === undefined || keyValue.mod_revision === undefined) {
          throw mapEtcdError("etcd returned an incomplete object during encryption migration");
        }
        const key = decodeBytes(keyValue.key);
        const encoded = decodeBytesBuffer(keyValue.value);
        if (!(await transformer.requiresMigration(encoded, key))) continue;
        let plaintext: Buffer;
        try {
          plaintext = await transformer.decode(encoded, key);
          const value: unknown = JSON.parse(plaintext.toString("utf8"));
          if (!isKubernetesObject(value)) {
            throw new Error("stored value is not a Kubernetes object");
          }
        } catch (error) {
          const detail = error instanceof Error ? ": " + error.message : "";
          throw mapEtcdError("etcd contains an unreadable Kubernetes object during encryption migration" + detail);
        }
        const encrypted = await transformer.encode(plaintext, key);
        await this.request("/v3/kv/txn", {
          compare: [{ key: keyValue.key, target: "MOD", mod_revision: keyValue.mod_revision, result: "EQUAL" }],
          success: [{ request_put: { key: keyValue.key, value: encodeBytes(encrypted), ignore_lease: true } }],
          failure: [],
        });
      }
      if (!response.more || values.length === 0) break;
      const lastKey = values[values.length - 1]?.key;
      if (lastKey === undefined) throw mapEtcdError("etcd returned an incomplete encryption migration page");
      startKey = decodeBytes(lastKey) + "\u0000";
    }
  }
}
