import { ApiError, notFound, resourceExpired, tooLargeResourceVersion } from "../api/errors.js";
import type { ResourceDefinition } from "../api/resources.js";
import { storageKeyGroup, storageKeyVersion } from "./resource-key.js";
import { cloneObject, isKubernetesObject, type KubernetesObject } from "../api/types.js";
import { cloneStoredObject } from "./clone-stored-object.js";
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
  StoreWatchEvent,
  WatchOptions,
  WatchSubscription,
} from "./object-store.js";
import { compareListKeys, compareListObjects, encodedListKey, parseStorageRevision, podNodeNameFor, projectObjectMetadata, projectStoreObject, projectWatchChange, validateListPage, validatePodNodeSelector, validateWatchProjection, watchMatchesPodNode, watchMetadataChanged, WatchProjectionError } from "./object-store.js";
import type { StorageValueTransformer } from "./storage-encryption.js";
import { EtcdHttpTransport, type EtcdTlsFiles } from "./etcd-http-transport.js";
import { eventTtlSeconds as validateEventTtlSeconds, isExpiringEvent } from "./event-ttl.js";
import { objectSizeSampleLimit } from "./object-size.js";
import { EtcdCompactor } from "./etcd-compactor.js";
import { createWatchQueue } from "./watch-queue.js";
import { ResourceWatchHub } from "./resource-watch-hub.js";
import { waitForAbort } from "./watch-loop.js";
import { withAbortSignal } from "./abortable.js";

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
  compact_revision?: string;
  cancel_reason?: string;
  events?: EtcdWatchEvent[];
}

interface WatchDecodeCache {
  last?: { key: string; revision: string; object: KubernetesObject };
}

// Retain at most one small decoded value for an owned projection.
const maxCachedWatchValueLength = 64 * 1024;

interface WatchEventSink {
  push(event: StoreWatchEvent): boolean;
  completeRevision?(revision: string): boolean;
}

interface PodSnapshotRequest {
  node: string;
  projection?: StoreListProjection;
  limit?: number;
  after?: StoreListPageOptions["after"];
  more: boolean;
  items: KubernetesObject[];
  resolve: (snapshot: StoreListPage) => void;
  reject: (error: unknown) => void;
}

interface PodSnapshotBatch {
  resource: ResourceDefinition;
  namespace?: string;
  revision?: string;
  requests: PodSnapshotRequest[];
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
}

class MissingEtcdLeaseError extends Error {}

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

class EtcdStorageQuotaError extends ApiError {
  constructor() { super("ServiceUnavailable", "etcd storage quota exceeded"); }
}

export class EtcdV3ObjectStore implements ObjectStore {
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
  private nextEndpoint = 0;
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
    await this.compactor.close();
    await this.transport.close();
    await this.transformer?.close?.();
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
      const snapshot = this.podSnapshot(resource, namespace, options.podNodeName, projection);
      const { revision, items } = await (options.signal === undefined ? snapshot : withAbortSignal(snapshot, options.signal));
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
      const snapshot = this.podSnapshot(resource, namespace, options.podNodeName, undefined, requested.toString());
      const { revision: snapshotRevision, items } = await (options.signal === undefined ? snapshot : withAbortSignal(snapshot, options.signal));
      return { revision: snapshotRevision, items };
    }
    return this.listRange(resource, namespace, requested.toString(), undefined, options?.signal);
  }

  async listPage(resource: ResourceDefinition, namespace: string | undefined, options: StoreListPageOptions): Promise<StoreListPage> {
    options.signal?.throwIfAborted();
    validateListPage(resource, namespace, options);
    const requested = options.revision === undefined ? undefined : parseStorageRevision(options.revision);
    if (requested === 0n) throw new ApiError("BadRequest", "an exact resourceVersion must be greater than zero");
    if (options.podNodeName !== undefined) {
      const snapshot = this.podSnapshot(resource, namespace, options.podNodeName, undefined, requested?.toString(), options.limit, options.after);
      return options.signal === undefined ? snapshot : withAbortSignal(snapshot, options.signal);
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
    const items = await Promise.all((response.kvs ?? []).map((keyValue) => this.decodeObject(keyValue)));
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
    let key = encodeBytes(prefix);
    let snapshotRevision = requested;
    while (true) {
      const response = await this.listRangeRequest({
        key, range_end: rangeEnd, limit: String(storageRangePageSize), sort_order: "ASCEND", sort_target: "KEY",
        ...(snapshotRevision === undefined ? {} : { revision: snapshotRevision }),
      }, snapshotRevision, signal);
      snapshotRevision ??= revision(response.header?.revision);
      const values = response.kvs ?? [];
      const objects = await Promise.all(values.map((value) => this.decodeObject(value)));
      for (const object of objects) {
        if (projection === undefined) items.push(object);
        else entries.push({ order: encodedListKey(object.metadata.namespace ?? "", object.metadata.name ?? ""),
          object: projectStoreObject(object, projection) });
      }
      if (!response.more) break;
      const lastKey = values.at(-1)?.key;
      if (lastKey === undefined || snapshotRevision === "0") throw mapEtcdError("etcd returned an incomplete list page");
      // Use the stored key so pagination remains correct even if metadata differs.
      key = Buffer.concat([decodeBytesBuffer(lastKey), Buffer.from([0])]).toString("base64");
    }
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
    const name = object.metadata.name;
    if (typeof name !== "string" || name.length === 0) {
      throw new ApiError("Invalid", "metadata.name is required");
    }
    const namespace = resource.namespaced ? object.metadata.namespace : undefined;
    const key = this.objectKey(resource, namespace, name);
    const encodedObject = await this.encodeObject(object, key);
    const response = await this.eventTransaction<{ header?: EtcdHeader; succeeded?: boolean }>(async () => ({
      compare: [{ key: encodeBytes(key), target: "CREATE", create_revision: "0", result: "EQUAL" }],
      success: [await this.putRequest(resource, key, encodedObject)],
      failure: [],
    }));
    if (response.succeeded !== true) {
      throw new ApiError("AlreadyExists", resource.kind + " " + name + " already exists", {
        name,
        kind: resource.kind,
      });
    }
    const stored = cloneObject(object);
    stored.metadata.resourceVersion = revision(response.header?.revision);
    return stored;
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
    const key = this.objectKey(resource, namespace, name);
    const current = expectedResourceVersion === undefined
      ? await this.get(resource, namespace, name)
      : undefined;
    if (expectedResourceVersion === undefined && current === undefined) {
      throw notFound(resource.kind, name, namespace);
    }
    const expected = expectedResourceVersion ?? current?.metadata.resourceVersion;
    if (expected === undefined || !/^\d+$/.test(expected)) {
      throw new ApiError("Conflict", "metadata.resourceVersion must be a valid etcd revision", {
        name,
        kind: resource.kind,
      });
    }
    const encodedObject = await this.encodeObject(object, key);
    const response = await this.eventTransaction<{ header?: EtcdHeader; succeeded?: boolean }>(async () => ({
      compare: [{ key: encodeBytes(key), target: "MOD", mod_revision: expected, result: "EQUAL" }],
      success: [await this.putRequest(resource, key, encodedObject)],
      failure: [],
    }));
    if (response.succeeded !== true) {
      throw new ApiError("Conflict", "the object has been modified; fetch the latest version and try again", {
        name,
        kind: resource.kind,
      });
    }
    const stored = cloneObject(object);
    stored.metadata.resourceVersion = revision(response.header?.revision);
    return stored;
  }

  async delete(
    resource: ResourceDefinition,
    namespace: string | undefined,
    name: string,
    expectedResourceVersion?: string,
  ): Promise<KubernetesObject> {
    const key = this.objectKey(resource, namespace, name);
    const current = await this.get(resource, namespace, name);
    if (current === undefined) throw notFound(resource.kind, name, namespace);
    const expected = expectedResourceVersion ?? current.metadata.resourceVersion;
    if (expected === undefined || !/^\d+$/.test(expected)) {
      throw new ApiError("Conflict", "metadata.resourceVersion must be a valid etcd revision", {
        name,
        kind: resource.kind,
      });
    }
    const response = await this.request<{ header?: EtcdHeader; succeeded?: boolean }>("/v3/kv/txn", {
      compare: [{ key: encodeBytes(key), target: "MOD", mod_revision: expected, result: "EQUAL" }],
      success: [{ request_delete_range: { key: encodeBytes(key), prev_kv: true } }],
      failure: [],
    });
    if (response.succeeded !== true) {
      throw new ApiError("Conflict", "the object has been modified; fetch the latest version and try again", {
        name,
        kind: resource.kind,
      });
    }
    current.metadata.resourceVersion = revision(response.header?.revision);
    return current;
  }

  async transact(operations: StoreTransactionOperation[]): Promise<KubernetesObject[]> {
    if (operations.length === 0) return [];
    const keys = new Set<string>();
    const prepared = await Promise.all(operations.map(async (operation) => {
      const name = operation.object.metadata.name;
      if (typeof name !== "string" || name.length === 0) {
        throw new ApiError("Invalid", "metadata.name is required");
      }
      const namespace = operation.resource.namespaced ? operation.object.metadata.namespace : undefined;
      if (operation.resource.namespaced && typeof namespace !== "string") {
        throw new ApiError("Invalid", "metadata.namespace is required");
      }
      const key = this.objectKey(operation.resource, namespace, name);
      if (keys.has(key)) throw new ApiError("Invalid", "a storage transaction cannot modify the same object more than once");
      keys.add(key);
      const compare = operation.type === "create"
        ? { key: encodeBytes(key), target: "CREATE", create_revision: "0", result: "EQUAL" }
        : { key: encodeBytes(key), target: "MOD", mod_revision: operation.expectedResourceVersion, result: "EQUAL" };
      const encoded = operation.type === "delete" ? undefined : await this.encodeObject(operation.object, key);
      return { operation, compare, key, encoded };
    }));
    const response = await this.eventTransaction<{ header?: EtcdHeader; succeeded?: boolean }>(async () => ({
      compare: prepared.map((entry) => entry.compare),
      success: await Promise.all(prepared.map(({ operation, key, encoded }) => encoded === undefined
        ? { request_delete_range: { key: encodeBytes(key), prev_kv: true } }
        : this.putRequest(operation.resource, key, encoded))),
      failure: [],
    }));
    if (response.succeeded !== true) {
      for (const { operation } of prepared) {
        const name = operation.object.metadata.name as string;
        const namespace = operation.resource.namespaced ? operation.object.metadata.namespace : undefined;
        const current = await this.get(operation.resource, namespace, name);
        if (operation.type === "create") {
          if (current !== undefined) {
            throw new ApiError("AlreadyExists", operation.resource.kind + " " + name + " already exists", {
              name,
              kind: operation.resource.kind,
            });
          }
          continue;
        }
        if (current === undefined) throw notFound(operation.resource.kind, name, namespace);
        if (current.metadata.resourceVersion !== operation.expectedResourceVersion) {
          throw new ApiError("Conflict", "the object has been modified; fetch the latest version and try again", {
            name,
            kind: operation.resource.kind,
          });
        }
      }
      throw new ApiError("Conflict", "storage transaction preconditions changed; retry the request");
    }

    const committedRevision = revision(response.header?.revision);
    return prepared.map(({ operation }) => {
      const stored = cloneObject(operation.object);
      stored.metadata.resourceVersion = committedRevision;
      return stored;
    });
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
      canStartSharedWatch = lastRevision === currentRevision;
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
          () => upstreamRevision, (error) => upstream.fail(error), () => upstream.reuseDecodedValues,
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

    void this.consumeWatch(options, queue, controller.signal, () => closed, (nextRevision) => {
      if (lastRevision === undefined || nextRevision > lastRevision) lastRevision = nextRevision;
    }, () => lastRevision, fail);

    return { initial, resourceVersion: watchResourceVersion, events: queue, close };
  }

  private watchSnapshot(options: WatchOptions): Promise<StoreList> {
    const node = options.podNodeName;
    const project = (object: KubernetesObject): KubernetesObject => options.projectInitialObject?.(object) ?? object;
    if (node === undefined) {
      const items: KubernetesObject[] = [];
      return this.scanSnapshot(options.resource, options.namespace, (object) => {
        items.push(project(options.metadataFields === undefined ? object : projectObjectMetadata(object, options.metadataFields)));
      }, () => { items.length = 0; }, undefined, undefined, options.signal).then((snapshotRevision) => ({ revision: snapshotRevision, items }));
    }
    return this.podSnapshot(options.resource, options.namespace, node, options.metadataFields === undefined ?
      undefined : { metadataFields: options.metadataFields }).then((snapshot) => options.projectInitialObject === undefined ? snapshot :
        { ...snapshot, items: snapshot.items.map(project) });
  }

  private podSnapshot(
    resource: ResourceDefinition, namespace: string | undefined, node: string, projection?: StoreListProjection,
    revision?: string, limit?: number, after?: StoreListPageOptions["after"],
  ): Promise<StoreListPage> {
    const key = JSON.stringify([this.collectionPrefix(resource, namespace), revision ?? null]);
    let batch = this.podSnapshotBatches.get(key);
    if (batch === undefined) {
      const created: PodSnapshotBatch = { resource, namespace, revision, requests: [] };
      batch = created;
      this.podSnapshotBatches.set(key, created);
      // Collect requests arriving in this turn before choosing the snapshot revision.
      created.scheduled = setImmediate(() => {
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
    return new Promise<StoreListPage>((resolve, reject) => batch.requests.push({
      node, projection: fields, limit, after: after === undefined ? undefined : { ...after }, more: false, items: [], resolve, reject,
    }));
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
    let remaining = batch.requests.length;
    const revision = await this.scanSnapshot(batch.resource, batch.namespace, (object) => {
      const node = nodes.get(podNodeNameFor(object));
      if (node === undefined) return;
      for (const request of node.requests) {
        if (request.more) continue;
        const after = request.after;
        if (after !== undefined && compareListKeys(object.metadata.namespace ?? "", object.metadata.name ?? "", after.namespace, after.name) <= 0) continue;
        if (request.limit !== undefined && request.items.length === request.limit) {
          request.more = true;
          remaining--;
          continue;
        }
        const projection = request.projection;
        request.items.push(projection !== undefined ? projectStoreObject(object, projection) :
          request === node.lastFull ? object : cloneStoredObject(object));
      }
      if (remaining === 0) return false;
    }, () => {
      remaining = batch.requests.length;
      for (const request of batch.requests) {
        request.items.length = 0;
        request.more = false;
      }
    }, batch.revision, start);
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
    reuseSharedDecodes?: () => boolean,
  ): Promise<void> {
    let delayMs = 100;
    const key = this.collectionPrefix(options.resource, options.namespace);
    while (!isClosed()) {
      try {
        const attempt = new AbortController();
        let reader: ReadableStreamDefaultReader<Uint8Array> | undefined;
        try {
          const startRevision = getLastRevision();
          const response = await this.openWatch(key, startRevision, AbortSignal.any([signal, attempt.signal]), options.allowBookmarks === true);
          if (response.body === null) throw mapEtcdError("etcd watch response has no body");
          reader = response.body.getReader();
          const decoder = new TextDecoder();
          const decodeCache: WatchDecodeCache | undefined = this.transformer === undefined &&
            (options.projectedObjectsOwned === true || reuseSharedDecodes !== undefined) ? {} : undefined;
          const activeDecodeCache = (): WatchDecodeCache | undefined => {
            if (reuseSharedDecodes?.() !== false) return decodeCache;
            if (decodeCache !== undefined) decodeCache.last = undefined;
            return undefined;
          };
          let buffered = "";
          while (!isClosed()) {
            const chunk = await reader.read();
            if (chunk.value?.byteLength) delayMs = 100;
            buffered += decoder.decode(chunk.value, { stream: !chunk.done });
            let lineBreak = buffered.indexOf("\n");
            while (lineBreak >= 0) {
              const line = buffered.slice(0, lineBreak).trim();
              buffered = buffered.slice(lineBreak + 1);
              if (line !== "") await this.processWatchMessage(line, options, queue, saveRevision, getLastRevision, activeDecodeCache());
              lineBreak = buffered.indexOf("\n");
            }
            if (chunk.done) break;
          }
          if (buffered.trim() !== "") await this.processWatchMessage(buffered.trim(), options, queue, saveRevision, getLastRevision, activeDecodeCache());
          if (!isClosed()) throw new Error("etcd watch stream ended");
        } finally {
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
          throw new ApiError("Gone", "watch consumer fell behind; reconnect and relist the resource");
        }
        saveRevision(progress);
      }
    }
    // A transaction can emit several events at one revision. Commit the resume point only
    // after the whole response has entered the queue, so a failed decode can be replayed.
    let newestRevision: bigint | undefined;
    const project = (object: KubernetesObject): KubernetesObject => options.metadataFields === undefined ? object :
      projectObjectMetadata(object, options.metadataFields);
    for (const event of result.events ?? []) {
      const eventRevision = BigInt(revision(event.kv?.mod_revision, result.header?.revision ?? "0"));
      if (event.type === "DELETE") {
        const previousKv = event.prev_kv;
        if (previousKv === undefined) {
          throw new ApiError("Gone", "watch deletion is missing its previous object; reconnect and relist the resource");
        }
        const cached = decodeCache?.last;
        const original = cached !== undefined && cached.key === previousKv.key && cached.revision === previousKv.mod_revision ?
          cached.object : await this.decodeObject(previousKv);
        if (decodeCache !== undefined) decodeCache.last = undefined;
        if (options.podNodeName === undefined || podNodeNameFor(original) === options.podNodeName) {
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
          if (projected !== undefined && !queue.push(projected)) {
            throw new ApiError("Gone", "watch consumer fell behind; reconnect and relist the resource");
          }
        }
      } else {
        // The JSON gateway may omit PUT, the default value of the protobuf enum.
        if ((event.type !== undefined && event.type !== "PUT") || event.kv === undefined) {
          throw mapEtcdError("etcd returned an invalid watch event");
        }
        const object = await this.decodeObject(event.kv);
        const cached = decodeCache?.last;
        const previousKv = event.prev_kv;
        const previous = previousKv === undefined ? undefined :
          cached !== undefined && cached.key === previousKv.key && cached.revision === previousKv.mod_revision ?
            cached.object : await this.decodeObject(previousKv);
        const change: StoreChange = {
          type: event.kv.create_revision === event.kv.mod_revision ? "ADDED" : "MODIFIED",
          revision: eventRevision.toString(), object, ...(previous === undefined ? {} : { previous }),
        };
        if (watchMatchesPodNode(change, options.podNodeName) &&
          (!options.metadataChangesOnly || watchMetadataChanged(change, options.metadataFields))) {
          let projected: StoreChange | undefined = change;
          if (options.projectLiveChange !== undefined) {
            projected = projectWatchChange(change, options.projectLiveChange, options.projectedObjectsOwned === true, options.podNodeName);
          } else {
            change.object = project(object);
            if (previous !== undefined) change.previous = project(previous);
          }
          if (projected !== undefined && !queue.push(projected)) throw new ApiError("Gone", "watch consumer fell behind; reconnect and relist the resource");
        }
        if (decodeCache !== undefined) {
          const { key, mod_revision: revision, value } = event.kv;
          decodeCache.last = key !== undefined && revision !== undefined && value !== undefined && value.length <= maxCachedWatchValueLength ?
            { key, revision, object } : undefined;
        }
      }
      if (newestRevision === undefined || eventRevision > newestRevision) newestRevision = eventRevision;
    }
    if (newestRevision !== undefined) {
      saveRevision(newestRevision);
      // etcd watch responses contain complete revisions unless fragmentation is requested.
      const completed = newestRevision.toString();
      if (options.allowBookmarks && options.bookmarkCompleteRevisions &&
        !(queue.completeRevision?.(completed) ?? queue.push({ type: "BOOKMARK", revision: completed }))) {
        throw new ApiError("Gone", "watch consumer fell behind; reconnect and relist the resource");
      }
    }
  }

  private async openWatch(key: string, startRevision: bigint | undefined, signal: AbortSignal, progressNotify: boolean): Promise<Response> {
    const request: Record<string, unknown> = {
      key: encodeBytes(key),
      range_end: prefixRangeEnd(key),
      prev_kv: true,
      ...(progressNotify ? { progress_notify: true } : {}),
    };
    if (startRevision !== undefined) request.start_revision = (startRevision + 1n).toString();
    let lastError: unknown;
    const endpoint = this.endpoints[this.nextEndpoint++ % this.endpoints.length] ?? this.endpoints[0];
    if (endpoint === undefined) throw mapEtcdError("no etcd endpoint is configured");
    try {
      const response = await this.transport.fetch(endpoint + "/v3/watch", {
        method: "POST",
        headers: this.headers(),
        body: JSON.stringify({ create_request: request }),
        signal,
        headersTimeoutMs: this.requestTimeoutMs,
      }, true);
      if (!response.ok) {
        throw mapEtcdError(parseErrorText(await response.text()), response.status);
      }
      return response;
    } catch (error) {
      lastError = error;
    }
    if (lastError instanceof Error && lastError.name === "AbortError") throw lastError;
    throw lastError instanceof ApiError ? lastError : mapEtcdError(String(lastError));
  }

  private async putRequest(resource: ResourceDefinition, key: string, encoded: string): Promise<Record<string, unknown>> {
    const lease = isExpiringEvent(resource) && this.eventTtlSeconds > 0 ? await this.getEventLease() : undefined;
    return { request_put: { key: encodeBytes(key), value: encoded, ...(lease === undefined ? {} : { lease }) } };
  }

  private getEventLease(): Promise<string> {
    const operation = this.eventLeaseQueue.then(async () => {
      const now = Date.now();
      const ttl = this.eventTtlSeconds;
      const reuse = Math.min(60, Math.floor(ttl * 0.05), 9_223_372_036 - ttl);
      const current = this.eventLease;
      if (current !== undefined && current.uses < 1000 && now + ttl * 1000 < current.expiresAt &&
        now + (ttl + reuse) * 1000 > current.expiresAt) {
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

  private async eventTransaction<T>(build: () => Promise<Record<string, unknown>>): Promise<T> {
    for (let attempt = 0; ; attempt += 1) {
      const body = await build();
      try {
        return await this.request<T>("/v3/kv/txn", body);
      } catch (error) {
        if (!(error instanceof MissingEtcdLeaseError) || attempt >= 2) throw error;
        this.eventLease = undefined;
      }
    }
  }

  private async request<T>(path: string, body: Record<string, unknown>, signal?: AbortSignal): Promise<T> {
    let lastError: unknown;
    for (let attempt = 0; attempt < this.endpoints.length; attempt += 1) {
      signal?.throwIfAborted();
      const endpoint = this.endpoints[this.nextEndpoint++ % this.endpoints.length];
      if (endpoint === undefined) continue;
      try {
        const response = await this.transport.fetch(endpoint + path, {
          method: "POST",
          headers: this.headers(),
          body: JSON.stringify(body),
          signal: signal === undefined ? AbortSignal.timeout(this.requestTimeoutMs) :
            AbortSignal.any([signal, AbortSignal.timeout(this.requestTimeoutMs)]),
        });
        const text = await response.text();
        if (!response.ok) {
          const message = parseErrorText(text);
          if (/requested lease not found/i.test(message)) throw new MissingEtcdLeaseError(message);
          throw mapEtcdError(message, response.status);
        }
        return JSON.parse(text) as T;
      } catch (error) {
        signal?.throwIfAborted();
        if (error instanceof MissingEtcdLeaseError) throw error;
        if (error instanceof ApiError && error.reason !== "ServiceUnavailable") throw error;
        lastError = error;
      }
    }
    const message = lastError instanceof Error ? lastError.message : String(lastError ?? "no etcd endpoint is available");
    if (lastError instanceof EtcdStorageQuotaError) throw lastError;
    throw new ApiError("ServiceUnavailable", "etcd is unavailable: " + message);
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
    const stored = cloneObject(object);
    delete stored.metadata.resourceVersion;
    const plaintext = Buffer.from(JSON.stringify(stored), "utf8");
    const encoded = this.transformer === undefined ? plaintext : await this.transformer.encode(plaintext, key);
    return encodeBytes(encoded);
  }

  private async decodeObject(keyValue: EtcdKeyValue): Promise<KubernetesObject> {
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
    } catch (error) {
      const detail = error instanceof Error ? ": " + error.message : "";
      throw mapEtcdError("etcd contains an unreadable Kubernetes object" + detail);
    }
    object.metadata.resourceVersion = revision(keyValue.mod_revision);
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
