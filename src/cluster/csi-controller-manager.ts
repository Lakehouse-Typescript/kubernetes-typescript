import { record, records } from "../api/json.js";
import { getLabel } from "../api/label-selector-validation.js";
import { persistentVolumeProtectionFinalizer, volumeGroupSnapshotContentFinalizer as groupSnapshotContentFinalizer } from "../api/finalizers.js";
import { runWatchLoop } from "../storage/watch-loop.js";
import * as grpc from "@grpc/grpc-js";
import * as protoLoader from "@grpc/proto-loader";
import { isDeepStrictEqual } from "node:util";
import { fileURLToPath } from "node:url";
import type { ResourceDefinition } from "../api/resources.js";
import type { KubernetesObject } from "../api/types.js";
import { parseResourceQuantity } from "../scheduler/quantities.js";
import {
  persistentVolumeClaimStorageClass,
  persistentVolumeClaimVolumeName,
  persistentVolumeMatchesClaim,
  persistentVolumeNodeAffinityMatches,
  persistentVolumeSupportsAccessModes,
} from "../storage/persistent-volume-matching.js";
import type { ObjectStore, StoreChange } from "../storage/object-store.js";
import { allowsClaimReference } from "../storage/reference-grant.js";
import { ephemeralClaimIsForPod, podVolumeClaimName } from "../storage/ephemeral-volume.js";
import { csiAccessModes } from "../storage/csi-access-modes.js";
import { csiAttachmentName } from "../storage/csi-identifiers.js";
import {
  csiDriverForProvisioner, inlineMigrationVolume, translatedPersistentVolume, translatedStorageClass,
} from "../storage/csi-migration.js";
import { ApiError } from "../api/errors.js";
import { ControllerEventRecorder } from "./controller-event-recorder.js";
import { NamespacedReconcileQueue } from "./namespaced-reconcile-queue.js";
import { forEachConcurrently } from "./slow-start-batch.js";

type RecordValue = Record<string, unknown>;
type CsiClient = grpc.Client & Record<string, unknown>;
type CsiUnaryMethod = (
  request: object,
  metadata: grpc.Metadata,
  options: grpc.CallOptions,
  callback: grpc.requestCallback<object>,
) => grpc.ClientUnaryCall;
type CsiPackage = { csi: { v1: {
  Controller: grpc.ServiceClientConstructor;
  GroupController: grpc.ServiceClientConstructor;
  Identity: grpc.ServiceClientConstructor;
} } };

class CsiExpansionResponseError extends Error {
  readonly code = grpc.status.INVALID_ARGUMENT;

  constructor(driver: string) {
    super("CSI driver " + driver + " returned an invalid expanded capacity");
  }
}

interface CsiSecretReference {
  name: string;
  namespace: string;
}

interface DesiredAttachment {
  name: string;
  driver: string;
  nodeName: string;
  nodeId?: string;
  persistentVolumeName?: string;
  inlineVolumeSpec?: RecordValue;
  volumeHandle: string;
  readOnly: boolean;
  accessModes?: string[];
  exclusive: boolean;
  pod: KubernetesObject;
}

interface SnapshotVolumeSource {
  namespace: string;
  name: string;
  uid: string;
  snapshotHandle: string;
  resource: ResourceDefinition;
}

interface CloneVolumeSource {
  namespace: string;
  name: string;
  uid: string;
  volumeHandle: string;
  resource: ResourceDefinition;
}

type ClaimDataSource =
  | { kind: "snapshot"; namespace: string; name: string }
  | { kind: "clone"; namespace: string; name: string }
  | { kind: "unsupported" }
  | undefined;

export interface CsiControllerManagerOptions {
  endpoints?: ReadonlyMap<string, string> | Record<string, string>;
  requestTimeoutMs?: number;
  retryIntervalMs?: number;
  onError?: (error: unknown) => void;
  volumeGroupSnapshots?: boolean;
}

const finalizerPrefix = "external-attacher/";
const provisionerFinalizer = "external-provisioner.volume.kubernetes.io/finalizer";
const nodeIdAnnotation = "csi.alpha.kubernetes.io/node-id";
const storageProvisionerAnnotation = "volume.kubernetes.io/storage-provisioner";
const betaStorageProvisionerAnnotation = "volume.beta.kubernetes.io/storage-provisioner";
const provisionedByAnnotation = "pv.kubernetes.io/provisioned-by";
const migratedToAnnotation = "pv.kubernetes.io/migrated-to";
const deletionSecretNameAnnotation = "volume.kubernetes.io/provisioner-deletion-secret-name";
const deletionSecretNamespaceAnnotation = "volume.kubernetes.io/provisioner-deletion-secret-namespace";
const nodeExpansionNotRequiredAnnotation = "volume.kubernetes.io/node-expansion-not-required";
const resizeConditionTypes = ["Resizing", "FileSystemResizePending", "ControllerResizeError", "NodeResizeError"];
const snapshotContentFinalizer = "snapshot.storage.kubernetes.io/volumesnapshotcontent-bound-protection";
const snapshotSourceProtectionFinalizer = "provisioner.storage.kubernetes.io/volumesnapshot-as-source-protection";
const cloneSourceProtectionFinalizer = "provisioner.storage.kubernetes.io/cloning-protection";
const snapshotDeletionSecretNameAnnotation = "snapshot.storage.kubernetes.io/deletion-secret-name";
const snapshotDeletionSecretNamespaceAnnotation = "snapshot.storage.kubernetes.io/deletion-secret-namespace";
const snapshotterSecretNameParameter = "csi.storage.k8s.io/snapshotter-secret-name";
const snapshotterSecretNamespaceParameter = "csi.storage.k8s.io/snapshotter-secret-namespace";
const snapshotterListSecretNameParameter = "csi.storage.k8s.io/snapshotter-list-secret-name";
const snapshotterListSecretNamespaceParameter = "csi.storage.k8s.io/snapshotter-list-secret-namespace";
const volumeGroupSnapshotHandleAnnotation = "groupsnapshot.storage.k8s.io/volumeGroupSnapshotHandle";
const groupSnapshotApiGroup = "groupsnapshot.storage.k8s.io";
const groupSnapshotBeingDeletedAnnotation = "groupsnapshot.storage.kubernetes.io/volumegroupsnapshot-being-deleted";
const groupSnapshotBeingCreatedAnnotation = "groupsnapshot.storage.kubernetes.io/volumegroupsnapshot-being-created";
const groupSnapshotDeletionSecretNameAnnotation = "groupsnapshot.storage.kubernetes.io/deletion-secret-name";
const groupSnapshotDeletionSecretNamespaceAnnotation = "groupsnapshot.storage.kubernetes.io/deletion-secret-namespace";
const groupSnapshotterSecretNameParameter = "csi.storage.k8s.io/group-snapshotter-secret-name";
const groupSnapshotterSecretNamespaceParameter = "csi.storage.k8s.io/group-snapshotter-secret-namespace";
const groupSnapshotterGetSecretNameParameter = "csi.storage.k8s.io/group-snapshotter-get-secret-name";
const groupSnapshotterGetSecretNamespaceParameter = "csi.storage.k8s.io/group-snapshotter-get-secret-namespace";
const groupSnapshotSecretParameters = new Set([
  groupSnapshotterSecretNameParameter,
  groupSnapshotterSecretNamespaceParameter,
  groupSnapshotterGetSecretNameParameter,
  groupSnapshotterGetSecretNamespaceParameter,
]);
const controllerModifySecretNameAnnotation = "volume.kubernetes.io/controller-modify-secret-name";
const controllerModifySecretNamespaceAnnotation = "volume.kubernetes.io/controller-modify-secret-namespace";
const snapshotApiGroup = "snapshot.storage.k8s.io";
const outOfServiceTaint = "node.kubernetes.io/out-of-service";
const maximumUnmountWaitMs = 6 * 60_000;
const concurrentVolumes = 32;
// A pass goes on without the driver calls that take longer than this.
const slowOperationMs = 1_000;
const referenceGrantApiGroup = "gateway.networking.k8s.io";
const protoOptions: protoLoader.Options = {
  keepCase: true,
  longs: String,
  enums: String,
  defaults: true,
  arrays: true,
  objects: true,
  oneofs: true,
};
const protoPath = fileURLToPath(new URL("../../upstream/v1.37/csi/csi.proto", import.meta.url));
const csiPackage = grpc.loadPackageDefinition(protoLoader.loadSync(protoPath, protoOptions)) as unknown as CsiPackage;


function stringValue(value: unknown): string | undefined {
  return typeof value === "string" ? value : undefined;
}

function stringMap(value: unknown): Record<string, string> {
  const source = record(value) ?? {};
  return Object.fromEntries(Object.entries(source).flatMap(([key, entry]) =>
    typeof entry === "string" ? [[key, entry]] : []));
}

function strings(value: unknown): string[] {
  return Array.isArray(value) ? value.filter((entry): entry is string => typeof entry === "string") : [];
}

function setCondition(conditions: unknown, condition: RecordValue): RecordValue[] {
  const items = records(conditions);
  const type = stringValue(condition.type);
  if (type === undefined) return items;
  const existing = items.find((entry) => entry.type === type);
  const unchanged = existing !== undefined && existing.status === condition.status &&
    existing.reason === condition.reason && existing.message === condition.message;
  const next = unchanged ? existing : { ...condition, lastTransitionTime: new Date().toISOString() };
  return [...items.filter((entry) => entry.type !== type), next];
}

function removeConditions(conditions: unknown, types: readonly string[]): RecordValue[] {
  const removed = new Set(types);
  return records(conditions).filter((condition) => !removed.has(stringValue(condition.type) ?? ""));
}

function objectName(object: KubernetesObject): string {
  return object.metadata.name ?? "";
}

function namespacedName(namespace: string, name: string): string {
  return namespace + "/" + name;
}

function multiAttachAllowed(modes: string[]): boolean {
  return modes.length === 0 || modes[0] === "ReadWriteMany" || modes[0] === "ReadOnlyMany";
}

function podChangeMatters({ type, object, previous }: StoreChange): boolean {
  return type !== "MODIFIED" || previous === undefined || record(object.status)?.phase !== record(previous.status)?.phase ||
    record(object.spec)?.nodeName !== record(previous.spec)?.nodeName;
}

function finalizerName(driver: string): string {
  const sanitized = driver.replace(/[^a-zA-Z0-9-]/g, "-");
  return finalizerPrefix + sanitized + (sanitized.endsWith("-") ? "X" : "");
}

function csiEndpoint(value: string): string {
  const endpoint = value.trim();
  if (endpoint.startsWith("unix://")) {
    const socket = endpoint.slice("unix://".length);
    if (!socket.startsWith("/")) throw new Error("CSI controller endpoint must use an absolute Unix socket path");
    return endpoint;
  }
  if (endpoint.startsWith("/")) return "unix://" + endpoint;
  throw new Error("CSI controller endpoint must be a Unix socket path or unix:///absolute/path");
}

function csiClient(endpoint: string): CsiClient {
  return new csiPackage.csi.v1.Controller(endpoint, grpc.credentials.createInsecure()) as CsiClient;
}

function csiIdentityClient(endpoint: string): CsiClient {
  return new csiPackage.csi.v1.Identity(endpoint, grpc.credentials.createInsecure()) as CsiClient;
}

function csiGroupControllerClient(endpoint: string): CsiClient {
  return new csiPackage.csi.v1.GroupController(endpoint, grpc.credentials.createInsecure()) as CsiClient;
}

function controllerCall<Response extends RecordValue>(
  client: CsiClient,
  methodName: string,
  request: object,
  timeoutMs: number,
  signal: AbortSignal,
): Promise<Response> {
  const method = client[methodName] as CsiUnaryMethod | undefined;
  if (method === undefined) return Promise.reject(new Error("CSI service does not implement " + methodName));
  if (signal.aborted) return Promise.reject(new Error("CSI " + methodName + " call was aborted"));

  return new Promise<Response>((resolve, reject) => {
    let call: grpc.ClientUnaryCall | undefined;
    let settled = false;
    const finish = (error?: Error, response?: object): void => {
      if (settled) return;
      settled = true;
      signal.removeEventListener("abort", abortCall);
      if (error !== undefined) reject(error);
      else resolve((record(response) ?? {}) as Response);
    };
    const abortCall = (): void => {
      call?.cancel();
      finish(new Error("CSI " + methodName + " call was aborted"));
    };
    const callback: grpc.requestCallback<object> = (error, response) => finish(error ?? undefined, response);
    try {
      call = method.call(
        client,
        request,
        new grpc.Metadata(),
        { deadline: new Date(Date.now() + timeoutMs) },
        callback,
      );
      signal.addEventListener("abort", abortCall, { once: true });
      if (signal.aborted) abortCall();
    } catch (error) {
      finish(error instanceof Error ? error : new Error(String(error)));
    }
  });
}

function csiAccessMode(modes: string[]): number {
  if (modes.includes("ReadWriteOncePod")) return 6;
  if (modes.includes("ReadWriteMany")) return 5;
  if (modes[0] === "ReadOnlyMany") return 3;
  return 1;
}

function csiVolumeCapability(pv: KubernetesObject, modes = csiAccessModes(pv.spec?.accessModes)): RecordValue {
  const spec = record(pv.spec) ?? {};
  const csi = record(spec.csi) ?? {};
  const accessType = stringValue(spec.volumeMode) === "Block"
    ? { block: {} }
    : { mount: { fs_type: stringValue(csi.fsType) ?? "", mount_flags: strings(spec.mountOptions) } };
  return { ...accessType, access_mode: { mode: csiAccessMode(modes) } };
}

function asStringMap(value: unknown): Record<string, string> {
  const source = record(value) ?? {};
  return Object.fromEntries(Object.entries(source).flatMap(([key, entry]) =>
    typeof entry === "string" ? [[key, entry]] : []));
}

function csiCreateVolumeCapabilities(
  claim: KubernetesObject,
  storageClass: KubernetesObject,
  fsType: string,
): RecordValue[] {
  const claimSpec = record(claim.spec) ?? {};
  const block = stringValue(claimSpec.volumeMode) === "Block";
  const mountFlags = strings(storageClass.mountOptions);
  const modes = strings(claimSpec.accessModes);
  if (modes.length === 0) throw new Error("PersistentVolumeClaim has no accessModes");
  return modes.map((mode) => {
    const accessMode: Record<string, number> = {
      ReadWriteOnce: 1,
      ReadOnlyMany: 3,
      ReadWriteMany: 5,
      ReadWriteOncePod: 6,
    };
    const csiMode = accessMode[mode];
    if (csiMode === undefined) throw new Error("unsupported PersistentVolumeClaim access mode " + mode);
    const accessType = block ? { block: {} } : { mount: { fs_type: fsType, mount_flags: mountFlags } };
    return { ...accessType, access_mode: { mode: csiMode } };
  });
}

function volumeNodeAffinity(topologies: unknown): RecordValue | undefined {
  const terms = records(topologies).flatMap((topology) => {
    const segments = stringMap(topology.segments);
    const expressions = Object.entries(segments).map(([key, value]) => ({ key, operator: "In", values: [value] }));
    return expressions.length === 0 ? [] : [{ matchExpressions: expressions }];
  });
  return terms.length === 0 ? undefined : { required: { nodeSelectorTerms: terms } };
}

function topologySegments(value: unknown): Record<string, string> | undefined {
  const segments = record(value)?.segments;
  if (record(segments) === undefined) return undefined;
  const parsed = stringMap(segments);
  if (Object.keys(parsed).length === 0 || Object.keys(parsed).length !== Object.keys(record(segments) ?? {}).length) {
    return undefined;
  }
  return parsed;
}

function sameTopology(left: unknown, right: unknown): boolean {
  const leftSegments = topologySegments(left);
  const rightSegments = topologySegments(right);
  if (leftSegments === undefined || rightSegments === undefined) return false;
  const leftKeys = Object.keys(leftSegments);
  const rightKeys = Object.keys(rightSegments);
  return leftKeys.length === rightKeys.length && leftKeys.every((key) => leftSegments[key] === rightSegments[key]);
}

function accessibleTopologiesSatisfyRequirements(accessible: RecordValue[], requisite: RecordValue[]): boolean {
  if (accessible.length === 0 || requisite.length === 0 || accessible.some((topology) => topologySegments(topology) === undefined)) {
    return false;
  }
  const unique = new Set(accessible.map((topology) => JSON.stringify(topologySegments(topology))));
  if (unique.size !== accessible.length) return false;
  if (accessible.length < requisite.length) {
    return accessible.every((topology) => requisite.some((candidate) => sameTopology(topology, candidate)));
  }
  return requisite.every((topology) => accessible.some((candidate) => sameTopology(topology, candidate)));
}

function matchesAllowedTopologies(nodeLabels: Record<string, string>, allowedTopologies: unknown): boolean {
  const terms = records(allowedTopologies);
  if (terms.length === 0) return true;
  return terms.some((term) => {
    const requirements = records(term.matchLabelExpressions);
    return requirements.length > 0 && requirements.every((requirement) => {
      const key = stringValue(requirement.key);
      const values = strings(requirement.values);
      return key !== undefined && nodeLabels[key] !== undefined && values.includes(nodeLabels[key]);
    });
  });
}

export class CsiControllerManager {
  private readonly onError: (error: unknown) => void;
  private readonly requestTimeoutMs: number;
  private readonly retryIntervalMs: number;
  private readonly volumeGroupSnapshots: boolean;
  private readonly endpoints: Map<string, string>;
  private readonly clients = new Map<string, CsiClient>();
  private readonly groupClients = new Map<string, CsiClient>();
  private readonly identityClients = new Map<string, CsiClient>();
  private readonly controllerCapabilities = new Map<CsiClient, Set<string>>();
  private readonly groupControllerCapabilities = new Map<CsiClient, Set<string>>();
  private readonly pluginCapabilities = new Map<CsiClient, Set<string>>();
  private readonly volumeExpansionTypes = new Map<CsiClient, string>();
  private readonly retryAfter = new Map<string, number>();
  private readonly operations = new Map<string, Promise<void>>();
  private readonly detachRequested = new Map<string, number>();
  private readonly multiAttachReported = new Set<string>();
  private readonly events: ControllerEventRecorder;
  private queue: NamespacedReconcileQueue | undefined;
  private conflict: ApiError | undefined;
  private retryTimer: ReturnType<typeof setInterval> | undefined;

  constructor(
    private readonly store: ObjectStore,
    private readonly registry: { getByPlural(plural: string, group?: string, version?: string): ResourceDefinition | undefined },
    options: CsiControllerManagerOptions = {},
  ) {
    this.onError = options.onError ?? ((error) => console.error("CSI controller reconciliation failed", error));
    this.requestTimeoutMs = options.requestTimeoutMs ?? 15_000;
    this.retryIntervalMs = options.retryIntervalMs ?? 5_000;
    this.volumeGroupSnapshots = options.volumeGroupSnapshots === true;
    this.events = new ControllerEventRecorder(store, registry.getByPlural("events", "", "v1"), "attachdetach-controller");
    const configured = options.endpoints ?? new Map<string, string>();
    this.endpoints = configured instanceof Map ? new Map(configured) : new Map(Object.entries(configured));
    if (!Number.isSafeInteger(this.requestTimeoutMs) || this.requestTimeoutMs <= 0) {
      throw new Error("CSI controller request timeout must be a positive integer number of milliseconds");
    }
    if (!Number.isSafeInteger(this.retryIntervalMs) || this.retryIntervalMs <= 0) {
      throw new Error("CSI controller retry interval must be a positive integer number of milliseconds");
    }
    for (const [driver, endpoint] of this.endpoints) {
      if (driver.trim() === "") throw new Error("CSI controller endpoint driver names must not be empty");
      const address = csiEndpoint(endpoint);
      this.clients.set(driver, csiClient(address));
      if (this.volumeGroupSnapshots) this.groupClients.set(driver, csiGroupControllerClient(address));
      this.identityClients.set(driver, csiIdentityClient(address));
    }
  }

  private volumeGroupSnapshotResource(plural: string): ResourceDefinition | undefined {
    if (!this.volumeGroupSnapshots) return undefined;
    return this.registry.getByPlural(plural, groupSnapshotApiGroup, "v1beta2");
  }

  async run(signal: AbortSignal): Promise<void> {
    const resources: ResourceDefinition[] = [
      this.registry.getByPlural("pods", "", "v1"),
      this.registry.getByPlural("persistentvolumeclaims", "", "v1"),
      this.registry.getByPlural("persistentvolumes", "", "v1"),
      this.registry.getByPlural("volumeattachments", "storage.k8s.io", "v1"),
      this.registry.getByPlural("csidrivers", "storage.k8s.io", "v1"),
      this.registry.getByPlural("csinodes", "storage.k8s.io", "v1"),
      this.registry.getByPlural("storageclasses", "storage.k8s.io", "v1"),
      this.registry.getByPlural("nodes", "", "v1"),
    ].filter((resource): resource is ResourceDefinition => resource !== undefined);
    if (resources.length !== 8) return;
    const volumeSnapshotResource = this.registry.getByPlural("volumesnapshots", snapshotApiGroup, "v1");
    if (volumeSnapshotResource !== undefined) resources.push(volumeSnapshotResource);
    const snapshotContentResource = this.registry.getByPlural("volumesnapshotcontents", "snapshot.storage.k8s.io", "v1");
    if (snapshotContentResource !== undefined) resources.push(snapshotContentResource);
    const groupSnapshotContentResource = this.volumeGroupSnapshotResource("volumegroupsnapshotcontents");
    if (groupSnapshotContentResource !== undefined) resources.push(groupSnapshotContentResource);
    const groupSnapshotClassResource = this.volumeGroupSnapshotResource("volumegroupsnapshotclasses");
    if (groupSnapshotClassResource !== undefined) resources.push(groupSnapshotClassResource);
    const volumeAttributesClassResource = this.registry.getByPlural("volumeattributesclasses", "storage.k8s.io", "v1");
    if (volumeAttributesClassResource !== undefined) resources.push(volumeAttributesClassResource);
    const referenceGrantResource = this.registry.getByPlural("referencegrants", referenceGrantApiGroup, "v1beta1") ??
      this.registry.getByPlural("referencegrants", referenceGrantApiGroup, "v1");
    if (referenceGrantResource !== undefined) resources.push(referenceGrantResource);

    const queue = new NamespacedReconcileQueue(signal, () => this.reconcile(signal), this.onError);
    this.queue = queue;
    this.retryTimer = setInterval(() => {
      void queue.request();
    }, this.retryIntervalMs);
    this.retryTimer.unref();
    const stopRetryTimer = (): void => {
      if (this.retryTimer !== undefined) clearInterval(this.retryTimer);
      for (const client of this.clients.values()) client.close();
      for (const client of this.groupClients.values()) client.close();
      for (const client of this.identityClients.values()) client.close();
      this.clients.clear();
      this.groupClients.clear();
      this.identityClients.clear();
    };
    signal.addEventListener("abort", stopRetryTimer, { once: true });
    if (signal.aborted) stopRetryTimer();
    try {
      await this.requestReconcile(signal);
      await Promise.all(resources.map((resource) => this.watchResource(resource, signal)));
    } finally {
      signal.removeEventListener("abort", stopRetryTimer);
      stopRetryTimer();
      await queue.settled();
      await Promise.all(this.operations.values());
    }
  }

  private async watchResource(resource: ResourceDefinition, signal: AbortSignal): Promise<void> {
    await runWatchLoop(this.store, { resource, includeInitialState: true }, signal, {
      // The watch does not wait for the pass, so a burst of changes needs one pass instead of one for each change.
      onInitial: (changes) => { if (changes.length > 0) void this.requestReconcile(signal); },
      onChange: (change) => {
        if (resource.kind !== "Pod" || podChangeMatters(change)) void this.requestReconcile(signal);
      },
      onReconnect: () => { void this.requestReconcile(signal); },
      onError: this.onError,
    });
  }

  private requestReconcile(signal: AbortSignal): Promise<void> {
    this.queue ??= new NamespacedReconcileQueue(signal, () => this.reconcile(signal), this.onError);
    return this.queue.request();
  }

  // Handles volumes in parallel. A driver call that takes long goes on after the pass, so it holds up only
  // its own volume, and a failure of one volume does not end the pass for the others.
  private async forEachVolume<T>(
    phase: string, items: Iterable<T>, keyOf: (item: T) => string, signal: AbortSignal, run: (item: T) => Promise<void>,
  ): Promise<void> {
    let passed = false;
    const pass = forEachConcurrently(items, concurrentVolumes, async (item) => {
      if (passed || signal.aborted) return;
      const key = phase + ":" + keyOf(item);
      if (this.operations.has(key)) return;
      const operation = run(item).catch((error: unknown) => {
        if (signal.aborted) return;
        if (error instanceof ApiError && error.reason === "Conflict") this.conflict ??= error;
        else this.onError(error);
      }).finally(() => {
        this.operations.delete(key);
        if (passed) void this.queue?.request();
      });
      this.operations.set(key, operation);
      await operation;
    });
    let timer: ReturnType<typeof setTimeout> | undefined;
    await Promise.race([pass, new Promise<void>((resolve) => { timer = setTimeout(resolve, slowOperationMs); })]);
    clearTimeout(timer);
    passed = true;
  }

  private async reconcile(signal: AbortSignal): Promise<void> {
    this.conflict = undefined;
    await this.reconcileVolumes(signal);
    // Another writer changed an object of this pass, so its new version is read right away.
    const conflict = this.conflict as ApiError | undefined;
    if (conflict !== undefined) throw conflict;
  }

  private async reconcileVolumes(signal: AbortSignal): Promise<void> {
    const podResource = this.requireResource("pods", "", "v1");
    const claimResource = this.requireResource("persistentvolumeclaims", "", "v1");
    const volumeResource = this.requireResource("persistentvolumes", "", "v1");
    const attachmentResource = this.requireResource("volumeattachments", "storage.k8s.io", "v1");
    const driverResource = this.requireResource("csidrivers", "storage.k8s.io", "v1");
    const csiNodeResource = this.requireResource("csinodes", "storage.k8s.io", "v1");
    const storageClassResource = this.requireResource("storageclasses", "storage.k8s.io", "v1");
    const nodeResource = this.requireResource("nodes", "", "v1");
    const volumeSnapshotResource = this.registry.getByPlural("volumesnapshots", snapshotApiGroup, "v1");
    const volumeSnapshotApiSnapshotPromise = volumeSnapshotResource === undefined
      ? Promise.resolve(undefined)
      : this.store.list(volumeSnapshotResource);
    const snapshotContentResource = this.registry.getByPlural("volumesnapshotcontents", "snapshot.storage.k8s.io", "v1");
    const snapshotContentSnapshotPromise = snapshotContentResource === undefined
      ? Promise.resolve(undefined)
      : this.store.list(snapshotContentResource);
    const volumeAttributesClassResource = this.registry.getByPlural("volumeattributesclasses", "storage.k8s.io", "v1");
    const volumeAttributesClassSnapshotPromise = volumeAttributesClassResource === undefined
      ? Promise.resolve(undefined)
      : this.store.list(volumeAttributesClassResource);
    const groupSnapshotContentResource = this.volumeGroupSnapshotResource("volumegroupsnapshotcontents");
    const groupSnapshotContentSnapshotPromise = groupSnapshotContentResource === undefined
      ? Promise.resolve(undefined)
      : this.store.list(groupSnapshotContentResource);
    const [podSnapshot, claimSnapshot, volumeSnapshot, attachmentSnapshot, driverSnapshot, csiNodeSnapshot, nodeSnapshot, storageClassSnapshot, snapshotContentSnapshot, volumeSnapshotApiSnapshot, volumeAttributesClassSnapshot, groupSnapshotContentSnapshot] = await Promise.all([
      this.store.list(podResource),
      this.store.list(claimResource),
      this.store.list(volumeResource),
      this.store.list(attachmentResource),
      this.store.list(driverResource),
      this.store.list(csiNodeResource),
      this.store.list(nodeResource),
      this.store.list(storageClassResource),
      snapshotContentSnapshotPromise,
      volumeSnapshotApiSnapshotPromise,
      volumeAttributesClassSnapshotPromise,
      groupSnapshotContentSnapshotPromise,
    ]);
    const claims = new Map(claimSnapshot.items.flatMap((claim) => {
      const name = stringValue(claim.metadata.name);
      const namespace = stringValue(claim.metadata.namespace);
      return name === undefined || namespace === undefined ? [] : [[namespacedName(namespace, name), claim] as const];
    }));
    const volumes = new Map(volumeSnapshot.items.flatMap((volume) => {
      const name = stringValue(volume.metadata.name);
      return name === undefined ? [] : [[name, volume] as const];
    }));
    const drivers = new Map(driverSnapshot.items.flatMap((driver) => {
      const name = stringValue(driver.metadata.name);
      return name === undefined ? [] : [[name, driver] as const];
    }));
    const csiNodes = new Map(csiNodeSnapshot.items.flatMap((node) => {
      const name = stringValue(node.metadata.name);
      return name === undefined ? [] : [[name, node] as const];
    }));
    const desired = new Map<string, DesiredAttachment>();

    for (const pod of podSnapshot.items) {
      if (signal.aborted) return;
      if (pod.status?.phase === "Succeeded" || pod.status?.phase === "Failed") continue;
      const podSpec = record(pod.spec) ?? {};
      const namespace = stringValue(pod.metadata.namespace);
      const nodeName = stringValue(podSpec.nodeName);
      if (namespace === undefined || nodeName === undefined || nodeName === "") continue;
      for (const podVolume of records(podSpec.volumes)) {
        const claimName = podVolumeClaimName(pod, podVolume);
        let claimModes: unknown;
        let persistentVolumeName: string | undefined;
        let volume: KubernetesObject | undefined;
        try {
          if (claimName === undefined) {
            const name = stringValue(podVolume.name);
            if (name === undefined) continue;
            volume = inlineMigrationVolume(podVolume, { name, namespace });
          } else {
            const claim = claims.get(namespacedName(namespace, claimName));
            if (claim === undefined) continue;
            if (record(podVolume.ephemeral) !== undefined && !ephemeralClaimIsForPod(claim, pod)) continue;
            claimModes = claim.spec?.accessModes;
            persistentVolumeName = persistentVolumeClaimVolumeName(claim);
            if (persistentVolumeName === undefined) continue;
            const original = volumes.get(persistentVolumeName);
            if (original !== undefined) volume = translatedPersistentVolume(original);
          }
        } catch (error) {
          this.onError(error);
          continue;
        }
        if (volume === undefined) continue;
        const csi = record(record(volume.spec)?.csi);
        const driver = stringValue(csi?.driver);
        const volumeHandle = stringValue(csi?.volumeHandle);
        if (driver === undefined || driver === "" || volumeHandle === undefined || volumeHandle === "") continue;
        if (record(drivers.get(driver)?.spec)?.attachRequired === false) continue;
        const nodeID = this.nodeIdForDriver(csiNodes.get(nodeName), driver);
        const key = csiAttachmentName(volumeHandle, driver, nodeName);
        const accessModes = csiAccessModes(volume.spec?.accessModes, claimModes);
        const readOnly = csi?.readOnly === true || record(podVolume.persistentVolumeClaim)?.readOnly === true ||
          accessModes[0] === "ReadOnlyMany";
        const existing = desired.get(key);
        if (existing === undefined) {
          desired.set(key, {
            name: key,
            driver,
            nodeName,
            ...(nodeID === undefined ? {} : { nodeId: nodeID }),
            ...(persistentVolumeName === undefined
              ? { inlineVolumeSpec: record(volume.spec) ?? {} } : { persistentVolumeName }),
            volumeHandle,
            readOnly,
            accessModes,
            exclusive: persistentVolumeName !== undefined && !multiAttachAllowed(accessModes),
            pod,
          });
        } else if (!readOnly) {
          existing.readOnly = false;
        }
      }
    }

    const existingByName = new Map(attachmentSnapshot.items.map((attachment) => [objectName(attachment), attachment]));
    const attachable = await this.attachableVolumes(desired, attachmentSnapshot.items);
    await this.forEachVolume("attachment", attachable, (attachment) => attachment.name, signal, async (attachment) => {
      let current = existingByName.get(attachment.name);
      if (current === undefined) {
        const object: KubernetesObject = {
          apiVersion: "storage.k8s.io/v1",
          kind: "VolumeAttachment",
          metadata: { name: attachment.name },
          spec: {
            attacher: attachment.driver,
            nodeName: attachment.nodeName,
            source: attachment.persistentVolumeName === undefined
              ? { inlineVolumeSpec: attachment.inlineVolumeSpec } : { persistentVolumeName: attachment.persistentVolumeName },
          },
          status: { attached: false },
        };
        try {
          current = await this.store.create(attachmentResource, object);
        } catch (error) {
          if (record(error)?.reason !== "AlreadyExists") throw error;
          current = await this.store.get(attachmentResource, undefined, attachment.name);
        }
      }
      if (current === undefined || current.metadata.deletionTimestamp !== undefined) return;
      const client = this.clients.get(attachment.driver);
      if (client !== undefined) await this.attach(attachmentResource, volumeResource, csiNodeResource, current, attachment, client, signal);
    });

    const attachments = attachmentSnapshot.items;
    const nodes = new Map(nodeSnapshot.items.map((node) => [objectName(node), node]));
    const attachmentNames = new Set(attachments.map(objectName));
    for (const name of this.detachRequested.keys()) {
      if (desired.has(name) || !attachmentNames.has(name)) this.detachRequested.delete(name);
    }
    await this.forEachVolume("attachment", attachments, (attachment) => objectName(attachment), signal, async (attachment) => {
      const name = objectName(attachment);
      if (name === "") return;
      const current = await this.store.get(attachmentResource, undefined, name);
      if (current === undefined || (desired.has(name) && current.metadata.deletionTimestamp === undefined)) return;
      const spec = record(current.spec) ?? {};
      const driver = stringValue(spec.attacher);
      if (driver === undefined || driver === "") return;
      const client = this.clients.get(driver);
      const resolved = await this.resolveAttachmentVolume(volumeResource, current);
      const handle = stringValue(record(resolved?.volume.spec?.csi)?.volumeHandle);
      const nodeName = stringValue(spec.nodeName);
      const controllerAttachment = handle !== undefined && nodeName !== undefined &&
        name === csiAttachmentName(handle, driver, nodeName);
      if (current.metadata.deletionTimestamp === undefined && controllerAttachment) {
        if (!this.safeToDetach(name, driver, handle, nodes.get(nodeName))) return;
        if (record(current.status)?.attached === true && !strings(current.metadata.finalizers).includes(finalizerName(driver))) {
          const protectedAttachment = await this.ensureAttachmentFinalizer(attachmentResource, current, driver);
          await this.requestAttachmentDeletion(attachmentResource, protectedAttachment);
        } else await this.requestAttachmentDeletion(attachmentResource, current);
        return;
      }
      // Attachments can also be created by other controllers. Only the configured driver
      // handles them, and their deletion is driven by their own deletion timestamp.
      if (client === undefined) return;
      if (current.metadata.deletionTimestamp === undefined) {
        if (resolved === undefined || handle === undefined || nodeName === undefined) {
          if (record(current.status)?.attached !== true) await this.saveAttachError(attachmentResource, current, "Volume source does not match the attachment");
          return;
        }
        const csi = record(resolved.volume.spec?.csi);
        await this.attach(attachmentResource, volumeResource, csiNodeResource, current, {
          name, driver, nodeName, volumeHandle: handle, readOnly: csi?.readOnly === true,
        }, client, signal);
        return;
      }
      if (!strings(current.metadata.finalizers).includes(finalizerName(driver))) return;
      if (resolved === undefined) {
        await this.saveDetachError(attachmentResource, current, "Volume source is unavailable while the CSI volume remains attached");
        return;
      }
      if (!this.retryReady(name)) return;
      await this.detach(attachmentResource, csiNodeResource, resolved.volume, current, client, signal);
    });
    await this.reconcileProvisioning(
      claimResource,
      volumeResource,
      attachmentResource,
      claimSnapshot.items,
      storageClassSnapshot.items,
      volumeAttributesClassSnapshot?.items ?? [],
      csiNodeSnapshot.items,
      nodeSnapshot.items,
      signal,
    );
    await this.reconcileCloneSourceProtections(claimResource, claimSnapshot.items, signal);
    await this.reconcileVolumeExpansion(
      claimResource,
      volumeResource,
      claimSnapshot.items,
      volumeSnapshot.items,
      storageClassSnapshot.items,
      podSnapshot.items,
      attachmentSnapshot.items,
      signal,
    );
    if (volumeAttributesClassResource !== undefined) {
      await this.reconcileVolumeAttributesClassChanges(
        claimResource,
        volumeResource,
        claimSnapshot.items,
        volumeSnapshot.items,
        volumeAttributesClassSnapshot?.items ?? [],
        signal,
      );
    }
    if (snapshotContentResource !== undefined) {
      await this.reconcileCsiSnapshotContents(snapshotContentResource, snapshotContentSnapshot?.items ?? [], signal);
    }
    if (groupSnapshotContentResource !== undefined) {
      await this.reconcileCsiVolumeGroupSnapshotContents(
        groupSnapshotContentResource, groupSnapshotContentSnapshot?.items ?? [], signal,
      );
    }
    if (volumeSnapshotResource !== undefined) {
      await this.reconcileSnapshotSourceProtections(
        volumeSnapshotResource,
        volumeSnapshotApiSnapshot?.items ?? [],
        claimSnapshot.items,
        signal,
      );
    }
    await this.reconcilePersistentVolumeFinalizers(volumeResource, attachmentResource, signal);
  }

  // A volume for a single node must leave its old node before another node may use it.
  private async attachableVolumes(
    desired: ReadonlyMap<string, DesiredAttachment>, attachments: KubernetesObject[],
  ): Promise<DesiredAttachment[]> {
    const holders = new Map<string, Set<string>>();
    const hold = (volume: string, nodeName: string): void => {
      const nodes = holders.get(volume) ?? new Set();
      holders.set(volume, nodes.add(nodeName));
    };
    for (const attachment of attachments) {
      const spec = record(attachment.spec) ?? {};
      const volume = stringValue(record(spec.source)?.persistentVolumeName), nodeName = stringValue(spec.nodeName);
      // An attachment with the finalizer may have reached the driver even if it is not reported as attached.
      if (volume !== undefined && nodeName !== undefined && (record(attachment.status)?.attached === true ||
        strings(attachment.metadata.finalizers).includes(finalizerName(stringValue(spec.attacher) ?? "")))) hold(volume, nodeName);
    }
    const attachable: DesiredAttachment[] = [], blocked: DesiredAttachment[] = [];
    for (const attachment of desired.values()) {
      const volume = attachment.persistentVolumeName;
      const nodes = volume === undefined ? undefined : holders.get(volume);
      if (attachment.exclusive && nodes !== undefined && !nodes.has(attachment.nodeName)) {
        blocked.push(attachment);
        continue;
      }
      if (volume !== undefined) hold(volume, attachment.nodeName);
      attachable.push(attachment);
    }
    const names = new Set(blocked.map(({ name }) => name));
    for (const name of this.multiAttachReported) if (!names.has(name)) this.multiAttachReported.delete(name);
    for (const { name, persistentVolumeName, pod } of blocked) {
      if (this.multiAttachReported.has(name)) continue;
      this.multiAttachReported.add(name);
      try {
        await this.events.record(pod, "Warning", "FailedAttachVolume", "Multi-Attach error for volume \"" + persistentVolumeName +
          "\" Volume is already exclusively attached to one node and can't be attached to another");
      } catch (error) {
        this.onError(error);
      }
    }
    return attachable;
  }

  // A volume that the kubelet still reports as mounted stays attached, except on a Node that is out of
  // service or that has not been ready for the whole wait.
  private safeToDetach(name: string, driver: string, handle: string, node: KubernetesObject | undefined): boolean {
    if (!strings(node?.status?.volumesInUse).includes("kubernetes.io/csi/" + driver + "^" + handle)) return true;
    if (records(node?.spec?.taints).some((taint) => taint.key === outOfServiceTaint)) return true;
    const now = performance.now(), requested = this.detachRequested.get(name) ?? now;
    this.detachRequested.set(name, requested);
    const ready = records(node?.status?.conditions).some((condition) => condition.type === "Ready" && condition.status === "True");
    return !ready && now - requested > maximumUnmountWaitMs;
  }

  private async reconcileProvisioning(
    claimResource: ResourceDefinition,
    volumeResource: ResourceDefinition,
    attachmentResource: ResourceDefinition,
    claims: KubernetesObject[],
    storageClasses: KubernetesObject[],
    volumeAttributesClasses: KubernetesObject[],
    csiNodes: KubernetesObject[],
    nodes: KubernetesObject[],
    signal: AbortSignal,
  ): Promise<void> {
    const currentVolumes = (await this.store.list(volumeResource)).items;
    const classes = new Map(storageClasses.flatMap((storageClass) => {
      const name = objectName(storageClass);
      return name === "" ? [] : [[name, storageClass] as const];
    }));
    const volumeAttributesClassByName = new Map(volumeAttributesClasses.flatMap((volumeAttributesClass) => {
      const name = objectName(volumeAttributesClass);
      return name === "" ? [] : [[name, volumeAttributesClass] as const];
    }));
    const csiNodeByName = new Map(csiNodes.flatMap((node) => {
      const name = objectName(node);
      return name === "" ? [] : [[name, node] as const];
    }));
    const nodeByName = new Map(nodes.flatMap((node) => {
      const name = objectName(node);
      return name === "" ? [] : [[name, node] as const];
    }));

    await this.forEachVolume("provision", claims, (claim) => claim.metadata.uid ?? objectName(claim), signal, async (claim) => {
      if (claim.metadata.deletionTimestamp !== undefined) return;
      const claimSpec = record(claim.spec) ?? {};
      if (persistentVolumeClaimVolumeName(claim) !== undefined || stringValue(record(claim.status)?.phase) === "Bound") return;
      if (claimSpec.selector !== undefined) return;
      const claimMetadata = record(claim.metadata) ?? {};
      const claimAnnotations = stringMap(claimMetadata.annotations);
      const storageClassName = stringValue(claimSpec.storageClassName) ??
        claimAnnotations["volume.beta.kubernetes.io/storage-class"] ?? "";
      if (storageClassName === "") return;
      const storageClass = classes.get(storageClassName);
      if (storageClass === undefined || storageClass.metadata.deletionTimestamp !== undefined) return;
      const storageClassSpec = record(storageClass) ?? {};
      const provisioner = stringValue(storageClassSpec.provisioner);
      const driver = provisioner === undefined ? undefined : csiDriverForProvisioner(provisioner);
      const client = driver === undefined ? undefined : this.clients.get(driver);
      if (provisioner === undefined || driver === undefined || client === undefined) return;
      const annotatedProvisioner = claimAnnotations[storageProvisionerAnnotation] ?? claimAnnotations[betaStorageProvisionerAnnotation];
      if (annotatedProvisioner !== undefined && annotatedProvisioner !== provisioner && annotatedProvisioner !== driver) return;
      const uid = stringValue(claim.metadata.uid);
      const claimName = objectName(claim);
      const namespace = stringValue(claim.metadata.namespace);
      if (uid === undefined || claimName === "" || namespace === undefined) return;
      const pvName = "pvc-" + uid;
      const retryKey = "pvc:" + namespace + "/" + claimName;
      if (!this.retryReady(retryKey)) return;
      const volumeAttributesClassName = stringValue(claimSpec.volumeAttributesClassName) || undefined;
      const volumeAttributesClass = volumeAttributesClassName === undefined
        ? undefined
        : volumeAttributesClassByName.get(volumeAttributesClassName);
      if (volumeAttributesClassName !== undefined &&
          (volumeAttributesClass === undefined || volumeAttributesClass.metadata.deletionTimestamp !== undefined)) {
        this.deferRetry(retryKey);
        return;
      }
      if (volumeAttributesClass !== undefined &&
          stringValue(volumeAttributesClass.driverName) !== driver) {
        this.deferRetry(retryKey);
        this.onError(new Error("VolumeAttributesClass " + volumeAttributesClassName + " uses a different CSI driver than StorageClass " + storageClassName));
        return;
      }
      const existingVolume = await this.store.get(volumeResource, undefined, pvName);
      if (existingVolume !== undefined) {
        const claimRef = record(record(existingVolume.spec)?.claimRef) ?? {};
        let existingDriver: string | undefined;
        try {
          existingDriver = stringValue(record(translatedPersistentVolume(existingVolume)?.spec?.csi)?.driver);
        } catch (error) {
          this.onError(error);
        }
        if (stringValue(claimRef.uid) !== uid || existingDriver !== driver) {
          this.onError(new Error("PersistentVolume " + pvName + " already exists for a different claim or CSI driver"));
        }
        this.retryAfter.delete(retryKey);
        return;
      }
      const selectedNodeName = stringValue(claimAnnotations["volume.kubernetes.io/selected-node"]);
      if (stringValue(storageClassSpec.volumeBindingMode) === "WaitForFirstConsumer" && selectedNodeName === undefined) return;
      const selectedNode = selectedNodeName === undefined ? undefined : nodeByName.get(selectedNodeName);
      if (selectedNodeName !== undefined && selectedNode === undefined) return;
      const matchingStaticVolume = currentVolumes.some((volume) =>
        persistentVolumeMatchesClaim(volume, claim) && persistentVolumeSupportsAccessModes(volume, claim) &&
        (selectedNode === undefined || persistentVolumeNodeAffinityMatches(volume, selectedNode)));
      if (matchingStaticVolume) return;
      try {
        const dataSource = this.claimDataSource(claimSpec, namespace);
        if (dataSource?.kind === "unsupported") return;
        const volumeSource = dataSource?.kind === "snapshot"
          ? await this.resolveSnapshotVolumeSource(claim, dataSource, driver)
          : dataSource?.kind === "clone" ? await this.resolveCloneVolumeSource(claim, dataSource, driver) : undefined;
        if (dataSource !== undefined && volumeSource === undefined) {
          this.deferRetry(retryKey);
          return;
        }
        const currentClaim = await this.ensureStorageProvisionerAnnotation(claimResource, claim, provisioner, driver);
        if (currentClaim === undefined) return;
        await this.provisionClaim(
          volumeResource,
          currentClaim,
          translatedStorageClass(storageClass),
          driver,
          client,
          csiNodeByName,
          nodeByName,
          pvName,
          selectedNodeName,
          volumeSource,
          volumeAttributesClass,
          signal,
        );
        this.retryAfter.delete(retryKey);
      } catch (error) {
        if (signal.aborted) return;
        this.deferRetry(retryKey);
        this.onError(error);
      }
    });

    await this.reconcileProvisionedVolumeDeletion(claimResource, volumeResource, attachmentResource, signal);
  }

  private async reconcileVolumeExpansion(
    claimResource: ResourceDefinition,
    volumeResource: ResourceDefinition,
    claims: KubernetesObject[],
    volumes: KubernetesObject[],
    storageClasses: KubernetesObject[],
    pods: KubernetesObject[],
    attachments: KubernetesObject[],
    signal: AbortSignal,
  ): Promise<void> {
    const volumeByName = new Map(volumes.flatMap((volume) => {
      const name = objectName(volume);
      return name === "" ? [] : [[name, volume] as const];
    }));
    const classByName = new Map(storageClasses.flatMap((storageClass) => {
      const name = objectName(storageClass);
      return name === "" ? [] : [[name, storageClass] as const];
    }));

    await this.forEachVolume("resize", claims, (claim) => claim.metadata.uid ?? objectName(claim), signal, async (claim) => {
      if (claim.metadata.deletionTimestamp !== undefined || stringValue(record(claim.status)?.phase) !== "Bound") return;
      const claimSpec = record(claim.spec) ?? {};
      const claimName = objectName(claim);
      const namespace = stringValue(claim.metadata.namespace);
      const volumeName = persistentVolumeClaimVolumeName(claim);
      const claimUID = stringValue(claim.metadata.uid);
      if (claimName === "" || namespace === undefined || volumeName === undefined || claimUID === undefined) return;
      const volume = volumeByName.get(volumeName);
      if (volume === undefined || volume.metadata.deletionTimestamp !== undefined) return;
      const volumeSpec = record(volume.spec) ?? {};
      const claimRef = record(volumeSpec.claimRef);
      if (claimRef === undefined || stringValue(claimRef.name) !== claimName ||
        stringValue(claimRef.namespace) !== namespace ||
        stringValue(claimRef.uid) !== undefined && stringValue(claimRef.uid) !== claimUID) return;
      let translated: KubernetesObject | undefined;
      try {
        translated = translatedPersistentVolume(volume);
      } catch (error) {
        this.onError(error);
        return;
      }
      const csi = record(translated?.spec?.csi);
      const driver = stringValue(csi?.driver);
      const volumeHandle = stringValue(csi?.volumeHandle);
      const client = driver === undefined ? undefined : this.clients.get(driver);
      if (driver === undefined || volumeHandle === undefined || volumeHandle === "" || client === undefined) return;
      const storageClassName = persistentVolumeClaimStorageClass(claim);
      const storageClass = classByName.get(storageClassName);
      if (storageClass === undefined || storageClass.allowVolumeExpansion !== true) return;

      const requests = record(record(claimSpec.resources)?.requests) ?? {};
      const requestedStorage = stringValue(requests.storage);
      const requestedBytes = parseResourceQuantity(requestedStorage, "storage");
      const pvCapacity = parseResourceQuantity(record(volumeSpec.capacity)?.storage, "storage");
      const pvcCapacity = parseResourceQuantity(record(record(claim.status)?.capacity)?.storage, "storage") ?? 0n;
      if (requestedStorage === undefined || requestedBytes === undefined || requestedBytes <= 0n ||
        pvCapacity === undefined || pvCapacity <= 0n) return;

      const claimStatus = record(claim.status) ?? {};
      const allocatedResources = record(claimStatus.allocatedResources) ?? {};
      const allocatedStatuses = record(claimStatus.allocatedResourceStatuses) ?? {};
      const currentResizeStatus = stringValue(allocatedStatuses.storage);
      const nodeResizeInfeasible = currentResizeStatus === "NodeResizeInfeasible" || currentResizeStatus === "NodeResizeFailed";
      if (currentResizeStatus === "NodeResizePending" || currentResizeStatus === "NodeResizeInProgress") return;
      const allocatedBytes = parseResourceQuantity(allocatedResources.storage, "storage");
      if (currentResizeStatus === "ControllerResizeInfeasible" && allocatedBytes === requestedBytes) return;
      if (nodeResizeInfeasible && (allocatedBytes === undefined || allocatedBytes === requestedBytes)) return;
      if (requestedBytes <= pvCapacity && requestedBytes <= pvcCapacity) return;

      const retryKey = "resize:" + volumeName;
      if (currentResizeStatus === "ControllerResizeInfeasible" && allocatedBytes !== undefined && allocatedBytes !== requestedBytes) {
        this.retryAfter.delete(retryKey);
      }
      if (!this.retryReady(retryKey)) return;
      try {
        const expansionType = await this.getVolumeExpansionType(driver, signal);
        if (expansionType !== "ONLINE" && expansionType !== "OFFLINE") return;
        const controllerCapabilities = await this.getControllerCapabilities(client, signal);
        const controllerExpansionSupported = controllerCapabilities.has("EXPAND_VOLUME");
        if (!controllerExpansionSupported && expansionType !== "ONLINE") return;
        if (nodeResizeInfeasible && controllerExpansionSupported && allocatedBytes !== undefined && requestedBytes < allocatedBytes) return;
        if (expansionType === "OFFLINE" && this.volumeIsInUse(volumeName, namespace, claimName, pods, attachments)) {
          this.deferRetry(retryKey);
          return;
        }

        const currentClaim = await this.updateClaimResizeState(claimResource, claim, {
          allocatedStatus: "ControllerResizeInProgress",
          requestedCapacity: requestedStorage,
          nodeExpansionNotRequired: false,
          removeConditions: ["ControllerResizeError", "NodeResizeError"],
          condition: {
            type: "Resizing",
            status: "True",
            reason: "ControllerExpansion",
            message: "Controller volume expansion is in progress",
          },
        });
        if (currentClaim === undefined) return;

        let expandedCapacity = requestedBytes > pvCapacity ? requestedBytes : pvCapacity;
        let nodeExpansionRequired = true;
        if (controllerExpansionSupported) {
          const response = await controllerCall<RecordValue>(client, "controllerExpandVolume", {
            volume_id: volumeHandle,
            capacity_range: { required_bytes: requestedBytes.toString() },
            volume_capability: csiVolumeCapability(translated ?? volume),
            secrets: await this.readSecretData(record(csi?.controllerExpandSecretRef) === undefined
              ? undefined
              : {
                name: stringValue(record(csi?.controllerExpandSecretRef)?.name) ?? "",
                namespace: stringValue(record(csi?.controllerExpandSecretRef)?.namespace) ?? "",
              }),
          }, this.requestTimeoutMs, signal);
          const responseCapacity = parseResourceQuantity(response.capacity_bytes, "storage");
          if (responseCapacity === undefined || responseCapacity <= 0n || responseCapacity < requestedBytes) {
            throw new CsiExpansionResponseError(driver);
          }
          if (responseCapacity > expandedCapacity) expandedCapacity = responseCapacity;
          nodeExpansionRequired = response.node_expansion_required === true;
        }

        const updatedVolume = await this.updatePersistentVolumeCapacity(
          volumeResource,
          volume,
          driver,
          volumeHandle,
          expandedCapacity,
        );
        if (updatedVolume === undefined) return;
        const filesystemResize = stringValue(claimSpec.volumeMode) !== "Block";
        if (nodeExpansionRequired) {
          await this.updateClaimResizeState(claimResource, currentClaim, {
            allocatedStatus: "NodeResizePending",
            requestedCapacity: requestedStorage,
            removeConditions: ["Resizing", "ControllerResizeError", "NodeResizeError", "FileSystemResizePending"],
            ...(filesystemResize ? {
              condition: {
                type: "FileSystemResizePending",
                status: "True",
                reason: "NodeExpansionRequired",
                message: "Node volume expansion is required to complete the resize",
              },
            } : {}),
          });
        } else {
          await this.updateClaimResizeState(claimResource, currentClaim, {
            capacityBytes: expandedCapacity,
            clearAllocatedResources: true,
            clearAllocatedStatuses: true,
            nodeExpansionNotRequired: true,
            removeConditions: resizeConditionTypes,
          });
        }
        this.retryAfter.delete(retryKey);
      } catch (error) {
        if (signal.aborted) return;
        if (this.isTerminalResizeError(error)) {
          await this.updateClaimResizeState(claimResource, claim, {
            allocatedStatus: "ControllerResizeInfeasible",
            requestedCapacity: requestedStorage,
            nodeExpansionNotRequired: false,
            removeConditions: ["Resizing", "FileSystemResizePending", "NodeResizeError"],
            condition: {
              type: "ControllerResizeError",
              status: "True",
              reason: "ControllerExpansionFailed",
              message: error instanceof Error ? error.message : String(error),
            },
          });
        }
        this.retryAfter.set(retryKey, Date.now() + (this.isTerminalResizeError(error) ? 60_000 : this.retryIntervalMs));
        this.onError(error);
      }
    });
  }

  private async reconcileVolumeAttributesClassChanges(
    claimResource: ResourceDefinition,
    volumeResource: ResourceDefinition,
    claims: KubernetesObject[],
    volumes: KubernetesObject[],
    volumeAttributesClasses: KubernetesObject[],
    signal: AbortSignal,
  ): Promise<void> {
    const volumeByName = new Map(volumes.flatMap((volume) => {
      const name = objectName(volume);
      return name === "" ? [] : [[name, volume] as const];
    }));
    const classByName = new Map(volumeAttributesClasses.flatMap((volumeAttributesClass) => {
      const name = objectName(volumeAttributesClass);
      return name === "" ? [] : [[name, volumeAttributesClass] as const];
    }));

    await this.forEachVolume("modify", claims, (claim) => claim.metadata.uid ?? objectName(claim), signal, async (claim) => {
      if (claim.metadata.deletionTimestamp !== undefined || stringValue(record(claim.status)?.phase) !== "Bound") return;
      const claimName = objectName(claim);
      const namespace = stringValue(claim.metadata.namespace);
      const claimUID = stringValue(claim.metadata.uid);
      const claimSpec = record(claim.spec) ?? {};
      const claimStatus = record(claim.status) ?? {};
      const volumeName = persistentVolumeClaimVolumeName(claim);
      if (claimName === "" || namespace === undefined || claimUID === undefined || volumeName === undefined) return;
      const volume = volumeByName.get(volumeName);
      if (volume === undefined || volume.metadata.deletionTimestamp !== undefined) return;
      const volumeSpec = record(volume.spec) ?? {};
      const claimRef = record(volumeSpec.claimRef);
      if (claimRef === undefined || stringValue(claimRef.name) !== claimName ||
        stringValue(claimRef.namespace) !== namespace ||
        stringValue(claimRef.uid) !== undefined && stringValue(claimRef.uid) !== claimUID) return;
      let translated: KubernetesObject | undefined;
      try {
        translated = translatedPersistentVolume(volume);
      } catch (error) {
        this.onError(error);
        return;
      }
      const csi = record(translated?.spec?.csi);
      const driver = stringValue(csi?.driver);
      const volumeHandle = stringValue(csi?.volumeHandle);
      const client = driver === undefined ? undefined : this.clients.get(driver);
      if (driver === undefined || volumeHandle === undefined || volumeHandle === "" || client === undefined) return;

      const desiredClassName = stringValue(claimSpec.volumeAttributesClassName) ?? "";
      const pvClassName = stringValue(volumeSpec.volumeAttributesClassName) ?? "";
      const reportedClassName = stringValue(claimStatus.currentVolumeAttributesClassName) ?? "";
      const modifyStatus = record(claimStatus.modifyVolumeStatus) ?? {};
      const targetClassName = stringValue(modifyStatus.targetVolumeAttributesClassName) ?? "";
      const modifyStatusName = stringValue(modifyStatus.status);
      const retryKey = "modify:" + namespace + "/" + claimName;

      if (targetClassName !== desiredClassName) this.retryAfter.delete(retryKey);
      const previousRequestMayHaveCompleted = modifyStatusName === "InProgress" && targetClassName !== desiredClassName;
      if (!previousRequestMayHaveCompleted && (desiredClassName === pvClassName || desiredClassName === reportedClassName)) {
        if (desiredClassName === reportedClassName && desiredClassName !== pvClassName) {
          await this.updatePersistentVolumeAttributesClassName(
            volumeResource,
            volume,
            driver,
            volumeHandle,
            desiredClassName,
          );
        }
        await this.updateVolumeAttributesClassClaimState(claimResource, claim, {
          clearModifyStatus: true,
          ...(desiredClassName === ""
            ? { clearCurrentClassName: true }
            : { currentClassName: desiredClassName }),
          removeConditions: ["ModifyVolumeError", "ModifyingVolume"],
        });
        this.retryAfter.delete(retryKey);
        return;
      }
      if (modifyStatusName === "Infeasible" && targetClassName === desiredClassName) return;
      if (!this.retryReady(retryKey)) return;

      const volumeAttributesClass = desiredClassName === "" ? undefined : classByName.get(desiredClassName);
      if (desiredClassName !== "" &&
          (volumeAttributesClass === undefined || volumeAttributesClass.metadata.deletionTimestamp !== undefined)) {
        await this.updateVolumeAttributesClassClaimState(claimResource, claim, {
          targetClassName: desiredClassName,
          modifyState: "Pending",
          removeConditions: ["ModifyingVolume"],
          condition: {
            type: "ModifyVolumeError",
            status: "True",
            reason: "VolumeAttributesClassNotFound",
            message: "VolumeAttributesClass " + desiredClassName + " is not available",
          },
        });
        this.deferRetry(retryKey);
        return;
      }
      if (volumeAttributesClass !== undefined && stringValue(volumeAttributesClass.driverName) !== driver) {
        const error = new Error("VolumeAttributesClass " + desiredClassName + " uses a different CSI driver than PersistentVolume " + volumeName);
        await this.markVolumeAttributesClassInfeasible(claimResource, claim, desiredClassName, error);
        this.onError(error);
        return;
      }

      try {
        const capabilities = await this.getControllerCapabilities(client, signal);
        if (!capabilities.has("MODIFY_VOLUME")) {
          const error = new Error("CSI driver " + driver + " does not advertise MODIFY_VOLUME");
          await this.markVolumeAttributesClassInfeasible(claimResource, claim, desiredClassName, error);
          this.onError(error);
          return;
        }
        const inProgressClaim = await this.updateVolumeAttributesClassClaimState(claimResource, claim, {
          targetClassName: desiredClassName,
          modifyState: "InProgress",
          removeConditions: ["ModifyVolumeError"],
          condition: {
            type: "ModifyingVolume",
            status: "True",
            reason: "ControllerModifyVolume",
            message: "CSI volume attribute modification is in progress",
          },
        });
        if (inProgressClaim === undefined) return;

        await controllerCall<RecordValue>(client, "controllerModifyVolume", {
          volume_id: volumeHandle,
          mutable_parameters: stringMap(volumeAttributesClass?.parameters),
          secrets: await this.controllerModifySecrets(volume),
        }, this.requestTimeoutMs, signal);

        const updatedVolume = await this.updatePersistentVolumeAttributesClassName(
          volumeResource,
          volume,
          driver,
          volumeHandle,
          desiredClassName,
        );
        if (updatedVolume === undefined) return;
        await this.updateVolumeAttributesClassClaimState(claimResource, inProgressClaim, {
          clearModifyStatus: true,
          ...(desiredClassName === ""
            ? { clearCurrentClassName: true }
            : { currentClassName: desiredClassName }),
          removeConditions: ["ModifyVolumeError", "ModifyingVolume"],
        });
        this.retryAfter.delete(retryKey);
      } catch (error) {
        if (signal.aborted) return;
        if (this.isTerminalModifyVolumeError(error)) {
          await this.markVolumeAttributesClassInfeasible(claimResource, claim, desiredClassName, error);
          this.retryAfter.delete(retryKey);
        } else {
          this.deferRetry(retryKey);
        }
        this.onError(error);
      }
    });
  }

  private async markVolumeAttributesClassInfeasible(
    resource: ResourceDefinition,
    claim: KubernetesObject,
    targetClassName: string,
    error: unknown,
  ): Promise<void> {
    await this.updateVolumeAttributesClassClaimState(resource, claim, {
      targetClassName,
      modifyState: "Infeasible",
      removeConditions: ["ModifyingVolume"],
      condition: {
        type: "ModifyVolumeError",
        status: "True",
        reason: "ControllerModifyVolumeFailed",
        message: error instanceof Error ? error.message : String(error),
      },
    });
  }

  private async updateVolumeAttributesClassClaimState(
    resource: ResourceDefinition,
    claim: KubernetesObject,
    update: {
      targetClassName?: string;
      modifyState?: string;
      clearModifyStatus?: boolean;
      currentClassName?: string;
      clearCurrentClassName?: boolean;
      removeConditions?: readonly string[];
      condition?: RecordValue;
    },
  ): Promise<KubernetesObject | undefined> {
    const name = objectName(claim);
    const namespace = stringValue(claim.metadata.namespace);
    const uid = stringValue(claim.metadata.uid);
    if (name === "" || namespace === undefined) return undefined;
    const current = await this.store.get(resource, namespace, name);
    if (current === undefined || current.metadata.deletionTimestamp !== undefined ||
      uid !== undefined && stringValue(current.metadata.uid) !== uid) return undefined;
    const status = record(current.status) ?? {};
    const nextStatus: RecordValue = { ...status };
    if (update.clearModifyStatus === true) delete nextStatus.modifyVolumeStatus;
    else if (update.modifyState !== undefined) {
      nextStatus.modifyVolumeStatus = {
        targetVolumeAttributesClassName: update.targetClassName ?? "",
        status: update.modifyState,
      };
    }
    if (update.clearCurrentClassName === true) delete nextStatus.currentVolumeAttributesClassName;
    else if (update.currentClassName !== undefined) nextStatus.currentVolumeAttributesClassName = update.currentClassName;
    let conditions = removeConditions(status.conditions, update.removeConditions ?? []);
    if (update.condition !== undefined) conditions = setCondition(conditions, update.condition);
    if (conditions.length === 0) delete nextStatus.conditions;
    else nextStatus.conditions = conditions;
    if (isDeepStrictEqual(status, nextStatus)) return current;
    const updated = structuredClone(current);
    updated.status = nextStatus;
    return this.store.update(resource, updated, current.metadata.resourceVersion);
  }

  private async updatePersistentVolumeAttributesClassName(
    resource: ResourceDefinition,
    volume: KubernetesObject,
    driver: string,
    volumeHandle: string,
    className: string,
  ): Promise<KubernetesObject | undefined> {
    const name = objectName(volume);
    if (name === "") return undefined;
    const current = await this.store.get(resource, undefined, name);
    if (current === undefined || current.metadata.deletionTimestamp !== undefined) return undefined;
    const spec = record(current.spec) ?? {};
    const csi = record(translatedPersistentVolume(current)?.spec?.csi) ?? {};
    if (stringValue(csi.driver) !== driver || stringValue(csi.volumeHandle) !== volumeHandle) return undefined;
    const existingClassName = stringValue(spec.volumeAttributesClassName) ?? "";
    if (existingClassName === className) return current;
    const updated = structuredClone(current);
    const updatedSpec = { ...spec };
    if (className === "") delete updatedSpec.volumeAttributesClassName;
    else updatedSpec.volumeAttributesClassName = className;
    updated.spec = updatedSpec;
    return this.store.update(resource, updated, current.metadata.resourceVersion);
  }

  private async controllerModifySecrets(volume: KubernetesObject): Promise<Record<string, string>> {
    const annotations = stringMap(volume.metadata.annotations);
    const name = annotations[controllerModifySecretNameAnnotation];
    const namespace = annotations[controllerModifySecretNamespaceAnnotation];
    if (name === undefined && namespace === undefined) return {};
    if (name === undefined || name === "" || namespace === undefined || namespace === "") {
      throw new Error("PersistentVolume " + objectName(volume) + " has an incomplete ControllerModifyVolume Secret reference");
    }
    return this.readSecretData({ name, namespace });
  }

  private isTerminalModifyVolumeError(error: unknown): boolean {
    const code = record(error)?.code;
    return code === grpc.status.INVALID_ARGUMENT || code === grpc.status.OUT_OF_RANGE ||
      code === grpc.status.FAILED_PRECONDITION || code === grpc.status.PERMISSION_DENIED ||
      code === grpc.status.NOT_FOUND || code === grpc.status.UNIMPLEMENTED;
  }

  private async reconcileCsiSnapshotContents(
    resource: ResourceDefinition,
    contents: KubernetesObject[],
    signal: AbortSignal,
  ): Promise<void> {
    await this.forEachVolume("snapshot", contents, (snapshotContent) => objectName(snapshotContent), signal, async (snapshotContent) => {
      const name = objectName(snapshotContent);
      const driver = stringValue(record(snapshotContent.spec)?.driver);
      const client = driver === undefined ? undefined : this.clients.get(driver);
      if (name === "" || driver === undefined || client === undefined) return;
      const annotations = stringMap(snapshotContent.metadata.annotations);
      const status = record(snapshotContent.status) ?? {};
      const isGroupSnapshotMember = annotations[volumeGroupSnapshotHandleAnnotation] !== undefined ||
        stringValue(status.volumeGroupSnapshotHandle) !== undefined;
      if (isGroupSnapshotMember && snapshotContent.metadata.deletionTimestamp === undefined) return;
      const retryKey = "snapshot:" + name;
      if (!this.retryReady(retryKey)) return;
      try {
        const current = await this.store.get(resource, undefined, name);
        if (current === undefined) {
          this.retryAfter.delete(retryKey);
          return;
        }
        if (current.metadata.deletionTimestamp !== undefined) {
          await this.deleteCsiSnapshotContent(resource, current, client, signal);
          this.retryAfter.delete(retryKey);
          return;
        }
        const ready = await this.reconcileCsiSnapshotContent(resource, current, client, signal);
        if (ready) this.retryAfter.delete(retryKey);
        else this.deferRetry(retryKey);
      } catch (error) {
        if (signal.aborted) return;
        await this.setSnapshotContentError(resource, name, error);
        this.deferRetry(retryKey);
        this.onError(error);
      }
    });
  }

  private async reconcileCsiVolumeGroupSnapshotContents(
    resource: ResourceDefinition,
    contents: KubernetesObject[],
    signal: AbortSignal,
  ): Promise<void> {
    await this.forEachVolume("group-snapshot", contents, (content) => objectName(content), signal, async (content) => {
      const name = objectName(content);
      const driver = stringValue(record(content.spec)?.driver);
      const client = driver === undefined ? undefined : this.groupClients.get(driver);
      if (name === "" || driver === undefined || client === undefined) return;
      const retryKey = "group-snapshot:" + name;
      if (!this.retryReady(retryKey)) return;
      try {
        let current = await this.store.get(resource, undefined, name);
        if (current === undefined) {
          this.retryAfter.delete(retryKey);
          return;
        }
        if (current.metadata.deletionTimestamp !== undefined) {
          const annotations = stringMap(current.metadata.annotations);
          if (annotations[groupSnapshotBeingDeletedAnnotation] !== "yes") return;
          if (annotations[groupSnapshotBeingCreatedAnnotation] !== undefined) {
            await this.reconcileCsiVolumeGroupSnapshotContent(resource, current, client, signal);
            current = await this.store.get(resource, undefined, name);
            if (current === undefined || stringMap(current.metadata.annotations)[groupSnapshotBeingCreatedAnnotation] !== undefined) {
              return;
            }
          }
          await this.deleteCsiVolumeGroupSnapshotContent(resource, current, client, signal);
          this.retryAfter.delete(retryKey);
          return;
        }
        const ready = await this.reconcileCsiVolumeGroupSnapshotContent(resource, current, client, signal);
        if (ready) this.retryAfter.delete(retryKey);
        else this.deferRetry(retryKey);
      } catch (error) {
        if (signal.aborted) return;
        await this.setSnapshotContentError(resource, name, error);
        this.deferRetry(retryKey);
        this.onError(error);
      }
    });
  }

  private async reconcileCsiVolumeGroupSnapshotContent(
    resource: ResourceDefinition,
    content: KubernetesObject,
    client: CsiClient,
    signal: AbortSignal,
  ): Promise<boolean> {
    const name = objectName(content);
    const spec = record(content.spec) ?? {};
    const source = record(spec.source) ?? {};
    const currentStatus = record(content.status) ?? {};
    if (currentStatus.readyToUse === true && records(currentStatus.volumeSnapshotInfoList).length > 0) {
      await this.removeGroupSnapshotBeingCreatedAnnotation(resource, name);
      return true;
    }
    const volumeHandles = strings(source.volumeHandles);
    const groupHandles = record(source.groupSnapshotHandles);
    const isDynamic = Array.isArray(source.volumeHandles);
    const isPreProvisioned = groupHandles !== undefined;
    if (isDynamic === isPreProvisioned || (isDynamic && volumeHandles.length === 0)) {
      throw new Error("VolumeGroupSnapshotContent " + name + " must specify exactly one non-empty source");
    }
    const driver = stringValue(spec.driver) ?? "";
    const className = stringValue(spec.volumeGroupSnapshotClassName);
    const snapshotClass = await this.getVolumeGroupSnapshotClassForContent(content, isDynamic);
    if (snapshotClass !== undefined && stringValue(snapshotClass.driver) !== driver) {
      throw new Error("VolumeGroupSnapshotClass for content " + name + " uses a different CSI driver");
    }
    const capabilities = await this.getGroupControllerCapabilities(driver, client, signal);
    if (!capabilities.has("CREATE_DELETE_GET_VOLUME_GROUP_SNAPSHOT")) {
      throw new Error("CSI driver " + driver + " does not advertise CREATE_DELETE_GET_VOLUME_GROUP_SNAPSHOT");
    }

    let groupSnapshotHandle = stringValue(record(content.status)?.volumeGroupSnapshotHandle);
    let snapshotIds = records(record(content.status)?.volumeSnapshotInfoList)
      .map((snapshot) => stringValue(snapshot.snapshotHandle)).filter((handle): handle is string => handle !== undefined);
    if (isPreProvisioned) {
      const configuredHandle = stringValue(groupHandles?.volumeGroupSnapshotHandle);
      if (configuredHandle === undefined || configuredHandle === "") {
        throw new Error("VolumeGroupSnapshotContent " + name + " has no pre-provisioned group snapshot handle");
      }
      if (groupSnapshotHandle !== undefined && groupSnapshotHandle !== configuredHandle) {
        throw new Error("VolumeGroupSnapshotContent " + name + " status does not match its source group snapshot handle");
      }
      groupSnapshotHandle = configuredHandle;
      snapshotIds = strings(groupHandles?.volumeSnapshotHandles);
      if (snapshotIds.length === 0) {
        throw new Error("VolumeGroupSnapshotContent " + name + " has no pre-provisioned member snapshot handles");
      }
    }

    let groupSnapshot: RecordValue | undefined;
    if (isDynamic && groupSnapshotHandle === undefined) {
      if (snapshotClass === undefined || className === undefined || className === "") {
        throw new Error("dynamic VolumeGroupSnapshotContent " + name + " requires a VolumeGroupSnapshotClass");
      }
      const parameters = stringMap(snapshotClass.parameters);
      const driverParameters: Record<string, string> = {};
      for (const [key, value] of Object.entries(parameters)) {
        if (key.startsWith("csi.storage.k8s.io/")) {
          if (!groupSnapshotSecretParameters.has(key)) {
            throw new Error("VolumeGroupSnapshotClass contains an unsupported CSI parameter " + key);
          }
          continue;
        }
        driverParameters[key] = value;
      }
      const secrets = await this.volumeGroupSnapshotSecretData(content, snapshotClass, "create");
      const annotations = stringMap(content.metadata.annotations);
      if (annotations[groupSnapshotBeingCreatedAnnotation] !== "yes") {
        const marked = structuredClone(content);
        marked.metadata.annotations = { ...annotations, [groupSnapshotBeingCreatedAnnotation]: "yes" };
        content = await this.store.update(resource, marked, content.metadata.resourceVersion);
      }
      let response: RecordValue;
      try {
        response = await controllerCall<RecordValue>(client, "createVolumeGroupSnapshot", {
          name,
          source_volume_ids: volumeHandles,
          parameters: driverParameters,
          secrets,
        }, this.requestTimeoutMs, signal);
      } catch (error) {
        if (this.isFinalGroupSnapshotError(error)) {
          await this.removeGroupSnapshotBeingCreatedAnnotation(resource, name);
        }
        throw error;
      }
      groupSnapshot = record(response.group_snapshot);
      groupSnapshotHandle = stringValue(groupSnapshot?.group_snapshot_id);
      if (groupSnapshot === undefined || groupSnapshotHandle === undefined || groupSnapshotHandle === "") {
        throw new Error("CSI driver " + driver + " returned an empty group snapshot from CreateVolumeGroupSnapshot");
      }
    }

    if (groupSnapshot === undefined && groupSnapshotHandle !== undefined) {
      const response = await controllerCall<RecordValue>(client, "getVolumeGroupSnapshot", {
        group_snapshot_id: groupSnapshotHandle,
        snapshot_ids: snapshotIds,
        secrets: await this.volumeGroupSnapshotSecretData(content, snapshotClass, "get"),
      }, this.requestTimeoutMs, signal);
      groupSnapshot = record(response.group_snapshot);
    }
    if (groupSnapshot === undefined) return false;
    const returnedGroupHandle = stringValue(groupSnapshot.group_snapshot_id);
    if (returnedGroupHandle === undefined || returnedGroupHandle !== groupSnapshotHandle) {
      throw new Error("CSI driver " + driver + " returned a different group snapshot handle");
    }
    const snapshots = records(groupSnapshot.snapshots);
    const expectedHandles = isDynamic ? volumeHandles : [];
    const byVolume = new Map<string, RecordValue>();
    for (const snapshot of snapshots) {
      const volumeHandle = stringValue(snapshot.source_volume_id);
      const snapshotHandle = stringValue(snapshot.snapshot_id);
      if (volumeHandle === undefined || volumeHandle === "" || snapshotHandle === undefined || snapshotHandle === "") {
        throw new Error("CSI driver " + driver + " returned a group snapshot member without a volume or snapshot handle");
      }
      const memberGroupHandle = stringValue(snapshot.group_snapshot_id);
      if (memberGroupHandle !== undefined && memberGroupHandle !== groupSnapshotHandle) {
        throw new Error("CSI driver " + driver + " returned a member from a different group snapshot");
      }
      if (byVolume.has(volumeHandle)) throw new Error("CSI driver " + driver + " returned duplicate group snapshot members");
      byVolume.set(volumeHandle, snapshot);
    }
    if (expectedHandles.length > 0 && (byVolume.size !== expectedHandles.length || expectedHandles.some((handle) => !byVolume.has(handle)))) {
      throw new Error("CSI driver " + driver + " returned an incomplete member list for the group snapshot");
    }
    if (!isDynamic) {
      const returnedSnapshotIds = new Set([...byVolume.values()].map((snapshot) => stringValue(snapshot.snapshot_id)));
      if (returnedSnapshotIds.size !== snapshotIds.length || snapshotIds.some((handle) => !returnedSnapshotIds.has(handle))) {
        throw new Error("CSI driver " + driver + " returned a different member list for the pre-provisioned group snapshot");
      }
    }
    const memberSnapshots = expectedHandles.length > 0
      ? expectedHandles.map((handle) => byVolume.get(handle)!)
      : snapshots;
    if (memberSnapshots.length === 0) throw new Error("CSI driver " + driver + " returned no member snapshots for the group snapshot");
    const info = memberSnapshots.map((snapshot) => {
      const creationTime = this.csiTimestampNanoseconds(snapshot.creation_time);
      const restoreSize = parseResourceQuantity(snapshot.size_bytes, "storage");
      return {
        volumeHandle: stringValue(snapshot.source_volume_id)!,
        snapshotHandle: stringValue(snapshot.snapshot_id)!,
        ...(creationTime === undefined ? {} : { creationTime }),
        ...(restoreSize === undefined || restoreSize <= 0n ? {} : { restoreSize: Number(restoreSize) }),
        readyToUse: snapshot.ready_to_use === true,
      };
    });
    const creationTime = this.csiTimestampNanoseconds(groupSnapshot.creation_time);
    let groupCreationTime: string | undefined;
    if (creationTime !== undefined) {
      try {
        const date = new Date(Math.floor(creationTime / 1_000_000));
        if (!Number.isNaN(date.getTime())) groupCreationTime = date.toISOString();
      } catch { /* Ignore an invalid timestamp reported by a driver. */ }
    }
    const readyToUse = groupSnapshot.ready_to_use === true && info.every((snapshot) => snapshot.readyToUse === true);
    await this.updateSnapshotContentStatus(resource, name, (status) => {
      const next: RecordValue = {
        ...status,
        volumeGroupSnapshotHandle: groupSnapshotHandle,
        volumeSnapshotInfoList: info,
        readyToUse,
      };
      if (groupCreationTime === undefined) delete next.creationTime;
      else next.creationTime = groupCreationTime;
      delete next.error;
      return next;
    });
    await this.removeGroupSnapshotBeingCreatedAnnotation(resource, name);
    return readyToUse;
  }

  private async removeGroupSnapshotBeingCreatedAnnotation(resource: ResourceDefinition, name: string): Promise<void> {
    const current = await this.store.get(resource, undefined, name);
    if (current === undefined) return;
    const annotations = stringMap(current.metadata.annotations);
    if (annotations[groupSnapshotBeingCreatedAnnotation] === undefined) return;
    delete annotations[groupSnapshotBeingCreatedAnnotation];
    const updated = structuredClone(current);
    if (Object.keys(annotations).length === 0) delete updated.metadata.annotations;
    else updated.metadata.annotations = annotations;
    await this.store.update(resource, updated, current.metadata.resourceVersion);
  }

  private isFinalGroupSnapshotError(error: unknown): boolean {
    const code = record(error)?.code;
    if (typeof code !== "number") return false;
    return code !== grpc.status.CANCELLED && code !== grpc.status.DEADLINE_EXCEEDED &&
      code !== grpc.status.UNAVAILABLE && code !== grpc.status.RESOURCE_EXHAUSTED &&
      code !== grpc.status.ABORTED;
  }

  private async deleteCsiVolumeGroupSnapshotContent(
    resource: ResourceDefinition,
    content: KubernetesObject,
    client: CsiClient,
    signal: AbortSignal,
  ): Promise<void> {
    const spec = record(content.spec) ?? {};
    const source = record(spec.source) ?? {};
    const status = record(content.status) ?? {};
    const sourceHandles = record(source.groupSnapshotHandles);
    const groupSnapshotHandle = stringValue(status.volumeGroupSnapshotHandle) ??
      stringValue(sourceHandles?.volumeGroupSnapshotHandle);
    const snapshotIds = records(status.volumeSnapshotInfoList)
      .map((snapshot) => stringValue(snapshot.snapshotHandle)).filter((handle): handle is string => handle !== undefined);
    const allSnapshotIds = snapshotIds.length > 0 ? snapshotIds : strings(sourceHandles?.volumeSnapshotHandles);
    if (stringValue(spec.deletionPolicy) === "Delete" && groupSnapshotHandle !== undefined && groupSnapshotHandle !== "") {
      const capabilities = await this.getGroupControllerCapabilities(stringValue(spec.driver) ?? "", client, signal);
      if (!capabilities.has("CREATE_DELETE_GET_VOLUME_GROUP_SNAPSHOT")) {
        throw new Error("CSI driver " + stringValue(spec.driver) + " does not advertise CREATE_DELETE_GET_VOLUME_GROUP_SNAPSHOT");
      }
      const snapshotClass = await this.getVolumeGroupSnapshotClassForContent(content, false);
      const secrets = await this.volumeGroupSnapshotSecretData(content, snapshotClass, "delete");
      try {
        await controllerCall<RecordValue>(client, "deleteVolumeGroupSnapshot", {
          group_snapshot_id: groupSnapshotHandle,
          snapshot_ids: allSnapshotIds,
          secrets,
        }, this.requestTimeoutMs, signal);
      } catch (error) {
        if (record(error)?.code !== grpc.status.NOT_FOUND) throw error;
      }
      await this.updateSnapshotContentStatus(resource, objectName(content), (currentStatus) => {
        const next = { ...currentStatus };
        delete next.volumeGroupSnapshotHandle;
        delete next.volumeSnapshotInfoList;
        delete next.readyToUse;
        delete next.creationTime;
        delete next.error;
        return next;
      });
    }
    await this.removeContentFinalizer(resource, objectName(content), groupSnapshotContentFinalizer);
  }

  private async getVolumeGroupSnapshotClassForContent(
    content: KubernetesObject,
    required: boolean,
  ): Promise<KubernetesObject | undefined> {
    const className = stringValue(record(content.spec)?.volumeGroupSnapshotClassName);
    if (className === undefined || className === "") {
      if (required) throw new Error("dynamic VolumeGroupSnapshotContent " + objectName(content) + " requires a VolumeGroupSnapshotClass");
      return undefined;
    }
    const resource = this.volumeGroupSnapshotResource("volumegroupsnapshotclasses");
    if (resource === undefined) {
      if (required) throw new Error("VolumeGroupSnapshotClass API is not registered");
      return undefined;
    }
    const snapshotClass = await this.store.get(resource, undefined, className);
    if (snapshotClass === undefined && required) throw new Error("VolumeGroupSnapshotClass " + className + " was not found");
    return snapshotClass;
  }

  private async volumeGroupSnapshotSecretData(
    content: KubernetesObject,
    snapshotClass: KubernetesObject | undefined,
    operation: "create" | "delete" | "get",
  ): Promise<Record<string, string>> {
    const annotations = stringMap(content.metadata.annotations);
    if (operation === "delete") {
      const name = annotations[groupSnapshotDeletionSecretNameAnnotation];
      const namespace = annotations[groupSnapshotDeletionSecretNamespaceAnnotation];
      if (name !== undefined || namespace !== undefined) {
        if (name === undefined || name === "" || namespace === undefined || namespace === "") {
          throw new Error("VolumeGroupSnapshotContent " + objectName(content) + " has an incomplete deletion Secret reference");
        }
        return this.readSecretData({ name, namespace });
      }
    }
    const parameters = stringMap(snapshotClass?.parameters);
    const nameKey = operation === "get" ? groupSnapshotterGetSecretNameParameter : groupSnapshotterSecretNameParameter;
    const namespaceKey = operation === "get" ? groupSnapshotterGetSecretNamespaceParameter : groupSnapshotterSecretNamespaceParameter;
    const nameTemplate = parameters[nameKey];
    const namespaceTemplate = parameters[namespaceKey];
    if (nameTemplate === undefined && namespaceTemplate === undefined) return {};
    if (nameTemplate === undefined || nameTemplate === "" || namespaceTemplate === undefined || namespaceTemplate === "") {
      throw new Error("VolumeGroupSnapshotClass has an incomplete " + operation + " Secret reference");
    }
    const snapshotRef = record(record(content.spec)?.volumeGroupSnapshotRef) ?? {};
    const tokens: Record<string, string> = {
      "volumegroupsnapshotcontent.name": objectName(content),
      "volumegroupsnapshot.name": stringValue(snapshotRef.name) ?? "",
      "volumegroupsnapshot.namespace": stringValue(snapshotRef.namespace) ?? "",
    };
    const resolve = (template: string): string => template.replace(/\$\{([^}]+)\}/g, (_match, token: string) => {
      const value = tokens[token];
      if (value === undefined || value === "") throw new Error("VolumeGroupSnapshotClass Secret template contains an unresolved token ${" + token + "}");
      return value;
    });
    const name = resolve(nameTemplate);
    const namespace = resolve(namespaceTemplate);
    if (!/^[a-z0-9](?:[-a-z0-9.]*[a-z0-9])?$/.test(name) || name.length > 253 ||
      !/^[a-z0-9](?:[-a-z0-9]*[a-z0-9])?$/.test(namespace) || namespace.length > 63) {
      throw new Error("VolumeGroupSnapshotClass Secret reference is invalid");
    }
    return this.readSecretData({ name, namespace });
  }

  private async getGroupControllerCapabilities(
    driver: string,
    client: CsiClient,
    signal: AbortSignal,
  ): Promise<Set<string>> {
    const pluginCapabilities = await this.getPluginCapabilities(driver, signal);
    if (!pluginCapabilities.has("GROUP_CONTROLLER_SERVICE")) {
      throw new Error("CSI driver " + driver + " does not advertise GROUP_CONTROLLER_SERVICE");
    }
    const cached = this.groupControllerCapabilities.get(client);
    if (cached !== undefined) return cached;
    const response = await controllerCall<RecordValue>(client, "groupControllerGetCapabilities", {}, this.requestTimeoutMs, signal);
    const capabilities = new Set(records(response.capabilities).flatMap((capability) => {
      const type = stringValue(record(capability.rpc)?.type);
      return type === undefined ? [] : [type];
    }));
    this.groupControllerCapabilities.set(client, capabilities);
    return capabilities;
  }

  private claimDataSource(claimSpec: RecordValue, claimNamespace: string): ClaimDataSource {
    const dataSource = record(claimSpec.dataSource);
    const dataSourceRef = record(claimSpec.dataSourceRef);
    if (dataSource !== undefined && dataSourceRef !== undefined) {
      if ((dataSourceRef.namespace ?? "") !== "") {
        throw new Error("PersistentVolumeClaim dataSourceRef.namespace requires dataSource to be unset");
      }
      if (stringValue(dataSource.name) !== stringValue(dataSourceRef.name) ||
        stringValue(dataSource.kind) !== stringValue(dataSourceRef.kind) ||
        (stringValue(dataSource.apiGroup) ?? "") !== (stringValue(dataSourceRef.apiGroup) ?? "")) {
        throw new Error("PersistentVolumeClaim dataSource and dataSourceRef must identify the same object");
      }
    }
    const source = dataSourceRef ?? dataSource;
    if (source === undefined) return undefined;
    const kind = stringValue(source.kind);
    if (kind !== "VolumeSnapshot" && kind !== "PersistentVolumeClaim") return { kind: "unsupported" };
    if (kind === "VolumeSnapshot" && stringValue(source.apiGroup) !== snapshotApiGroup) {
      throw new Error("VolumeSnapshot data sources must use apiGroup " + snapshotApiGroup);
    }
    if (kind === "PersistentVolumeClaim" && (stringValue(source.apiGroup) ?? "") !== "") return { kind: "unsupported" };
    const name = stringValue(source.name);
    if (name === undefined || name === "") throw new Error("PersistentVolumeClaim data source requires a name");
    const namespaceValue = source.namespace;
    if (namespaceValue !== undefined && typeof namespaceValue !== "string") {
      throw new Error("PersistentVolumeClaim dataSourceRef.namespace must be a namespace name");
    }
    return { kind: kind === "VolumeSnapshot" ? "snapshot" : "clone",
      namespace: typeof namespaceValue === "string" && namespaceValue !== "" ? namespaceValue : claimNamespace, name };
  }

  private async resolveSnapshotVolumeSource(
    claim: KubernetesObject,
    source: { namespace: string; name: string },
    driver: string,
  ): Promise<SnapshotVolumeSource | undefined> {
    const claimNamespace = stringValue(claim.metadata.namespace) ?? "";
    if (source.namespace !== claimNamespace &&
      !await allowsClaimReference(this.store, this.registry, claimNamespace, source.namespace, source.name, snapshotApiGroup, "VolumeSnapshot")) {
      throw new Error("cross-namespace VolumeSnapshot data source requires a matching ReferenceGrant");
    }
    const snapshotResource = this.registry.getByPlural("volumesnapshots", snapshotApiGroup, "v1");
    const contentResource = this.registry.getByPlural("volumesnapshotcontents", snapshotApiGroup, "v1");
    if (snapshotResource === undefined || contentResource === undefined) {
      throw new Error("snapshot.storage.k8s.io/v1 VolumeSnapshot and VolumeSnapshotContent APIs must be registered");
    }
    const snapshot = await this.store.get(snapshotResource, source.namespace, source.name);
    if (snapshot === undefined) return undefined;
    if (snapshot.metadata.deletionTimestamp !== undefined) {
      throw new Error("VolumeSnapshot " + source.namespace + "/" + source.name + " is being deleted");
    }
    const snapshotStatus = record(snapshot.status) ?? {};
    if (snapshotStatus.readyToUse !== true) return undefined;
    const contentName = stringValue(snapshotStatus.boundVolumeSnapshotContentName);
    if (contentName === undefined || contentName === "") return undefined;
    const content = await this.store.get(contentResource, undefined, contentName);
    if (content === undefined) return undefined;
    const contentSpec = record(content.spec) ?? {};
    const snapshotRef = record(contentSpec.volumeSnapshotRef) ?? {};
    const snapshotUid = stringValue(snapshot.metadata.uid);
    const contentRefUid = stringValue(snapshotRef.uid);
    if (stringValue(snapshotRef.name) !== source.name || stringValue(snapshotRef.namespace) !== source.namespace ||
      snapshotUid === undefined || contentRefUid !== snapshotUid) {
      throw new Error("VolumeSnapshotContent " + contentName + " is not bound to VolumeSnapshot " + source.namespace + "/" + source.name);
    }
    if (stringValue(contentSpec.driver) !== driver) {
      throw new Error("VolumeSnapshotContent " + contentName + " uses CSI driver " + stringValue(contentSpec.driver) + ", expected " + driver);
    }
    const contentStatus = record(content.status) ?? {};
    if (contentStatus.readyToUse !== true) return undefined;
    const snapshotHandle = stringValue(contentStatus.snapshotHandle);
    if (snapshotHandle === undefined || snapshotHandle === "") return undefined;
    const claimSpec = record(claim.spec) ?? {};
    const claimMode = stringValue(claimSpec.volumeMode) ?? "Filesystem";
    const sourceMode = stringValue(contentSpec.sourceVolumeMode);
    if (sourceMode !== undefined && sourceMode !== claimMode) {
      throw new Error("PersistentVolumeClaim volumeMode " + claimMode + " does not match snapshot source volumeMode " + sourceMode);
    }
    const requestedBytes = parseResourceQuantity(record(record(claimSpec.resources)?.requests)?.storage, "storage");
    const restoreSize = parseResourceQuantity(contentStatus.restoreSize, "storage") ??
      parseResourceQuantity(snapshotStatus.restoreSize, "storage");
    if (restoreSize !== undefined && restoreSize > 0n && requestedBytes !== undefined && requestedBytes < restoreSize) {
      throw new Error("PersistentVolumeClaim storage request is smaller than the snapshot restore size");
    }
    return { namespace: source.namespace, name: source.name, uid: snapshotUid, snapshotHandle, resource: snapshotResource };
  }

  private async resolveCloneVolumeSource(
    claim: KubernetesObject, source: { namespace: string; name: string }, driver: string,
  ): Promise<CloneVolumeSource | undefined> {
    const namespace = stringValue(claim.metadata.namespace) ?? "";
    if (source.namespace !== namespace &&
      !await allowsClaimReference(this.store, this.registry, namespace, source.namespace, source.name, "", "PersistentVolumeClaim")) {
      throw new Error("cross-namespace PersistentVolumeClaim data source requires a matching ReferenceGrant");
    }
    const resource = this.requireResource("persistentvolumeclaims", "", "v1");
    const volumeResource = this.requireResource("persistentvolumes", "", "v1");
    const sourceClaim = await this.store.get(resource, source.namespace, source.name);
    if (sourceClaim === undefined) return undefined;
    if (sourceClaim.metadata.deletionTimestamp !== undefined) {
      throw new Error("Source PersistentVolumeClaim " + source.namespace + "/" + source.name + " is being deleted");
    }
    if (sourceClaim.status?.phase !== "Bound") return undefined;
    const sourceSpec = record(sourceClaim.spec) ?? {};
    const volumeName = stringValue(sourceSpec.volumeName);
    const uid = stringValue(sourceClaim.metadata.uid);
    if (volumeName === undefined || volumeName === "" || uid === undefined) return undefined;
    const volume = await this.store.get(volumeResource, undefined, volumeName);
    if (volume === undefined || volume.metadata.deletionTimestamp !== undefined || volume.status?.phase !== "Bound") return undefined;
    const volumeSpec = record(volume.spec) ?? {};
    const reference = record(volumeSpec.claimRef) ?? {};
    if (reference.uid !== uid || reference.name !== source.name || reference.namespace !== source.namespace) {
      throw new Error("Source PersistentVolume " + volumeName + " is bound to a different claim");
    }
    const csi = record(translatedPersistentVolume(volume)?.spec?.csi) ?? {};
    const volumeHandle = stringValue(csi.volumeHandle);
    if (csi.driver !== driver || volumeHandle === undefined || volumeHandle === "") {
      throw new Error("Source PersistentVolume " + volumeName + " must use CSI driver " + driver);
    }
    const targetSpec = record(claim.spec) ?? {};
    if ((stringValue(volumeSpec.volumeMode) ?? "Filesystem") !== (stringValue(targetSpec.volumeMode) ?? "Filesystem")) {
      throw new Error("Source and destination PersistentVolumeClaims must use the same volume mode");
    }
    const requested = (spec: RecordValue): bigint | undefined =>
      parseResourceQuantity(record(record(spec.resources)?.requests)?.storage, "storage");
    const sourceSize = requested(sourceSpec);
    const targetSize = requested(targetSpec);
    if (sourceSize === undefined || targetSize === undefined || targetSize < sourceSize) {
      throw new Error("Destination PersistentVolumeClaim storage request must be at least the source request");
    }
    return { namespace: source.namespace, name: source.name, uid, volumeHandle, resource };
  }

  private async ensureSourceProtection(
    resource: ResourceDefinition,
    namespace: string,
    name: string,
    uid: string,
    finalizer = snapshotSourceProtectionFinalizer,
  ): Promise<void> {
    const current = await this.store.get(resource, namespace, name);
    if (current === undefined || stringValue(current.metadata.uid) !== uid || current.metadata.deletionTimestamp !== undefined) {
      throw new Error(resource.kind + " " + namespace + "/" + name + " changed while its volume was being provisioned");
    }
    const finalizers = strings(current.metadata.finalizers);
    if (finalizers.includes(finalizer)) return;
    const updated = structuredClone(current);
    updated.metadata.finalizers = [...finalizers, finalizer];
    await this.store.update(resource, updated, current.metadata.resourceVersion);
  }

  private async removeSourceProtection(
    resource: ResourceDefinition,
    namespace: string,
    name: string,
    uid: string,
    finalizer = snapshotSourceProtectionFinalizer,
  ): Promise<void> {
    const current = await this.store.get(resource, namespace, name);
    if (current === undefined || stringValue(current.metadata.uid) !== uid) return;
    const existingFinalizers = strings(current.metadata.finalizers);
    const finalizers = existingFinalizers.filter((entry) => entry !== finalizer);
    if (finalizers.length === existingFinalizers.length) return;
    const updated = structuredClone(current);
    if (finalizers.length === 0) delete updated.metadata.finalizers;
    else updated.metadata.finalizers = finalizers;
    const saved = await this.store.update(resource, updated, current.metadata.resourceVersion);
    if (saved.metadata.deletionTimestamp !== undefined && finalizers.length === 0) {
      await this.store.delete(resource, namespace, name, saved.metadata.resourceVersion);
    }
  }

  private async reconcileCloneSourceProtections(
    resource: ResourceDefinition, claims: KubernetesObject[], signal: AbortSignal,
  ): Promise<void> {
    const pending = new Set<string>();
    for (const claim of claims) {
      const namespace = stringValue(claim.metadata.namespace);
      const spec = record(claim.spec) ?? {};
      if (namespace === undefined || claim.metadata.deletionTimestamp !== undefined ||
        (stringValue(spec.volumeName) ?? "") !== "" || claim.status?.phase === "Bound") continue;
      let source: ClaimDataSource;
      try { source = this.claimDataSource(spec, namespace); } catch { continue; }
      if (source?.kind === "clone" && await allowsClaimReference(this.store, this.registry,
        namespace, source.namespace, source.name, "", "PersistentVolumeClaim")) {
        pending.add(namespacedName(source.namespace, source.name));
      }
    }
    const protectedClaims = claims.filter((claim) => strings(claim.metadata.finalizers).includes(cloneSourceProtectionFinalizer));
    await this.forEachVolume("clone-source", protectedClaims, (claim) => claim.metadata.uid ?? objectName(claim), signal, async (claim) => {
      const namespace = stringValue(claim.metadata.namespace);
      const name = stringValue(claim.metadata.name);
      const uid = stringValue(claim.metadata.uid);
      if (namespace === undefined || name === undefined || uid === undefined || pending.has(namespacedName(namespace, name))) return;
      await this.removeSourceProtection(resource, namespace, name, uid, cloneSourceProtectionFinalizer);
    });
  }

  private async reconcileSnapshotSourceProtections(
    resource: ResourceDefinition,
    snapshots: KubernetesObject[],
    claims: KubernetesObject[],
    signal: AbortSignal,
  ): Promise<void> {
    await this.forEachVolume("snapshot-source", snapshots, (snapshot) => snapshot.metadata.uid ?? objectName(snapshot), signal, async (snapshot) => {
      const finalizers = strings(snapshot.metadata.finalizers);
      if (!finalizers.includes(snapshotSourceProtectionFinalizer)) return;
      const namespace = stringValue(snapshot.metadata.namespace);
      const name = objectName(snapshot);
      const uid = stringValue(snapshot.metadata.uid);
      if (namespace === undefined || name === "" || uid === undefined) return;
      let hasPendingRestore = false;
      for (const claim of claims) {
        if (claim.metadata.deletionTimestamp !== undefined) continue;
        const claimSpec = record(claim.spec) ?? {};
        if (persistentVolumeClaimVolumeName(claim) !== undefined || stringValue(record(claim.status)?.phase) === "Bound") continue;
        const claimNamespace = stringValue(claim.metadata.namespace);
        if (claimNamespace === undefined) continue;
        let source: ClaimDataSource;
        try { source = this.claimDataSource(claimSpec, claimNamespace); } catch { continue; }
        if (source?.kind === "snapshot" && source.name === name && source.namespace === namespace &&
          await allowsClaimReference(this.store, this.registry, claimNamespace, namespace, name, snapshotApiGroup, "VolumeSnapshot")) {
          hasPendingRestore = true;
          break;
        }
      }
      if (!hasPendingRestore) await this.removeSourceProtection(resource, namespace, name, uid);
    });
  }

  private async reconcileCsiSnapshotContent(
    resource: ResourceDefinition,
    content: KubernetesObject,
    client: CsiClient,
    signal: AbortSignal,
  ): Promise<boolean> {
    const name = objectName(content);
    const spec = record(content.spec) ?? {};
    const source = record(spec.source) ?? {};
    const volumeHandle = stringValue(source.volumeHandle);
    const existingSnapshotHandle = stringValue(record(content.status)?.snapshotHandle);
    const sourceSnapshotHandle = stringValue(source.snapshotHandle);
    const driver = stringValue(spec.driver) ?? "";
    const isDynamic = volumeHandle !== undefined && volumeHandle !== "";
    const isPreProvisioned = sourceSnapshotHandle !== undefined && sourceSnapshotHandle !== "";
    if (isDynamic === isPreProvisioned) {
      throw new Error("VolumeSnapshotContent " + name + " must specify exactly one of source.volumeHandle and source.snapshotHandle");
    }

    const controllerCapabilities = await this.getControllerCapabilities(client, signal);
    const snapshotClass = await this.getSnapshotClassForContent(content, isDynamic);
    if (snapshotClass !== undefined && stringValue(snapshotClass.driver) !== driver) {
      throw new Error("VolumeSnapshotClass for content " + name + " uses a different CSI driver");
    }

    if (isDynamic && existingSnapshotHandle === undefined) {
      if (!controllerCapabilities.has("CREATE_DELETE_SNAPSHOT")) {
        throw new Error("CSI driver " + driver + " does not advertise CREATE_DELETE_SNAPSHOT");
      }
      const parameters = stringMap(snapshotClass?.parameters);
      const driverParameters = Object.fromEntries(Object.entries(parameters).filter(([key]) =>
        !key.startsWith("csi.storage.k8s.io/")));
      const secrets = await this.snapshotSecretData(content, snapshotClass, "create");
      const response = await controllerCall<RecordValue>(client, "createSnapshot", {
        source_volume_id: volumeHandle,
        name,
        parameters: driverParameters,
        secrets,
      }, this.requestTimeoutMs, signal);
      const snapshot = record(response.snapshot);
      const snapshotHandle = stringValue(snapshot?.snapshot_id);
      if (snapshot === undefined || snapshotHandle === undefined || snapshotHandle === "") {
        throw new Error("CSI driver " + driver + " returned an empty snapshot from CreateSnapshot");
      }
      const readyToUse = snapshot.ready_to_use === true;
      const creationTime = this.csiTimestampNanoseconds(snapshot.creation_time) ?? Date.now() * 1_000_000;
      const sizeBytes = parseResourceQuantity(snapshot.size_bytes, "storage");
      await this.updateSnapshotContentStatus(resource, name, (status) => {
        const next: RecordValue = { ...status, snapshotHandle, readyToUse, creationTime };
        if (sizeBytes !== undefined && sizeBytes > 0n) next.restoreSize = Number(sizeBytes);
        else delete next.restoreSize;
        delete next.error;
        return next;
      });
      return readyToUse;
    }

    const snapshotHandle = isPreProvisioned ? sourceSnapshotHandle : existingSnapshotHandle;
    if (snapshotHandle === undefined || snapshotHandle === "") {
      throw new Error("VolumeSnapshotContent " + name + " has no CSI snapshot handle");
    }
    if (record(content.status)?.readyToUse === true) {
      await this.updateSnapshotContentStatus(resource, name, (status) => {
        const next: RecordValue = { ...status, snapshotHandle };
        delete next.error;
        return next;
      });
      return true;
    }
    const snapshot = await this.getCsiSnapshotInfo(content, snapshotClass, client, controllerCapabilities, snapshotHandle, signal);
    if (snapshot === undefined) {
      if (isPreProvisioned && !controllerCapabilities.has("GET_SNAPSHOT") && !controllerCapabilities.has("LIST_SNAPSHOTS")) {
        await this.updateSnapshotContentStatus(resource, name, (status) => {
          const next: RecordValue = { ...status, snapshotHandle, readyToUse: true };
          delete next.error;
          return next;
        });
        return true;
      }
      return false;
    }
    const returnedHandle = stringValue(snapshot.snapshot_id);
    if (returnedHandle !== undefined && returnedHandle !== snapshotHandle) {
      throw new Error("CSI driver " + driver + " returned a different snapshot handle");
    }
    const readyToUse = snapshot.ready_to_use === true;
    const creationTime = this.csiTimestampNanoseconds(snapshot.creation_time);
    const sizeBytes = parseResourceQuantity(snapshot.size_bytes, "storage");
    await this.updateSnapshotContentStatus(resource, name, (status) => {
      const next: RecordValue = { ...status, snapshotHandle, readyToUse };
      if (creationTime !== undefined) next.creationTime = creationTime;
      if (sizeBytes !== undefined && sizeBytes > 0n) next.restoreSize = Number(sizeBytes);
      delete next.error;
      return next;
    });
    return readyToUse;
  }

  private async deleteCsiSnapshotContent(
    resource: ResourceDefinition,
    content: KubernetesObject,
    client: CsiClient,
    signal: AbortSignal,
  ): Promise<void> {
    const name = objectName(content);
    const spec = record(content.spec) ?? {};
    const source = record(spec.source) ?? {};
    const status = record(content.status) ?? {};
    const annotations = stringMap(content.metadata.annotations);
    const snapshotHandle = stringValue(status.snapshotHandle) ?? stringValue(source.snapshotHandle);
    const belongsToGroup = annotations[volumeGroupSnapshotHandleAnnotation] !== undefined ||
      stringValue(status.volumeGroupSnapshotHandle) !== undefined;
    if (stringValue(spec.deletionPolicy) === "Delete" && snapshotHandle !== undefined && snapshotHandle !== "" && !belongsToGroup) {
      const capabilities = await this.getControllerCapabilities(client, signal);
      if (!capabilities.has("CREATE_DELETE_SNAPSHOT")) {
        throw new Error("CSI driver " + stringValue(spec.driver) + " does not advertise CREATE_DELETE_SNAPSHOT");
      }
      const secrets = await this.snapshotSecretData(content, undefined, "delete");
      try {
        await controllerCall<RecordValue>(client, "deleteSnapshot", {
          snapshot_id: snapshotHandle,
          secrets,
        }, this.requestTimeoutMs, signal);
      } catch (error) {
        if (record(error)?.code !== grpc.status.NOT_FOUND) throw error;
      }
      await this.updateSnapshotContentStatus(resource, name, (currentStatus) => {
        const next = { ...currentStatus };
        delete next.snapshotHandle;
        delete next.readyToUse;
        delete next.creationTime;
        delete next.restoreSize;
        delete next.error;
        return next;
      });
    }
    await this.removeSnapshotContentFinalizer(resource, name);
  }

  private async getSnapshotClassForContent(
    content: KubernetesObject,
    required: boolean,
  ): Promise<KubernetesObject | undefined> {
    const className = stringValue(record(content.spec)?.volumeSnapshotClassName);
    if (className === undefined || className === "") {
      if (required) throw new Error("dynamic VolumeSnapshotContent " + objectName(content) + " requires a VolumeSnapshotClass");
      return undefined;
    }
    const resource = this.registry.getByPlural("volumesnapshotclasses", "snapshot.storage.k8s.io", "v1");
    if (resource === undefined) {
      throw new Error("snapshot.storage.k8s.io/v1 VolumeSnapshotClass is not registered");
    }
    const snapshotClass = await this.store.get(resource, undefined, className);
    if (snapshotClass === undefined) throw new Error("VolumeSnapshotClass " + className + " was not found");
    return snapshotClass;
  }

  private async snapshotSecretData(
    content: KubernetesObject,
    snapshotClass: KubernetesObject | undefined,
    operation: "create" | "delete" | "list",
  ): Promise<Record<string, string>> {
    const annotations = stringMap(content.metadata.annotations);
    if (operation === "create" || operation === "delete") {
      const name = annotations[snapshotDeletionSecretNameAnnotation];
      const namespace = annotations[snapshotDeletionSecretNamespaceAnnotation];
      if (name !== undefined || namespace !== undefined) {
        if (name === undefined || name === "" || namespace === undefined || namespace === "") {
          throw new Error("VolumeSnapshotContent " + objectName(content) + " has an incomplete deletion Secret reference");
        }
        return this.readSecretData({ name, namespace });
      }
      if (operation === "delete") return {};
    }

    const parameters = stringMap(snapshotClass?.parameters);
    const nameKey = operation === "list" ? snapshotterListSecretNameParameter : snapshotterSecretNameParameter;
    const namespaceKey = operation === "list" ? snapshotterListSecretNamespaceParameter : snapshotterSecretNamespaceParameter;
    const nameTemplate = parameters[nameKey];
    const namespaceTemplate = parameters[namespaceKey];
    if (nameTemplate === undefined && namespaceTemplate === undefined) {
      const status = record(content.status) ?? {};
      const isGroupSnapshotMember = annotations[volumeGroupSnapshotHandleAnnotation] !== undefined ||
        stringValue(status.volumeGroupSnapshotHandle) !== undefined;
      if (operation === "list" && isGroupSnapshotMember) {
        const annotationName = annotations[snapshotDeletionSecretNameAnnotation];
        const annotationNamespace = annotations[snapshotDeletionSecretNamespaceAnnotation];
        if (annotationName !== undefined || annotationNamespace !== undefined) {
          if (annotationName === undefined || annotationName === "" || annotationNamespace === undefined || annotationNamespace === "") {
            throw new Error("VolumeSnapshotContent " + objectName(content) + " has an incomplete deletion Secret reference");
          }
          return this.readSecretData({ name: annotationName, namespace: annotationNamespace });
        }
      }
      return {};
    }
    if (nameTemplate === undefined || nameTemplate === "" || namespaceTemplate === undefined || namespaceTemplate === "") {
      throw new Error("VolumeSnapshotClass has an incomplete " + operation + " Secret reference");
    }
    const sourceRef = record(record(content.spec)?.volumeSnapshotRef) ?? {};
    const tokens: Record<string, string> = {
      "volumesnapshotcontent.name": objectName(content),
      "volumesnapshot.name": stringValue(sourceRef.name) ?? "",
      "volumesnapshot.namespace": stringValue(sourceRef.namespace) ?? "",
    };
    const resolve = (template: string): string => template.replace(/\$\{([^}]+)\}/g, (_match, token: string) => {
      const value = tokens[token];
      if (value === undefined || value === "") throw new Error("VolumeSnapshotClass Secret template contains an unresolved token ${" + token + "}");
      return value;
    });
    const secretName = resolve(nameTemplate);
    const secretNamespace = resolve(namespaceTemplate);
    if (secretName === "" || secretNamespace === "") throw new Error("VolumeSnapshotClass Secret templates must resolve to non-empty names");
    return this.readSecretData({ name: secretName, namespace: secretNamespace });
  }

  private async getCsiSnapshotInfo(
    content: KubernetesObject,
    snapshotClass: KubernetesObject | undefined,
    client: CsiClient,
    capabilities: Set<string>,
    snapshotHandle: string,
    signal: AbortSignal,
  ): Promise<RecordValue | undefined> {
    if (capabilities.has("GET_SNAPSHOT")) {
      return record((await controllerCall<RecordValue>(client, "getSnapshot", {
        snapshot_id: snapshotHandle,
        secrets: await this.snapshotSecretData(content, snapshotClass, "list"),
      }, this.requestTimeoutMs, signal)).snapshot);
    }
    if (!capabilities.has("LIST_SNAPSHOTS")) return undefined;
    const response = await controllerCall<RecordValue>(client, "listSnapshots", {
      snapshot_id: snapshotHandle,
      max_entries: 1,
      secrets: await this.snapshotSecretData(content, snapshotClass, "list"),
    }, this.requestTimeoutMs, signal);
    return records(response.entries)
      .map((entry) => record(entry.snapshot))
      .find((snapshot) => stringValue(snapshot?.snapshot_id) === snapshotHandle);
  }

  private csiTimestampNanoseconds(value: unknown): number | undefined {
    const timestamp = record(value);
    if (timestamp === undefined) return undefined;
    const seconds = stringValue(timestamp.seconds) ?? (typeof timestamp.seconds === "number" ? String(timestamp.seconds) : "0");
    const nanos = typeof timestamp.nanos === "number" && Number.isSafeInteger(timestamp.nanos) ? BigInt(timestamp.nanos) : 0n;
    try {
      const total = BigInt(seconds) * 1_000_000_000n + nanos;
      return total > 0n ? Number(total) : undefined;
    } catch {
      return undefined;
    }
  }

  private async removeSnapshotContentFinalizer(resource: ResourceDefinition, name: string): Promise<void> {
    await this.removeContentFinalizer(resource, name, snapshotContentFinalizer);
  }

  private async removeContentFinalizer(resource: ResourceDefinition, name: string, finalizer: string): Promise<void> {
    const current = await this.store.get(resource, undefined, name);
    if (current === undefined) return;
    const existingFinalizers = strings(current.metadata.finalizers);
    const finalizers = existingFinalizers.filter((entry) => entry !== finalizer);
    if (finalizers.length !== existingFinalizers.length) {
      const updated = structuredClone(current);
      if (finalizers.length === 0) delete updated.metadata.finalizers;
      else updated.metadata.finalizers = finalizers;
      const saved = await this.store.update(resource, updated, current.metadata.resourceVersion);
      if (saved.metadata.deletionTimestamp !== undefined && finalizers.length === 0) {
        await this.store.delete(resource, undefined, name, saved.metadata.resourceVersion);
      }
      return;
    }
    if (current.metadata.deletionTimestamp !== undefined && finalizers.length === 0) {
      await this.store.delete(resource, undefined, name, current.metadata.resourceVersion);
    }
  }

  private async updateSnapshotContentStatus(
    resource: ResourceDefinition,
    name: string,
    update: (status: RecordValue) => RecordValue,
  ): Promise<KubernetesObject | undefined> {
    const current = await this.store.get(resource, undefined, name);
    if (current === undefined) return undefined;
    const currentStatus = record(current.status) ?? {};
    const nextStatus = update(currentStatus);
    if (isDeepStrictEqual(currentStatus, nextStatus)) return current;
    const updated = structuredClone(current);
    if (Object.keys(nextStatus).length === 0) delete updated.status;
    else updated.status = nextStatus;
    return this.store.update(resource, updated, current.metadata.resourceVersion);
  }

  private async setSnapshotContentError(resource: ResourceDefinition, name: string, error: unknown): Promise<void> {
    await this.updateSnapshotContentStatus(resource, name, (status) => ({
      ...status,
      readyToUse: false,
      error: {
        time: new Date().toISOString(),
        message: error instanceof Error ? error.message : String(error),
      },
    }));
  }

  private volumeIsInUse(
    persistentVolumeName: string,
    namespace: string,
    claimName: string,
    pods: KubernetesObject[],
    attachments: KubernetesObject[],
  ): boolean {
    if (attachments.some((attachment) =>
      record(attachment.status)?.attached === true &&
      stringValue(record(record(attachment.spec)?.source)?.persistentVolumeName) === persistentVolumeName)) return true;
    return pods.some((pod) => {
      const podSpec = record(pod.spec) ?? {};
      const podStatus = record(pod.status) ?? {};
      if (stringValue(podSpec.nodeName) === undefined || stringValue(podSpec.nodeName) === "" ||
        podStatus.phase === "Succeeded" || podStatus.phase === "Failed") return false;
      if (stringValue(pod.metadata.namespace) !== namespace) return false;
      return records(podSpec.volumes).some((volume) =>
        podVolumeClaimName(pod, volume) === claimName);
    });
  }

  private async updatePersistentVolumeCapacity(
    resource: ResourceDefinition,
    volume: KubernetesObject,
    driver: string,
    volumeHandle: string,
    capacityBytes: bigint,
  ): Promise<KubernetesObject | undefined> {
    const name = objectName(volume);
    if (name === "") return undefined;
    const current = await this.store.get(resource, undefined, name);
    if (current === undefined || current.metadata.deletionTimestamp !== undefined) return undefined;
    const spec = record(current.spec) ?? {};
    const csi = record(translatedPersistentVolume(current)?.spec?.csi) ?? {};
    if (stringValue(csi.driver) !== driver || stringValue(csi.volumeHandle) !== volumeHandle) return undefined;
    const capacity = record(spec.capacity) ?? {};
    const currentCapacity = parseResourceQuantity(capacity.storage, "storage") ?? 0n;
    const nextCapacity = currentCapacity > capacityBytes ? currentCapacity : capacityBytes;
    if (currentCapacity >= nextCapacity) return current;
    const updated = structuredClone(current);
    updated.spec = { ...spec, capacity: { ...capacity, storage: nextCapacity.toString() } };
    return this.store.update(resource, updated, current.metadata.resourceVersion);
  }

  private async updateClaimResizeState(
    resource: ResourceDefinition,
    claim: KubernetesObject,
    update: {
      allocatedStatus?: string;
      requestedCapacity?: string;
      capacityBytes?: bigint;
      clearAllocatedResources?: boolean;
      clearAllocatedStatuses?: boolean;
      nodeExpansionNotRequired?: boolean;
      removeConditions?: readonly string[];
      condition?: RecordValue;
    },
  ): Promise<KubernetesObject | undefined> {
    const name = objectName(claim);
    const namespace = stringValue(claim.metadata.namespace);
    const uid = stringValue(claim.metadata.uid);
    if (name === "" || namespace === undefined) return undefined;
    const current = await this.store.get(resource, namespace, name);
    if (current === undefined || current.metadata.deletionTimestamp !== undefined ||
      uid !== undefined && stringValue(current.metadata.uid) !== uid) return undefined;

    const currentStatus = record(current.status) ?? {};
    const nextStatus: RecordValue = { ...currentStatus };
    const allocatedResources = { ...(record(currentStatus.allocatedResources) ?? {}) };
    const allocatedStatuses = { ...(record(currentStatus.allocatedResourceStatuses) ?? {}) };
    if (update.requestedCapacity !== undefined) allocatedResources.storage = update.requestedCapacity;
    if (update.allocatedStatus !== undefined) allocatedStatuses.storage = update.allocatedStatus;
    if (update.clearAllocatedResources === true) delete allocatedResources.storage;
    if (update.clearAllocatedStatuses === true) delete allocatedStatuses.storage;
    if (Object.keys(allocatedResources).length === 0) delete nextStatus.allocatedResources;
    else nextStatus.allocatedResources = allocatedResources;
    if (Object.keys(allocatedStatuses).length === 0) delete nextStatus.allocatedResourceStatuses;
    else nextStatus.allocatedResourceStatuses = allocatedStatuses;
    if (update.capacityBytes !== undefined) {
      nextStatus.capacity = { ...(record(currentStatus.capacity) ?? {}), storage: update.capacityBytes.toString() };
    }
    let conditions = removeConditions(currentStatus.conditions, update.removeConditions ?? []);
    if (update.condition !== undefined) conditions = setCondition(conditions, update.condition);
    if (conditions.length === 0) delete nextStatus.conditions;
    else nextStatus.conditions = conditions;

    const annotations = stringMap(current.metadata.annotations);
    if (update.nodeExpansionNotRequired === true) annotations[nodeExpansionNotRequiredAnnotation] = "true";
    else if (update.nodeExpansionNotRequired === false) delete annotations[nodeExpansionNotRequiredAnnotation];
    const annotationsChanged = !isDeepStrictEqual(annotations, stringMap(current.metadata.annotations));
    if (isDeepStrictEqual(nextStatus, currentStatus) && !annotationsChanged) return current;

    const updated = structuredClone(current);
    updated.status = nextStatus;
    if (Object.keys(annotations).length === 0) delete updated.metadata.annotations;
    else updated.metadata.annotations = annotations;
    return this.store.update(resource, updated, current.metadata.resourceVersion);
  }

  private isTerminalResizeError(error: unknown): boolean {
    const code = record(error)?.code;
    return code === grpc.status.INVALID_ARGUMENT || code === grpc.status.OUT_OF_RANGE ||
      code === grpc.status.NOT_FOUND;
  }

  private async ensureStorageProvisionerAnnotation(
    resource: ResourceDefinition,
    claim: KubernetesObject,
    provisioner: string,
    driver: string,
  ): Promise<KubernetesObject | undefined> {
    const name = objectName(claim);
    const namespace = stringValue(claim.metadata.namespace);
    if (name === "" || namespace === undefined) return undefined;
    const current = await this.store.get(resource, namespace, name);
    if (current === undefined || current.metadata.deletionTimestamp !== undefined) return undefined;
    const annotations = stringMap(current.metadata.annotations);
    const existing = annotations[storageProvisionerAnnotation] ?? annotations[betaStorageProvisionerAnnotation];
    if (existing !== undefined && existing !== provisioner && existing !== driver) return undefined;
    const assigned = existing ?? driver;
    const migratedTo = assigned === driver ? undefined : driver;
    if (annotations[storageProvisionerAnnotation] === assigned && annotations[migratedToAnnotation] === migratedTo) return current;
    const updated = structuredClone(current);
    const nextAnnotations: Record<string, string> = { ...annotations,
      [storageProvisionerAnnotation]: assigned, [betaStorageProvisionerAnnotation]: assigned };
    if (migratedTo === undefined) delete nextAnnotations[migratedToAnnotation];
    else nextAnnotations[migratedToAnnotation] = migratedTo;
    updated.metadata.annotations = nextAnnotations;
    return this.store.update(resource, updated, current.metadata.resourceVersion);
  }

  private storageClassSecretReference(
    parameters: Record<string, string>,
    operation: string,
    pvName: string,
    claim: KubernetesObject,
  ): CsiSecretReference | undefined {
    const prefix = "csi.storage.k8s.io/";
    const nameKey = prefix + operation + "-secret-name";
    const namespaceKey = prefix + operation + "-secret-namespace";
    const legacyKeys: Record<string, [string, string]> = {
      provisioner: ["csiProvisionerSecretName", "csiProvisionerSecretNamespace"],
      "controller-publish": ["csiControllerPublishSecretName", "csiControllerPublishSecretNamespace"],
      "node-stage": ["csiNodeStageSecretName", "csiNodeStageSecretNamespace"],
      "node-publish": ["csiNodePublishSecretName", "csiNodePublishSecretNamespace"],
    };
    const legacy = legacyKeys[operation];
    const modernName = parameters[nameKey];
    const modernNamespace = parameters[namespaceKey];
    const legacyName = legacy === undefined ? undefined : parameters[legacy[0]];
    const legacyNamespace = legacy === undefined ? undefined : parameters[legacy[1]];
    if (modernName !== undefined && legacyName !== undefined ||
      modernNamespace !== undefined && legacyNamespace !== undefined) {
      throw new Error("StorageClass specifies " + operation + " secret references through multiple key formats");
    }
    let nameTemplate = modernName ?? legacyName;
    let namespaceTemplate = modernNamespace ?? legacyNamespace;
    if (nameTemplate === undefined && namespaceTemplate === undefined) {
      nameTemplate = parameters[prefix + "secret-name"];
      namespaceTemplate = parameters[prefix + "secret-namespace"];
    }
    if (nameTemplate === undefined && namespaceTemplate === undefined) return undefined;
    if (nameTemplate === undefined || namespaceTemplate === undefined || nameTemplate === "" || namespaceTemplate === "") {
      throw new Error("StorageClass must provide both the name and namespace for " + operation + " secrets");
    }
    const resolve = (template: string): string => template.replace(/\$\{([^}]+)\}/g, (_match, token: string) => {
      if (token === "pv.name") return pvName;
      if (token === "pvc.name") return objectName(claim);
      if (token === "pvc.namespace") return stringValue(claim.metadata.namespace) ?? "";
      const annotationPrefix = "pvc.annotations['";
      if (token.startsWith(annotationPrefix) && token.endsWith("']")) {
        const key = token.slice(annotationPrefix.length, -2);
        const value = stringValue(record(claim.metadata.annotations)?.[key]);
        if (value !== undefined) return value;
      }
      throw new Error("StorageClass secret template contains an unresolved token ${" + token + "}");
    });
    const name = resolve(nameTemplate);
    const namespace = resolve(namespaceTemplate);
    if (name === "" || namespace === "") throw new Error("StorageClass secret references must resolve to non-empty names");
    return { name, namespace };
  }

  private async readSecretData(reference: CsiSecretReference | undefined): Promise<Record<string, string>> {
    if (reference === undefined) return {};
    const resource = this.registry.getByPlural("secrets", "", "v1");
    if (resource === undefined) throw new Error("core/v1 Secrets are not registered");
    const secret = await this.store.get(resource, reference.namespace, reference.name);
    if (secret === undefined) throw new Error("CSI Secret " + reference.namespace + "/" + reference.name + " was not found");
    const data = record(secret.data) ?? {};
    return Object.fromEntries(Object.entries(data).flatMap(([key, value]) => {
      if (typeof value !== "string") return [];
      return [[key, Buffer.from(value, "base64").toString("utf8")]];
    }));
  }

  private accessibilityRequirements(
    driver: string,
    storageClass: KubernetesObject,
    selectedNodeName: string | undefined,
    csiNodes: Map<string, KubernetesObject>,
    nodes: Map<string, KubernetesObject>,
  ): RecordValue | undefined {
    const allowedTopologies = storageClass.allowedTopologies;
    if (selectedNodeName !== undefined) {
      const node = nodes.get(selectedNodeName);
      const csiNode = csiNodes.get(selectedNodeName);
      if (node === undefined || csiNode === undefined) {
        throw new Error("selected node " + selectedNodeName + " has not registered CSI topology");
      }
      const topology = this.topologyForNode(driver, node, csiNode);
      if (topology === undefined) {
        throw new Error("selected node " + selectedNodeName + " has not registered CSI driver " + driver);
      }
      if (!matchesAllowedTopologies(stringMap(node.metadata.labels), allowedTopologies)) {
        throw new Error("selected node " + selectedNodeName + " does not match StorageClass allowedTopologies");
      }
      if (Object.keys(topology).length === 0) {
        if (records(allowedTopologies).length > 0) {
          throw new Error("selected node " + selectedNodeName + " has no CSI topology for the StorageClass allowedTopologies");
        }
        return undefined;
      }
      const term = { segments: topology };
      return { requisite: [term], preferred: [term] };
    }

    const terms: RecordValue[] = [];
    for (const csiNode of csiNodes.values()) {
      const nodeName = objectName(csiNode);
      const node = nodes.get(nodeName);
      if (node === undefined || !matchesAllowedTopologies(stringMap(node.metadata.labels), allowedTopologies)) continue;
      const topology = this.topologyForNode(driver, node, csiNode);
      if (topology === undefined || Object.keys(topology).length === 0) continue;
      terms.push({ segments: topology });
    }
    const uniqueTerms = [...new Map(terms.map((term) => [JSON.stringify(term.segments), term])).values()];
    if (uniqueTerms.length === 0) {
      if (records(allowedTopologies).length > 0) {
        throw new Error("no registered CSI node topology matches the StorageClass allowedTopologies");
      }
      return undefined;
    }
    return { requisite: uniqueTerms, preferred: uniqueTerms };
  }

  private topologyForNode(
    driver: string,
    node: KubernetesObject,
    csiNode: KubernetesObject,
  ): Record<string, string> | undefined {
    const driverInfo = records(record(csiNode.spec)?.drivers).find((entry) => entry.name === driver);
    if (driverInfo === undefined) return undefined;
    const keys = strings(driverInfo.topologyKeys);
    if (keys.length === 0) return {};
    const topology: Record<string, string> = {};
    for (const key of keys) {
      const value = getLabel(node.metadata.labels, key);
      if (value === undefined) {
        throw new Error("Node " + objectName(node) + " is missing CSI topology label " + key);
      }
      topology[key] = value;
    }
    return topology;
  }

  private async provisionClaim(
    volumeResource: ResourceDefinition,
    claim: KubernetesObject,
    storageClass: KubernetesObject,
    driver: string,
    client: CsiClient,
    csiNodes: Map<string, KubernetesObject>,
    nodes: Map<string, KubernetesObject>,
    pvName: string,
    selectedNodeName: string | undefined,
    volumeSource: SnapshotVolumeSource | CloneVolumeSource | undefined,
    volumeAttributesClass: KubernetesObject | undefined,
    signal: AbortSignal,
  ): Promise<void> {
    const capabilities = await this.getControllerCapabilities(client, signal);
    if (!capabilities.has("CREATE_DELETE_VOLUME")) {
      throw new Error("CSI driver " + driver + " does not advertise CREATE_DELETE_VOLUME");
    }
    const snapshotSource = volumeSource !== undefined && "snapshotHandle" in volumeSource ? volumeSource : undefined;
    const cloneSource = volumeSource !== undefined && "volumeHandle" in volumeSource ? volumeSource : undefined;
    if (snapshotSource !== undefined && !capabilities.has("CREATE_DELETE_SNAPSHOT")) {
      throw new Error("CSI driver " + driver + " does not advertise CREATE_DELETE_SNAPSHOT");
    }
    if (cloneSource !== undefined && !capabilities.has("CLONE_VOLUME")) {
      throw new Error("CSI driver " + driver + " does not advertise CLONE_VOLUME");
    }
    if (volumeAttributesClass !== undefined) {
      if (stringValue(volumeAttributesClass.driverName) !== driver) {
        throw new Error("VolumeAttributesClass " + objectName(volumeAttributesClass) + " uses a different CSI driver");
      }
      if (!capabilities.has("MODIFY_VOLUME")) {
        throw new Error("CSI driver " + driver + " does not advertise MODIFY_VOLUME for VolumeAttributesClass provisioning");
      }
    }
    const claimSpec = record(claim.spec) ?? {};
    const claimResources = record(claimSpec.resources) ?? {};
    const requests = record(claimResources.requests) ?? {};
    const requiredBytes = parseResourceQuantity(requests.storage, "storage");
    if (requiredBytes === undefined || requiredBytes <= 0n) {
      throw new Error("PersistentVolumeClaim " + objectName(claim) + " must request a positive storage quantity");
    }
    const storageClassSpec = record(storageClass) ?? {};
    const parameters = stringMap(storageClassSpec.parameters);
    const fsTypeEntries = Object.entries(parameters).filter(([key]) =>
      key.toLowerCase() === "fstype" || key === "csi.storage.k8s.io/fstype");
    if (fsTypeEntries.length > 1) throw new Error("StorageClass specifies filesystem type more than once");
    const fsType = fsTypeEntries[0]?.[1] ?? "";
    const volumeCapabilities = csiCreateVolumeCapabilities(claim, storageClass, fsType);
    const provisionerSecret = this.storageClassSecretReference(parameters, "provisioner", pvName, claim);
    const controllerPublishSecret = this.storageClassSecretReference(parameters, "controller-publish", pvName, claim);
    const nodeStageSecret = this.storageClassSecretReference(parameters, "node-stage", pvName, claim);
    const nodePublishSecret = this.storageClassSecretReference(parameters, "node-publish", pvName, claim);
    const controllerExpandSecret = this.storageClassSecretReference(parameters, "controller-expand", pvName, claim);
    const controllerModifySecret = this.storageClassSecretReference(parameters, "controller-modify", pvName, claim);
    const nodeExpandSecret = this.storageClassSecretReference(parameters, "node-expand", pvName, claim);
    const secrets = await this.readSecretData(provisionerSecret);
    const driverCapabilities = await this.getPluginCapabilities(driver, signal);
    const accessibilityRequirements = driverCapabilities.has("VOLUME_ACCESSIBILITY_CONSTRAINTS")
      ? this.accessibilityRequirements(driver, storageClass, selectedNodeName, csiNodes, nodes)
      : undefined;
    const requestParameters = Object.fromEntries(Object.entries(parameters).filter(([key]) =>
      !key.startsWith("csi.storage.k8s.io/") && key.toLowerCase() !== "fstype"));
    const request: RecordValue = {
      name: pvName,
      capacity_range: { required_bytes: requiredBytes.toString() },
      volume_capabilities: volumeCapabilities,
      parameters: requestParameters,
      secrets,
      ...(snapshotSource === undefined ? {} : {
        volume_content_source: { snapshot: { snapshot_id: snapshotSource.snapshotHandle } },
      }),
      ...(cloneSource === undefined ? {} : {
        volume_content_source: { volume: { volume_id: cloneSource.volumeHandle } },
      }),
      ...(volumeAttributesClass === undefined ? {} : {
        mutable_parameters: stringMap(volumeAttributesClass.parameters),
      }),
      ...(accessibilityRequirements === undefined ? {} : { accessibility_requirements: accessibilityRequirements }),
    };
    if (snapshotSource !== undefined) {
      await this.ensureSourceProtection(snapshotSource.resource, snapshotSource.namespace, snapshotSource.name, snapshotSource.uid);
    }
    if (cloneSource !== undefined) {
      await this.ensureSourceProtection(cloneSource.resource, cloneSource.namespace, cloneSource.name,
        cloneSource.uid, cloneSourceProtectionFinalizer);
    }
    const response = await controllerCall<RecordValue>(client, "createVolume", request, this.requestTimeoutMs, signal);
    const createdVolume = record(response.volume);
    const volumeHandle = stringValue(createdVolume?.volume_id);
    if (createdVolume === undefined || volumeHandle === undefined || volumeHandle === "") {
      throw new Error("CSI driver " + driver + " returned an empty volume from CreateVolume");
    }
    if (volumeSource !== undefined) {
      const returnedSource = record(createdVolume.content_source);
      const sourceMatches = snapshotSource !== undefined
        ? stringValue(record(returnedSource?.snapshot)?.snapshot_id) === snapshotSource.snapshotHandle
        : stringValue(record(returnedSource?.volume)?.volume_id) === cloneSource?.volumeHandle;
      if (!sourceMatches) {
        let cleanupError: unknown;
        try {
          await controllerCall<RecordValue>(client, "deleteVolume", {
            volume_id: volumeHandle,
            secrets,
          }, this.requestTimeoutMs, signal);
        } catch (error) {
          cleanupError = error;
        }
        const detail = cleanupError === undefined ? "" : "; cleanup failed: " + (cleanupError instanceof Error ? cleanupError.message : String(cleanupError));
        throw new Error("CSI driver " + driver + " returned a volume without the requested content source" + detail);
      }
    }
    let capacityBytes = parseResourceQuantity(createdVolume.capacity_bytes, "storage") ?? 0n;
    if (capacityBytes === 0n) capacityBytes = requiredBytes;
    if (capacityBytes < requiredBytes) {
      await controllerCall<RecordValue>(client, "deleteVolume", {
        volume_id: volumeHandle,
        secrets,
      }, this.requestTimeoutMs, signal);
      throw new Error("CSI driver " + driver + " created a volume smaller than the requested capacity");
    }
    const accessibleTopologies = records(createdVolume.accessible_topology);
    const requisiteTopologies = records(accessibilityRequirements?.requisite);
    const invalidAccessibleTopologies = accessibleTopologies.some((topology) => topologySegments(topology) === undefined);
    const topologyMismatch = requisiteTopologies.length > 0 && accessibleTopologies.length > 0 &&
      !accessibleTopologiesSatisfyRequirements(accessibleTopologies, requisiteTopologies);
    if (invalidAccessibleTopologies || topologyMismatch) {
      await controllerCall<RecordValue>(client, "deleteVolume", {
        volume_id: volumeHandle,
        secrets,
      }, this.requestTimeoutMs, signal);
      throw new Error("CSI driver " + driver + " returned accessible topologies that do not satisfy the requested topology");
    }
    let nodeAffinity = volumeNodeAffinity(accessibleTopologies);
    if (nodeAffinity === undefined && accessibilityRequirements !== undefined) {
      const requisite = records(accessibilityRequirements.requisite);
      if (requisite.length === 1) nodeAffinity = volumeNodeAffinity(requisite);
      else if (requisite.length > 1) {
        await controllerCall<RecordValue>(client, "deleteVolume", {
          volume_id: volumeHandle,
          secrets,
        }, this.requestTimeoutMs, signal);
        throw new Error("CSI driver " + driver + " returned no accessible topology for a topology-constrained volume");
      }
    }
    await this.createPersistentVolume(
      volumeResource,
      claim,
      storageClass,
      driver,
      pvName,
      volumeHandle,
      capacityBytes,
      stringMap(createdVolume.volume_context),
      fsType,
      nodeAffinity,
      {
        ...(controllerPublishSecret === undefined ? {} : { controllerPublishSecretRef: controllerPublishSecret }),
        ...(nodeStageSecret === undefined ? {} : { nodeStageSecretRef: nodeStageSecret }),
        ...(nodePublishSecret === undefined ? {} : { nodePublishSecretRef: nodePublishSecret }),
        ...(controllerExpandSecret === undefined ? {} : { controllerExpandSecretRef: controllerExpandSecret }),
        ...(nodeExpandSecret === undefined ? {} : { nodeExpandSecretRef: nodeExpandSecret }),
      },
      provisionerSecret,
      stringValue(record(claim.spec)?.volumeAttributesClassName) || undefined,
      controllerModifySecret,
    );
  }

  private async createPersistentVolume(
    resource: ResourceDefinition,
    claim: KubernetesObject,
    storageClass: KubernetesObject,
    driver: string,
    pvName: string,
    volumeHandle: string,
    capacityBytes: bigint,
    volumeAttributes: Record<string, string>,
    fsType: string,
    nodeAffinity: RecordValue | undefined,
    secretReferences: Record<string, CsiSecretReference>,
    provisionerSecret: CsiSecretReference | undefined,
    volumeAttributesClassName: string | undefined,
    controllerModifySecret: CsiSecretReference | undefined,
  ): Promise<void> {
    const uid = stringValue(claim.metadata.uid);
    const namespace = stringValue(claim.metadata.namespace);
    const claimName = objectName(claim);
    if (uid === undefined || namespace === undefined || claimName === "") {
      throw new Error("PersistentVolumeClaim identity is incomplete for CSI provisioning");
    }
    const storageClassSpec = record(storageClass) ?? {};
    const reclaimPolicy = stringValue(storageClassSpec.reclaimPolicy) ?? "Delete";
    const provisioner = stringValue(storageClassSpec.provisioner) ?? driver;
    const annotations: Record<string, string> = {
      [provisionedByAnnotation]: provisioner,
    };
    if (provisioner !== driver) annotations[migratedToAnnotation] = driver;
    if (provisionerSecret !== undefined) {
      annotations[deletionSecretNameAnnotation] = provisionerSecret.name;
      annotations[deletionSecretNamespaceAnnotation] = provisionerSecret.namespace;
    }
    if (controllerModifySecret !== undefined) {
      annotations[controllerModifySecretNameAnnotation] = controllerModifySecret.name;
      annotations[controllerModifySecretNamespaceAnnotation] = controllerModifySecret.namespace;
    }
    const csiSource: RecordValue = {
      driver,
      volumeHandle,
      fsType,
      volumeAttributes,
      ...secretReferences,
    };
    const spec: RecordValue = {
      capacity: { storage: capacityBytes.toString() },
      accessModes: strings(record(claim.spec)?.accessModes),
      persistentVolumeReclaimPolicy: reclaimPolicy,
      storageClassName: objectName(storageClass),
      ...(volumeAttributesClassName === undefined ? {} : { volumeAttributesClassName }),
      mountOptions: strings(storageClassSpec.mountOptions),
      claimRef: {
        apiVersion: "v1",
        kind: "PersistentVolumeClaim",
        name: claimName,
        namespace,
        uid,
      },
      csi: csiSource,
      ...(nodeAffinity === undefined ? {} : { nodeAffinity }),
      ...(stringValue(record(claim.spec)?.volumeMode) === undefined
        ? {}
        : { volumeMode: stringValue(record(claim.spec)?.volumeMode) }),
    };
    const object: KubernetesObject = {
      apiVersion: "v1",
      kind: "PersistentVolume",
      metadata: {
        name: pvName,
        annotations,
        finalizers: [persistentVolumeProtectionFinalizer, ...(reclaimPolicy === "Delete" ? [provisionerFinalizer] : [])],
      },
      spec,
    };
    try {
      await this.store.create(resource, object);
    } catch (error) {
      if (record(error)?.reason !== "AlreadyExists") throw error;
      const current = await this.store.get(resource, undefined, pvName);
      const currentClaimRef = record(record(current?.spec)?.claimRef) ?? {};
      const currentCsi = record(record(current?.spec)?.csi) ?? {};
      if (stringValue(currentClaimRef.uid) !== uid || stringValue(currentCsi.driver) !== driver ||
        stringValue(currentCsi.volumeHandle) !== volumeHandle) {
        throw new Error("PersistentVolume " + pvName + " already exists with a different CSI allocation", { cause: error });
      }
    }
  }

  private async reconcileProvisionedVolumeDeletion(
    claimResource: ResourceDefinition,
    volumeResource: ResourceDefinition,
    attachmentResource: ResourceDefinition,
    signal: AbortSignal,
  ): Promise<void> {
    const [volumeSnapshot, attachmentSnapshot] = await Promise.all([
      this.store.list(volumeResource),
      this.store.list(attachmentResource),
    ]);
    const attachedVolumes = new Set(attachmentSnapshot.items.flatMap((attachment) => {
      const volumeName = stringValue(record(record(attachment.spec)?.source)?.persistentVolumeName);
      return volumeName === undefined ? [] : [volumeName];
    }));
    await this.forEachVolume("delete", volumeSnapshot.items, (volume) => objectName(volume), signal, async (volume) => {
      const name = objectName(volume);
      if (name === "") return;
      const finalizers = strings(volume.metadata.finalizers);
      const annotations = stringMap(volume.metadata.annotations);
      const spec = record(volume.spec) ?? {};
      const migratedTo = annotations[migratedToAnnotation];
      const driver = stringValue(record(spec.csi)?.driver) ?? migratedTo;
      const provisionedBy = annotations[provisionedByAnnotation];
      const client = driver === undefined ? undefined : this.clients.get(driver);
      if (client === undefined || driver === undefined ||
        provisionedBy !== undefined && provisionedBy !== driver && migratedTo !== driver) return;
      const policy = stringValue(spec.persistentVolumeReclaimPolicy);
      const phase = stringValue(volume.status?.phase);
      const protectedVolume = finalizers.includes(provisionerFinalizer);
      const addProtection = policy === "Delete" && !protectedVolume && volume.metadata.deletionTimestamp === undefined &&
        (phase === "Bound" || phase === "Released");
      const removeProtection = (policy === "Retain" || policy === "Recycle") && protectedVolume;
      if (addProtection || removeProtection) {
        const current = await this.store.get(volumeResource, undefined, name);
        if (current === undefined || current.metadata.uid !== volume.metadata.uid ||
          addProtection && current.metadata.deletionTimestamp !== undefined ||
          stringValue(current.spec?.persistentVolumeReclaimPolicy) !== policy) return;
        const updated = structuredClone(current);
        const currentFinalizers = strings(current.metadata.finalizers);
        const next = addProtection ? [...new Set([...currentFinalizers, provisionerFinalizer])]
          : currentFinalizers.filter((entry) => entry !== provisionerFinalizer);
        if (next.length === 0) delete updated.metadata.finalizers;
        else updated.metadata.finalizers = next;
        const saved = await this.store.update(volumeResource, updated, current.metadata.resourceVersion);
        if (saved.metadata.deletionTimestamp !== undefined && next.length === 0) {
          await this.store.delete(volumeResource, undefined, name, saved.metadata.resourceVersion);
        }
        return;
      }
      if (!finalizers.includes(provisionerFinalizer)) return;
      if (phase !== "Released") return;
      if (attachedVolumes.has(name)) return;
      if (volume.metadata.deletionTimestamp === undefined) {
        if (phase !== "Released" || stringValue(spec.persistentVolumeReclaimPolicy) !== "Delete") return;
        const current = await this.store.get(volumeResource, undefined, name);
        if (current === undefined || current.metadata.uid !== volume.metadata.uid || current.metadata.deletionTimestamp !== undefined ||
          stringValue(current.status?.phase) !== "Released" || stringValue(current.spec?.persistentVolumeReclaimPolicy) !== "Delete") return;
        const reference = record(current.spec?.claimRef);
        const claimName = stringValue(reference?.name), namespace = stringValue(reference?.namespace), uid = stringValue(reference?.uid);
        if (claimName === undefined || namespace === undefined || uid === undefined || uid === "") return;
        const claim = await this.store.get(claimResource, namespace, claimName);
        const selected = stringValue(claim?.spec?.volumeName);
        if (claim?.metadata.uid === uid && (selected === undefined || selected === "" || selected === name)) return;
        const updated = structuredClone(current);
        updated.metadata.deletionTimestamp = new Date().toISOString();
        await this.store.update(volumeResource, updated, current.metadata.resourceVersion);
        return;
      }
      const retryKey = "pv:" + name;
      if (!this.retryReady(retryKey)) return;
      try {
        const current = await this.store.get(volumeResource, undefined, name);
        if (current === undefined || current.metadata.uid !== volume.metadata.uid || current.metadata.deletionTimestamp === undefined ||
          current.status?.phase !== "Released" || !strings(current.metadata.finalizers).includes(provisionerFinalizer)) return;
        const currentSpec = record(current.spec) ?? {};
        const currentPolicy = stringValue(currentSpec.persistentVolumeReclaimPolicy);
        if (currentPolicy !== "Delete" && currentPolicy !== "Retain" && currentPolicy !== "Recycle") return;
        if (currentPolicy === "Delete") {
          const reference = record(currentSpec.claimRef);
          const claimName = stringValue(reference?.name), namespace = stringValue(reference?.namespace), uid = stringValue(reference?.uid);
          if (claimName === undefined || namespace === undefined || uid === undefined || uid === "") return;
          const claim = await this.store.get(claimResource, namespace, claimName);
          const selected = stringValue(claim?.spec?.volumeName);
          if (claim?.metadata.uid === uid && (selected === undefined || selected === "" || selected === name)) return;
          const csi = record(translatedPersistentVolume(current)?.spec?.csi) ?? {};
          if (csi.driver !== driver) throw new Error("PersistentVolume " + name + " does not match CSI driver " + driver);
          const capabilities = await this.getControllerCapabilities(client, signal);
          if (!capabilities.has("CREATE_DELETE_VOLUME")) {
            throw new Error("CSI driver " + driver + " does not advertise CREATE_DELETE_VOLUME");
          }
          const volumeHandle = stringValue(csi.volumeHandle);
          if (volumeHandle === undefined || volumeHandle === "") {
            throw new Error("PersistentVolume " + name + " has no CSI volumeHandle");
          }
          const currentAnnotations = stringMap(current.metadata.annotations);
          const secretName = currentAnnotations[deletionSecretNameAnnotation];
          const secretNamespace = currentAnnotations[deletionSecretNamespaceAnnotation];
          const secretReference = secretName === undefined && secretNamespace === undefined
            ? undefined
            : secretName === undefined || secretNamespace === undefined || secretName === "" || secretNamespace === ""
              ? (() => { throw new Error("PersistentVolume " + name + " has an incomplete CSI deletion Secret reference"); })()
              : { name: secretName, namespace: secretNamespace };
          await controllerCall<RecordValue>(client, "deleteVolume", {
            volume_id: volumeHandle,
            secrets: await this.readSecretData(secretReference),
          }, this.requestTimeoutMs, signal);
        }
        const latest = await this.store.get(volumeResource, undefined, name);
        if (latest === undefined || latest.metadata.uid !== current.metadata.uid || latest.metadata.deletionTimestamp === undefined) return;
        const currentFinalizers = strings(latest.metadata.finalizers);
        const remaining = currentFinalizers.filter((finalizer) => finalizer !== provisionerFinalizer);
        if (remaining.length === currentFinalizers.length) return;
        const updated = structuredClone(latest);
        if (remaining.length === 0) delete updated.metadata.finalizers;
        else updated.metadata.finalizers = remaining;
        const saved = await this.store.update(volumeResource, updated, latest.metadata.resourceVersion);
        if (saved.metadata.deletionTimestamp !== undefined && strings(saved.metadata.finalizers).length === 0) {
          await this.store.delete(volumeResource, undefined, name, saved.metadata.resourceVersion);
        }
        this.retryAfter.delete(retryKey);
      } catch (error) {
        if (signal.aborted) return;
        this.deferRetry(retryKey);
        this.onError(error);
      }
    });
  }

  private async resolveAttachmentVolume(
    volumeResource: ResourceDefinition, attachment: KubernetesObject,
  ): Promise<{ volume: KubernetesObject; persistentVolume?: KubernetesObject } | undefined> {
    const spec = record(attachment.spec) ?? {};
    const source = record(spec.source) ?? {};
    const name = stringValue(source.persistentVolumeName);
    const inline = record(source.inlineVolumeSpec);
    if ((name === undefined) === (inline === undefined)) return undefined;
    let persistentVolume: KubernetesObject | undefined;
    let volume: KubernetesObject | undefined;
    try {
      if (name !== undefined) {
        persistentVolume = await this.store.get(volumeResource, undefined, name);
        if (persistentVolume !== undefined) volume = translatedPersistentVolume(persistentVolume);
      } else if (inline !== undefined) {
        volume = { apiVersion: "v1", kind: "PersistentVolume", metadata: {}, spec: inline };
      }
    } catch (error) {
      this.onError(error);
      return undefined;
    }
    const csi = record(volume?.spec?.csi);
    const driver = stringValue(csi?.driver), handle = stringValue(csi?.volumeHandle), nodeName = stringValue(spec.nodeName);
    if (volume === undefined || driver === undefined || driver === "" || handle === undefined || handle === "" ||
      nodeName === undefined || nodeName === "" || spec.attacher !== driver) return undefined;
    return { volume, ...(persistentVolume === undefined ? {} : { persistentVolume }) };
  }

  private async attach(
    attachmentResource: ResourceDefinition,
    volumeResource: ResourceDefinition,
    nodeResource: ResourceDefinition,
    attachment: KubernetesObject,
    desired: Omit<DesiredAttachment, "exclusive" | "pod">,
    client: CsiClient,
    signal: AbortSignal,
  ): Promise<void> {
    const name = desired.name;
    if (!this.retryReady(name)) return;
    const status = record(attachment.status) ?? {};
    const resolved = await this.resolveAttachmentVolume(volumeResource, attachment);
    const csi = record(resolved?.volume.spec?.csi);
    if (resolved === undefined || csi?.driver !== desired.driver || csi.volumeHandle !== desired.volumeHandle ||
      record(attachment.spec)?.nodeName !== desired.nodeName) {
      if (status.attached !== true) await this.saveAttachError(attachmentResource, attachment, "Volume source does not match the attachment");
      this.deferRetry(name);
      return;
    }
    let volume = resolved.volume;
    if (status.attached === true) {
      if (resolved.persistentVolume !== undefined) {
        await this.ensurePersistentVolumeFinalizer(volumeResource, resolved.persistentVolume, desired.driver);
      }
      return;
    }
    const node = await this.store.get(nodeResource, undefined, desired.nodeName);
    const nodeID = desired.nodeId ?? this.nodeIdForDriver(node, desired.driver);
    if (nodeID === undefined) {
      await this.saveAttachError(attachmentResource, attachment, "CSINode " + desired.nodeName + " does not report driver " + desired.driver);
      this.deferRetry(name);
      return;
    }
    if (resolved.persistentVolume !== undefined) {
      const protectedVolume = await this.ensurePersistentVolumeFinalizer(volumeResource, resolved.persistentVolume, desired.driver);
      if (protectedVolume === undefined) {
        await this.saveAttachError(attachmentResource, attachment, "PersistentVolume is being deleted");
        this.deferRetry(name);
        return;
      }
      volume = translatedPersistentVolume(protectedVolume) ?? volume;
    }
    let current = await this.ensureAttachmentFinalizer(attachmentResource, attachment, desired.driver);
    current = await this.ensureNodeIdAnnotation(attachmentResource, current, nodeID);
    try {
    const publish = await controllerCall<RecordValue>(client, "controllerPublishVolume", {
        volume_id: desired.volumeHandle,
        node_id: nodeID,
        volume_capability: csiVolumeCapability(volume, desired.accessModes),
        readonly: desired.readOnly ? await this.supportsPublishReadonly(client, signal) : false,
        volume_context: asStringMap(record(record(volume.spec)?.csi)?.volumeAttributes),
        secrets: await this.controllerPublishSecrets(volume),
      }, this.requestTimeoutMs, signal);
      await this.saveAttachedStatus(attachmentResource, current, stringMap(publish.publish_context));
      this.retryAfter.delete(name);
    } catch (error) {
      if (signal.aborted) return;
      await this.saveAttachError(attachmentResource, current, error instanceof Error ? error.message : String(error));
      this.deferRetry(name);
      this.onError(error);
    }
  }

  private async detach(
    attachmentResource: ResourceDefinition,
    nodeResource: ResourceDefinition,
    volume: KubernetesObject,
    attachment: KubernetesObject,
    client: CsiClient,
    signal: AbortSignal,
  ): Promise<void> {
    const name = objectName(attachment);
    const spec = record(attachment.spec) ?? {};
    const driver = stringValue(spec.attacher) ?? "";
    if (!this.retryReady(name)) return;
    try {
      const annotations = stringMap(attachment.metadata.annotations);
      const nodeName = stringValue(spec.nodeName) ?? "";
      const node = await this.store.get(nodeResource, undefined, nodeName);
      const nodeID = annotations[nodeIdAnnotation] ?? this.nodeIdForDriver(node, driver);
      if (nodeID === undefined || nodeID === "") {
        throw new Error("CSI node ID is unavailable for " + nodeName + " and driver " + driver);
      }
      await controllerCall<RecordValue>(client, "controllerUnpublishVolume", {
        volume_id: stringValue(record(record(volume.spec)?.csi)?.volumeHandle) ?? "",
        node_id: nodeID,
        secrets: await this.controllerPublishSecrets(volume),
      }, this.requestTimeoutMs, signal);
      await this.finishDetach(attachmentResource, attachment, driver);
      this.retryAfter.delete(name);
    } catch (error) {
      if (signal.aborted) return;
      await this.saveDetachError(attachmentResource, attachment, error instanceof Error ? error.message : String(error));
      this.deferRetry(name);
      this.onError(error);
    }
  }

  private async controllerPublishSecrets(volume: KubernetesObject): Promise<Record<string, string>> {
    const resource = this.registry.getByPlural("secrets", "", "v1");
    const secretRef = record(record(record(volume.spec)?.csi)?.controllerPublishSecretRef);
    const name = stringValue(secretRef?.name);
    const namespace = stringValue(secretRef?.namespace);
    if (name === undefined || namespace === undefined) return {};
    if (resource === undefined) throw new Error("core/v1 Secrets are not registered");
    const secret = await this.store.get(resource, namespace, name);
    if (secret === undefined) throw new Error("CSI controller publish Secret " + namespace + "/" + name + " was not found");
    const data = record(secret.data) ?? {};
    return Object.fromEntries(Object.entries(data).flatMap(([key, value]) => {
      if (typeof value !== "string") return [];
      return [[key, Buffer.from(value, "base64").toString("utf8")]];
    }));
  }

  private async supportsPublishReadonly(client: CsiClient, signal: AbortSignal): Promise<boolean> {
    return (await this.getControllerCapabilities(client, signal)).has("PUBLISH_READONLY");
  }

  private async getControllerCapabilities(client: CsiClient, signal: AbortSignal): Promise<Set<string>> {
    const cached = this.controllerCapabilities.get(client);
    if (cached !== undefined) return cached;
    const response = await controllerCall<RecordValue>(client, "controllerGetCapabilities", {}, this.requestTimeoutMs, signal);
    const capabilities = new Set(records(response.capabilities).flatMap((capability) => {
      const type = stringValue(record(capability.rpc)?.type);
      return type === undefined ? [] : [type];
    }));
    this.controllerCapabilities.set(client, capabilities);
    return capabilities;
  }

  private async getPluginCapabilities(driver: string, signal: AbortSignal): Promise<Set<string>> {
    const client = this.identityClients.get(driver);
    if (client === undefined) throw new Error("CSI Identity endpoint is not configured for " + driver);
    const cached = this.pluginCapabilities.get(client);
    if (cached !== undefined) return cached;
    const response = await controllerCall<RecordValue>(client, "getPluginCapabilities", {}, this.requestTimeoutMs, signal);
    const pluginCapabilities = records(response.capabilities);
    const capabilities = new Set(pluginCapabilities.flatMap((capability) => {
      const type = stringValue(record(capability.service)?.type);
      return type === undefined ? [] : [type];
    }));
    const expansionType = pluginCapabilities
      .map((capability) => stringValue(record(capability.volume_expansion)?.type))
      .find((type) => type === "ONLINE" || type === "OFFLINE");
    if (expansionType !== undefined) this.volumeExpansionTypes.set(client, expansionType);
    this.pluginCapabilities.set(client, capabilities);
    return capabilities;
  }

  private async getVolumeExpansionType(driver: string, signal: AbortSignal): Promise<string | undefined> {
    const client = this.identityClients.get(driver);
    if (client === undefined) throw new Error("CSI Identity endpoint is not configured for " + driver);
    await this.getPluginCapabilities(driver, signal);
    return this.volumeExpansionTypes.get(client);
  }

  private nodeIdForDriver(node: KubernetesObject | undefined, driver: string): string | undefined {
    for (const candidate of records(record(node?.spec)?.drivers)) {
      if (candidate.name !== driver) continue;
      const nodeID = stringValue(candidate.nodeID);
      return nodeID === undefined || nodeID === "" ? undefined : nodeID;
    }
    return undefined;
  }

  private async ensureAttachmentFinalizer(
    resource: ResourceDefinition,
    attachment: KubernetesObject,
    driver: string,
  ): Promise<KubernetesObject> {
    const finalizers = strings(attachment.metadata.finalizers);
    const finalizer = finalizerName(driver);
    if (finalizers.includes(finalizer)) return attachment;
    const updated = structuredClone(attachment);
    updated.metadata.finalizers = [...finalizers, finalizer];
    return this.store.update(resource, updated, attachment.metadata.resourceVersion);
  }

  private async ensureNodeIdAnnotation(
    resource: ResourceDefinition,
    attachment: KubernetesObject,
    nodeID: string,
  ): Promise<KubernetesObject> {
    const annotations = stringMap(attachment.metadata.annotations);
    if (annotations[nodeIdAnnotation] === nodeID) return attachment;
    const updated = structuredClone(attachment);
    updated.metadata.annotations = { ...annotations, [nodeIdAnnotation]: nodeID };
    return this.store.update(resource, updated, attachment.metadata.resourceVersion);
  }

  private async ensurePersistentVolumeFinalizer(
    resource: ResourceDefinition,
    volume: KubernetesObject,
    driver: string,
  ): Promise<KubernetesObject | undefined> {
    const finalizer = finalizerName(driver);
    let current: KubernetesObject | undefined = volume;
    for (let attempt = 0; current !== undefined && current.metadata.deletionTimestamp === undefined; attempt++) {
      const finalizers = strings(current.metadata.finalizers);
      if (finalizers.includes(finalizer)) return current;
      const updated = structuredClone(current);
      updated.metadata.finalizers = [...finalizers, finalizer];
      try {
        return await this.store.update(resource, updated, current.metadata.resourceVersion);
      } catch (error) {
        // The attachment of the same volume to another Node may add it at the same time.
        if (!(error instanceof ApiError) || error.reason !== "Conflict" || attempt === 3) throw error;
        current = await this.store.get(resource, undefined, objectName(volume));
      }
    }
    return undefined;
  }

  private async reconcilePersistentVolumeFinalizers(
    volumeResource: ResourceDefinition,
    attachmentResource: ResourceDefinition,
    signal: AbortSignal,
  ): Promise<void> {
    const [attachmentSnapshot, volumeSnapshot] = await Promise.all([
      this.store.list(attachmentResource),
      this.store.list(volumeResource),
    ]);
    const attachedVolumes = new Set(attachmentSnapshot.items.flatMap((attachment) => {
      const volumeName = stringValue(record(record(attachment.spec)?.source)?.persistentVolumeName);
      return volumeName === undefined ? [] : [volumeName];
    }));
    await this.forEachVolume("volume-finalizer", volumeSnapshot.items, (volume) => objectName(volume), signal, async (volume) => {
      const name = objectName(volume);
      let driver: string | undefined;
      try {
        driver = stringValue(record(translatedPersistentVolume(volume)?.spec?.csi)?.driver);
      } catch (error) {
        this.onError(error);
      }
      if (name === "" || driver === undefined || !this.clients.has(driver) ||
        volume.metadata.deletionTimestamp === undefined || attachedVolumes.has(name)) return;
      const finalizer = finalizerName(driver);
      const current = await this.store.get(volumeResource, undefined, name);
      if (current === undefined) return;
      const finalizers = strings(current.metadata.finalizers);
      if (!finalizers.includes(finalizer)) return;
      const remaining = finalizers.filter((candidate) => candidate !== finalizer);
      const updated = structuredClone(current);
      if (remaining.length === 0) delete updated.metadata.finalizers;
      else updated.metadata.finalizers = remaining;
      const saved = await this.store.update(volumeResource, updated, current.metadata.resourceVersion);
      if (saved.metadata.deletionTimestamp !== undefined && strings(saved.metadata.finalizers).length === 0) {
        await this.store.delete(volumeResource, undefined, name, saved.metadata.resourceVersion);
      }
    });
  }

  private async saveAttachedStatus(
    resource: ResourceDefinition,
    attachment: KubernetesObject,
    attachmentMetadata: Record<string, string>,
  ): Promise<void> {
    const current = await this.store.get(resource, undefined, objectName(attachment));
    if (current === undefined) return;
    const updated = structuredClone(current);
    const status: RecordValue = { ...(record(current.status) ?? {}), attached: true, attachmentMetadata };
    delete status.attachError;
    delete status.detachError;
    updated.status = status;
    await this.store.update(resource, updated, current.metadata.resourceVersion);
  }

  private async saveAttachError(resource: ResourceDefinition, attachment: KubernetesObject, message: string): Promise<void> {
    if (stringValue(record(record(attachment.status)?.attachError)?.message) === message) return;
    await this.updateAttachmentStatus(resource, attachment, {
      attached: false,
      attachError: { time: new Date().toISOString(), message },
    });
  }

  private async saveDetachError(resource: ResourceDefinition, attachment: KubernetesObject, message: string): Promise<void> {
    const status = record(attachment.status) ?? {};
    if (stringValue(record(status.detachError)?.message) === message) return;
    await this.updateAttachmentStatus(resource, attachment, {
      ...status,
      detachError: { time: new Date().toISOString(), message },
    });
  }

  private async updateAttachmentStatus(
    resource: ResourceDefinition,
    attachment: KubernetesObject,
    status: RecordValue,
  ): Promise<KubernetesObject | undefined> {
    const current = await this.store.get(resource, undefined, objectName(attachment));
    if (current === undefined) return undefined;
    const updated = structuredClone(current);
    updated.status = status;
    return this.store.update(resource, updated, current.metadata.resourceVersion);
  }

  private async requestAttachmentDeletion(resource: ResourceDefinition, attachment: KubernetesObject): Promise<void> {
    const name = objectName(attachment);
    if (name === "") return;
    const current = await this.store.get(resource, undefined, name);
    if (current === undefined) return;
    const finalizers = strings(current.metadata.finalizers);
    if (current.metadata.deletionTimestamp !== undefined) {
      if (finalizers.length === 0) await this.store.delete(resource, undefined, name, current.metadata.resourceVersion);
      return;
    }
    if (finalizers.length === 0) {
      await this.store.delete(resource, undefined, name, current.metadata.resourceVersion);
      return;
    }
    const updated = structuredClone(current);
    updated.metadata.deletionTimestamp = new Date().toISOString();
    await this.store.update(resource, updated, current.metadata.resourceVersion);
  }

  private async finishDetach(resource: ResourceDefinition, attachment: KubernetesObject, driver: string): Promise<void> {
    const name = objectName(attachment);
    const current = await this.store.get(resource, undefined, name);
    if (current === undefined) return;
    const finalizer = finalizerName(driver);
    const existingFinalizers = strings(current.metadata.finalizers);
    const finalizers = existingFinalizers.filter((candidate) => candidate !== finalizer);
    const updated = structuredClone(current);
    if (finalizers.length === 0) delete updated.metadata.finalizers;
    else updated.metadata.finalizers = finalizers;
    const status: RecordValue = { ...(record(current.status) ?? {}), attached: false };
    delete status.attachmentMetadata;
    delete status.attachError;
    delete status.detachError;
    updated.status = status;
    const currentStatus = record(current.status) ?? {};
    const statusChanged = currentStatus.attached !== false ||
      currentStatus.attachmentMetadata !== undefined ||
      currentStatus.attachError !== undefined ||
      currentStatus.detachError !== undefined;
    if (finalizers.length === existingFinalizers.length && !statusChanged) {
      if (current.metadata.deletionTimestamp !== undefined && finalizers.length === 0) {
        await this.store.delete(resource, undefined, name, current.metadata.resourceVersion);
      }
      return;
    }
    const saved = await this.store.update(resource, updated, current.metadata.resourceVersion);
    if (saved.metadata.deletionTimestamp !== undefined && strings(saved.metadata.finalizers).length === 0) {
      await this.store.delete(resource, undefined, name, saved.metadata.resourceVersion);
    }
  }

  private retryReady(name: string): boolean {
    return (this.retryAfter.get(name) ?? 0) <= Date.now();
  }

  private deferRetry(name: string): void {
    this.retryAfter.set(name, Date.now() + this.retryIntervalMs);
  }

  private requireResource(plural: string, group: string, version: string): ResourceDefinition {
    const resource = this.registry.getByPlural(plural, group, version);
    if (resource === undefined) throw new Error("resource " + plural + " is not registered");
    return resource;
  }

}
