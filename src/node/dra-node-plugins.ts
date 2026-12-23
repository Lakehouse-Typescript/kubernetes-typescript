import { record, records } from "../api/json.js";
import * as grpc from "@grpc/grpc-js";
import * as protoLoader from "@grpc/proto-loader";
import { randomUUID } from "node:crypto";
import { watch as watchDirectory, type FSWatcher } from "node:fs";
import { lstat, mkdir, readFile, readdir, rename, unlink, writeFile } from "node:fs/promises";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import type { KubernetesObject } from "../api/types.js";
import { KubernetesApiClient } from "./kubernetes-api-client.js";
import { DRAHealthMonitor, healthVersion } from "./dra-health.js";
import type { ResourceStatus } from "./resource-health.js";

type JsonRecord = Record<string, unknown>;
type GrpcService = grpc.Client & Record<string, unknown>;
type UnaryMethod = (
  request: object,
  metadata: grpc.Metadata,
  options: grpc.CallOptions,
  callback: grpc.requestCallback<object>,
) => grpc.ClientUnaryCall;
type RegisteredSocket = { signature: string; driverName: string; endpoint: string };
type PreparedDevice = {
  requestNames: string[];
  cdiDeviceIds: string[];
  poolName?: string;
  deviceName?: string;
  shareId?: string;
};

export interface NodeDynamicResource {
  claim_name: string;
  claim_namespace: string;
  claim_resources: Array<{
    driver_name: string;
    pool_name: string;
    device_name: string;
    share_id?: string;
    cdi_devices: Array<{ name: string }>;
  }>;
}
type PreparedDriver = {
  skipPrepare: boolean;
  skipUnprepare: boolean;
  attempted: boolean;
  prepared: boolean;
  devices: PreparedDevice[];
};
type PreparedClaim = {
  namespace: string;
  name: string;
  uid: string;
  podUids: Set<string>;
  drivers: Map<string, PreparedDriver>;
  unpreparing: boolean;
};
type ClaimReference = { referenceName: string; claimName: string; templateName?: string };
const protoOptions: protoLoader.Options = {
  keepCase: true,
  longs: String,
  enums: String,
  defaults: true,
  arrays: true,
  objects: true,
  oneofs: true,
};
const registrationProto = fileURLToPath(new URL("../../upstream/v1.37/kubelet-pluginregistration/v1/api.proto", import.meta.url));
const draV1Proto = fileURLToPath(new URL("../../upstream/v1.37/kubelet-dra/v1/api.proto", import.meta.url));
const draV1Beta1Proto = fileURLToPath(new URL("../../upstream/v1.37/kubelet-dra/v1beta1/api.proto", import.meta.url));
const registrationPackage = grpc.loadPackageDefinition(protoLoader.loadSync(registrationProto, protoOptions)) as unknown as {
  pluginregistration: { Registration: grpc.ServiceClientConstructor };
};
const draServices = new Map<string, grpc.ServiceClientConstructor>();
const draServiceV1 = "v1.DRAPlugin";
const draServiceV1Beta1 = "v1beta1.DRAPlugin";
const draServicePathV1 = "k8s.io.kubelet.pkg.apis.dra.v1.DRAPlugin";
const draServicePathV1Beta1 = "k8s.io.kubelet.pkg.apis.dra.v1beta1.DRAPlugin";
const draV1Definition = protoLoader.loadSync(draV1Proto, protoOptions)[draServicePathV1];
const draV1Beta1Definition = protoLoader.loadSync(draV1Beta1Proto, protoOptions)[draServicePathV1Beta1];
if (draV1Definition === undefined || draV1Beta1Definition === undefined) {
  throw new Error("DRA kubelet gRPC service definitions could not be loaded");
}
draServices.set(draServiceV1, grpc.makeGenericClientConstructor(draV1Definition as grpc.ServiceDefinition, draServicePathV1));
draServices.set(draServiceV1Beta1, grpc.makeGenericClientConstructor(draV1Beta1Definition as grpc.ServiceDefinition, draServicePathV1Beta1));
const scanIntervalMs = 5_000;
const requestTimeoutMs = 45_000;


function strings(value: unknown): string[] {
  return Array.isArray(value) ? value.filter((entry): entry is string => typeof entry === "string") : [];
}

function stringValue(value: unknown): string | undefined {
  return typeof value === "string" ? value : undefined;
}

function serviceEndpoint(value: string): string {
  const endpoint = value.trim();
  if (endpoint.startsWith("unix://")) {
    const socket = endpoint.slice("unix://".length);
    if (!socket.startsWith("/")) throw new Error("DRA endpoint must use an absolute Unix socket path");
    return `unix://${resolve(socket)}`;
  }
  if (endpoint.startsWith("unix:")) {
    const socket = endpoint.slice("unix:".length).replace(/^\/+/, "");
    if (socket === "") throw new Error("DRA endpoint must include a Unix socket path");
    return `unix://${resolve("/", socket)}`;
  }
  if (endpoint.startsWith("/")) return `unix://${resolve(endpoint)}`;
  throw new Error("DRA endpoint must use a Unix socket path");
}

function serviceClient(constructor: grpc.ServiceClientConstructor, endpoint: string): GrpcService {
  return new constructor(endpoint, grpc.credentials.createInsecure()) as GrpcService;
}

function unary<Response extends JsonRecord>(
  client: GrpcService,
  methodName: string,
  request: object,
  timeoutMs: number,
  signal?: AbortSignal,
): Promise<Response> {
  const method = client[methodName] as UnaryMethod | undefined;
  if (method === undefined) return Promise.reject(new Error(`DRA service does not implement ${methodName}`));
  if (signal?.aborted) return Promise.reject(new Error(`DRA ${methodName} call was aborted`));

  return new Promise<Response>((resolvePromise, rejectPromise) => {
    let call: grpc.ClientUnaryCall | undefined;
    let settled = false;
    const finish = (error?: Error, response?: object): void => {
      if (settled) return;
      settled = true;
      signal?.removeEventListener("abort", abortCall);
      if (error !== undefined) rejectPromise(error);
      else resolvePromise((record(response) ?? {}) as Response);
    };
    const abortCall = (): void => {
      call?.cancel();
      finish(new Error(`DRA ${methodName} call was aborted`));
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
      signal?.addEventListener("abort", abortCall, { once: true });
      if (signal?.aborted) abortCall();
    } catch (error) {
      finish(error instanceof Error ? error : new Error(String(error)));
    }
  });
}

function objectName(object: KubernetesObject | undefined): string | undefined {
  return stringValue(object?.metadata.name);
}

function referenceClaimName(pod: KubernetesObject, reference: JsonRecord): string | undefined {
  if (typeof reference.resourceClaimName === "string") return reference.resourceClaimName;
  if (typeof reference.name !== "string") return undefined;
  const status = records(record(pod.status)?.resourceClaimStatuses).find((entry) => entry.name === reference.name);
  if (status === undefined) {
    throw new Error(`Pod resource claim ${reference.name} has not been resolved yet`);
  }
  return stringValue(status.resourceClaimName);
}

function resolvePodClaims(pod: KubernetesObject): ClaimReference[] {
  const references = records(record(pod.spec)?.resourceClaims);
  const claims: ClaimReference[] = [];
  for (const reference of references) {
    const referenceName = stringValue(reference.name);
    const claimName = referenceClaimName(pod, reference);
    if (claimName === undefined) continue;
    if (referenceName === undefined) throw new Error("Pod resource claim is missing its name");
    claims.push({
      referenceName,
      claimName,
      ...(typeof reference.resourceClaimTemplateName === "string"
        ? { templateName: reference.resourceClaimTemplateName }
        : {}),
    });
  }

  const extendedClaimName = stringValue(record(record(pod.status)?.extendedResourceClaimStatus)?.resourceClaimName);
  if (extendedClaimName !== undefined && !claims.some((claim) => claim.claimName === extendedClaimName)) {
    claims.push({ referenceName: "", claimName: extendedClaimName });
  }
  return claims;
}

function operationSkipped(results: JsonRecord[], operation: string): boolean {
  return results.length > 0 && results.every((result) => {
    const skipped = strings(result.skipNodeOperations);
    return skipped.includes("*") || skipped.includes(operation);
  });
}

function allocationDrivers(claim: KubernetesObject): Map<string, { results: JsonRecord[]; skipPrepare: boolean; skipUnprepare: boolean }> {
  const allocation = record(record(claim.status)?.allocation);
  if (allocation === undefined) throw new Error(`ResourceClaim ${objectName(claim)} is not allocated`);
  const results = records(record(allocation.devices)?.results);
  const grouped = new Map<string, JsonRecord[]>();
  for (const result of results) {
    const driver = stringValue(result.driver);
    if (driver === undefined || driver === "") throw new Error(`ResourceClaim ${objectName(claim)} has an allocation without a driver`);
    const entries = grouped.get(driver) ?? [];
    entries.push(result);
    grouped.set(driver, entries);
  }
  return new Map([...grouped].map(([driver, driverResults]) => [driver, {
    results: driverResults,
    skipPrepare: operationSkipped(driverResults, "NodePrepareResources"),
    skipUnprepare: operationSkipped(driverResults, "NodeUnprepareResources"),
  }]));
}

class DRAPluginClient {
  private closed = false;
  private stopHealth?: () => void;

  constructor(
    readonly driverName: string,
    readonly endpoint: string,
    readonly serviceName: string,
    private readonly client: GrpcService,
  ) {}

  call<Response extends JsonRecord>(method: string, request: object, signal?: AbortSignal): Promise<Response> {
    if (this.closed) return Promise.reject(new Error(`DRA driver ${this.driverName} is unavailable`));
    return unary<Response>(this.client, method, request, requestTimeoutMs, signal);
  }

  watchHealth(stop: () => void): void { this.stopHealth = stop; }

  close(): void {
    if (this.closed) return;
    this.closed = true;
    this.stopHealth?.();
    this.client.close();
  }
}

export class DRANodePluginManager {
  private readonly plugins = new Map<string, Map<string, DRAPluginClient>>();
  private readonly sockets = new Map<string, RegisteredSocket>();
  private readonly ignoredSockets = new Map<string, string>();
  private watcher?: FSWatcher;
  private retryTimer?: NodeJS.Timeout;
  private scanTask?: Promise<void>;
  private started = false;
  private closed = false;
  private readonly lifecycleController = new AbortController();
  private activeSignal?: AbortSignal;
  private externalAbortListener?: () => void;
  private externalSignal?: AbortSignal;
  private readonly preparedClaims = new Map<string, PreparedClaim>();
  private readonly claimsByPod = new Map<string, Set<string>>();
  private readonly health?: DRAHealthMonitor;
  private readonly preparingPods = new Set<string>();
  private operationTail: Promise<void> = Promise.resolve();

  constructor(
    private readonly api: KubernetesApiClient,
    readonly registrationDirectory: string,
    private readonly stateFilePath: string,
    health?: { enabled: boolean; changed: () => void },
  ) {
    if (health?.enabled) this.health = new DRAHealthMonitor(join(dirname(stateFilePath), "dra_manager_health_state"), health.changed);
  }

  async start(signal?: AbortSignal): Promise<void> {
    if (this.started || this.closed) return;
    this.started = true;
    this.activeSignal = signal === undefined
      ? this.lifecycleController.signal
      : AbortSignal.any([signal, this.lifecycleController.signal]);
    await this.health?.start();
    await this.loadState();
    await mkdir(this.registrationDirectory, { recursive: true, mode: 0o755 });
    this.watcher = watchDirectory(this.registrationDirectory, { recursive: true }, () => this.scheduleScan(this.activeSignal));
    this.watcher.on("error", (error) => console.error("DRA plugin directory watch failed", error));
    this.retryTimer = setInterval(() => this.scheduleScan(this.activeSignal), scanIntervalMs);
    this.retryTimer.unref();
    if (signal !== undefined) {
      this.externalSignal = signal;
      this.externalAbortListener = () => this.close();
      signal.addEventListener("abort", this.externalAbortListener, { once: true });
      if (signal.aborted) this.close();
    }
    if (!this.activeSignal.aborted) await this.scan(this.activeSignal);
  }

  close(): void {
    this.closed = true;
    this.lifecycleController.abort();
    if (this.externalAbortListener !== undefined && this.externalSignal !== undefined) {
      this.externalSignal.removeEventListener("abort", this.externalAbortListener);
    }
    this.externalAbortListener = undefined;
    this.externalSignal = undefined;
    this.watcher?.close();
    this.watcher = undefined;
    if (this.retryTimer !== undefined) clearInterval(this.retryTimer);
    this.retryTimer = undefined;
    for (const byEndpoint of this.plugins.values()) {
      for (const plugin of byEndpoint.values()) plugin.close();
    }
    this.plugins.clear();
    this.health?.close();
    this.sockets.clear();
    this.ignoredSockets.clear();
  }

  // Pods without claims skip the queue, or one driver that hangs would hold up every Pod of the node.
  async preparePod(pod: KubernetesObject, signal?: AbortSignal): Promise<void> {
    if (resolvePodClaims(pod).length === 0) return;
    const podUid = stringValue(pod.metadata.uid) ?? "";
    this.preparingPods.add(podUid);
    try { await this.serialized(() => this.preparePodSerially(pod, signal)); }
    finally { this.preparingPods.delete(podUid); }
  }

  async unpreparePod(podUid: string, signal?: AbortSignal): Promise<void> {
    if (!this.claimsByPod.has(podUid) && !this.preparingPods.has(podUid)) return;
    await this.serialized(() => this.unpreparePodSerially(podUid, signal));
  }

  async reconcileActivePods(activePodUids: Set<string>, signal?: AbortSignal): Promise<void> {
    if ([...this.claimsByPod.keys()].every((podUid) => activePodUids.has(podUid))) return;
    await this.serialized(async () => {
      const inactive = [...this.claimsByPod.keys()].filter((podUid) => !activePodUids.has(podUid));
      for (const podUid of inactive) {
        if (signal?.aborted) return;
        try {
          await this.unpreparePodSerially(podUid, signal);
        } catch (error) {
          console.error(`DRA cleanup for inactive Pod ${podUid} will retry`, error);
        }
      }
    });
  }

  containerDevices(pod: KubernetesObject, container: JsonRecord): Array<{ name: string }> {
    const namespace = stringValue(pod.metadata.namespace) ?? "default";
    const podUid = stringValue(pod.metadata.uid);
    if (podUid === undefined) return [];
    const podClaims = resolvePodClaims(pod);
    const references = records(record(container.resources)?.claims);
    const requested = new Map<string, string[]>();
    for (const reference of references) {
      const referenceName = stringValue(reference.name);
      if (referenceName === undefined) continue;
      const names = requested.get(referenceName) ?? [];
      names.push(stringValue(reference.request) ?? "");
      requested.set(referenceName, names);
    }

    const selected = new Set<string>();
    for (const reference of podClaims) {
      const requestNames = requested.get(reference.referenceName);
      if (requestNames === undefined) continue;
      this.collectCDIDevices(namespace, reference.claimName, podUid, requestNames, selected);
    }

    const extendedStatus = record(record(pod.status)?.extendedResourceClaimStatus);
    const extendedClaimName = stringValue(extendedStatus?.resourceClaimName);
    if (extendedClaimName !== undefined) {
      const mappings = records(extendedStatus?.requestMappings)
        .filter((mapping) => mapping.containerName === container.name)
        .map((mapping) => stringValue(mapping.requestName))
        .filter((name): name is string => name !== undefined);
      if (mappings.length > 0) this.collectCDIDevices(namespace, extendedClaimName, podUid, mappings, selected);
    }
    return [...selected].map((name) => ({ name }));
  }

  dynamicResources(pod: KubernetesObject, container: JsonRecord): NodeDynamicResource[] {
    const uid = stringValue(pod.metadata.uid);
    const namespace = stringValue(pod.metadata.namespace);
    if (uid === undefined || namespace === undefined) return [];
    const references = new Set(records(record(container.resources)?.claims)
      .flatMap((reference) => typeof reference.name === "string" ? [reference.name] : []));
    const extended = record(record(pod.status)?.extendedResourceClaimStatus);
    const extendedName = records(extended?.requestMappings).some((mapping) => mapping.containerName === container.name)
      ? stringValue(extended?.resourceClaimName) : undefined;
    let claims: ClaimReference[];
    try { claims = resolvePodClaims(pod); } catch { return []; }
    const result: NodeDynamicResource[] = [];
    for (const reference of claims) {
      if (!references.has(reference.referenceName) && reference.claimName !== extendedName) continue;
      const claim = this.preparedClaims.get(this.claimKey(namespace, reference.claimName));
      if (claim === undefined || !claim.podUids.has(uid)) return [];
      const resources: NodeDynamicResource["claim_resources"] = [];
      for (const [driverName, driver] of claim.drivers) {
        for (const device of driver.devices) {
          if (device.poolName === undefined || device.deviceName === undefined) continue;
          resources.push({
            driver_name: driverName, pool_name: device.poolName, device_name: device.deviceName,
            ...(device.shareId === undefined ? {} : { share_id: device.shareId }),
            cdi_devices: device.cdiDeviceIds.map((name) => ({ name })),
          });
        }
      }
      result.push({ claim_name: claim.name, claim_namespace: claim.namespace, claim_resources: resources });
    }
    return result;
  }

  resourceStatus(pod: KubernetesObject, container: JsonRecord, includeMessage: boolean): ResourceStatus[] {
    if (this.health === undefined) return [];
    const uid = stringValue(pod.metadata.uid);
    const namespace = stringValue(pod.metadata.namespace);
    if (uid === undefined || namespace === undefined) return [];
    let claims: ClaimReference[];
    try { claims = resolvePodClaims(pod); } catch { return []; }
    const result: ResourceStatus[] = [];
    for (const request of records(record(container.resources)?.claims)) {
      const name = stringValue(request.name);
      const reference = claims.find((claim) => claim.referenceName === name);
      if (name === undefined || reference === undefined) continue;
      const claim = this.preparedClaims.get(this.claimKey(namespace, reference.claimName));
      if (claim === undefined || !claim.podUids.has(uid)) continue;
      const requestName = stringValue(request.request) ?? "";
      const baseRequest = requestName.split("/", 1)[0] ?? requestName;
      const resources = new Map<string, ResourceStatus["resources"][number]>();
      for (const [driverName, driver] of claim.drivers) {
        for (const device of driver.devices) {
          if (device.poolName === undefined || device.deviceName === undefined ||
            (requestName !== "" && device.requestNames.length > 0 && !device.requestNames.includes(baseRequest))) continue;
          const resourceID = device.cdiDeviceIds[0] ?? [driverName, device.poolName, device.deviceName].join("/");
          if (!resources.has(resourceID)) {
            resources.set(resourceID, { resourceID, ...this.health.get(driverName, device.poolName, device.deviceName, includeMessage) });
          }
        }
      }
      if (resources.size > 0) result.push({
        name: "claim:" + name + (requestName === "" ? "" : "/" + requestName),
        resources: [...resources.values()].sort((a, b) => a.resourceID.localeCompare(b.resourceID)),
      });
    }
    return result.sort((a, b) => a.name.localeCompare(b.name));
  }

  private async serialized<T>(operation: () => Promise<T>): Promise<T> {
    const previous = this.operationTail;
    let release: () => void = () => undefined;
    this.operationTail = new Promise<void>((resolvePromise) => { release = resolvePromise; });
    await previous;
    try {
      return await operation();
    } finally {
      release();
    }
  }

  private async preparePodSerially(pod: KubernetesObject, signal?: AbortSignal): Promise<void> {
    const namespace = stringValue(pod.metadata.namespace);
    const podUid = stringValue(pod.metadata.uid);
    if (namespace === undefined || podUid === undefined) throw new Error("Pod identity is required to prepare DRA resources");
    const references = resolvePodClaims(pod);
    if (references.length === 0) return;

    const podGroup = await this.podGroup(pod, signal);
    const podGroupUid = stringValue(podGroup?.metadata.uid);
    const uniqueClaims = new Map<string, { claim: KubernetesObject; drivers: Map<string, PreparedDriver> }>();
    for (const reference of references) {
      const path = `/apis/resource.k8s.io/v1/namespaces/${encodeURIComponent(namespace)}/resourceclaims/${encodeURIComponent(reference.claimName)}`;
      const claim = await this.api.get<KubernetesObject>(path, signal);
      const claimName = objectName(claim);
      const claimUid = stringValue(claim.metadata.uid);
      if (claimName === undefined || claimUid === undefined) throw new Error(`ResourceClaim ${reference.claimName} is missing its identity`);
      if (!this.isReservedForPod(claim, podUid, podGroupUid)) {
        throw new Error(`Pod is not reserved to use ResourceClaim ${claimName}`);
      }
      if (reference.templateName !== undefined &&
        !this.isGeneratedClaimForOwner(claim, pod, podGroup, reference.referenceName, reference.templateName)) {
        throw new Error(`ResourceClaim ${claimName} was not generated for this Pod or PodGroup`);
      }
      const allocation = allocationDrivers(claim);
      const drivers = new Map([...allocation].map(([driverName, value]) => [driverName, {
        skipPrepare: value.skipPrepare,
        skipUnprepare: value.skipUnprepare,
        attempted: false,
        prepared: value.skipPrepare,
        devices: [],
      }]));
      const key = this.claimKey(namespace, claimName);
      const existing = this.preparedClaims.get(key);
      if (existing !== undefined && existing.uid !== claimUid) {
        throw new Error(`ResourceClaim ${claimName} was replaced while its devices are prepared`);
      }
      if (existing !== undefined && existing.unpreparing) throw new Error(`ResourceClaim ${claimName} is being unprepared`);
      uniqueClaims.set(key, { claim, drivers: existing?.drivers ?? drivers });
    }

    const requiredDrivers = new Set<string>();
    for (const { drivers } of uniqueClaims.values()) {
      for (const [driverName, driver] of drivers) {
        if (!driver.skipPrepare && !driver.prepared) requiredDrivers.add(driverName);
      }
    }
    const plugins = new Map<string, DRAPluginClient>();
    for (const driverName of requiredDrivers) {
      const plugin = this.getPlugin(driverName);
      if (plugin === undefined) throw new Error(`DRA driver ${driverName} is not registered on this node`);
      plugins.set(driverName, plugin);
    }

    const podClaims = this.claimsByPod.get(podUid) ?? new Set<string>();
    for (const [key, { claim, drivers }] of uniqueClaims) {
      const claimName = objectName(claim) as string;
      const claimUid = stringValue(claim.metadata.uid) as string;
      let info = this.preparedClaims.get(key);
      if (info === undefined) {
        info = { namespace, name: claimName, uid: claimUid, podUids: new Set(), drivers, unpreparing: false };
        this.preparedClaims.set(key, info);
      }
      info.podUids.add(podUid);
      podClaims.add(key);
    }
    if (podClaims.size > 0) this.claimsByPod.set(podUid, podClaims);
    await this.persistState();

    const batches = new Map<string, Array<{ key: string; claim: PreparedClaim }>>();
    for (const [key] of uniqueClaims) {
      const info = this.preparedClaims.get(key) as PreparedClaim;
      for (const [driverName, driver] of info.drivers) {
        if (driver.skipPrepare || driver.prepared) continue;
        const entries = batches.get(driverName) ?? [];
        entries.push({ key, claim: info });
        batches.set(driverName, entries);
      }
    }

    for (const [driverName, claims] of batches) {
      const plugin = plugins.get(driverName) as DRAPluginClient;
      const requestClaims = claims.map(({ claim }) => ({ namespace: claim.namespace, uid: claim.uid, name: claim.name }));
      for (const { claim } of claims) (claim.drivers.get(driverName) as PreparedDriver).attempted = true;
      await this.persistState();
      const response = await plugin.call<JsonRecord>("NodePrepareResources", { claims: requestClaims }, signal);
      const responseClaims = record(response.claims) ?? {};
      const requestedUids = new Set(claims.map(({ claim }) => claim.uid));
      for (const uid of Object.keys(responseClaims)) {
        if (!requestedUids.has(uid)) throw new Error(`DRA driver ${driverName} returned an unknown claim UID ${uid}`);
      }
      for (const { key, claim } of claims) {
        const result = record(responseClaims[claim.uid]);
        if (result === undefined) throw new Error(`DRA driver ${driverName} skipped ResourceClaim ${claim.name}`);
        const driverState = claim.drivers.get(driverName) as PreparedDriver;
        const failure = stringValue(result.error) ?? "";
        if (failure !== "") throw new Error(`DRA driver ${driverName} failed to prepare ResourceClaim ${claim.name}: ${failure}`);
        const returnedDevices = records(result.devices);
        if (!Array.isArray(result.devices) || returnedDevices.length !== result.devices.length) {
          throw new Error(`DRA driver ${driverName} returned invalid devices for ResourceClaim ${claim.name}`);
        }
        driverState.devices = returnedDevices.map((device) => {
          const poolName = stringValue(device.pool_name);
          const deviceName = stringValue(device.device_name);
          const rawRequestNames = device.request_names;
          const rawCdiDeviceIds = device.cdi_device_ids;
          if (poolName === undefined || poolName === "" || deviceName === undefined || deviceName === "" ||
            !Array.isArray(rawRequestNames) || strings(rawRequestNames).length !== rawRequestNames.length ||
            !Array.isArray(rawCdiDeviceIds) || strings(rawCdiDeviceIds).length !== rawCdiDeviceIds.length) {
            throw new Error(`DRA driver ${driverName} returned invalid device data for ResourceClaim ${claim.name}`);
          }
          const shareId = stringValue(device.share_id);
          return {
            poolName, deviceName, ...(shareId === undefined || shareId === "" ? {} : { shareId }),
            requestNames: strings(rawRequestNames), cdiDeviceIds: strings(rawCdiDeviceIds),
          };
        });
        driverState.prepared = true;
        this.preparedClaims.set(key, claim);
        await this.persistState();
      }
    }
  }

  private async unpreparePodSerially(podUid: string, signal?: AbortSignal): Promise<void> {
    const keys = this.claimsByPod.get(podUid);
    if (keys === undefined) return;
    for (const key of keys) {
      const claim = this.preparedClaims.get(key);
      if (claim === undefined || !claim.podUids.has(podUid)) continue;
      if (claim.podUids.size > 1) {
        claim.podUids.delete(podUid);
        keys.delete(key);
        await this.persistState();
        continue;
      }
      claim.unpreparing = true;
      await this.persistState();
      const batches = new Map<string, PreparedClaim>();
      for (const [driverName, driver] of claim.drivers) {
        if (!driver.attempted || driver.skipUnprepare) continue;
        batches.set(driverName, claim);
      }
      for (const [driverName, target] of batches) {
        const plugin = this.getPlugin(driverName);
        if (plugin === undefined) {
          target.unpreparing = false;
          await this.persistState();
          throw new Error(`DRA driver ${driverName} is not registered while ResourceClaim ${claim.name} is in use`);
        }
        const response = await plugin.call<JsonRecord>("NodeUnprepareResources", {
          claims: [{ namespace: target.namespace, uid: target.uid, name: target.name }],
        }, signal);
        const result = record(record(response.claims)?.[target.uid]);
        const responseClaims = record(response.claims) ?? {};
        if (Object.keys(responseClaims).some((uid) => uid !== target.uid)) {
          target.unpreparing = false;
          await this.persistState();
          throw new Error(`DRA driver ${driverName} returned an unknown claim while unpreparing ${target.name}`);
        }
        if (result === undefined) {
          target.unpreparing = false;
          await this.persistState();
          throw new Error(`DRA driver ${driverName} skipped unpreparing ResourceClaim ${target.name}`);
        }
        const failure = stringValue(result.error) ?? "";
        if (failure !== "") {
          target.unpreparing = false;
          await this.persistState();
          throw new Error(`DRA driver ${driverName} failed to unprepare ResourceClaim ${target.name}: ${failure}`);
        }
        const driver = target.drivers.get(driverName) as PreparedDriver;
        driver.attempted = false;
        driver.prepared = false;
        driver.devices = [];
        await this.persistState();
      }
      claim.podUids.delete(podUid);
      this.preparedClaims.delete(key);
      keys.delete(key);
      await this.persistState();
    }
    this.claimsByPod.delete(podUid);
    await this.persistState();
  }

  private async loadState(): Promise<void> {
    let contents: string;
    try {
      contents = await readFile(this.stateFilePath, "utf8");
    } catch (error) {
      if (record(error)?.code === "ENOENT") return;
      throw error;
    }
    let parsed: unknown;
    try {
      parsed = JSON.parse(contents) as unknown;
    } catch (error) {
      throw new Error(`DRA state file ${this.stateFilePath} is invalid JSON`, { cause: error });
    }
    const root = record(parsed);
    if (root?.version !== 1 || !Array.isArray(root.claims)) {
      throw new Error(`DRA state file ${this.stateFilePath} has an unsupported format`);
    }
    for (const rawClaim of root.claims) {
      const value = record(rawClaim);
      const namespace = stringValue(value?.namespace);
      const name = stringValue(value?.name);
      const uid = stringValue(value?.uid);
      if (value === undefined || namespace === undefined || name === undefined || uid === undefined ||
        !Array.isArray(value.podUids) || !Array.isArray(value.drivers)) {
        throw new Error(`DRA state file ${this.stateFilePath} contains an invalid ResourceClaim entry`);
      }
      const podUids = strings(value.podUids);
      if (podUids.length !== value.podUids.length) throw new Error(`DRA state file ${this.stateFilePath} contains an invalid Pod reference`);
      const drivers = new Map<string, PreparedDriver>();
      for (const rawDriver of value.drivers) {
        const driver = record(rawDriver);
        const driverName = stringValue(driver?.name);
        if (driver === undefined || driverName === undefined || typeof driver.skipPrepare !== "boolean" ||
          typeof driver.skipUnprepare !== "boolean" || typeof driver.attempted !== "boolean" ||
          typeof driver.prepared !== "boolean" || !Array.isArray(driver.devices)) {
          throw new Error(`DRA state file ${this.stateFilePath} contains an invalid driver entry`);
        }
        const devices = records(driver.devices).map((device) => ({
          requestNames: strings(device.requestNames),
          cdiDeviceIds: strings(device.cdiDeviceIds),
          ...(typeof device.poolName === "string" ? { poolName: device.poolName } : {}),
          ...(typeof device.deviceName === "string" ? { deviceName: device.deviceName } : {}),
          ...(typeof device.shareId === "string" ? { shareId: device.shareId } : {}),
        }));
        if (devices.length !== driver.devices.length || drivers.has(driverName)) {
          throw new Error(`DRA state file ${this.stateFilePath} contains invalid prepared device data`);
        }
        drivers.set(driverName, {
          skipPrepare: driver.skipPrepare,
          skipUnprepare: driver.skipUnprepare,
          attempted: driver.attempted,
          prepared: driver.skipPrepare,
          devices,
        });
      }
      const key = this.claimKey(namespace, name);
      if (this.preparedClaims.has(key)) throw new Error(`DRA state file ${this.stateFilePath} contains duplicate ResourceClaims`);
      const claim: PreparedClaim = {
        namespace,
        name,
        uid,
        podUids: new Set(podUids),
        drivers,
        unpreparing: false,
      };
      this.preparedClaims.set(key, claim);
      for (const podUid of claim.podUids) {
        const claims = this.claimsByPod.get(podUid) ?? new Set<string>();
        claims.add(key);
        this.claimsByPod.set(podUid, claims);
      }
    }
  }

  private async persistState(): Promise<void> {
    const directory = dirname(this.stateFilePath);
    await mkdir(directory, { recursive: true, mode: 0o755 });
    const contents = JSON.stringify({
      version: 1,
      claims: [...this.preparedClaims.values()].map((claim) => ({
        namespace: claim.namespace,
        name: claim.name,
        uid: claim.uid,
        podUids: [...claim.podUids].sort(),
        unpreparing: claim.unpreparing,
        drivers: [...claim.drivers].map(([name, driver]) => ({
          name,
          skipPrepare: driver.skipPrepare,
          skipUnprepare: driver.skipUnprepare,
          attempted: driver.attempted,
          prepared: driver.prepared,
          devices: driver.devices,
        })),
      })),
    });
    const temporaryPath = `${this.stateFilePath}.${process.pid}.${randomUUID()}.tmp`;
    try {
      await writeFile(temporaryPath, contents, { encoding: "utf8", mode: 0o600, flag: "wx" });
      await rename(temporaryPath, this.stateFilePath);
    } catch (error) {
      await unlink(temporaryPath).catch(() => undefined);
      throw error;
    }
  }

  private collectCDIDevices(
    namespace: string,
    claimName: string,
    podUid: string,
    requestNames: string[],
    selected: Set<string>,
  ): void {
    const key = this.claimKey(namespace, claimName);
    const claim = this.preparedClaims.get(key);
    if (claim === undefined || !claim.podUids.has(podUid)) {
      throw new Error(`ResourceClaim ${claimName} has not been prepared for this Pod`);
    }
    for (const [driverName, driver] of claim.drivers) {
      if (driver.skipPrepare) continue;
      if (!driver.prepared) throw new Error(`DRA driver ${driverName} has not prepared ResourceClaim ${claimName}`);
      for (const requestName of requestNames) {
        const baseRequestName = requestName.split("/", 1)[0] ?? requestName;
        for (const device of driver.devices) {
          if (requestName !== "" && device.requestNames.length > 0 &&
            !device.requestNames.includes(requestName) && !device.requestNames.includes(baseRequestName)) continue;
          for (const cdiDeviceId of device.cdiDeviceIds) selected.add(cdiDeviceId);
        }
      }
    }
  }

  private async podGroup(pod: KubernetesObject, signal?: AbortSignal): Promise<KubernetesObject | undefined> {
    const namespace = stringValue(pod.metadata.namespace);
    const groupName = stringValue(record(record(pod.spec)?.schedulingGroup)?.podGroupName);
    if (namespace === undefined || groupName === undefined) return undefined;
    const path = `/apis/scheduling.k8s.io/v1beta1/namespaces/${encodeURIComponent(namespace)}/podgroups/${encodeURIComponent(groupName)}`;
    return this.api.get<KubernetesObject>(path, signal);
  }

  private isGeneratedClaimForOwner(
    claim: KubernetesObject,
    pod: KubernetesObject,
    podGroup: KubernetesObject | undefined,
    referenceName: string,
    templateName: string,
  ): boolean {
    const sharedGroupClaim = podGroup !== undefined && records(record(podGroup.spec)?.resourceClaims).some((reference) =>
      reference.name === referenceName && reference.resourceClaimTemplateName === templateName);
    const owner = sharedGroupClaim ? podGroup : pod;
    const expectedKind = sharedGroupClaim ? "PodGroup" : "Pod";
    const ownerName = objectName(owner);
    const ownerUid = stringValue(owner?.metadata.uid);
    if (ownerName === undefined || ownerUid === undefined) return false;
    return records(claim.metadata.ownerReferences).some((reference) =>
      reference.controller === true && reference.kind === expectedKind &&
      reference.name === ownerName && reference.uid === ownerUid);
  }

  private isReservedForPod(claim: KubernetesObject, podUid: string, podGroupUid?: string): boolean {
    return records(record(claim.status)?.reservedFor).some((reference) =>
      (reference.resource === "pods" && reference.uid === podUid) ||
      (podGroupUid !== undefined && reference.resource === "podgroups" && reference.uid === podGroupUid));
  }

  private claimKey(namespace: string, name: string): string {
    return `${namespace}/${name}`;
  }

  private getPlugin(driverName: string): DRAPluginClient | undefined {
    const plugins = this.plugins.get(driverName);
    if (plugins === undefined || plugins.size === 0) return undefined;
    return [...plugins.values()].at(-1);
  }

  private scheduleScan(signal?: AbortSignal): void {
    if (signal?.aborted || this.lifecycleController.signal.aborted || this.scanTask !== undefined) return;
    this.scanTask = this.scanDirectory(signal).catch((error: unknown) => {
      console.error("DRA plugin registration scan failed", error);
    }).finally(() => {
      this.scanTask = undefined;
    });
  }

  private async scan(signal?: AbortSignal): Promise<void> {
    if (this.scanTask !== undefined) return this.scanTask;
    this.scanTask = this.scanDirectory(signal).catch((error: unknown) => {
      console.error("DRA plugin registration scan failed", error);
    }).finally(() => {
      this.scanTask = undefined;
    });
    return this.scanTask;
  }

  private async scanDirectory(signal?: AbortSignal): Promise<void> {
    const found = new Map<string, string>();
    const visit = async (directory: string): Promise<void> => {
      const entries = await readdir(directory, { withFileTypes: true });
      for (const entry of entries) {
        if (entry.name.startsWith(".")) continue;
        const path = join(directory, entry.name);
        if (entry.isDirectory()) await visit(path);
        else if (entry.isSocket()) {
          const details = await lstat(path);
          found.set(path, `${details.dev}:${details.ino}:${details.mtimeMs}`);
        }
      }
    };
    await visit(this.registrationDirectory);
    if (signal?.aborted || this.closed) return;

    for (const [path, registration] of this.sockets) {
      if (found.get(path) === registration.signature) continue;
      this.sockets.delete(path);
      const byEndpoint = this.plugins.get(registration.driverName);
      const plugin = byEndpoint?.get(registration.endpoint);
      plugin?.close();
      byEndpoint?.delete(registration.endpoint);
      if (byEndpoint?.size === 0) this.plugins.delete(registration.driverName);
    }
    for (const [path, signature] of this.ignoredSockets) {
      if (found.get(path) !== signature) this.ignoredSockets.delete(path);
    }

    for (const [path, signature] of found) {
      if (this.sockets.get(path)?.signature === signature || this.ignoredSockets.get(path) === signature || signal?.aborted) continue;
      try {
        const registered = await this.register(path, signal);
        if (registered !== undefined) {
          this.sockets.set(path, { signature, ...registered });
          this.ignoredSockets.delete(path);
        } else {
          this.ignoredSockets.set(path, signature);
        }
      } catch (error) {
        console.error(`DRA plugin registration failed for ${path}`, error);
      }
    }
  }

  private async register(path: string, signal?: AbortSignal): Promise<{ driverName: string; endpoint: string } | undefined> {
    const registration = serviceClient(registrationPackage.pluginregistration.Registration, `unix://${resolve(path)}`);
    let registeredPlugin: DRAPluginClient | undefined;
    try {
      const info = await unary<JsonRecord>(registration, "GetInfo", {}, requestTimeoutMs, signal);
      if (info.type !== "DRAPlugin") return undefined;
      const driverName = stringValue(info.name) ?? "";
      if (driverName === "") throw new Error("DRA plugin driver name is required");
      const advertised = strings(info.supported_versions);
      const serviceName = [draServiceV1, draServiceV1Beta1].find((version) => advertised.includes(version));
      if (serviceName === undefined) throw new Error(`DRA driver ${driverName} does not support a kubelet DRA API version`);
      const constructor = draServices.get(serviceName);
      if (constructor === undefined) throw new Error(`DRA service ${serviceName} is unavailable`);
      const endpoint = serviceEndpoint(stringValue(info.endpoint) ?? resolve(path));
      const draClient = serviceClient(constructor, endpoint);
      registeredPlugin = new DRAPluginClient(driverName, endpoint, serviceName, draClient);
      await unary<JsonRecord>(registration, "NotifyRegistrationStatus", {
        plugin_registered: true,
        error: "",
      }, requestTimeoutMs, signal);
      const byEndpoint = this.plugins.get(driverName) ?? new Map<string, DRAPluginClient>();
      byEndpoint.get(endpoint)?.close();
      if (this.health !== undefined) registeredPlugin.watchHealth(this.health.watch(driverName, endpoint, healthVersion(advertised)));
      byEndpoint.delete(endpoint);
      byEndpoint.set(endpoint, registeredPlugin);
      this.plugins.set(driverName, byEndpoint);
      registeredPlugin = undefined;
      return { driverName, endpoint };
    } catch (error) {
      await unary<JsonRecord>(registration, "NotifyRegistrationStatus", {
        plugin_registered: false,
        error: error instanceof Error ? error.message : String(error),
      }, requestTimeoutMs, signal).catch(() => undefined);
      throw error;
    } finally {
      registration.close();
      registeredPlugin?.close();
    }
  }
}
