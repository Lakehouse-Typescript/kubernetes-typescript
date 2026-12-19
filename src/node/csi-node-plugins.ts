import { record, records } from "../api/json.js";
import * as grpc from "@grpc/grpc-js";
import * as protoLoader from "@grpc/proto-loader";
import { watch as watchDirectory, type FSWatcher } from "node:fs";
import { lstat, mkdir, readdir } from "node:fs/promises";
import { resolve, join } from "node:path";
import { fileURLToPath } from "node:url";
import { KubernetesApiClient, KubernetesApiError } from "./kubernetes-api-client.js";
import type { KubernetesObject } from "../api/types.js";

type JsonRecord = Record<string, unknown>;
type UnaryMethod = (
  request: object,
  metadata: grpc.Metadata,
  options: grpc.CallOptions,
  callback: grpc.requestCallback<object>,
) => grpc.ClientUnaryCall;
type GrpcService = grpc.Client & Record<string, unknown>;
type ServicePackage = {
  csi: { v1: { Identity: grpc.ServiceClientConstructor; Node: grpc.ServiceClientConstructor } };
  pluginregistration: { Registration: grpc.ServiceClientConstructor };
};

const protoOptions: protoLoader.Options = {
  keepCase: true,
  longs: String,
  enums: String,
  defaults: true,
  arrays: true,
  objects: true,
  oneofs: true,
};
const csiProto = fileURLToPath(new URL("../../upstream/v1.37/csi/csi.proto", import.meta.url));
const registrationProto = fileURLToPath(new URL("../../upstream/v1.37/kubelet-pluginregistration/v1/api.proto", import.meta.url));
const csiPackage = grpc.loadPackageDefinition(protoLoader.loadSync(csiProto, protoOptions)) as unknown as ServicePackage;
const registrationPackage = grpc.loadPackageDefinition(protoLoader.loadSync(registrationProto, protoOptions)) as unknown as ServicePackage;
const pluginRegistrationVersion = "1.0.0";
const registrationRetryIntervalMs = 5_000;


function stringValue(value: unknown): string | undefined {
  return typeof value === "string" ? value : undefined;
}

function stringMap(value: unknown): Record<string, string> {
  const input = record(value) ?? {};
  return Object.fromEntries(Object.entries(input).flatMap(([key, entry]) =>
    typeof entry === "string" ? [[key, entry]] : []));
}

function maxVolumesPerNode(value: unknown): number | undefined {
  let parsed: bigint;
  try {
    parsed = BigInt(typeof value === "string" || typeof value === "number" ? value : 0);
  } catch {
    throw new Error("CSI NodeGetInfo returned an invalid max_volumes_per_node value");
  }
  if (parsed <= 0n) return undefined;
  return Number(parsed > 2_147_483_647n ? 2_147_483_647n : parsed);
}

function serviceEndpoint(value: string): string {
  const endpoint = value.trim();
  if (endpoint.startsWith("unix://")) {
    const socket = endpoint.slice("unix://".length);
    if (!socket.startsWith("/")) throw new Error("CSI endpoint must use an absolute Unix socket path");
    return `unix://${resolve(socket)}`;
  }
  if (endpoint.startsWith("unix:")) {
    const socket = endpoint.slice("unix:".length).replace(/^\/+/, "");
    if (socket === "") throw new Error("CSI endpoint must include a Unix socket path");
    return `unix://${resolve("/", socket)}`;
  }
  if (endpoint.startsWith("/")) return `unix://${resolve(endpoint)}`;
  throw new Error("CSI endpoint must use a Unix socket path");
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
  if (method === undefined) return Promise.reject(new Error(`CSI service does not implement ${methodName}`));
  if (signal?.aborted) return Promise.reject(new Error(`CSI ${methodName} call was aborted`));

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
      finish(new Error(`CSI ${methodName} call was aborted`));
    };
    const callback: grpc.requestCallback<object> = (error, response) => {
      finish(error ?? undefined, response);
    };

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

export interface CsiDriverInfo {
  name: string;
  nodeId: string;
  endpoint: string;
  topology: Record<string, string>;
  maxVolumesPerNode?: number;
  capabilities: Set<string>;
  registrationSocket: string;
}

export class CsiNodeDriver {
  private closed = false;

  constructor(
    readonly info: CsiDriverInfo,
    private readonly nodeClient: GrpcService,
    private readonly timeoutMs: number,
  ) {}

  supports(capability: string): boolean {
    return this.info.capabilities.has(capability);
  }

  call<Response extends JsonRecord>(method: string, request: object, signal?: AbortSignal): Promise<Response> {
    if (this.closed) return Promise.reject(new Error(`CSI driver ${this.info.name} is unavailable`));
    return unary<Response>(this.nodeClient, method, request, this.timeoutMs, signal);
  }

  close(): void {
    if (this.closed) return;
    this.closed = true;
    this.nodeClient.close();
  }
}

interface RegisteredSocket {
  signature: string;
  name: string;
}

export class CsiNodePluginManager {
  private readonly drivers = new Map<string, CsiNodeDriver>();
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

  constructor(
    private readonly api: KubernetesApiClient,
    private readonly nodeName: string,
    readonly registrationDirectory: string,
    private readonly requestTimeoutMs = 15_000,
  ) {
    if (!Number.isSafeInteger(requestTimeoutMs) || requestTimeoutMs <= 0) {
      throw new Error("CSI request timeout must be a positive integer number of milliseconds");
    }
  }

  getDriver(name: string): CsiNodeDriver | undefined {
    return this.drivers.get(name);
  }

  async start(signal?: AbortSignal): Promise<void> {
    if (this.started || this.closed) return;
    this.started = true;
    this.activeSignal = signal === undefined
      ? this.lifecycleController.signal
      : AbortSignal.any([signal, this.lifecycleController.signal]);
    await mkdir(this.registrationDirectory, { recursive: true, mode: 0o755 });
    this.watcher = watchDirectory(this.registrationDirectory, { recursive: true }, () => this.scheduleScan(this.activeSignal));
    this.watcher.on("error", (error) => console.error("CSI plugin directory watch failed", error));
    this.retryTimer = setInterval(() => this.scheduleScan(this.activeSignal), registrationRetryIntervalMs);
    this.retryTimer.unref();
    if (signal !== undefined) {
      this.externalSignal = signal;
      this.externalAbortListener = () => this.close();
      signal.addEventListener("abort", this.externalAbortListener, { once: true });
      if (signal.aborted) this.close();
    }
    if (this.activeSignal.aborted) return;
    await this.scan(this.activeSignal);
  }

  close(): void {
    this.closed = true;
    this.lifecycleController.abort();
    if (this.externalAbortListener !== undefined && this.externalSignal !== undefined) {
      this.externalSignal.removeEventListener("abort", this.externalAbortListener);
      this.externalAbortListener = undefined;
    }
    this.externalSignal = undefined;
    this.watcher?.close();
    this.watcher = undefined;
    if (this.retryTimer !== undefined) clearInterval(this.retryTimer);
    this.retryTimer = undefined;
    for (const driver of this.drivers.values()) driver.close();
    this.drivers.clear();
    this.sockets.clear();
    this.ignoredSockets.clear();
  }

  private scheduleScan(signal?: AbortSignal): void {
    if (signal?.aborted || this.lifecycleController.signal.aborted || this.scanTask !== undefined) return;
    this.scanTask = this.scan(signal).catch((error: unknown) => {
      console.error("CSI plugin registration scan failed", error);
    }).finally(() => {
      this.scanTask = undefined;
    });
  }

  private scan(signal?: AbortSignal): Promise<void> {
    if (this.scanTask !== undefined) return this.scanTask;
    this.scanTask = this.scanDirectory(signal).catch((error: unknown) => {
      console.error("CSI plugin registration scan failed", error);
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
        if (entry.isDirectory()) {
          await visit(path);
        } else if (entry.isSocket()) {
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
      if (this.drivers.get(registration.name)?.info.registrationSocket === path) {
        const driver = this.drivers.get(registration.name);
        driver?.close();
        this.drivers.delete(registration.name);
        await this.removeCSINodeDriver(registration.name, signal).catch((error: unknown) => {
          console.error(`CSI driver ${registration.name} removal from CSINode failed`, error);
        });
      }
    }
    for (const [path, signature] of this.ignoredSockets) {
      if (found.get(path) !== signature) this.ignoredSockets.delete(path);
    }

    for (const [path, signature] of found) {
      if (this.sockets.get(path)?.signature === signature || this.ignoredSockets.get(path) === signature || signal?.aborted) continue;
      try {
        const registration = await this.register(path, signal);
        if (registration !== undefined) {
          this.sockets.set(path, { signature, name: registration });
          this.ignoredSockets.delete(path);
        } else {
          this.ignoredSockets.set(path, signature);
        }
      } catch (error) {
        console.error(`CSI plugin registration failed for ${path}`, error);
      }
    }
  }

  private async register(path: string, signal?: AbortSignal): Promise<string | undefined> {
    const registration = serviceClient(registrationPackage.pluginregistration.Registration, `unix://${resolve(path)}`);
    let identity: GrpcService | undefined;
    let node: GrpcService | undefined;
    let registeredDriver: CsiNodeDriver | undefined;
    try {
      const info = await unary<JsonRecord>(registration, "GetInfo", {}, this.requestTimeoutMs, signal);
      if (info.type !== "CSIPlugin") return undefined;
      const name = stringValue(info.name) ?? "";
      if (name === "") throw new Error("plugin registration name is required");
      const versions = Array.isArray(info.supported_versions) ? info.supported_versions : [];
      if (!versions.includes(pluginRegistrationVersion)) {
        throw new Error(`CSI plugin ${name} does not support plugin registration API ${pluginRegistrationVersion}`);
      }
      const endpointValue = stringValue(info.endpoint) ?? "";
      if (endpointValue === "") throw new Error(`CSI plugin ${name} did not provide a service endpoint`);
      const endpoint = serviceEndpoint(endpointValue);
      identity = serviceClient(csiPackage.csi.v1.Identity, endpoint);
      node = serviceClient(csiPackage.csi.v1.Node, endpoint);

      const pluginInfo = await unary<JsonRecord>(identity, "GetPluginInfo", {}, this.requestTimeoutMs, signal);
      if (pluginInfo.name !== name) throw new Error(`CSI plugin registration name ${name} does not match its service identity`);
      const nodeInfo = await unary<JsonRecord>(node, "NodeGetInfo", {}, this.requestTimeoutMs, signal);
      const nodeId = stringValue(nodeInfo.node_id) ?? "";
      if (nodeId === "") throw new Error(`CSI driver ${name} returned an empty node ID`);
      const capabilitiesResponse = await unary<JsonRecord>(node, "NodeGetCapabilities", {}, this.requestTimeoutMs, signal);
      const capabilities = new Set(records(capabilitiesResponse.capabilities)
        .map((capability) => stringValue(record(capability.rpc)?.type))
        .filter((value): value is string => value !== undefined));
      const maximum = maxVolumesPerNode(nodeInfo.max_volumes_per_node);
      const topology = stringMap(record(nodeInfo.accessible_topology)?.segments);
      registeredDriver = new CsiNodeDriver({
        name,
        nodeId,
        endpoint,
        topology,
        ...(maximum === undefined ? {} : { maxVolumesPerNode: maximum }),
        capabilities,
        registrationSocket: path,
      }, node, this.requestTimeoutMs);

      await this.upsertCSINodeDriver(registeredDriver.info, signal);
      await this.patchNodeTopology(topology, signal);
      if (signal?.aborted || this.closed) throw new Error(`CSI plugin registration for ${name} was aborted`);
      const previous = this.drivers.get(name);
      this.drivers.set(name, registeredDriver);
      previous?.close();
      registeredDriver = undefined;
      await unary<JsonRecord>(registration, "NotifyRegistrationStatus", {
        plugin_registered: true,
        error: "",
      }, this.requestTimeoutMs, signal);
      return name;
    } catch (error) {
      await unary<JsonRecord>(registration, "NotifyRegistrationStatus", {
        plugin_registered: false,
        error: error instanceof Error ? error.message : String(error),
      }, this.requestTimeoutMs, signal).catch(() => undefined);
      throw error;
    } finally {
      registration.close();
      identity?.close();
      registeredDriver?.close();
    }
  }

  private async upsertCSINodeDriver(driver: CsiDriverInfo, signal?: AbortSignal): Promise<void> {
    const collectionPath = "/apis/storage.k8s.io/v1/csinodes";
    const objectPath = `${collectionPath}/${encodeURIComponent(this.nodeName)}`;
    const driverSpec = {
      name: driver.name,
      nodeID: driver.nodeId,
      topologyKeys: Object.keys(driver.topology).sort(),
      ...(driver.maxVolumesPerNode === undefined ? {} : { allocatable: { count: driver.maxVolumesPerNode } }),
    };
    for (let attempt = 0; attempt < 5; attempt += 1) {
      let node: KubernetesObject;
      try {
        node = await this.api.get<KubernetesObject>(objectPath, signal);
      } catch (error) {
        if (!(error instanceof KubernetesApiError) || error.statusCode !== 404) throw error;
        try {
          await this.api.create(collectionPath, {
            apiVersion: "storage.k8s.io/v1",
            kind: "CSINode",
            metadata: { name: this.nodeName },
            spec: { drivers: [driverSpec] },
          }, signal);
          return;
        } catch (createError) {
          if (createError instanceof KubernetesApiError && createError.statusCode === 409) continue;
          throw createError;
        }
      }

      const metadata = record(node.metadata) ?? {};
      const spec = record(node.spec) ?? {};
      const drivers = records(spec.drivers).filter((entry) => entry.name !== driver.name);
      drivers.push(driverSpec);
      try {
        await this.api.patch(objectPath, {
          metadata: { ...(typeof metadata.resourceVersion === "string" ? { resourceVersion: metadata.resourceVersion } : {}) },
          spec: { ...spec, drivers },
        }, signal);
        return;
      } catch (error) {
        if (error instanceof KubernetesApiError && error.statusCode === 409) continue;
        throw error;
      }
    }
    throw new Error(`CSINode ${this.nodeName} changed repeatedly while registering CSI driver ${driver.name}`);
  }

  private async removeCSINodeDriver(name: string, signal?: AbortSignal): Promise<void> {
    const path = `/apis/storage.k8s.io/v1/csinodes/${encodeURIComponent(this.nodeName)}`;
    for (let attempt = 0; attempt < 5; attempt += 1) {
      let node: KubernetesObject;
      try {
        node = await this.api.get<KubernetesObject>(path, signal);
      } catch (error) {
        if (error instanceof KubernetesApiError && error.statusCode === 404) return;
        throw error;
      }
      const metadata = record(node.metadata) ?? {};
      const spec = record(node.spec) ?? {};
      const drivers = records(spec.drivers).filter((entry) => entry.name !== name);
      if (drivers.length === records(spec.drivers).length) return;
      try {
        await this.api.patch(path, {
          metadata: { ...(typeof metadata.resourceVersion === "string" ? { resourceVersion: metadata.resourceVersion } : {}) },
          spec: { ...spec, drivers },
        }, signal);
        return;
      } catch (error) {
        if (error instanceof KubernetesApiError && error.statusCode === 409) continue;
        throw error;
      }
    }
  }

  private async patchNodeTopology(topology: Record<string, string>, signal?: AbortSignal): Promise<void> {
    if (Object.keys(topology).length === 0) return;
    const path = `/api/v1/nodes/${encodeURIComponent(this.nodeName)}`;
    for (let attempt = 0; attempt < 5; attempt += 1) {
      const node = await this.api.get<KubernetesObject>(path, signal);
      const metadata = record(node.metadata) ?? {};
      const labels = { ...stringMap(metadata.labels), ...topology };
      try {
        await this.api.patch(path, {
          metadata: {
            ...(typeof metadata.resourceVersion === "string" ? { resourceVersion: metadata.resourceVersion } : {}),
            labels,
          },
        }, signal);
        return;
      } catch (error) {
        if (error instanceof KubernetesApiError && error.statusCode === 409) continue;
        throw error;
      }
    }
    throw new Error(`Node ${this.nodeName} changed repeatedly while applying CSI topology labels`);
  }
}
