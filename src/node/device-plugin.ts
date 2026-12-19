import * as grpc from "@grpc/grpc-js";
import * as protoLoader from "@grpc/proto-loader";
import { watch, type FSWatcher } from "node:fs";
import { lstat, mkdir, readdir } from "node:fs/promises";
import { basename, isAbsolute, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { record, records } from "../api/json.js";
import { prepareUnixSocket } from "./unix-socket.js";

type JsonRecord = Record<string, unknown>;
type GrpcClient = grpc.Client & Record<string, unknown>;
type Unary = (request: object, metadata: grpc.Metadata, options: grpc.CallOptions,
  callback: grpc.requestCallback<object>) => grpc.ClientUnaryCall;
type Stream = (request: object) => grpc.ClientReadableStream<object>;

const options: protoLoader.Options = {
  keepCase: true, longs: String, enums: String, defaults: true, arrays: true, objects: true, oneofs: true,
};
const deviceProto = fileURLToPath(new URL("../../upstream/v1.37/kubelet-deviceplugin/v1beta1/api.proto", import.meta.url));
const registrationProto = fileURLToPath(new URL("../../upstream/v1.37/kubelet-pluginregistration/v1/api.proto", import.meta.url));
const deviceDefinition = protoLoader.loadSync(deviceProto, options);
const registrationDefinition = protoLoader.loadSync(registrationProto, options);
const deviceService = deviceDefinition["v1beta1.DevicePlugin"];
const registrationService = deviceDefinition["v1beta1.Registration"];
const registryPackage = grpc.loadPackageDefinition(registrationDefinition) as unknown as {
  pluginregistration: { Registration: grpc.ServiceClientConstructor };
};
if (deviceService === undefined || registrationService === undefined) throw new Error("Device plugin gRPC definitions are unavailable");
const DeviceClient = grpc.makeGenericClientConstructor(deviceService as grpc.ServiceDefinition, "v1beta1.DevicePlugin");
const registrationServiceDefinition = registrationService as grpc.ServiceDefinition;
const timeoutMs = 45_000;
const stopGraceMs = 5 * 60_000;
const scanPeriodMs = 5_000;

export interface PluginDevice {
  id: string;
  healthy: boolean;
  nodes: number[];
}

export interface DevicePluginEndpoint {
  readonly resource: string;
  readonly path: string;
  readonly preStartRequired: boolean;
  readonly preferredAvailable: boolean;
  readonly devices: ReadonlyMap<string, PluginDevice>;
  preferred(available: readonly string[], mustInclude: readonly string[], size: number, signal?: AbortSignal): Promise<string[]>;
  allocate(ids: readonly string[], signal?: AbortSignal): Promise<JsonRecord>;
  preStart(ids: readonly string[], signal?: AbortSignal): Promise<void>;
}

interface Endpoint extends DevicePluginEndpoint {
  devices: Map<string, PluginDevice>;
  received: boolean;
  close(): void;
}

interface Resource {
  endpoints: Map<string, Endpoint>;
  primary?: Endpoint;
  devices: Map<string, PluginDevice>;
  stoppedAt?: number;
  timer?: NodeJS.Timeout;
}

export function extendedDeviceResource(name: string): boolean {
  const parts = name.split("/");
  const domain = parts[0] ?? "";
  const key = parts[1] ?? "";
  return parts.length === 2 && domain.length <= 253 && domain !== "kubernetes.io" &&
    !domain.endsWith(".kubernetes.io") && !name.startsWith("requests.") &&
    domain.split(".").every((part) => part.length <= 63 && /^[a-z0-9](?:[-a-z0-9]*[a-z0-9])?$/.test(part)) &&
    key.length <= 63 && /^[A-Za-z0-9](?:[-_.A-Za-z0-9]*[A-Za-z0-9])?$/.test(key);
}

function endpointPath(value: string): string {
  let path = value;
  if (path.startsWith("unix://")) path = path.slice("unix://".length);
  else if (path.startsWith("unix:")) path = path.slice("unix:".length);
  if (!isAbsolute(path)) throw new Error("Device plugin endpoint must be an absolute Unix socket path");
  return resolve(path);
}

function unary(client: GrpcClient, name: string, request: object, signal: AbortSignal): Promise<JsonRecord> {
  const method = client[name] as Unary | undefined;
  if (method === undefined) return Promise.reject(new Error("Device plugin method is unavailable: " + name));
  if (signal.aborted) return Promise.reject(signal.reason as unknown);
  return new Promise((resolvePromise, rejectPromise) => {
    let call: grpc.ClientUnaryCall | undefined;
    let settled = false;
    const finish = (error?: Error, response?: object): void => {
      if (settled) return;
      settled = true;
      signal.removeEventListener("abort", abort);
      if (error !== undefined) rejectPromise(error);
      else resolvePromise(record(response) ?? {});
    };
    const abort = (): void => {
      call?.cancel();
      finish(new Error("Device plugin call aborted"));
    };
    try {
      call = method.call(client, request, new grpc.Metadata(), { deadline: new Date(Date.now() + timeoutMs) },
        (error, response) => finish(error ?? undefined, response));
      signal.addEventListener("abort", abort, { once: true });
      if (signal.aborted) abort();
    } catch (error) { finish(error instanceof Error ? error : new Error(String(error))); }
  });
}

function parseDevices(value: unknown): Map<string, PluginDevice> {
  const result = new Map<string, PluginDevice>();
  for (const device of records(value)) {
    const id = typeof device.ID === "string" ? device.ID : "";
    if (id.length === 0 || id.length > 63 || result.has(id)) throw new Error("Invalid or duplicate device ID");
    const nodes = [...new Set(records(record(device.topology)?.nodes).map((node) => Number(node.ID)))].sort((a, b) => a - b);
    if (nodes.some((id) => !Number.isSafeInteger(id) || id < 0)) throw new Error("Invalid device NUMA node");
    result.set(id, { id, healthy: device.health === "Healthy", nodes });
  }
  return result;
}

export class DevicePluginConnections {
  private readonly controller = new AbortController();
  private readonly resources = new Map<string, Resource>();
  private readonly registrations = new Map<string, { signature: string; resource: string; endpoint: string }>();
  private readonly ignored = new Map<string, string>();
  private readonly pending = new Map<string, Promise<void>>();
  private server?: grpc.Server;
  private watcher?: FSWatcher;
  private timer?: NodeJS.Timeout;
  private scanTask?: Promise<void>;
  private external?: AbortSignal;
  private abort?: () => void;

  constructor(private readonly directory: string, private readonly registry: string, private readonly changed: (name: string) => void) {}

  restoreResources(names: Iterable<string>): void {
    for (const name of names) {
      if (!extendedDeviceResource(name)) throw new Error("Invalid device resource in checkpoint: " + name);
      if (!this.resources.has(name)) this.resources.set(name, {
        endpoints: new Map(), devices: new Map(), stoppedAt: Date.now(),
      });
      this.expireLater(name);
    }
  }

  names(): string[] { return [...this.resources.keys()]; }

  devices(name: string): ReadonlyMap<string, PluginDevice> {
    return this.resources.get(name)?.devices ?? new Map();
  }

  endpoint(name: string): DevicePluginEndpoint | undefined {
    return this.resources.get(name)?.primary;
  }

  capacity(): { capacity: Record<string, string>; allocatable: Record<string, string> } {
    const capacity: Record<string, string> = {};
    const allocatable: Record<string, string> = {};
    for (const [name, resource] of this.resources) {
      capacity[name] = String(resource.devices.size);
      allocatable[name] = String(resource.primary === undefined ? 0 :
        [...resource.devices.values()].filter((device) => device.healthy).length);
    }
    return { capacity, allocatable };
  }

  private expireLater(name: string): void {
    const resource = this.resources.get(name);
    if (resource === undefined || resource.timer !== undefined) return;
    resource.timer = setTimeout(() => {
      if (this.resources.get(name) === resource && resource.primary === undefined) {
        for (const endpoint of [...resource.endpoints.values()]) this.disconnect(name, endpoint);
        this.resources.delete(name);
        this.changed(name);
      }
    }, stopGraceMs);
    resource.timer.unref();
  }

  async start(signal: AbortSignal): Promise<void> {
    if (this.server !== undefined || this.controller.signal.aborted) return;
    signal.throwIfAborted();
    await mkdir(this.directory, { recursive: true, mode: 0o750 });
    await mkdir(this.registry, { recursive: true, mode: 0o755 });
    const socket = join(this.directory, "kubelet.sock");
    await prepareUnixSocket(socket);
    const server = new grpc.Server();
    const register: grpc.handleUnaryCall<JsonRecord, object> = (call, callback) => {
      const request = call.request;
      const version = typeof request.version === "string" ? request.version : "";
      const name = typeof request.resource_name === "string" ? request.resource_name : "";
      const endpoint = typeof request.endpoint === "string" ? request.endpoint : "";
      if (version !== "v1beta1" || !extendedDeviceResource(name) || endpoint === "" || basename(endpoint) !== endpoint ||
        endpoint === "." || endpoint === "..") {
        callback({ code: grpc.status.INVALID_ARGUMENT, message: "Invalid device plugin registration" });
        return;
      }
      void this.connect(name, join(this.directory, endpoint)).then(() => callback(null, {}), (error: unknown) =>
        callback({ code: grpc.status.UNAVAILABLE, message: error instanceof Error ? error.message : String(error) }));
    };
    server.addService(registrationServiceDefinition, { Register: register });
    await new Promise<void>((resolvePromise, rejectPromise) => server.bindAsync("unix://" + socket,
      grpc.ServerCredentials.createInsecure(), (error) => error === null ? resolvePromise() : rejectPromise(error)));
    this.server = server;
    this.external = signal;
    this.abort = () => this.close();
    signal.addEventListener("abort", this.abort, { once: true });
    if (signal.aborted) { this.close(); return; }
    this.watcher = watch(this.registry, { recursive: true }, () => this.scheduleScan());
    this.watcher.on("error", (error) => console.error("Device plugin registry watch failed", error));
    this.timer = setInterval(() => this.scheduleScan(), scanPeriodMs);
    this.timer.unref();
    const task = this.scan();
    this.scanTask = task;
    try { await task; } finally { if (this.scanTask === task) this.scanTask = undefined; }
  }

  close(): void {
    if (this.controller.signal.aborted) return;
    this.controller.abort();
    if (this.external !== undefined && this.abort !== undefined) this.external.removeEventListener("abort", this.abort);
    this.watcher?.close();
    if (this.timer !== undefined) clearInterval(this.timer);
    this.server?.forceShutdown();
    for (const resource of this.resources.values()) {
      if (resource.timer !== undefined) clearTimeout(resource.timer);
      for (const endpoint of resource.endpoints.values()) endpoint.close();
    }
    this.resources.clear();
    this.registrations.clear();
  }

  private connect(name: string, path: string): Promise<void> {
    const key = name + "\n" + path;
    const previous = this.pending.get(key);
    if (previous !== undefined) return previous;
    const task = this.connectEndpoint(name, path).finally(() => {
      if (this.pending.get(key) === task) this.pending.delete(key);
    });
    this.pending.set(key, task);
    return task;
  }

  private async connectEndpoint(name: string, path: string): Promise<void> {
    if (!extendedDeviceResource(name)) throw new Error("Invalid device plugin resource: " + name);
    const client = new DeviceClient("unix://" + path, grpc.credentials.createInsecure()) as GrpcClient;
    try {
      const settings = await unary(client, "GetDevicePluginOptions", {}, this.controller.signal);
      this.controller.signal.throwIfAborted();
      const method = client.ListAndWatch as Stream | undefined;
      if (method === undefined) throw new Error("Device plugin ListAndWatch is unavailable");
      const stream = method.call(client, {});
      let closed = false;
      const operationSignal = (signal?: AbortSignal): AbortSignal => signal === undefined
        ? this.controller.signal : AbortSignal.any([this.controller.signal, signal]);
      const endpoint: Endpoint = {
        resource: name, path, preStartRequired: settings.pre_start_required === true,
        preferredAvailable: settings.get_preferred_allocation_available === true,
        devices: new Map(), received: false,
        preferred: async (available, mustInclude, size, signal) => {
          const response = await unary(client, "GetPreferredAllocation", { container_requests: [{
            available_deviceIDs: available, must_include_deviceIDs: mustInclude, allocation_size: size,
          }] }, operationSignal(signal));
          const ids = records(response.container_responses)[0]?.deviceIDs;
          return Array.isArray(ids) ? ids.filter((id): id is string => typeof id === "string") : [];
        },
        allocate: async (ids, signal) => {
          const response = await unary(client, "Allocate", { container_requests: [{ devices_ids: ids }] }, operationSignal(signal));
          const result = records(response.container_responses)[0];
          if (result === undefined) throw new Error("Device plugin returned no container allocation for " + name);
          return result;
        },
        preStart: async (ids, signal) => { await unary(client, "PreStartContainer", { devices_ids: ids }, operationSignal(signal)); },
        close: () => {
          if (closed) return;
          closed = true;
          stream.cancel();
          client.close();
        },
      };
      const resource = this.resources.get(name) ?? { endpoints: new Map<string, Endpoint>(), devices: new Map<string, PluginDevice>() };
      const old = resource.endpoints.get(path);
      resource.endpoints.set(path, endpoint);
      this.resources.set(name, resource);
      if (resource.primary === old && old !== undefined) {
        resource.primary = undefined;
        resource.devices = new Map([...resource.devices].map(([id, device]) => [id, { ...device, healthy: false }]));
        resource.stoppedAt = Date.now();
        this.expireLater(name);
        this.changed(name);
      }
      old?.close();
      const disconnect = (error?: Error): void => {
        if (!closed) this.disconnect(name, endpoint, error);
      };
      stream.on("data", (response: object) => {
        if (closed || resource.endpoints.get(path) !== endpoint) return;
        try {
          endpoint.devices = parseDevices(record(response)?.devices);
          endpoint.received = true;
          resource.primary = endpoint;
          resource.devices = new Map(endpoint.devices);
          resource.stoppedAt = undefined;
          if (resource.timer !== undefined) clearTimeout(resource.timer);
          resource.timer = undefined;
          this.changed(name);
        } catch (error) { disconnect(error instanceof Error ? error : new Error(String(error))); }
      });
      stream.on("error", (error: Error) => disconnect(error));
      stream.on("end", () => disconnect());
    } catch (error) {
      client.close();
      throw error;
    }
  }

  private disconnect(name: string, endpoint: Endpoint, error?: Error): void {
    const resource = this.resources.get(name);
    if (resource?.endpoints.get(endpoint.path) !== endpoint) return;
    endpoint.close();
    resource.endpoints.delete(endpoint.path);
    if (resource.primary === endpoint) {
      resource.primary = [...resource.endpoints.values()].find((candidate) => candidate.received);
      if (resource.primary !== undefined) resource.devices = new Map(resource.primary.devices);
      else {
        resource.stoppedAt = Date.now();
        resource.devices = new Map([...resource.devices].map(([id, device]) => [id, { ...device, healthy: false }]));
        this.expireLater(name);
      }
      this.changed(name);
    }
    for (const [socket, registration] of this.registrations) {
      if (registration.resource === name && registration.endpoint === endpoint.path) this.registrations.delete(socket);
    }
    if (error !== undefined && !this.controller.signal.aborted) console.error("Device plugin stream ended for " + name, error.message);
  }

  private scheduleScan(): void {
    if (this.controller.signal.aborted || this.scanTask !== undefined) return;
    const task = this.scan().catch((error: unknown) => {
      if (!this.controller.signal.aborted) console.error("Device plugin registry scan failed", error);
    }).finally(() => { if (this.scanTask === task) this.scanTask = undefined; });
    this.scanTask = task;
  }

  private async scan(): Promise<void> {
    const found = new Map<string, string>();
    const visit = async (directory: string): Promise<void> => {
      for (const entry of await readdir(directory, { withFileTypes: true })) {
        if (entry.name.startsWith(".")) continue;
        const path = join(directory, entry.name);
        if (entry.isDirectory()) await visit(path);
        else if (entry.isSocket()) {
          try {
            const stat = await lstat(path);
            found.set(path, stat.dev + ":" + stat.ino + ":" + stat.mtimeMs);
          } catch (error) {
            if (!(error instanceof Error && "code" in error && error.code === "ENOENT")) throw error;
          }
        }
      }
    };
    await visit(this.registry);
    if (this.controller.signal.aborted) return;
    for (const [path, registration] of this.registrations) {
      if (found.get(path) === registration.signature) continue;
      this.registrations.delete(path);
      const endpoint = this.resources.get(registration.resource)?.endpoints.get(registration.endpoint);
      if (endpoint !== undefined) this.disconnect(registration.resource, endpoint);
    }
    for (const [path, signature] of this.ignored) if (found.get(path) !== signature) this.ignored.delete(path);
    for (const [path, signature] of found) {
      if (this.controller.signal.aborted) return;
      if (this.registrations.get(path)?.signature === signature || this.ignored.get(path) === signature) continue;
      try {
        const registration = await this.registerSocket(path);
        if (registration === undefined) this.ignored.set(path, signature);
        else this.registrations.set(path, { signature, ...registration });
      } catch (error) {
        if (!this.controller.signal.aborted) console.error("Device plugin registration failed for " + path, error);
      }
    }
  }

  private async registerSocket(path: string): Promise<{ resource: string; endpoint: string } | undefined> {
    const client = new registryPackage.pluginregistration.Registration(
      "unix://" + resolve(path), grpc.credentials.createInsecure()) as GrpcClient;
    let resource = "";
    let endpoint = "";
    let connected = false;
    try {
      const info = await unary(client, "GetInfo", {}, this.controller.signal);
      if (info.type !== "DevicePlugin") return undefined;
      resource = typeof info.name === "string" ? info.name : "";
      if (!extendedDeviceResource(resource) || !Array.isArray(info.supported_versions) || !info.supported_versions.includes("v1beta1")) {
        throw new Error("Invalid device plugin registration: " + resource);
      }
      endpoint = endpointPath(typeof info.endpoint === "string" && info.endpoint !== "" ? info.endpoint : path);
      await this.connect(resource, endpoint);
      connected = true;
      await unary(client, "NotifyRegistrationStatus", { plugin_registered: true }, this.controller.signal);
      return { resource, endpoint };
    } catch (error) {
      const current = connected ? this.resources.get(resource)?.endpoints.get(endpoint) : undefined;
      if (current !== undefined) this.disconnect(resource, current);
      await unary(client, "NotifyRegistrationStatus", {
        plugin_registered: false, error: error instanceof Error ? error.message : String(error),
      }, this.controller.signal).catch(() => undefined);
      throw error;
    } finally { client.close(); }
  }
}
