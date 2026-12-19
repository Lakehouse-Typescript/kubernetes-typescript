import * as grpc from "@grpc/grpc-js";
import * as protoLoader from "@grpc/proto-loader";
import { readFile } from "node:fs/promises";
import { fileURLToPath } from "node:url";
import { record, records } from "../api/json.js";
import { checkpointDigest, writeResourceCheckpoint } from "./resource-checkpoint.js";

type HealthVersion = "v1" | "v1alpha1";
type Health = "Healthy" | "Unhealthy" | "Unknown";
type StreamMethod = (request: object) => grpc.ClientReadableStream<object>;
type HealthClient = grpc.Client & Record<string, unknown>;

interface DeviceHealth {
  poolName: string;
  deviceName: string;
  health: Health;
  message: string;
  timeoutMs: number;
  expiresAt: number;
}

interface Source {
  entries: Map<string, DeviceHealth>;
  client?: HealthClient;
  stream?: grpc.ClientReadableStream<object>;
  retry?: NodeJS.Timeout;
  closed: boolean;
}

const maxDevices = 16_384;
const defaultTimeoutMs = 30_000;
const retryMs = 5_000;
const maxTimerMs = 2_147_483_647;
const clients = new Map<HealthVersion, grpc.ServiceClientConstructor>();
for (const version of ["v1", "v1alpha1"] as const) {
  const path = fileURLToPath(new URL("../../upstream/v1.37/kubelet-dra-health/" + version + "/api.proto", import.meta.url));
  const definition = protoLoader.loadSync(path, {
    keepCase: true, longs: String, enums: String, defaults: true, arrays: true, objects: true,
  })[version + ".DRAResourceHealth"];
  if (definition === undefined) throw new Error("DRA health gRPC definition is unavailable: " + version);
  clients.set(version, grpc.makeGenericClientConstructor(definition as grpc.ServiceDefinition, version + ".DRAResourceHealth"));
}

export function healthVersion(services: readonly string[]): HealthVersion | undefined {
  return (["v1", "v1alpha1"] as const).find((version) => services.includes(version + ".DRAResourceHealth"));
}

function key(pool: string, device: string): string { return pool + "/" + device; }

function message(value: unknown): string {
  if (typeof value !== "string") return "";
  return value.length <= 1024 ? value : value.slice(0, 1021) + "...";
}

function health(value: unknown): Health {
  return value === "HEALTHY" ? "Healthy" : value === "UNHEALTHY" ? "Unhealthy" : "Unknown";
}

export class DRAHealthMonitor {
  private readonly sources = new Map<string, Map<string, Source>>();
  private readonly restored = new Map<string, Map<string, DeviceHealth>>();
  private expiration?: NodeJS.Timeout;
  private writes: Promise<void> = Promise.resolve();
  private closed = false;

  constructor(private readonly statePath: string, private readonly changed: () => void) {}

  async start(): Promise<void> {
    let contents: string;
    try { contents = await readFile(this.statePath, "utf8"); }
    catch (error) {
      if (error instanceof Error && "code" in error && error.code === "ENOENT") return;
      console.error("DRA health checkpoint could not be read", error);
      return;
    }
    try {
      const envelope = record(JSON.parse(contents) as unknown);
      const data = record(envelope?.data);
      if (data?.version !== 1 || !Array.isArray(data.drivers) || envelope?.checksum !== checkpointDigest(data)) {
        throw new Error("Invalid DRA health checkpoint");
      }
      const restored = new Map<string, Map<string, DeviceHealth>>();
      for (const item of records(data.drivers)) {
        if (typeof item.name !== "string" || item.name === "" || !Array.isArray(item.devices) || item.devices.length > maxDevices) {
          throw new Error("Invalid DRA health driver checkpoint");
        }
        const entries = new Map<string, DeviceHealth>();
        for (const device of records(item.devices)) {
          if (typeof device.poolName !== "string" || typeof device.deviceName !== "string" ||
            !["Healthy", "Unhealthy", "Unknown"].includes(String(device.health)) ||
            typeof device.expiresAt !== "number" || !Number.isSafeInteger(device.expiresAt)) {
            throw new Error("Invalid DRA health device checkpoint");
          }
          entries.set(key(device.poolName, device.deviceName), {
            poolName: device.poolName, deviceName: device.deviceName, health: device.health as Health,
            message: message(device.message), expiresAt: device.expiresAt,
            timeoutMs: typeof device.timeoutMs === "number" && Number.isSafeInteger(device.timeoutMs) && device.timeoutMs > 0
              ? device.timeoutMs : defaultTimeoutMs,
          });
        }
        restored.set(item.name, entries);
      }
      for (const [name, entries] of restored) this.restored.set(name, entries);
      this.scheduleExpiration();
    } catch (error) { console.error("DRA health checkpoint could not be restored", error); }
  }

  private selected(driver: string): Map<string, DeviceHealth> | undefined {
    const sources = this.sources.get(driver);
    return (sources === undefined ? undefined : [...sources.values()].at(-1)?.entries) ?? this.restored.get(driver);
  }

  get(driver: string, pool: string, device: string, includeMessage: boolean): { health: Health; message?: string } {
    const entry = this.selected(driver)?.get(key(pool, device));
    if (entry === undefined || entry.expiresAt <= Date.now()) return { health: "Unknown" };
    return { health: entry.health, ...(includeMessage && entry.message !== "" ? { message: entry.message } : {}) };
  }

  watch(driver: string, endpoint: string, version: HealthVersion | undefined): () => void {
    if (this.closed) return () => {};
    const byEndpoint = this.sources.get(driver) ?? new Map<string, Source>();
    const old = byEndpoint.get(endpoint);
    if (old !== undefined) this.stopSource(old);
    const source: Source = { entries: this.restored.get(driver) ?? new Map(), closed: false };
    this.restored.delete(driver);
    byEndpoint.delete(endpoint);
    byEndpoint.set(endpoint, source);
    this.sources.set(driver, byEndpoint);
    if (version !== undefined) {
      const constructor = clients.get(version);
      if (constructor === undefined) throw new Error("DRA health service is unavailable: " + version);
      source.client = new constructor(endpoint.startsWith("unix://") ? endpoint : "unix://" + endpoint,
        grpc.credentials.createInsecure()) as HealthClient;
      this.open(driver, source);
    }
    this.scheduleExpiration();
    this.changed();
    return () => {
      if (byEndpoint.get(endpoint) !== source) return;
      this.stopSource(source);
      byEndpoint.delete(endpoint);
      if (byEndpoint.size === 0) this.sources.delete(driver);
      this.save();
      this.scheduleExpiration();
      this.changed();
    };
  }

  private stopSource(source: Source): void {
    source.closed = true;
    if (source.retry !== undefined) clearTimeout(source.retry);
    const stream = source.stream;
    source.stream = undefined;
    stream?.cancel();
    source.client?.close();
  }

  private open(driver: string, source: Source): void {
    if (source.closed || source.client === undefined) return;
    const method = source.client.NodeWatchResources as StreamMethod | undefined;
    if (method === undefined) return;
    const retry = (): void => {
      if (source.closed) return;
      source.retry = setTimeout(() => { source.retry = undefined; this.open(driver, source); }, retryMs);
      source.retry.unref();
    };
    let stream: grpc.ClientReadableStream<object>;
    try { stream = method.call(source.client, {}); }
    catch (error) { console.error("DRA health stream could not start for " + driver, error); retry(); return; }
    source.stream = stream;
    stream.on("data", (response: object) => {
      if (source.closed || source.stream !== stream) return;
      this.update(source, records(record(response)?.devices));
    });
    const finish = (code?: number): void => {
      if (source.stream !== stream) return;
      source.stream = undefined;
      if (source.entries.size > 0) {
        source.entries.clear();
        this.save();
        this.scheduleExpiration();
        this.changed();
      }
      if (code !== grpc.status.UNIMPLEMENTED) retry();
    };
    stream.on("error", (error: grpc.ServiceError) => finish(error.code));
    stream.on("end", () => finish());
  }

  private update(source: Source, devices: Array<Record<string, unknown>>): void {
    const now = Date.now();
    let changed = false;
    for (const device of devices) {
      const id = record(device.device);
      const poolName = typeof id?.pool_name === "string" ? id.pool_name : "";
      const deviceName = typeof id?.device_name === "string" ? id.device_name : "";
      if (poolName === "" || deviceName === "") continue;
      const idKey = key(poolName, deviceName);
      const old = source.entries.get(idKey);
      if (old === undefined && source.entries.size >= maxDevices) continue;
      const seconds = Number(device.health_check_timeout_seconds);
      const timeout = Number.isSafeInteger(seconds) && seconds > 0 ? Math.min(seconds * 1000, Number.MAX_SAFE_INTEGER - now) : defaultTimeoutMs;
      const entry: DeviceHealth = {
        poolName, deviceName, health: health(device.health), message: message(device.message), timeoutMs: timeout, expiresAt: now + timeout,
      };
      if (old === undefined || old.expiresAt <= now || old.health !== entry.health ||
        old.message !== entry.message || old.timeoutMs !== entry.timeoutMs) changed = true;
      source.entries.set(idKey, entry);
    }
    if (changed) { this.save(); this.changed(); }
    this.scheduleExpiration();
  }

  private scheduleExpiration(): void {
    if (this.expiration !== undefined) clearTimeout(this.expiration);
    this.expiration = undefined;
    if (this.closed) return;
    let earliest = Number.MAX_SAFE_INTEGER;
    const scan = (entries: Map<string, DeviceHealth>): void => {
      for (const entry of entries.values()) earliest = Math.min(earliest, entry.expiresAt);
    };
    for (const entries of this.restored.values()) scan(entries);
    for (const byEndpoint of this.sources.values()) for (const source of byEndpoint.values()) scan(source.entries);
    if (earliest === Number.MAX_SAFE_INTEGER) return;
    this.expiration = setTimeout(() => {
      const now = Date.now();
      let changed = false;
      const expire = (entries: Map<string, DeviceHealth>): void => {
        for (const [id, entry] of entries) if (entry.expiresAt <= now) { entries.delete(id); changed = true; }
      };
      for (const entries of this.restored.values()) expire(entries);
      for (const byEndpoint of this.sources.values()) for (const source of byEndpoint.values()) expire(source.entries);
      if (changed) { this.save(); this.changed(); }
      this.scheduleExpiration();
    }, Math.min(maxTimerMs, Math.max(1, earliest - Date.now())));
    this.expiration.unref();
  }

  private save(): void {
    const names = new Set([...this.restored.keys(), ...this.sources.keys()]);
    const drivers = [...names].map((name) => ({ name, devices: [...(this.selected(name)?.values() ?? [])] }));
    const data = { version: 1, drivers };
    const task = this.writes.then(() => writeResourceCheckpoint(this.statePath, data));
    this.writes = task.catch((error: unknown) => console.error("DRA health checkpoint update failed", error));
  }

  close(): void {
    this.closed = true;
    if (this.expiration !== undefined) clearTimeout(this.expiration);
    for (const byEndpoint of this.sources.values()) for (const source of byEndpoint.values()) this.stopSource(source);
    this.sources.clear();
    this.restored.clear();
  }
}
