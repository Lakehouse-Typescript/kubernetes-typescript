import { readFile } from "node:fs/promises";
import { isAbsolute, join, resolve } from "node:path";
import { record, records } from "../api/json.js";
import type { KubernetesObject } from "../api/types.js";
import { parseQuantityRatio } from "../scheduler/quantities.js";
import { DevicePluginConnections, extendedDeviceResource, type PluginDevice } from "./device-plugin.js";
import type { MemoryPlan } from "./memory-manager.js";
import { checkpointDigest, writeResourceCheckpoint } from "./resource-checkpoint.js";
import type { ResourceStatus } from "./resource-health.js";
import { numaMasks, type TopologyHint, type TopologyManager } from "./topology-manager.js";
import type { Device } from "../runtime/generated/runtime/v1/Device.js";
import type { Mount } from "../runtime/generated/runtime/v1/Mount.js";

type JsonRecord = Record<string, unknown>;
type Requests = Map<string, number>;

interface DeviceArtifacts {
  envs: Record<string, string>;
  mounts: Array<{ container_path: string; host_path: string; readonly: boolean }>;
  devices: Array<{ container_path: string; host_path: string; permissions: string }>;
  annotations: Record<string, string>;
  cdiDevices: string[];
}

interface DeviceAllocation {
  ids: string[];
  topology: Record<string, number[]>;
  artifacts: DeviceArtifacts;
}

type ContainerAllocations = Map<string, Map<string, DeviceAllocation>>;
type Allocations = Map<string, ContainerAllocations>;

export interface DeviceRunOptions {
  envs: Record<string, string>;
  mounts: Mount[];
  devices: Device[];
  annotations: Record<string, string>;
  cdiDevices: string[];
}

export interface NodeResourceDevice {
  resource_name: string;
  device_ids: string[];
  topology?: { nodes: Array<{ ID: number }> };
}

function reportDevice(resource: string, id: string, nodes: readonly number[]): NodeResourceDevice[] {
  if (nodes.length === 0) return [{ resource_name: resource, device_ids: [id] }];
  return nodes.map((ID) => ({ resource_name: resource, device_ids: [id], topology: { nodes: [{ ID }] } }));
}

function strings(value: unknown): Record<string, string> {
  const result: Record<string, string> = Object.create(null) as Record<string, string>;
  for (const [key, entry] of Object.entries(record(value) ?? {})) {
    if (typeof entry !== "string" || key === "" || key.includes("\0") || entry.includes("\0")) {
      throw new Error("Invalid device plugin string map");
    }
    result[key] = entry;
  }
  return result;
}

function artifacts(value: unknown, saved = false): DeviceArtifacts {
  const data = record(value);
  if (data === undefined) throw new Error("Invalid device plugin allocation response");
  const mounts = records(data.mounts).map((mount) => {
    const container = mount.container_path;
    const host = mount.host_path;
    if (typeof container !== "string" || typeof host !== "string" || !isAbsolute(container) || !isAbsolute(host)) {
      throw new Error("Invalid device plugin mount");
    }
    return { container_path: container, host_path: host, readonly: mount.read_only === true || mount.readonly === true };
  });
  const devices = records(data.devices).map((device) => {
    const container = device.container_path;
    const host = device.host_path;
    const permissions = device.permissions;
    if (typeof container !== "string" || typeof host !== "string" || !isAbsolute(container) || !isAbsolute(host) ||
      typeof permissions !== "string" || !/^[rwm]+$/.test(permissions)) throw new Error("Invalid device plugin device");
    return { container_path: container, host_path: host, permissions };
  });
  const rawCdi = saved ? data.cdiDevices : records(data.cdi_devices).map((entry) => entry.name);
  const cdiDevices = Array.isArray(rawCdi) ? rawCdi.map((name: unknown) => {
    if (typeof name !== "string" || name === "") throw new Error("Invalid CDI device name");
    return name;
  }) : [];
  return { envs: strings(data.envs), mounts, devices, annotations: strings(data.annotations), cdiDevices };
}

function requestCount(value: unknown): number {
  const ratio = parseQuantityRatio(value);
  if (ratio === undefined || ratio.numerator % ratio.denominator !== 0n) throw new Error("Invalid device resource quantity");
  const count = Number(ratio.numerator / ratio.denominator);
  if (!Number.isSafeInteger(count) || count < 0) throw new Error("Device resource quantity is out of range");
  return count;
}

function addRequests(target: Requests, source: Requests): void {
  for (const [name, count] of source) target.set(name, (target.get(name) ?? 0) + count);
}

function maxRequests(target: Requests, source: Requests): void {
  for (const [name, count] of source) target.set(name, Math.max(target.get(name) ?? 0, count));
}

function allocationsFrom(value: unknown): Allocations {
  const result: Allocations = new Map();
  const used = new Map<string, Map<string, string>>();
  for (const [uid, rawContainers] of Object.entries(record(value) ?? {})) {
    const containers = record(rawContainers);
    if (containers === undefined || uid === "") throw new Error("Invalid device checkpoint Pod");
    const pod = new Map<string, Map<string, DeviceAllocation>>();
    for (const [container, rawResources] of Object.entries(containers)) {
      const resources = record(rawResources);
      if (resources === undefined || container === "") throw new Error("Invalid device checkpoint container");
      const allocations = new Map<string, DeviceAllocation>();
      for (const [name, raw] of Object.entries(resources)) {
        const entry = record(raw);
        const ids = entry?.ids;
        if (!extendedDeviceResource(name) || !Array.isArray(ids) || ids.length === 0 ||
          ids.some((id: unknown) => typeof id !== "string" || id.length === 0 || id.length > 63) ||
          new Set(ids).size !== ids.length) throw new Error("Invalid device checkpoint allocation");
        const topology: Record<string, number[]> = Object.create(null) as Record<string, number[]>;
        const rawTopology = record(entry?.topology) ?? {};
        for (const id of ids as string[]) {
          const nodes = rawTopology[id];
          if (!Array.isArray(nodes) || nodes.some((node: unknown) => typeof node !== "number" || !Number.isSafeInteger(node) || node < 0)) {
            throw new Error("Invalid device checkpoint topology");
          }
          topology[id] = nodes as number[];
          const owners = used.get(name) ?? new Map<string, string>();
          const owner = owners.get(id);
          if (owner !== undefined && owner !== uid) throw new Error("Device checkpoint assigns a device to multiple Pods");
          owners.set(id, uid);
          used.set(name, owners);
        }
        allocations.set(name, { ids: ids as string[], topology, artifacts: artifacts(entry?.artifacts, true) });
      }
      pod.set(container, allocations);
    }
    result.set(uid, pod);
  }
  return result;
}

function encodeAllocations(allocations: Allocations): object {
  return Object.fromEntries([...allocations].map(([uid, containers]) => [uid,
    Object.fromEntries([...containers].map(([name, resources]) => [name, Object.fromEntries(resources)]))]));
}

function draResources(pod: KubernetesObject, container: string): Set<string> {
  const extended = record(record(pod.status)?.extendedResourceClaimStatus);
  return new Set(records(extended?.requestMappings).filter((mapping) => mapping.containerName === container)
    .flatMap((mapping) => typeof mapping.resourceName === "string" ? [mapping.resourceName] : []));
}

function topologyFor(devices: ReadonlyMap<string, PluginDevice>, ids: readonly string[]): Record<string, number[]> {
  return Object.fromEntries(ids.map((id) => [id, [...(devices.get(id)?.nodes ?? [])]]));
}

export class DeviceManager {
  private allocations: Allocations = new Map();
  private readonly registered = new Set<string>();
  private readonly plugins: DevicePluginConnections;
  private writes: Promise<void> = Promise.resolve();

  private constructor(private readonly path: string, directory: string, registry: string,
    private readonly topology: TopologyManager, private readonly changed: () => void) {
    this.plugins = new DevicePluginConnections(directory, registry, (name) => {
      if (!this.registered.has(name)) {
        this.registered.add(name);
        void this.write(() => this.persist()).catch((error: unknown) => console.error("Device checkpoint update failed", error));
      }
      this.changed();
    });
  }

  static async create(stateDirectory: string, directory: string, registry: string, topology: TopologyManager,
    changed: () => void): Promise<DeviceManager> {
    const manager = new DeviceManager(join(stateDirectory, "device_manager_state"), resolve(directory), resolve(registry), topology, changed);
    let checkpoint: string | undefined;
    try { checkpoint = await readFile(manager.path, "utf8"); }
    catch (error) {
      if (!(error instanceof Error && "code" in error && error.code === "ENOENT")) throw error;
    }
    if (checkpoint !== undefined) {
      const envelope = record(JSON.parse(checkpoint) as unknown);
      const data = record(envelope?.data);
      if (data?.version !== 1 || !Array.isArray(data.registered) || record(data.allocations) === undefined ||
        envelope?.checksum !== checkpointDigest(data)) throw new Error("Invalid Device Manager checkpoint");
      for (const name of data.registered as unknown[]) {
        if (typeof name !== "string" || !extendedDeviceResource(name)) throw new Error("Invalid registered device resource");
        manager.registered.add(name);
      }
      manager.allocations = allocationsFrom(data.allocations);
      manager.plugins.restoreResources(manager.registered);
    }
    return manager;
  }

  start(signal: AbortSignal): Promise<void> { return this.plugins.start(signal); }
  close(): void { this.plugins.close(); }

  capacity(): { capacity: Record<string, string | null>; allocatable: Record<string, string | null> } {
    const current = this.plugins.capacity();
    const capacity: Record<string, string | null> = { ...current.capacity };
    const allocatable: Record<string, string | null> = { ...current.allocatable };
    for (const name of this.registered) {
      if (!Object.hasOwn(capacity, name)) { capacity[name] = null; allocatable[name] = null; }
    }
    return { capacity, allocatable };
  }

  containerDevices(uid: string, container: string): NodeResourceDevice[] {
    const devices: NodeResourceDevice[] = [];
    for (const [resource, allocation] of this.allocations.get(uid)?.get(container) ?? []) {
      for (const id of allocation.ids) devices.push(...reportDevice(resource, id, allocation.topology[id] ?? []));
    }
    return devices;
  }

  allocatableDevices(): NodeResourceDevice[] {
    const devices: NodeResourceDevice[] = [];
    for (const resource of this.plugins.names()) {
      for (const device of this.plugins.devices(resource).values()) {
        if (device.healthy) devices.push(...reportDevice(resource, device.id, device.nodes));
      }
    }
    return devices;
  }

  resourceStatus(uid: string, container: string): ResourceStatus[] {
    const result: ResourceStatus[] = [];
    for (const [name, allocation] of this.allocations.get(uid)?.get(container) ?? []) {
      const endpoint = this.plugins.endpoint(name);
      const resources = [...allocation.ids].sort().map((resourceID): ResourceStatus["resources"][number] => {
        const device = endpoint?.devices.get(resourceID);
        return { resourceID, health: device === undefined ? "Unknown" : device.healthy ? "Healthy" : "Unhealthy" };
      });
      result.push({ name, resources });
    }
    return result.sort((a, b) => a.name.localeCompare(b.name));
  }

  private write(work: () => Promise<void>): Promise<void> {
    const task = this.writes.then(work);
    this.writes = task.catch(() => {});
    return task;
  }

  private persist(allocations = this.allocations): Promise<void> {
    return writeResourceCheckpoint(this.path, {
      version: 1, registered: [...this.registered].sort(), allocations: encodeAllocations(allocations),
    });
  }

  plan(pod: KubernetesObject, signal?: AbortSignal): DevicePlan | undefined {
    const uid = pod.metadata.uid;
    if (uid === undefined) return undefined;
    const baseline = this.allocations;
    const known = new Set([...this.registered, ...this.plugins.names()]);
    for (const containers of baseline.values()) {
      for (const resources of containers.values()) for (const name of resources.keys()) known.add(name);
    }
    return new DevicePlan(pod, known, baseline, this.plugins, this.topology, signal, (containers) =>
      this.write(async () => {
        if (this.allocations !== baseline) throw new Error("Device Manager state changed during allocation");
        const next = new Map(baseline);
        next.set(uid, containers);
        await this.persist(next);
        this.allocations = next;
      }));
  }

  async removePod(uid: string): Promise<void> {
    await this.write(async () => {
      if (!this.allocations.has(uid)) return;
      const next = new Map(this.allocations);
      next.delete(uid);
      await this.persist(next);
      this.allocations = next;
    });
  }

  async prune(active: ReadonlySet<string>): Promise<void> {
    await this.write(async () => {
      const next = new Map([...this.allocations].filter(([uid]) => active.has(uid)));
      if (next.size === this.allocations.size) return;
      await this.persist(next);
      this.allocations = next;
    });
  }

  async preStart(uid: string, container: string, signal?: AbortSignal): Promise<void> {
    const resources = this.allocations.get(uid)?.get(container);
    if (resources === undefined) return;
    for (const [name, allocation] of resources) {
      const endpoint = this.plugins.endpoint(name);
      if (endpoint === undefined) throw new Error("Device plugin is unavailable for " + name);
      if (allocation.ids.some((id) => endpoint.devices.get(id)?.healthy !== true)) {
        throw new Error("Allocated device is unavailable for " + name);
      }
      if (endpoint.preStartRequired) await endpoint.preStart(allocation.ids, signal);
    }
  }

  options(uid: string, container: string): DeviceRunOptions {
    const result: DeviceRunOptions = { envs: {}, mounts: [], devices: [], annotations: {}, cdiDevices: [] };
    for (const allocation of this.allocations.get(uid)?.get(container)?.values() ?? []) {
      Object.assign(result.envs, allocation.artifacts.envs);
      Object.assign(result.annotations, allocation.artifacts.annotations);
      result.mounts.push(...allocation.artifacts.mounts);
      result.devices.push(...allocation.artifacts.devices);
      result.cdiDevices.push(...allocation.artifacts.cdiDevices);
    }
    result.cdiDevices = [...new Set(result.cdiDevices)];
    return result;
  }
}

export class DevicePlan {
  readonly needsAllocation: boolean;
  private readonly spec: JsonRecord;
  private readonly containers: ContainerAllocations;
  private readonly used = new Map<string, Set<string>>();
  private readonly reusable = new Map<string, Set<string>>();
  private readonly regularInit = new Set<string>();
  private dirty = false;

  constructor(pod: KubernetesObject, private readonly known: ReadonlySet<string>, allocations: Allocations,
    private readonly plugins: DevicePluginConnections, private readonly topology: TopologyManager,
    private readonly signal: AbortSignal | undefined,
    private readonly save: (containers: ContainerAllocations) => Promise<void>) {
    this.pod = pod;
    this.spec = record(pod.spec) ?? {};
    this.containers = new Map([...(allocations.get(pod.metadata.uid ?? "") ?? new Map())]
      .map(([name, resources]) => [name, new Map(resources)]));
    for (const containers of allocations.values()) {
      for (const resources of containers.values()) for (const [name, allocation] of resources) {
        const ids = this.used.get(name) ?? new Set<string>();
        for (const id of allocation.ids) ids.add(id);
        this.used.set(name, ids);
      }
    }
    for (const container of records(this.spec.initContainers)) {
      if (typeof container.name === "string" && container.restartPolicy !== "Always") this.regularInit.add(container.name);
    }
    this.needsAllocation = [...records(this.spec.initContainers), ...records(this.spec.containers)].some((container) => {
      if (typeof container.name !== "string") return false;
      const saved = this.containers.get(container.name);
      return [...this.requests(container)].some(([name, count]) => saved?.get(name)?.ids.length !== count);
    });
  }

  private readonly pod: KubernetesObject;

  private requests(container: JsonRecord): Requests {
    const result: Requests = new Map();
    const excluded = draResources(this.pod, typeof container.name === "string" ? container.name : "");
    for (const [name, value] of Object.entries(record(record(container.resources)?.limits) ?? {})) {
      if (!this.known.has(name) || excluded.has(name)) continue;
      const count = requestCount(value);
      if (count > 0) result.set(name, count);
    }
    return result;
  }

  private podRequests(): Requests {
    const sidecars: Requests = new Map();
    const peak: Requests = new Map();
    for (const container of records(this.spec.initContainers)) {
      const requested = this.requests(container);
      if (container.restartPolicy === "Always") addRequests(sidecars, requested);
      else {
        const current = new Map(sidecars);
        addRequests(current, requested);
        maxRequests(peak, current);
      }
    }
    const running = new Map(sidecars);
    for (const container of records(this.spec.containers)) addRequests(running, this.requests(container));
    maxRequests(peak, running);
    return peak;
  }

  private saved(resource: string, container?: string): DeviceAllocation | undefined {
    if (container !== undefined) return this.containers.get(container)?.get(resource);
    const ids = new Set<string>();
    const topology: Record<string, number[]> = Object.create(null) as Record<string, number[]>;
    let last: DeviceAllocation | undefined;
    for (const resources of this.containers.values()) {
      const allocation = resources.get(resource);
      if (allocation === undefined) continue;
      last = allocation;
      for (const id of allocation.ids) { ids.add(id); topology[id] = allocation.topology[id] ?? []; }
    }
    return last === undefined ? undefined : { ids: [...ids], topology, artifacts: last.artifacts };
  }

  private resourceHints(name: string, count: number, saved?: DeviceAllocation, podScope = false): readonly TopologyHint[] | undefined {
    if (this.topology.policy === "none") return undefined;
    if (saved !== undefined && saved.ids.length !== count) return [];
    const devices = this.plugins.devices(name);
    const nodesFor = (id: string): readonly number[] => devices.get(id)?.nodes ?? saved?.topology[id] ?? [];
    const all = new Set([...devices.keys(), ...(saved?.ids ?? [])]);
    const nodes = this.topology.nodeIds.filter((node) => [...all].some((id) => nodesFor(id).includes(node)));
    if (nodes.length === 0) return undefined;
    const reusable = saved === undefined && !podScope ? (this.reusable.get(name) ?? new Set<string>()) : new Set<string>();
    const available = saved === undefined ? new Set([...devices.values()].filter((device) =>
      device.healthy && !this.used.get(name)?.has(device.id)).map((device) => device.id)) : new Set(saved.ids);
    if (new Set([...available, ...reusable]).size < count) return [];
    let minimum = nodes.length;
    const possible: number[][] = [];
    numaMasks(nodes, (mask) => {
      const matches = (id: string): boolean => nodesFor(id).some((node) => mask.includes(node));
      if ([...all].filter(matches).length >= count) minimum = Math.min(minimum, mask.length);
      if ([...reusable].some((id) => nodesFor(id).length > 0 && !matches(id))) return;
      const matching = [...available].filter(matches).length + [...reusable].filter((id) => nodesFor(id).length > 0 && matches(id)).length;
      if (matching >= count) possible.push(mask);
    });
    return possible.map((mask) => ({ nodes: mask, preferred: mask.length === minimum }));
  }

  hints(container?: JsonRecord): Array<readonly TopologyHint[] | undefined> {
    const requests = container === undefined ? this.podRequests() : this.requests(container);
    const name = typeof container?.name === "string" ? container.name : undefined;
    return [...requests].map(([resource, count]) => this.resourceHints(resource, count, this.saved(resource, name), container === undefined));
  }

  private reuse(name: string, ids: readonly string[], regular: boolean): void {
    const reusable = this.reusable.get(name) ?? new Set<string>();
    for (const id of ids) {
      if (regular) reusable.add(id);
      else reusable.delete(id);
    }
    this.reusable.set(name, reusable);
  }

  private async allocate(name: string, count: number, affinity?: readonly number[]): Promise<DeviceAllocation> {
    this.signal?.throwIfAborted();
    const endpoint = this.plugins.endpoint(name);
    if (endpoint === undefined) throw new Error("Device plugin is unavailable for " + name);
    const devices = this.plugins.devices(name);
    const used = this.used.get(name) ?? new Set<string>();
    const selected = new Set<string>();
    const take = (ids: Iterable<string>): void => {
      for (const id of ids) {
        if (selected.size === count) break;
        if (devices.get(id)?.healthy === true) selected.add(id);
      }
    };
    const reusable = this.reusable.get(name) ?? new Set<string>();
    take([...reusable].sort());
    const available = [...devices.values()].filter((device) => device.healthy && !used.has(device.id)).sort((a, b) => a.id.localeCompare(b.id));
    if (selected.size + available.length < count) throw new Error("Insufficient healthy devices for " + name);
    const aligned = affinity === undefined ? [] : available.filter((device) => device.nodes.some((node) => affinity.includes(node)));
    const other = affinity === undefined ? available : available.filter((device) => device.nodes.length > 0 && !aligned.includes(device));
    const unlocated = available.filter((device) => device.nodes.length === 0);
    const preferred = async (candidates: readonly PluginDevice[]): Promise<string[]> => {
      if (!endpoint.preferredAvailable || selected.size === count) return [];
      const ids = [...new Set([...selected, ...candidates.map((device) => device.id)])];
      const allowed = new Set(ids);
      return (await endpoint.preferred(ids, [...selected], count, this.signal)).filter((id) => allowed.has(id));
    };
    if (affinity !== undefined && selected.size < count) {
      if (selected.size + aligned.length >= count) {
        const alignedIds = new Set(aligned.map((device) => device.id));
        take((await preferred(aligned)).filter((id) => alignedIds.has(id)));
        take(aligned.map((device) => device.id));
      } else {
        take(aligned.map((device) => device.id));
        take(await preferred(available));
        take(other.map((device) => device.id));
        take(unlocated.map((device) => device.id));
      }
    } else {
      take(await preferred(available));
      take(available.map((device) => device.id));
    }
    if (selected.size !== count) throw new Error("Device plugin could not satisfy " + name);
    const ids = [...selected].sort();
    const response = artifacts(await endpoint.allocate(ids, this.signal));
    for (const id of ids) used.add(id);
    this.used.set(name, used);
    return { ids, topology: topologyFor(devices, ids), artifacts: response };
  }

  async allocateContainer(container: JsonRecord, affinity?: readonly number[]): Promise<void> {
    if (typeof container.name !== "string") return;
    const name = container.name;
    const resources = this.containers.get(name) ?? new Map<string, DeviceAllocation>();
    for (const [resource, count] of this.requests(container)) {
      let allocation = resources.get(resource);
      if (allocation !== undefined && allocation.ids.length !== count) throw new Error("Device request changed for " + resource);
      if (allocation === undefined) {
        allocation = await this.allocate(resource, count, affinity);
        resources.set(resource, allocation);
        this.containers.set(name, resources);
        this.dirty = true;
      }
      this.reuse(resource, allocation.ids, this.regularInit.has(name));
    }
  }

  async allocateWithoutCpu(memory?: MemoryPlan): Promise<void> {
    const containers = [...records(this.spec.initContainers), ...records(this.spec.containers)];
    if (this.topology.scope === "pod") {
      const affinity = this.topology.merge([memory?.hints(), ...this.hints()]);
      if (memory?.podLevel) memory.allocatePod(affinity);
      for (const container of containers) {
        if (!memory?.podLevel) memory?.allocateContainer(container, affinity);
        await this.allocateContainer(container, affinity);
      }
    } else {
      for (const container of containers) {
        const affinity = this.topology.merge([memory?.hints(container), ...this.hints(container)]);
        memory?.allocateContainer(container, affinity);
        await this.allocateContainer(container, affinity);
      }
    }
  }

  async commit(): Promise<void> {
    if (this.dirty) await this.save(this.containers);
  }
}
