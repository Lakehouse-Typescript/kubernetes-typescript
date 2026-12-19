import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { record, records } from "../api/json.js";
import { getPodQosClass, type PodQosOptions } from "../api/pod-qos.js";
import type { KubernetesObject } from "../api/types.js";
import { parseQuantityRatio } from "../scheduler/quantities.js";
import { CpuTopology, formatCpuSet, parseCpuSet, type CpuPolicyOptions } from "./cpu-topology.js";
import type { TopologyManager } from "./topology-manager.js";
import type { MemoryPlan } from "./memory-manager.js";
import type { DevicePlan } from "./device-manager.js";
import { checkpointDigest, writeResourceCheckpoint } from "./resource-checkpoint.js";

export interface CpuManagerConfiguration {
  policy?: "none" | "static";
  policyOptions?: Record<string, string>;
  reconcilePeriodMs?: number;
  reservedSystemCpus?: string;
  alphaOptions?: boolean;
  betaOptions?: boolean;
  podLevelResourceManagers?: boolean;
  disableQuotaWithExclusiveCpus?: boolean;
}

interface CheckpointData {
  version: 1;
  policy: "static";
  online: string;
  reserved: string;
  strict: boolean;
  entries: Record<string, Record<string, string>>;
  podPools: Record<string, string>;
}

const optionNames = new Map<string, keyof CpuPolicyOptions>([
  ["full-pcpus-only", "fullPhysicalCpusOnly"],
  ["distribute-cpus-across-numa", "distributeAcrossNuma"],
  ["align-by-socket", "alignBySocket"],
  ["distribute-cpus-across-cores", "distributeAcrossCores"],
  ["strict-cpu-reservation", "strictReservation"],
  ["prefer-align-cpus-by-uncorecache", "preferUncoreCache"],
]);
const alphaOptions = new Set(["align-by-socket", "distribute-cpus-across-cores"]);
const betaOptions = new Set(["distribute-cpus-across-numa"]);

export class CpuManagerAdmissionError extends Error {
  readonly reason: string;
  constructor(message: string) {
    super(message);
    this.name = "CpuManagerAdmissionError";
    this.reason = message.startsWith("SMT Alignment Error") ? "SMTAlignmentError" : "UnexpectedAdmissionError";
  }
}

function policyOptions(config: CpuManagerConfiguration): CpuPolicyOptions {
  const result: CpuPolicyOptions = {
    fullPhysicalCpusOnly: false, distributeAcrossNuma: false, alignBySocket: false,
    distributeAcrossCores: false, strictReservation: false, preferUncoreCache: false,
  };
  for (const [name, value] of Object.entries(config.policyOptions ?? {})) {
    const option = optionNames.get(name);
    if (option === undefined || (alphaOptions.has(name) && !config.alphaOptions) ||
      (betaOptions.has(name) && config.betaOptions === false)) throw new Error("CPU Manager option is unavailable: " + name);
    if (["1", "t", "T", "TRUE", "true", "True"].includes(value)) result[option] = true;
    else if (["0", "f", "F", "FALSE", "false", "False"].includes(value)) result[option] = false;
    else throw new Error("CPU Manager option must be a boolean: " + name);
  }
  if ((result.fullPhysicalCpusOnly && result.distributeAcrossCores) ||
    (result.distributeAcrossNuma && result.distributeAcrossCores) ||
    (result.preferUncoreCache && (result.distributeAcrossCores || result.distributeAcrossNuma))) {
    throw new Error("CPU Manager policy options conflict");
  }
  return result;
}

function exclusiveCpuCount(container: Record<string, unknown>, requireGuaranteed: boolean): number {
  const resources = record(container.resources) ?? {};
  const requests = record(resources.requests) ?? {};
  const limits = record(resources.limits) ?? {};
  const cpu = parseQuantityRatio(requests.cpu);
  if (cpu === undefined || cpu.numerator <= 0n || cpu.numerator % cpu.denominator !== 0n) return 0;
  if (requireGuaranteed) {
    for (const name of ["cpu", "memory"]) {
      const request = parseQuantityRatio(requests[name]);
      const limit = parseQuantityRatio(limits[name]);
      if (request === undefined || limit === undefined || request.numerator === 0n ||
        request.numerator * limit.denominator !== limit.numerator * request.denominator) return 0;
    }
  }
  const count = Number(cpu.numerator / cpu.denominator);
  if (!Number.isSafeInteger(count)) throw new Error("CPU request is too large");
  return count;
}

function podExclusiveCpuCount(spec: Record<string, unknown>): number {
  let sidecars = 0;
  let initPeak = 0;
  for (const container of records(spec.initContainers)) {
    const count = exclusiveCpuCount(container, false);
    if (container.restartPolicy === "Always") sidecars += count;
    else initPeak = Math.max(initPeak, sidecars + count);
  }
  const applications = records(spec.containers).reduce((sum, container) => sum + exclusiveCpuCount(container, false), 0);
  return Math.max(initPeak, sidecars + applications);
}

export class CpuManager {
  private entries = new Map<string, Map<string, Set<number>>>();
  private podPools = new Map<string, Set<number>>();
  private operations: Promise<void> = Promise.resolve();

  private constructor(
    private readonly topology: CpuTopology,
    private readonly reserved: Set<number>,
    private readonly options: CpuPolicyOptions,
    private readonly statePath: string,
    private readonly config: CpuManagerConfiguration,
    private readonly qosOptions: PodQosOptions,
    private readonly topologyManager: TopologyManager,
  ) {}

  static async create(config: CpuManagerConfiguration, reservedMilli: bigint, stateDirectory: string,
    qosOptions: PodQosOptions, topologyManager: TopologyManager): Promise<CpuManager | undefined> {
    const policy = config.policy ?? "none";
    const options = policyOptions(config);
    const explicit = parseCpuSet(config.reservedSystemCpus ?? "");
    if (explicit.size > 0) {
      const online = parseCpuSet(await readFile("/sys/devices/system/cpu/online", "utf8"));
      for (const cpu of explicit) if (!online.has(cpu)) throw new Error("Reserved CPU is not online: " + cpu);
    }
    const statePath = join(stateDirectory, "cpu_manager_state");
    let checkpoint: string | undefined;
    try { checkpoint = await readFile(statePath, "utf8"); }
    catch (error) {
      if (!(error instanceof Error && "code" in error && error.code === "ENOENT")) throw error;
    }
    if (policy === "none") {
      if (Object.keys(config.policyOptions ?? {}).length > 0) throw new Error("CPU Manager none policy accepts no options");
      if (checkpoint !== undefined) throw new Error("CPU Manager policy differs from the checkpoint; drain the node and archive the checkpoint");
      return undefined;
    }
    const topology = await CpuTopology.discover();
    const count = explicit.size > 0 ? explicit.size : Number((reservedMilli + 999n) / 1000n);
    if (!Number.isSafeInteger(count) || count < 1 || count > topology.cpus.size) {
      throw new Error("CPU Manager static policy requires a valid nonzero CPU reservation");
    }
    for (const cpu of explicit) if (!topology.cpus.has(cpu)) throw new Error("Reserved CPU is not online: " + cpu);
    if (options.alignBySocket) {
      if (topologyManager.policy === "single-numa-node") {
        throw new Error("align-by-socket is incompatible with the single-numa-node Topology Manager policy");
      }
      const cpus = [...topology.cpus.values()];
      if (new Set(cpus.map((cpu) => cpu.socket)).size > new Set(cpus.map((cpu) => cpu.numa)).size) {
        throw new Error("align-by-socket requires at least as many NUMA nodes as sockets");
      }
    }
    const reserved = explicit.size > 0 ? explicit : topology.take(new Set(topology.cpus.keys()), count,
      { ...options, fullPhysicalCpusOnly: false, distributeAcrossNuma: false });
    const manager = new CpuManager(topology, reserved, options, statePath, config, qosOptions, topologyManager);
    if (checkpoint !== undefined) manager.restore(checkpoint);
    else await manager.persist(manager.entries);
    return manager;
  }

  private restore(checkpoint: string): void {
    const envelope = record(JSON.parse(checkpoint) as unknown);
    const data = record(envelope?.data);
    if (data === undefined || data.version !== 1 || data.policy !== "static" ||
      typeof data.online !== "string" || typeof data.reserved !== "string" ||
      typeof data.strict !== "boolean" || record(data.entries) === undefined || record(data.podPools) === undefined ||
      envelope?.checksum !== checkpointDigest(data)) {
      throw new Error("CPU Manager checkpoint is invalid; drain the node and archive the checkpoint");
    }
    if (data.online !== formatCpuSet(this.topology.cpus.keys()) || data.reserved !== formatCpuSet(this.reserved) ||
      data.strict !== this.options.strictReservation) {
      throw new Error("CPU Manager topology or reservation differs from the checkpoint; drain the node and archive the checkpoint");
    }
    const entries = new Map<string, Map<string, Set<number>>>();
    const pools = new Map<string, Set<number>>();
    const assigned = new Set<number>();
    for (const [uid, containers] of Object.entries(record(data.entries) ?? {})) {
      const values = record(containers);
      if (values === undefined) throw new Error("Invalid CPU Manager checkpoint entries");
      const pod = new Map<string, Set<number>>();
      const podCpus = new Set<number>();
      const poolValue = record(data.podPools)?.[uid];
      if (poolValue !== undefined) {
        if (typeof poolValue !== "string") throw new Error("Invalid CPU Manager checkpoint Pod pool");
        const pool = parseCpuSet(poolValue);
        if (pool.size === 0) throw new Error("Empty CPU Manager checkpoint Pod pool");
        for (const cpu of pool) {
          if (!this.topology.cpus.has(cpu) || this.reserved.has(cpu) || assigned.has(cpu)) {
            throw new Error("CPU Manager checkpoint has conflicting Pod pools");
          }
          podCpus.add(cpu);
        }
        pools.set(uid, pool);
      }
      for (const [name, value] of Object.entries(values)) {
        if (typeof value !== "string") throw new Error("Invalid CPU Manager checkpoint CPU set");
        const cpus = parseCpuSet(value);
        if (cpus.size === 0) throw new Error("Empty CPU Manager checkpoint CPU set");
        for (const cpu of cpus) {
          if (!this.topology.cpus.has(cpu) || this.reserved.has(cpu) || assigned.has(cpu) ||
            (pools.has(uid) && !pools.get(uid)?.has(cpu))) {
            throw new Error("CPU Manager checkpoint has conflicting CPU assignments");
          }
          podCpus.add(cpu);
        }
        pod.set(name, cpus);
      }
      for (const cpu of podCpus) assigned.add(cpu);
      entries.set(uid, pod);
    }
    for (const uid of Object.keys(record(data.podPools) ?? {})) {
      if (!entries.has(uid)) throw new Error("CPU Manager checkpoint has an orphaned Pod pool");
    }
    this.entries = entries;
    this.podPools = pools;
  }

  private async persist(entries: Map<string, Map<string, Set<number>>>, pools = this.podPools): Promise<void> {
    const data: CheckpointData = {
      version: 1, policy: "static", online: formatCpuSet(this.topology.cpus.keys()),
      reserved: formatCpuSet(this.reserved), strict: this.options.strictReservation,
      entries: Object.fromEntries([...entries].map(([uid, containers]) =>
        [uid, Object.fromEntries([...containers].map(([name, cpus]) => [name, formatCpuSet(cpus)]))])),
      podPools: Object.fromEntries([...pools].map(([uid, cpus]) => [uid, formatCpuSet(cpus)])),
    };
    await writeResourceCheckpoint(this.statePath, data);
  }

  private exclusive(work: () => Promise<void>): Promise<void> {
    const task = this.operations.then(work);
    this.operations = task.catch(() => {});
    return task;
  }

  private assigned(): Set<number> {
    const result = new Set<number>();
    for (const pool of this.podPools.values()) for (const cpu of pool) result.add(cpu);
    for (const pod of this.entries.values()) for (const cpus of pod.values()) for (const cpu of cpus) result.add(cpu);
    return result;
  }

  private take(available: ReadonlySet<number>, count: number, affinity?: readonly number[]): Set<number> {
    try {
      if (affinity === undefined || count === 0) return this.topology.take(available, count, this.options);
      const sockets = new Set([...this.topology.cpus.values()]
        .filter((cpu) => affinity.includes(cpu.numa)).map((cpu) => cpu.socket));
      const aligned = new Set([...available].filter((id) => {
        const cpu = this.topology.cpus.get(id);
        return cpu !== undefined && (this.options.alignBySocket ? sockets.has(cpu.socket) : affinity.includes(cpu.numa));
      }));
      const unit = this.options.fullPhysicalCpusOnly ? this.topology.cpusPerCore : 1;
      if (this.options.fullPhysicalCpusOnly) {
        const incomplete = new Set([...this.topology.cpus.values()].filter((cpu) => !aligned.has(cpu.id)).map((cpu) => cpu.core));
        for (const id of aligned) if (incomplete.has(this.topology.cpus.get(id)?.core ?? "")) aligned.delete(id);
      }
      const alignedCount = Math.floor(Math.min(count, aligned.size) / unit) * unit;
      const result = this.topology.take(aligned, alignedCount, this.options);
      const remaining = new Set([...available].filter((id) => !result.has(id)));
      for (const id of this.topology.take(remaining, count - result.size, this.options)) result.add(id);
      return result;
    }
    catch (error) { throw new CpuManagerAdmissionError(error instanceof Error ? error.message : String(error)); }
  }

  ensurePod(pod: KubernetesObject, memory?: MemoryPlan, devices?: DevicePlan): Promise<void> {
    return this.exclusive(async () => {
      const uid = pod.metadata.uid;
      if (uid === undefined || getPodQosClass(pod, this.qosOptions) !== "Guaranteed") return;
      const spec = record(pod.spec) ?? {};
      const resources = record(spec.resources);
      const podLevel = this.qosOptions.podLevelResources !== false && resources !== undefined &&
        [resources.requests, resources.limits].some((value) => Object.keys(record(value) ?? {})
          .some((name) => name === "cpu" || name === "memory" || name.startsWith("hugepages-")));
      if (podLevel && !this.config.podLevelResourceManagers) {
        await devices?.allocateWithoutCpu(memory);
        return;
      }
      const existing = this.entries.get(uid);
      if (existing !== undefined) {
        if (memory?.needsAllocation !== true && devices?.needsAllocation !== true) return;
        const containers = [...records(spec.initContainers), ...records(spec.containers)];
        const hintFor = (cpus: ReadonlySet<number>) => this.topologyManager.cpuHints(
          this.topology.cpus, cpus, new Set(), cpus.size, this.options.alignBySocket);
        if (this.topologyManager.scope === "pod") {
          const cpus = this.podPools.get(uid) ?? new Set([...existing.values()].flatMap((value) => [...value]));
          const affinity = this.topologyManager.merge([hintFor(cpus), memory?.hints(), ...(devices?.hints() ?? [])]);
          if (podLevel) memory?.allocatePod(affinity);
          for (const container of containers) {
            if (!podLevel) memory?.allocateContainer(container, affinity);
            await devices?.allocateContainer(container, affinity);
          }
        } else {
          for (const container of containers) {
            const cpus = typeof container.name === "string" ? existing.get(container.name) : undefined;
            const affinity = this.topologyManager.merge([cpus === undefined ? undefined : hintFor(cpus),
              memory?.hints(container), ...(devices?.hints(container) ?? [])]);
            memory?.allocateContainer(container, affinity);
            await devices?.allocateContainer(container, affinity);
          }
        }
        return;
      }
      const unavailable = this.assigned();
      const free = new Set([...this.topology.cpus.keys()].filter((cpu) => !this.reserved.has(cpu) && !unavailable.has(cpu)));
      const reusable = new Set<number>();
      const assignments = new Map<string, Set<number>>();
      const podAffinity = this.topologyManager.scope === "pod" ? this.topologyManager.merge([
        this.topologyManager.cpuHints(this.topology.cpus, free, reusable,
          podLevel ? exclusiveCpuCount({ resources }, false) : podExclusiveCpuCount(spec), this.options.alignBySocket),
        memory?.hints(),
        ...(devices?.hints() ?? []),
      ]) : undefined;
      if (podLevel && this.topologyManager.scope === "pod") {
        memory?.allocatePod(podAffinity);
        for (const container of [...records(spec.initContainers), ...records(spec.containers)]) {
          await devices?.allocateContainer(container, podAffinity);
        }
        const count = exclusiveCpuCount({ resources }, false);
        if (count === 0) return;
        const pool = this.take(free, count, podAffinity);
        if (this.options.strictReservation && pool.size === free.size) {
          throw new CpuManagerAdmissionError("CPU Manager shared CPU pool would be empty");
        }
        const remaining = new Set(pool);
        const sharedContainers: string[] = [];
        for (const container of records(spec.initContainers)) {
          const name = container.name;
          if (typeof name !== "string") continue;
          const count = exclusiveCpuCount(container, true);
          if (count > 0) {
            const cpus = this.take(remaining, count);
            assignments.set(name, cpus);
            if (container.restartPolicy === "Always") for (const cpu of cpus) remaining.delete(cpu);
          } else if (container.restartPolicy !== "Always") {
            if (remaining.size === 0) throw new CpuManagerAdmissionError("Pod has no CPUs for a shared init container");
            assignments.set(name, new Set(remaining));
          } else sharedContainers.push(name);
        }
        for (const container of records(spec.containers)) {
          const name = container.name;
          if (typeof name !== "string") continue;
          const count = exclusiveCpuCount(container, true);
          if (count === 0) { sharedContainers.push(name); continue; }
          const cpus = this.take(remaining, count);
          assignments.set(name, cpus);
          for (const cpu of cpus) remaining.delete(cpu);
        }
        if (sharedContainers.length > 0 && remaining.size === 0) throw new CpuManagerAdmissionError("Pod has no CPUs for shared containers");
        for (const name of sharedContainers) assignments.set(name, new Set(remaining));
        if (assignments.size === 0) return;
        const next = new Map(this.entries);
        const pools = new Map(this.podPools);
        next.set(uid, assignments);
        pools.set(uid, pool);
        await this.persist(next, pools);
        this.entries = next;
        this.podPools = pools;
        return;
      }
      const allocate = async (container: Record<string, unknown>, reusableAfter: boolean): Promise<void> => {
        const name = container.name;
        if (typeof name !== "string") return;
        const count = exclusiveCpuCount(container, podLevel);
        const affinity = this.topologyManager.scope === "pod" ? podAffinity : this.topologyManager.merge([
          this.topologyManager.cpuHints(this.topology.cpus, free, reusable, count, this.options.alignBySocket),
          memory?.hints(container),
          ...(devices?.hints(container) ?? []),
        ]);
        memory?.allocateContainer(container, affinity);
        await devices?.allocateContainer(container, affinity);
        if (count === 0) return;
        const candidates = new Set([...free, ...reusable]);
        const cpus = this.take(candidates, count, affinity);
        assignments.set(name, cpus);
        for (const cpu of cpus) {
          free.delete(cpu);
          if (reusableAfter) reusable.add(cpu);
          else reusable.delete(cpu);
        }
      };
      for (const container of records(spec.initContainers)) await allocate(container, container.restartPolicy !== "Always");
      for (const container of records(spec.containers)) await allocate(container, false);
      if (assignments.size === 0) return;
      if (this.options.strictReservation && free.size === 0) throw new CpuManagerAdmissionError("CPU Manager shared CPU pool would be empty");
      const next = new Map(this.entries);
      next.set(uid, assignments);
      await this.persist(next);
      this.entries = next;
    });
  }

  affinity(uid: string, container: string): string {
    const assigned = this.entries.get(uid)?.get(container);
    if (assigned !== undefined) return formatCpuSet(assigned);
    const used = this.assigned();
    const shared = [...this.topology.cpus.keys()].filter((cpu) => !used.has(cpu) &&
      (!this.options.strictReservation || !this.reserved.has(cpu)));
    if (shared.length === 0) throw new CpuManagerAdmissionError("CPU Manager shared CPU pool is empty");
    return formatCpuSet(shared);
  }

  exclusiveCpus(pod: KubernetesObject, container: string): number[] {
    const uid = pod.metadata.uid;
    if (uid === undefined || !this.hasExclusiveContainer(pod, container)) return [];
    return [...(this.entries.get(uid)?.get(container) ?? [])].sort((a, b) => a - b);
  }

  podCpus(uid: string): number[] {
    return [...(this.podPools.get(uid) ?? [])].sort((a, b) => a - b);
  }

  allocatableCpus(): number[] {
    return [...this.topology.cpus.keys()].filter((cpu) => !this.reserved.has(cpu)).sort((a, b) => a - b);
  }

  hasExclusiveContainer(pod: KubernetesObject, name: string): boolean {
    const uid = pod.metadata.uid;
    if (uid === undefined || !this.entries.get(uid)?.has(name)) return false;
    if (!this.podPools.has(uid)) return true;
    const spec = record(pod.spec) ?? {};
    const container = [...records(spec.initContainers), ...records(spec.containers)].find((item) => item.name === name);
    return container !== undefined && exclusiveCpuCount(container, true) > 0;
  }

  hasExclusivePod(pod: KubernetesObject): boolean {
    const uid = pod.metadata.uid;
    if (uid === undefined || !this.entries.has(uid)) return false;
    const spec = record(pod.spec) ?? {};
    const containers = [...records(spec.initContainers), ...records(spec.containers)];
    const exclusive = (container: Record<string, unknown>): boolean =>
      typeof container.name === "string" && this.hasExclusiveContainer(pod, container.name);
    return this.podPools.has(uid) ? containers.length > 0 && containers.every(exclusive) : containers.some(exclusive);
  }

  disableContainerQuota(pod: KubernetesObject, name: string): boolean {
    return this.config.disableQuotaWithExclusiveCpus !== false && this.hasExclusiveContainer(pod, name);
  }

  disablePodQuota(pod: KubernetesObject): boolean {
    return this.config.disableQuotaWithExclusiveCpus !== false && this.hasExclusivePod(pod);
  }

  removePod(uid: string): Promise<void> {
    return this.exclusive(async () => {
      if (!this.entries.has(uid)) return;
      const next = new Map(this.entries);
      const pools = new Map(this.podPools);
      next.delete(uid);
      pools.delete(uid);
      await this.persist(next, pools);
      this.entries = next;
      this.podPools = pools;
    });
  }

  prune(active: ReadonlySet<string>): Promise<void> {
    return this.exclusive(async () => {
      const next = new Map([...this.entries].filter(([uid]) => active.has(uid)));
      if (next.size === this.entries.size) return;
      const pools = new Map([...this.podPools].filter(([uid]) => active.has(uid)));
      await this.persist(next, pools);
      this.entries = next;
      this.podPools = pools;
    });
  }
}
