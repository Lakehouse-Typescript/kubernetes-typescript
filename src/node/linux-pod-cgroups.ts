import { execFile } from "node:child_process";
import { mkdir, readFile, realpath, rmdir, stat, writeFile } from "node:fs/promises";
import { basename, join } from "node:path";
import { promisify } from "node:util";
import type { PodQosClass } from "../api/pod-qos.js";
import { podCgroupParent, type CgroupDriver } from "./node-cgroups.js";
import { nodeReservedAmount, type HostCgroupReservation } from "./node-allocatable.js";

const execute = promisify(execFile);
const infinity = "18446744073709551615";
const period = 100_000n;

export interface PodCgroupResources {
  cpuRequestMilli: bigint;
  cpuLimitMilli?: bigint;
  memoryLimitBytes?: bigint;
  memoryMinBytes?: bigint;
  memoryLowBytes?: bigint;
  memoryHighBytes?: bigint;
  hugePages: ReadonlyMap<bigint, bigint>;
}

export interface PodCgroupStats {
  startTime: string;
  memory: { time: string; availableBytes: bigint; usageBytes: bigint; workingSetBytes: bigint;
    rssBytes?: bigint; pageFaults?: bigint; majorPageFaults?: bigint };
  cpu?: { time: string; usageCoreNanoSeconds: bigint; usageNanoCores?: bigint };
}

interface NodeCgroupResources {
  cpuMilli: bigint;
  memoryBytes: bigint;
  podPidsLimit: number;
  pidsLimit?: bigint;
}

interface CgroupMounts {
  unified?: string;
  legacy: Map<string, string>;
}

function unescapeMount(value: string): string {
  return value.replace(/\\([0-7]{3})/g, (_, octal: string) => String.fromCharCode(parseInt(octal, 8)));
}

async function cgroupMounts(): Promise<CgroupMounts> {
  const mounts: CgroupMounts = { legacy: new Map() };
  for (const line of (await readFile("/proc/self/mountinfo", "utf8")).split("\n")) {
    const [before, after] = line.split(" - ");
    const mount = before?.split(" ")[4];
    const [type, , options] = after?.split(" ") ?? [];
    if (mount === undefined) continue;
    if (type === "cgroup2") mounts.unified = unescapeMount(mount);
    if (type === "cgroup" && options !== undefined) {
      for (const controller of options.split(",")) {
        if (["cpu", "cpuacct", "memory", "pids", "hugetlb", "cpuset"].includes(controller)) mounts.legacy.set(controller, unescapeMount(mount));
      }
    }
  }
  if (mounts.unified !== undefined && mounts.legacy.has("cpu") && mounts.legacy.has("memory")) {
    const controllers = new Set((await readFile(join(mounts.unified, "cgroup.controllers"), "utf8")).trim().split(/\s+/));
    if (!controllers.has("cpu") || !controllers.has("memory")) mounts.unified = undefined;
  }
  if (mounts.unified === undefined && (!mounts.legacy.has("cpu") || !mounts.legacy.has("memory"))) {
    throw new Error("CPU and memory cgroup mounts are required");
  }
  return mounts;
}

function cpuShares(milli: bigint): bigint {
  const shares = milli * 1024n / 1000n;
  return shares < 2n ? 2n : shares > 262_144n ? 262_144n : shares;
}

function cpuWeight(shares: bigint): bigint {
  return 1n + (shares - 2n) * 9999n / 262_142n;
}

function cpuQuota(milli: bigint | undefined): string {
  if (milli === undefined || milli === 0n) return "max";
  const quota = milli * period / 1000n;
  return (quota < 1000n ? 1000n : quota).toString();
}

function hugePageFileSize(bytes: bigint): string {
  for (const [unit, suffix] of [[1n << 30n, "GB"], [1n << 20n, "MB"], [1n << 10n, "KB"]] as const) {
    if (bytes >= unit && bytes % unit === 0n) return `${bytes / unit}${suffix}`;
  }
  throw new Error(`invalid huge page size ${bytes}`);
}

function hostCgroupPath(driver: CgroupDriver, value: string): string {
  const parts = value.trim().split("/").filter(Boolean);
  if (parts.length === 0 || parts.some((part) => part === "." || part === ".." || !/^[A-Za-z0-9_.:@-]+$/.test(part))) {
    throw new Error(`Invalid reserved cgroup ${value}`);
  }
  if (driver === "cgroupfs") return `/${parts.join("/")}`;
  const last = parts.at(-1) ?? "";
  const unit = last.endsWith(".slice") ? last : `${last}.slice`;
  const stem = unit.slice(0, -".slice".length);
  const tiers = stem.split("-");
  if (tiers.some((tier) => tier === "")) throw new Error(`Invalid reserved slice ${value}`);
  const path = tiers.map((_, index) => `/${tiers.slice(0, index + 1).join("-")}.slice`).join("");
  if (parts.length > 1 && `/${parts.join("/")}` !== path) throw new Error(`Invalid reserved slice path ${value}`);
  return path;
}

function fingerprint(qos: PodQosClass, resources: PodCgroupResources): string {
  return [qos, resources.cpuRequestMilli, resources.cpuLimitMilli ?? "max", resources.memoryLimitBytes ?? "max",
    resources.memoryMinBytes ?? 0n, resources.memoryLowBytes ?? 0n, resources.memoryHighBytes ?? "max",
    ...[...resources.hugePages].sort(([a], [b]) => a < b ? -1 : a > b ? 1 : 0).map(([size, limit]) => `${size}:${limit}`)].join("/");
}

export function expandedPodCgroupResources(before: PodCgroupResources, after: PodCgroupResources): PodCgroupResources {
  const max = (a: bigint | undefined, b: bigint | undefined): bigint | undefined =>
    a === undefined || b === undefined ? undefined : a > b ? a : b;
  const hugePages = new Map(before.hugePages);
  for (const [size, limit] of after.hugePages) if (limit > (hugePages.get(size) ?? 0n)) hugePages.set(size, limit);
  return {
    cpuRequestMilli: before.cpuRequestMilli > after.cpuRequestMilli ? before.cpuRequestMilli : after.cpuRequestMilli,
    cpuLimitMilli: max(before.cpuLimitMilli, after.cpuLimitMilli),
    memoryLimitBytes: max(before.memoryLimitBytes, after.memoryLimitBytes),
    memoryMinBytes: (before.memoryMinBytes ?? 0n) > (after.memoryMinBytes ?? 0n) ? before.memoryMinBytes : after.memoryMinBytes,
    memoryLowBytes: (before.memoryLowBytes ?? 0n) > (after.memoryLowBytes ?? 0n) ? before.memoryLowBytes : after.memoryLowBytes,
    memoryHighBytes: max(before.memoryHighBytes, after.memoryHighBytes),
    hugePages,
  };
}

export class LinuxPodCgroups {
  private readonly pods = new Map<string, { qos: PodQosClass; resources: PodCgroupResources; fingerprint: string }>();
  private operations = Promise.resolve();
  private burstableShares = 2n;
  private readonly createdAt = new Date().toISOString();
  private lastCpuSample?: { observedAt: number; usageCoreNanoSeconds: bigint };
  private tieredMemory = false;
  private memoryProtection?: string;

  private constructor(
    private readonly driver: CgroupDriver,
    private readonly mounts: CgroupMounts,
    private readonly node: NodeCgroupResources,
  ) {}

  static async create(driver: CgroupDriver, node: NodeCgroupResources, signal: AbortSignal): Promise<LinuxPodCgroups> {
    const manager = new LinuxPodCgroups(driver, await cgroupMounts(), node);
    const root = driver === "systemd" ? "/kubepods.slice" : "/kubepods";
    await manager.ensureGroup(root, {
      cpuRequestMilli: node.cpuMilli,
      memoryLimitBytes: node.memoryBytes,
      hugePages: new Map(),
    }, node.pidsLimit, signal);
    for (const tier of ["burstable", "besteffort"]) {
      const group = driver === "systemd" ? `${root}/kubepods-${tier}.slice` : `${root}/${tier}`;
      await manager.ensureGroup(group, { cpuRequestMilli: 0n, hugePages: new Map() }, undefined, signal);
    }
    return manager;
  }

  get unified(): boolean { return this.mounts.unified !== undefined; }

  async configureMemoryQoS(tiered: boolean, signal?: AbortSignal): Promise<void> {
    if (!this.unified) return;
    this.tieredMemory = tiered;
    await this.updateMemoryProtection(signal);
  }

  async podStats(): Promise<PodCgroupStats | undefined> {
    const root = this.driver === "systemd" ? "/kubepods.slice" : "/kubepods";
    const unified = this.mounts.unified !== undefined;
    const memoryMount = this.mounts.unified ?? this.mounts.legacy.get("memory");
    const cpuMount = this.mounts.unified ?? this.mounts.legacy.get("cpuacct");
    if (memoryMount === undefined) return undefined;
    const fields = (contents: string): Map<string, bigint> => new Map(contents.split("\n").flatMap((line) => {
      const match = /^(\w+)\s+(\d+)\s*$/.exec(line);
      return match?.[1] === undefined || match[2] === undefined ? [] : [[match[1], BigInt(match[2])] as const];
    }));
    const readCpu = async (): Promise<bigint | undefined> => {
      if (cpuMount === undefined) return undefined;
      try {
        const value = await readFile(join(cpuMount, root, unified ? "cpu.stat" : "cpuacct.usage"), "utf8");
        const count = unified ? fields(value).get("usage_usec") : /^\d+$/.test(value.trim()) ? BigInt(value.trim()) : undefined;
        return count === undefined ? undefined : unified ? count * 1000n : count;
      } catch {
        return undefined;
      }
    };
    try {
      const [usage, memoryStat, cpu] = await Promise.all([
        readFile(join(memoryMount, root, unified ? "memory.current" : "memory.usage_in_bytes"), "utf8"),
        readFile(join(memoryMount, root, "memory.stat"), "utf8"),
        readCpu(),
      ]);
      if (!/^\d+$/.test(usage.trim())) return undefined;
      const stats = fields(memoryStat);
      const usageBytes = BigInt(usage.trim());
      const inactiveFile = stats.get(unified ? "inactive_file" : "total_inactive_file") ?? 0n;
      const workingSetBytes = usageBytes > inactiveFile ? usageBytes - inactiveFile : 0n;
      const availableBytes = this.node.memoryBytes > workingSetBytes ? this.node.memoryBytes - workingSetBytes : 0n;
      const observedAt = Date.now();
      const time = new Date(observedAt).toISOString();
      const rssBytes = stats.get(unified ? "anon" : "total_rss");
      const pageFaults = stats.get(unified ? "pgfault" : "total_pgfault");
      const majorPageFaults = stats.get(unified ? "pgmajfault" : "total_pgmajfault");
      let cpuStats: PodCgroupStats["cpu"];
      if (cpu !== undefined) {
        const previous = this.lastCpuSample;
        const usageNanoCores = previous === undefined || observedAt <= previous.observedAt || cpu < previous.usageCoreNanoSeconds
          ? undefined : (cpu - previous.usageCoreNanoSeconds) * 1000n / BigInt(observedAt - previous.observedAt);
        this.lastCpuSample = { observedAt, usageCoreNanoSeconds: cpu };
        cpuStats = { time, usageCoreNanoSeconds: cpu, ...(usageNanoCores === undefined ? {} : { usageNanoCores }) };
      }
      return {
        startTime: this.createdAt,
        memory: { time, availableBytes, usageBytes, workingSetBytes,
          ...(rssBytes === undefined ? {} : { rssBytes }),
          ...(pageFaults === undefined ? {} : { pageFaults }),
          ...(majorPageFaults === undefined ? {} : { majorPageFaults }) },
        ...(cpuStats === undefined ? {} : { cpu: cpuStats }),
      };
    } catch {
      return undefined;
    }
  }

  async podMemoryUsage(uid: string, qos: PodQosClass): Promise<bigint | undefined> {
    const mount = this.mounts.unified ?? this.mounts.legacy.get("memory");
    if (mount === undefined) return undefined;
    const group = podCgroupParent(this.driver, qos, uid);
    try {
      const usage = (await readFile(join(mount, group, this.mounts.unified === undefined
        ? "memory.usage_in_bytes" : "memory.current"), "utf8")).trim();
      return /^\d+$/.test(usage) ? BigInt(usage) : undefined;
    } catch {
      return undefined;
    }
  }

  ensurePod(uid: string, qos: PodQosClass, resources: PodCgroupResources, signal?: AbortSignal): Promise<void> {
    return this.exclusive(async () => {
      const key = fingerprint(qos, resources);
      if (this.pods.get(uid)?.fingerprint === key) {
        await this.updateBurstable(signal);
        await this.updateMemoryProtection(signal);
        return;
      }
      await this.ensureGroup(podCgroupParent(this.driver, qos, uid), resources,
        this.node.podPidsLimit > 0 ? BigInt(this.node.podPidsLimit) : undefined, signal);
      this.pods.set(uid, { qos, resources, fingerprint: key });
      await this.updateBurstable(signal);
      await this.updateMemoryProtection(signal);
    });
  }

  removePod(uid: string, signal?: AbortSignal): Promise<void> {
    return this.exclusive(async () => {
      const pod = this.pods.get(uid);
      if (pod === undefined) {
        await this.updateBurstable(signal);
        await this.updateMemoryProtection(signal);
        return;
      }
      const group = podCgroupParent(this.driver, pod.qos, uid);
      if (this.driver === "systemd") {
        await this.systemctl(["stop", basename(group)], signal);
      } else {
        const paths = this.mounts.unified === undefined ? [...new Set(this.mounts.legacy.values())] : [this.mounts.unified];
        for (const mount of paths) {
          try { await rmdir(join(mount, group)); }
          catch (error) { if (!(error instanceof Error && "code" in error && error.code === "ENOENT")) throw error; }
        }
      }
      this.pods.delete(uid);
      await this.updateBurstable(signal);
      await this.updateMemoryProtection(signal);
    });
  }

  async applyHostReservations(reservations: HostCgroupReservation[], signal: AbortSignal): Promise<void> {
    const groups = reservations.map((reservation) => ({ ...reservation, path: hostCgroupPath(this.driver, reservation.cgroup) }));
    const mounts = this.mounts.unified === undefined ? [...new Set(this.mounts.legacy.values())] : [this.mounts.unified];
    for (const group of groups) {
      for (const mount of mounts) {
        const path = join(await realpath(mount), group.path);
        if (await realpath(path) !== path || !(await stat(path)).isDirectory()) throw new Error(`Invalid reserved cgroup ${group.cgroup}`);
      }
      if (this.driver === "systemd") {
        const { stdout } = await execute("systemctl", ["show", "--property=ControlGroup", "--value", basename(group.path)],
          { timeout: 15_000, signal });
        if (stdout.trim() !== group.path) throw new Error(`Reserved slice ${group.cgroup} does not match its control group`);
      }
    }
    for (const group of groups) {
      const cpu = group.resources.cpu === undefined ? undefined : nodeReservedAmount("cpu", group.resources);
      const memory = group.compressible || group.resources.memory === undefined ? undefined : nodeReservedAmount("memory", group.resources);
      const pids = group.compressible || group.resources.pid === undefined ? undefined : nodeReservedAmount("pid", group.resources);
      if (this.driver === "systemd") {
        const properties: Array<[string, string, string]> = [];
        if (cpu !== undefined) properties.push([this.mounts.unified === undefined ? "CPUShares" : "CPUWeight", "t",
          (this.mounts.unified === undefined ? cpuShares(cpu) : cpuWeight(cpuShares(cpu))).toString()]);
        if (memory !== undefined && memory > 0n) properties.push([this.mounts.unified === undefined ? "MemoryLimit" : "MemoryMax", "t", memory.toString()]);
        if (pids !== undefined && pids > 0n) properties.push(["TasksMax", "t", pids.toString()]);
        if (properties.length > 0) {
          await execute("busctl", ["--system", "call", "org.freedesktop.systemd1", "/org/freedesktop/systemd1",
            "org.freedesktop.systemd1.Manager", "SetUnitProperties", "sba(sv)", basename(group.path), "true",
            String(properties.length), ...properties.flat()], { timeout: 15_000, signal });
        }
      } else if (this.mounts.unified !== undefined) {
        const path = join(this.mounts.unified, group.path);
        if (cpu !== undefined) await writeFile(join(path, "cpu.weight"), cpuWeight(cpuShares(cpu)).toString());
        if (memory !== undefined && memory > 0n) await writeFile(join(path, "memory.max"), memory.toString());
        if (pids !== undefined && pids > 0n) await writeFile(join(path, "pids.max"), pids.toString());
      } else {
        const write = async (controller: string, file: string, value: bigint): Promise<void> => {
          const mount = this.mounts.legacy.get(controller);
          if (mount === undefined) throw new Error(`Reserved ${controller} controller is unavailable`);
          await writeFile(join(mount, group.path, file), value.toString());
        };
        if (cpu !== undefined) await write("cpu", "cpu.shares", cpuShares(cpu));
        if (memory !== undefined && memory > 0n) await write("memory", "memory.limit_in_bytes", memory);
        if (pids !== undefined && pids > 0n) await write("pids", "pids.max", pids);
      }
    }
  }

  private exclusive(work: () => Promise<void>): Promise<void> {
    const task = this.operations.then(work);
    this.operations = task.catch(() => {});
    return task;
  }

  private async updateBurstable(signal?: AbortSignal): Promise<void> {
    let milli = 0n, low = 0n;
    for (const pod of this.pods.values()) if (pod.qos === "Burstable") {
      milli += pod.resources.cpuRequestMilli;
      low += pod.resources.memoryLowBytes ?? 0n;
    }
    const shares = cpuShares(milli);
    if (shares === this.burstableShares) return;
    const group = this.driver === "systemd" ? "/kubepods.slice/kubepods-burstable.slice" : "/kubepods/burstable";
    await this.ensureGroup(group, { cpuRequestMilli: milli, memoryLowBytes: this.tieredMemory ? low : undefined, hugePages: new Map() }, undefined, signal);
    this.burstableShares = shares;
  }

  private async updateMemoryProtection(signal?: AbortSignal): Promise<void> {
    if (!this.unified) return;
    let min = 0n, low = 0n;
    if (this.tieredMemory) {
      for (const pod of this.pods.values()) {
        min += pod.resources.memoryMinBytes ?? 0n;
        low += pod.resources.memoryLowBytes ?? 0n;
      }
    }
    const key = `${min}/${low}`;
    if (this.memoryProtection === key) return;
    const root = this.driver === "systemd" ? "/kubepods.slice" : "/kubepods";
    const burstable = this.driver === "systemd" ? "/kubepods.slice/kubepods-burstable.slice" : "/kubepods/burstable";
    const write = async (group: string, values: Array<[string, string, bigint]>): Promise<void> => {
      if (this.driver === "systemd") {
        await this.systemctl(["set-property", "--runtime", basename(group), ...values.map(([, property, value]) => `${property}=${value}`)], signal);
      } else {
        const mount = this.mounts.unified;
        if (mount === undefined) return;
        for (const [file, , value] of values) await writeFile(join(mount, group, file), value.toString());
      }
    };
    await write(root, [["memory.min", "MemoryMin", min + low], ["memory.low", "MemoryLow", low]]);
    await write(burstable, [["memory.low", "MemoryLow", low]]);
    this.memoryProtection = key;
  }

  private async systemctl(args: string[], signal?: AbortSignal): Promise<void> {
    await execute("systemctl", args, { timeout: 15_000, signal });
  }

  private async systemdGroup(group: string, resources: PodCgroupResources, pids: bigint | undefined, signal?: AbortSignal): Promise<void> {
    const properties: Array<[string, string, string]> = [
      [this.mounts.unified === undefined ? "CPUShares" : "CPUWeight", "t",
        (this.mounts.unified === undefined ? cpuShares(resources.cpuRequestMilli) : cpuWeight(cpuShares(resources.cpuRequestMilli))).toString()],
      [this.mounts.unified === undefined ? "MemoryLimit" : "MemoryMax", "t", resources.memoryLimitBytes?.toString() ?? infinity],
    ];
    if (resources.cpuLimitMilli !== undefined) {
      properties.push(["CPUQuotaPerSecUSec", "t", (resources.cpuLimitMilli * 1000n).toString()], ["CPUQuotaPeriodUSec", "t", period.toString()]);
    } else properties.push(["CPUQuotaPerSecUSec", "t", infinity]);
    if (pids !== undefined) properties.push(["TasksMax", "t", String(pids)]);
    if (this.unified) {
      properties.push(["MemoryMin", "t", String(resources.memoryMinBytes ?? 0n)],
        ["MemoryLow", "t", String(resources.memoryLowBytes ?? 0n)],
        ["MemoryHigh", "t", resources.memoryHighBytes?.toString() ?? infinity]);
    }
    const unit = basename(group);
    const bus = ["--system", "call", "org.freedesktop.systemd1", "/org/freedesktop/systemd1", "org.freedesktop.systemd1.Manager"];
    const args = [String(properties.length), ...properties.flat()];
    try {
      await execute("busctl", [...bus, "StartTransientUnit", "ssa(sv)a(sa(sv))", unit, "replace", ...args, "0"], { timeout: 15_000, signal, env: { ...process.env, LC_ALL: "C" } });
    } catch (error) {
      const stderr = error instanceof Error && "stderr" in error ? String(error.stderr) : "";
      if (!stderr.includes("already loaded") && !stderr.includes("already exists")) throw error;
      await execute("busctl", [...bus, "SetUnitProperties", "sba(sv)", unit, "true", ...args], { timeout: 15_000, signal });
    }
    await this.systemctl(["start", unit], signal);
  }

  private async enableUnified(path: string, hugePages: boolean): Promise<void> {
    const available = new Set((await readFile(join(path, "cgroup.controllers"), "utf8")).trim().split(/\s+/));
    const enabled = new Set((await readFile(join(path, "cgroup.subtree_control"), "utf8")).trim().split(/\s+/));
    const wanted = ["cpu", "memory", "pids", "cpuset", ...(hugePages ? ["hugetlb"] : [])];
    if (!available.has("cpu") || !available.has("memory")) throw new Error(`CPU and memory controllers are required at ${path}`);
    if (hugePages && !available.has("hugetlb")) throw new Error(`Huge page controller is unavailable at ${path}`);
    const additions = wanted.filter((name) => available.has(name) && !enabled.has(name));
    if (additions.length > 0) await writeFile(join(path, "cgroup.subtree_control"), additions.map((name) => `+${name}`).join(" "));
  }

  private async enableSystemdHugePages(path: string): Promise<void> {
    const available = new Set((await readFile(join(path, "cgroup.controllers"), "utf8")).trim().split(/\s+/));
    if (!available.has("hugetlb")) throw new Error(`Huge page controller is unavailable at ${path}`);
    const enabled = new Set((await readFile(join(path, "cgroup.subtree_control"), "utf8")).trim().split(/\s+/));
    if (!enabled.has("hugetlb")) await writeFile(join(path, "cgroup.subtree_control"), "+hugetlb");
  }

  private async filesystemGroup(group: string, resources: PodCgroupResources, pids: bigint | undefined): Promise<void> {
    const huge = resources.hugePages.size > 0;
    if (this.mounts.unified !== undefined) {
      let current = this.mounts.unified;
      for (const component of group.split("/").filter(Boolean)) {
        if (this.driver === "cgroupfs") {
          await this.enableUnified(current, huge);
          current = join(current, component);
          await mkdir(current, { recursive: true });
        } else {
          if (huge) await this.enableSystemdHugePages(current);
          current = join(current, component);
        }
      }
      if (this.driver === "cgroupfs") await this.enableUnified(current, huge);
      const write = (file: string, value: string) => writeFile(join(current, file), value);
      if (this.driver === "cgroupfs") {
        await write("cpu.weight", cpuWeight(cpuShares(resources.cpuRequestMilli)).toString());
        await write("cpu.max", `${cpuQuota(resources.cpuLimitMilli)} ${period}`);
        await write("memory.max", resources.memoryLimitBytes?.toString() ?? "max");
        await write("memory.min", (resources.memoryMinBytes ?? 0n).toString());
        await write("memory.low", (resources.memoryLowBytes ?? 0n).toString());
        await write("memory.high", resources.memoryHighBytes?.toString() ?? "max");
        if (pids !== undefined) await write("pids.max", String(pids));
      }
      for (const [size, limit] of resources.hugePages) await write(`hugetlb.${hugePageFileSize(size)}.max`, limit.toString());
      return;
    }
    const paths = new Map<string, Set<string>>();
    for (const [controller, mount] of this.mounts.legacy) {
      const controllers = paths.get(mount) ?? new Set<string>();
      controllers.add(controller);
      paths.set(mount, controllers);
    }
    for (const [mount, controllers] of paths) {
      let current = mount;
      for (const component of group.split("/").filter(Boolean)) {
        const parent = current;
        current = join(current, component);
        if (this.driver === "cgroupfs") {
          await mkdir(current, { recursive: true });
          if (controllers.has("cpuset")) {
            for (const file of ["cpuset.mems", "cpuset.cpus"]) {
              if ((await readFile(join(current, file), "utf8")).trim() === "") {
                await writeFile(join(current, file), await readFile(join(parent, file), "utf8"));
              }
            }
          }
        }
      }
      const write = (file: string, value: string) => writeFile(join(current, file), value);
      if (this.driver === "cgroupfs" && controllers.has("cpu")) {
        await write("cpu.shares", cpuShares(resources.cpuRequestMilli).toString());
        await write("cpu.cfs_period_us", period.toString());
        await write("cpu.cfs_quota_us", cpuQuota(resources.cpuLimitMilli) === "max" ? "-1" : cpuQuota(resources.cpuLimitMilli));
      }
      if (this.driver === "cgroupfs" && controllers.has("memory")) await write("memory.limit_in_bytes", resources.memoryLimitBytes?.toString() ?? "-1");
      if (this.driver === "cgroupfs" && controllers.has("pids") && pids !== undefined) await write("pids.max", String(pids));
      if (controllers.has("hugetlb")) {
        for (const [size, limit] of resources.hugePages) await write(`hugetlb.${hugePageFileSize(size)}.limit_in_bytes`, limit.toString());
      }
    }
    if (huge && !this.mounts.legacy.has("hugetlb")) throw new Error("Huge page cgroup controller is unavailable");
  }

  private async ensureGroup(group: string, resources: PodCgroupResources, pids?: bigint, signal?: AbortSignal): Promise<void> {
    if (this.driver === "systemd") await this.systemdGroup(group, resources, pids, signal);
    await this.filesystemGroup(group, resources, pids);
  }
}
