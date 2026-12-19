import { readFile, readdir } from "node:fs/promises";
import { join } from "node:path";

export interface CpuInfo {
  id: number;
  socket: number;
  numa: number;
  core: string;
  cache: string;
}

export interface CpuPolicyOptions {
  fullPhysicalCpusOnly: boolean;
  distributeAcrossNuma: boolean;
  alignBySocket: boolean;
  distributeAcrossCores: boolean;
  strictReservation: boolean;
  preferUncoreCache: boolean;
}

export function parseCpuSet(value: string): Set<number> {
  const result = new Set<number>();
  const text = value.trim();
  if (text === "") return result;
  for (const part of text.split(",")) {
    const match = /^(\d+)(?:-(\d+))?$/.exec(part);
    if (match?.[1] === undefined) throw new Error("Invalid CPU list: " + value);
    const first = Number(match[1]);
    const last = Number(match[2] ?? match[1]);
    if (!Number.isSafeInteger(first) || !Number.isSafeInteger(last) || last < first || last > 1_048_575) {
      throw new Error("Invalid CPU range: " + part);
    }
    for (let id = first; id <= last; id++) result.add(id);
  }
  return result;
}

export function formatCpuSet(cpus: Iterable<number>): string {
  const ids = [...new Set(cpus)].sort((a, b) => a - b);
  const ranges: string[] = [];
  for (let i = 0; i < ids.length; i++) {
    const first = ids[i] as number;
    let last = first;
    while (ids[i + 1] === last + 1) last = ids[++i] as number;
    ranges.push(first === last ? String(first) : first + "-" + last);
  }
  return ranges.join(",");
}

function combinations<T>(items: readonly T[], size: number, limit: number, visit: (items: T[]) => boolean): void {
  const selected: T[] = [];
  let visited = 0;
  const walk = (start: number): boolean => {
    if (selected.length === size) return ++visited >= limit || visit([...selected]);
    for (let i = start; i <= items.length - (size - selected.length); i++) {
      selected.push(items[i] as T);
      const stop = walk(i + 1);
      selected.pop();
      if (stop) return true;
    }
    return false;
  };
  walk(0);
}

async function optionalFile(path: string): Promise<string | undefined> {
  try { return (await readFile(path, "utf8")).trim(); }
  catch (error) {
    if (error instanceof Error && "code" in error && (error.code === "ENOENT" || error.code === "ENOTDIR")) return undefined;
    throw error;
  }
}

export class CpuTopology {
  readonly cpus: ReadonlyMap<number, CpuInfo>;
  readonly cpusPerCore: number;
  private readonly numaFirst: boolean;

  private constructor(cpus: CpuInfo[]) {
    this.cpus = new Map(cpus.map((cpu) => [cpu.id, cpu]));
    const cores = new Set(cpus.map((cpu) => cpu.core));
    this.cpusPerCore = Math.max(1, Math.floor(cpus.length / cores.size));
    const socketsPerNuma = new Map<number, Set<number>>();
    for (const cpu of cpus) {
      const sockets = socketsPerNuma.get(cpu.numa) ?? new Set<number>();
      sockets.add(cpu.socket);
      socketsPerNuma.set(cpu.numa, sockets);
    }
    this.numaFirst = [...socketsPerNuma.values()].some((sockets) => sockets.size > 1);
  }

  static async discover(): Promise<CpuTopology> {
    const base = "/sys/devices/system";
    const online = await optionalFile(join(base, "cpu/online"));
    if (online === undefined) throw new Error("CPU topology is unavailable");
    const ids = [...parseCpuSet(online)].sort((a, b) => a - b);
    if (ids.length === 0) throw new Error("CPU topology has no online CPUs");
    const numaByCpu = new Map<number, number>();
    try {
      for (const entry of await readdir(join(base, "node"))) {
        const match = /^node(\d+)$/.exec(entry);
        if (match?.[1] === undefined) continue;
        const list = await optionalFile(join(base, "node", entry, "cpulist"));
        if (list === undefined) continue;
        for (const id of parseCpuSet(list)) numaByCpu.set(id, Number(match[1]));
      }
    } catch (error) {
      if (!(error instanceof Error && "code" in error && error.code === "ENOENT")) throw error;
    }
    const cpus: CpuInfo[] = [];
    for (let offset = 0; offset < ids.length; offset += 32) {
      const batch = await Promise.all(ids.slice(offset, offset + 32).map(async (id): Promise<CpuInfo> => {
        const path = join(base, "cpu", "cpu" + id);
        const [socketText, coreText, siblings] = await Promise.all([
          optionalFile(join(path, "topology/physical_package_id")),
          optionalFile(join(path, "topology/core_id")),
          optionalFile(join(path, "topology/thread_siblings_list")),
        ]);
        if (socketText === undefined || coreText === undefined || !/^\d+$/.test(socketText) || !/^\d+$/.test(coreText)) {
          throw new Error("Physical topology is unavailable for CPU " + id);
        }
        const socket = Number(socketText);
        const core = siblings === undefined ? socket + "/" + coreText : formatCpuSet(parseCpuSet(siblings));
        let cache = "socket/" + socket;
        let level = 2;
        let entries: string[] = [];
        try { entries = await readdir(join(path, "cache")); }
        catch (error) {
          if (!(error instanceof Error && "code" in error && error.code === "ENOENT")) throw error;
        }
        for (const entry of entries.filter((name) => /^index\d+$/.test(name))) {
          const cachePath = join(path, "cache", entry);
          const [cacheLevel, type, shared] = await Promise.all([
            optionalFile(join(cachePath, "level")), optionalFile(join(cachePath, "type")),
            optionalFile(join(cachePath, "shared_cpu_list")),
          ]);
          if (cacheLevel !== undefined && Number(cacheLevel) > level && type === "Unified" && shared !== undefined) {
            level = Number(cacheLevel);
            cache = formatCpuSet(parseCpuSet(shared));
          }
        }
        return { id, socket, numa: numaByCpu.get(id) ?? 0, core, cache };
      }));
      cpus.push(...batch);
    }
    return new CpuTopology(cpus);
  }

  take(available: ReadonlySet<number>, count: number, options: CpuPolicyOptions): Set<number> {
    if (!Number.isSafeInteger(count) || count < 0) throw new Error("Invalid CPU request");
    const free = new Set([...available].filter((id) => this.cpus.has(id)));
    const result = new Set<number>();
    if (count === 0) return result;
    const groups = (kind: "socket" | "numa" | "core" | "cache", ids: ReadonlySet<number>): Map<string, number[]> => {
      const result = new Map<string, number[]>();
      for (const id of ids) {
        const cpu = this.cpus.get(id);
        if (cpu === undefined) continue;
        const key = String(cpu[kind]);
        const group = result.get(key) ?? [];
        group.push(id);
        result.set(key, group);
      }
      for (const group of result.values()) group.sort((a, b) => a - b);
      return result;
    };
    const all = new Set(this.cpus.keys());
    const totals = {
      socket: groups("socket", all), numa: groups("numa", all),
      core: groups("core", all), cache: groups("cache", all),
    };
    if (options.fullPhysicalCpusOnly) {
      if (count % this.cpusPerCore !== 0) {
        throw new Error("SMT Alignment Error: requested " + count + " CPUs, CPUs per core=" + this.cpusPerCore);
      }
      for (const [key, members] of groups("core", free)) {
        if (members.length !== totals.core.get(key)?.length) for (const cpu of members) free.delete(cpu);
      }
      if (free.size < count) throw new Error("SMT Alignment Error: requested " + count + " CPUs, available physical CPUs=" + free.size);
    }
    if (free.size < count) throw new Error("Not enough CPUs available: requested=" + count + ", available=" + free.size);
    const take = (ids: readonly number[]): void => {
      for (const id of ids) {
        if (result.size === count) return;
        if (free.delete(id)) result.add(id);
      }
    };
    const sortedGroups = (kind: "socket" | "numa" | "core" | "cache"): number[][] => {
      const current = groups(kind, free);
      const parent = this.numaFirst ? "numa" : "socket";
      const secondary = this.numaFirst ? "socket" : "numa";
      const parentGroups = groups(parent, free);
      const secondaryGroups = groups(secondary, free);
      const ordered = [...current.values()];
      return ordered.sort((a, b) => {
        const ca = this.cpus.get(a[0] as number) as CpuInfo;
        const cb = this.cpus.get(b[0] as number) as CpuInfo;
        const pa = parentGroups.get(String(ca[parent]))?.length ?? 0;
        const pb = parentGroups.get(String(cb[parent]))?.length ?? 0;
        if (ca[parent] !== cb[parent]) return pa - pb || ca[parent] - cb[parent];
        const sa = secondaryGroups.get(String(ca[secondary]))?.length ?? 0;
        const sb = secondaryGroups.get(String(cb[secondary]))?.length ?? 0;
        if (ca[secondary] !== cb[secondary]) return sa - sb || ca[secondary] - cb[secondary];
        return a.length - b.length || (a[0] as number) - (b[0] as number);
      });
    };
    const takeWhole = (kind: "socket" | "numa" | "core" | "cache"): void => {
      const candidates = sortedGroups(kind);
      for (const group of candidates) {
        const cpu = this.cpus.get(group[0] as number) as CpuInfo;
        const key = String(cpu[kind]);
        if (group.length === totals[kind].get(key)?.length && group.length <= count - result.size) take(group);
      }
    };
    if (options.distributeAcrossNuma) {
      const unit = options.fullPhysicalCpusOnly ? this.cpusPerCore : 1;
      const nodes = sortedGroups("numa").map((members) => ({
        id: (this.cpus.get(members[0] as number) as CpuInfo).numa, members,
      }));
      const min = Math.max(1, Math.ceil(count / (Math.ceil(this.cpus.size / unit / totals.numa.size) * unit)));
      const max = Math.min(Math.ceil(count / unit), nodes.length);
      let chosen: { nodes: typeof nodes; amounts: Map<number, number>; score: number; socket: boolean } | undefined;
      for (let size = min; size <= max && chosen === undefined; size++) {
        combinations(nodes, size, 50_000, (combo) => {
          const capacity = combo.reduce((sum, node) => sum + Math.floor(node.members.length / unit) * unit, 0);
          if (capacity < count) return false;
          let each = Math.floor(count / size / unit) * unit;
          if (options.alignBySocket) {
            for (const node of combo) each = Math.min(each, Math.floor(node.members.length / unit) * unit);
          }
          if (combo.some((node) => node.members.length < each)) return false;
          const amounts = new Map(combo.map((node) => [node.id, each]));
          let remainder = count - each * size;
          while (remainder > 0) {
            const node = combo.filter((entry) => (amounts.get(entry.id) ?? 0) + unit <= entry.members.length)
              .sort((a, b) => (b.members.length - (amounts.get(b.id) ?? 0)) -
                (a.members.length - (amounts.get(a.id) ?? 0)) || a.id - b.id)[0];
            if (node === undefined) return false;
            amounts.set(node.id, (amounts.get(node.id) ?? 0) + unit);
            remainder -= unit;
          }
          const score = nodes.reduce((sum, node) => sum + (node.members.length - (amounts.get(node.id) ?? 0)) ** 2, 0);
          const sockets = new Set(combo.flatMap((node) =>
            (totals.numa.get(String(node.id)) ?? []).map((id) => (this.cpus.get(id) as CpuInfo).socket)));
          const socket = sockets.size <= 1;
          if (chosen === undefined || (options.alignBySocket && chosen.socket !== socket ? socket : score < chosen.score)) {
            chosen = { nodes: combo, amounts, score, socket };
          }
          return false;
        });
      }
      if (chosen !== undefined) {
        const selection = chosen as { nodes: typeof nodes; amounts: Map<number, number> };
        for (const node of selection.nodes) {
          const amount = selection.amounts.get(node.id) ?? 0;
          if (amount === 0) continue;
          const nested = this.take(new Set(node.members), amount, { ...options, distributeAcrossNuma: false });
          take([...nested]);
        }
        if (result.size === count) return result;
      }
    }
    takeWhole(this.numaFirst ? "numa" : "socket");
    takeWhole(this.numaFirst ? "socket" : "numa");
    if (options.preferUncoreCache && result.size < count) {
      takeWhole("cache");
      const candidate = sortedGroups("cache").find((group) => group.length >= count - result.size);
      if (candidate !== undefined) {
        const within = this.take(new Set(candidate), count - result.size, { ...options, preferUncoreCache: false });
        take([...within]);
      }
    }
    if (!options.distributeAcrossCores) takeWhole("core");
    if (result.size < count && !options.fullPhysicalCpusOnly) {
      if (options.distributeAcrossCores) {
        for (const group of sortedGroups("socket")) take(group);
      } else {
        for (const group of sortedGroups("core")) take(group);
      }
    }
    if (result.size !== count) throw new Error("Not enough free physical CPUs for request=" + count);
    return result;
  }
}
