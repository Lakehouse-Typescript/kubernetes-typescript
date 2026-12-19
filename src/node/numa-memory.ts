import { readFile, readdir } from "node:fs/promises";
import { join } from "node:path";
import { parseQuantityRatio } from "../scheduler/quantities.js";
import { hugePageResourceName } from "./node-memory-stats.js";
import { numaNodeIds } from "./topology-manager.js";

export interface MemoryReservation {
  numaNode: number;
  limits: Record<string, string>;
}

export type NumaMemory = Map<number, Map<string, bigint>>;

export function memoryQuantity(value: unknown): bigint | undefined {
  const ratio = parseQuantityRatio(value);
  if (ratio === undefined || ratio.numerator % ratio.denominator !== 0n) return undefined;
  const bytes = ratio.numerator / ratio.denominator;
  return bytes <= 9_223_372_036_854_775_807n ? bytes : undefined;
}

export function memoryResource(name: string): boolean {
  return name === "memory" || (name.startsWith("hugepages-") &&
    (memoryQuantity(name.slice("hugepages-".length)) ?? 0n) > 0n);
}

async function optionalRead(path: string): Promise<string | undefined> {
  try { return await readFile(path, "utf8"); }
  catch (error) {
    if (error instanceof Error && "code" in error && error.code === "ENOENT") return undefined;
    throw error;
  }
}

async function hugePages(path: string): Promise<Map<string, bigint>> {
  const result = new Map<string, bigint>();
  let entries: string[];
  try { entries = await readdir(path); }
  catch (error) {
    if (error instanceof Error && "code" in error && error.code === "ENOENT") return result;
    throw error;
  }
  for (const entry of entries) {
    const size = /^hugepages-([1-9]\d*)kB$/.exec(entry)?.[1];
    if (size === undefined) continue;
    const count = (await optionalRead(join(path, entry, "nr_hugepages")))?.trim();
    if (count === undefined || !/^\d+$/.test(count)) throw new Error("Invalid huge page count at " + path);
    const sizeKiB = BigInt(size);
    result.set(hugePageResourceName(sizeKiB), sizeKiB * 1024n * BigInt(count));
  }
  return result;
}

export async function discoverNumaMemory(reservations: readonly MemoryReservation[], expectedMemory: bigint,
  maxNodes: number): Promise<NumaMemory> {
  if (process.platform !== "linux") throw new Error("Static Memory Manager requires Linux");
  const ids = await numaNodeIds();
  if (ids.length > maxNodes) throw new Error("Memory Manager supports at most " + maxNodes + " NUMA nodes");
  const reserved = new Map<number, Map<string, bigint>>();
  const totals = new Map<string, bigint>();
  for (const reservation of reservations) {
    if (!ids.includes(reservation.numaNode) || reserved.has(reservation.numaNode)) {
      throw new Error("Invalid or duplicate reservedMemory NUMA node: " + reservation.numaNode);
    }
    const limits = new Map<string, bigint>();
    for (const [name, value] of Object.entries(reservation.limits)) {
      const bytes = memoryQuantity(value);
      if (!memoryResource(name) || bytes === undefined || bytes === 0n) {
        throw new Error("Invalid reservedMemory resource: " + name);
      }
      limits.set(name, bytes);
      totals.set(name, (totals.get(name) ?? 0n) + bytes);
    }
    reserved.set(reservation.numaNode, limits);
  }
  if (expectedMemory === 0n || (totals.get("memory") ?? 0n) !== expectedMemory) {
    throw new Error("reservedMemory must equal systemReserved and kubeReserved memory plus the hard memory eviction reservation");
  }
  for (const [name, value] of totals) {
    if (name !== "memory" && value !== 0n) throw new Error("Unexpected reservedMemory resource: " + name);
  }
  const result: NumaMemory = new Map();
  for (const id of ids) {
    const root = "/sys/devices/system/node/node" + id;
    const info = await optionalRead(join(root, "meminfo")) ?? (ids.length === 1 ? await optionalRead("/proc/meminfo") : undefined);
    const total = info?.match(/^(?:Node\s+\d+\s+)?MemTotal:\s+(\d+)\s+kB\s*$/m)?.[1];
    if (total === undefined) throw new Error("Memory capacity is unavailable for NUMA node " + id);
    let pages = await hugePages(join(root, "hugepages"));
    if (pages.size === 0 && ids.length === 1) pages = await hugePages("/sys/kernel/mm/hugepages");
    const limits = reserved.get(id) ?? new Map<string, bigint>();
    let normal = BigInt(total) * 1024n;
    for (const bytes of pages.values()) normal -= bytes;
    normal -= limits.get("memory") ?? 0n;
    if (normal < 0n) throw new Error("Memory reservation exceeds NUMA node capacity: " + id);
    const resources = new Map<string, bigint>([["memory", normal]]);
    for (const [name, bytes] of pages) resources.set(name, bytes - (limits.get(name) ?? 0n));
    for (const [name, bytes] of limits) {
      if (name !== "memory" && (!pages.has(name) || bytes > (pages.get(name) ?? 0n))) {
        throw new Error("Huge page reservation exceeds NUMA node capacity: " + name);
      }
    }
    result.set(id, resources);
  }
  return result;
}
