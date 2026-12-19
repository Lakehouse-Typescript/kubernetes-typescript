import { record, records } from "../api/json.js";

interface CpuPoint {
  timestamp: number;
  cumulative: bigint;
  startTime?: string;
  rate?: bigint;
  windowMs?: number;
}

export interface ResourceUsageSample {
  timestamp: number;
  windowMs: number;
  usage: Record<string, string>;
}

export interface ResourceUsageSnapshot {
  node?: ResourceUsageSample;
  pods: Map<string, Map<string, ResourceUsageSample>>;
}

function unsigned(value: unknown): bigint | undefined {
  if (typeof value === "bigint") return value >= 0n ? value : undefined;
  if (typeof value === "number" && Number.isInteger(value) && value >= 0 && Number.isFinite(value)) return BigInt(value);
  if (typeof value === "string" && /^\d+$/.test(value)) return BigInt(value);
  return undefined;
}

function timestamp(value: unknown): number | undefined {
  if (typeof value !== "string") return undefined;
  const time = Date.parse(value);
  return Number.isFinite(time) && time > 0 ? time : undefined;
}

export function podUsageKey(uid: unknown, namespace: unknown, name: unknown): string | undefined {
  if (typeof uid === "string" && uid !== "") return JSON.stringify(["uid", uid]);
  if (typeof namespace === "string" && typeof name === "string") return JSON.stringify(["name", namespace, name]);
  return undefined;
}

export function usageWindow(milliseconds: number): string {
  return milliseconds % 1000 === 0 ? `${milliseconds / 1000}s` : `${milliseconds}ms`;
}

export class ResourceUsageSamples {
  private readonly previous = new Map<string, Map<string, CpuPoint>>();

  forget(node: string): void { this.previous.delete(node); }

  observe(node: string, summary: Record<string, unknown>): ResourceUsageSnapshot {
    const previous = this.previous.get(node) ?? new Map<string, CpuPoint>();
    const next = new Map<string, CpuPoint>();
    const sample = (key: string, source: Record<string, unknown>): ResourceUsageSample | undefined => {
      const cpu = record(source.cpu), memory = record(source.memory);
      const cpuTime = timestamp(cpu?.time);
      const memoryTime = timestamp(memory?.time);
      const cumulative = unsigned(cpu?.usageCoreNanoSeconds);
      const instant = unsigned(cpu?.usageNanoCores);
      const memoryBytes = unsigned(memory?.workingSetBytes);
      const startTime = typeof source.startTime === "string" ? source.startTime : undefined;
      let rate = instant;
      let windowMs = instant === undefined ? 0 : 5000;
      if (cpuTime !== undefined && cumulative !== undefined) {
        const old = previous.get(key);
        if (old !== undefined && old.startTime === startTime && cumulative >= old.cumulative) {
          if (cpuTime > old.timestamp) {
            windowMs = cpuTime - old.timestamp;
            rate = (cumulative - old.cumulative) * 1000n / BigInt(windowMs);
          } else if (cpuTime === old.timestamp && cumulative === old.cumulative && old.rate !== undefined) {
            rate = old.rate;
            windowMs = old.windowMs ?? 0;
          }
        }
        const point: CpuPoint = { timestamp: cpuTime, cumulative, startTime, rate, windowMs };
        next.set(key, old !== undefined && old.startTime === startTime && old.timestamp > cpuTime ? old : point);
      }
      if (rate === undefined && memoryBytes === undefined) return undefined;
      const time = cpuTime ?? memoryTime;
      if (time === undefined) return undefined;
      const usage: Record<string, string> = {};
      if (rate !== undefined) usage.cpu = rate.toString() + "n";
      if (memoryBytes !== undefined) usage.memory = memoryBytes.toString();
      return { timestamp: time, windowMs, usage };
    };

    const nodeSource = record(summary.node);
    const nodeSample = nodeSource === undefined ? undefined : sample("node", nodeSource);
    const pods = new Map<string, Map<string, ResourceUsageSample>>();
    for (const pod of records(summary.pods)) {
      const ref = record(pod.podRef);
      const key = podUsageKey(ref?.uid, ref?.namespace, ref?.name);
      if (key === undefined) continue;
      const containers = new Map<string, ResourceUsageSample>();
      for (const container of records(pod.containers)) {
        if (typeof container.name !== "string") continue;
        const value = sample(JSON.stringify([key, container.name]), container);
        if (value !== undefined) containers.set(container.name, value);
      }
      if (containers.size > 0) {
        pods.set(key, containers);
        const nameKey = podUsageKey(undefined, ref?.namespace, ref?.name);
        if (nameKey !== undefined) pods.set(nameKey, containers);
      }
    }
    this.previous.set(node, next);
    return { node: nodeSample, pods };
  }
}
