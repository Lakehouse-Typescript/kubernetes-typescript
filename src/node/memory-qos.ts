import { execFileSync } from "node:child_process";
import { record, records } from "../api/json.js";
import type { PodQosClass } from "../api/pod-qos.js";
import type { KubernetesObject } from "../api/types.js";
import { podLimits, podRequests } from "../scheduler/default-scheduler.js";
import { parseResourceQuantity } from "../scheduler/quantities.js";

export interface MemoryQoSConfiguration {
  enabled: boolean;
  reservationPolicy: "None" | "TieredReservation";
  throttlingFactor?: number;
}

export interface MemoryQoSContext extends MemoryQoSConfiguration {
  unified: boolean;
  podLevelResources: boolean;
  allocatableBytes: bigint;
  pageSize: bigint;
}

export function systemPageSize(): bigint {
  const value = execFileSync("getconf", ["PAGESIZE"], { encoding: "utf8", timeout: 5_000 }).trim();
  if (!/^\d+$/.test(value) || BigInt(value) <= 0n) throw new Error("The system page size is unavailable");
  return BigInt(value);
}

export function memoryHigh(request: bigint, limit: bigint, factor: number, pageSize: bigint): bigint | undefined {
  if (limit <= request || pageSize <= 0n) return undefined;
  const high = BigInt(Math.floor((Number(request) + (Number(limit) - Number(request)) * factor) / Number(pageSize))) * pageSize;
  return high > request ? high : undefined;
}

function hasPodLevelResources(pod: KubernetesObject): boolean {
  const resources = record(pod.spec?.resources);
  return [resources?.requests, resources?.limits].some((value) =>
    Object.keys(record(value) ?? {}).some((name) => name === "cpu" || name === "memory" || name.startsWith("hugepages-")));
}

export function containerMemoryQoS(
  pod: KubernetesObject, container: Record<string, unknown>, qos: PodQosClass, context: MemoryQoSContext,
): Record<string, string> {
  if (!context.unified) return {};
  if (!context.enabled) return { "memory.min": "0", "memory.low": "0", "memory.high": "max" };
  const resources = record(container.resources) ?? {};
  const request = parseResourceQuantity(record(resources.requests)?.memory, "memory") ?? 0n;
  const limit = parseResourceQuantity(record(resources.limits)?.memory, "memory") ?? 0n;
  const result: Record<string, string> = {};
  if (request > 0n && context.reservationPolicy === "TieredReservation") {
    result[qos === "Guaranteed" ? "memory.min" : "memory.low"] = request.toString();
  } else {
    result["memory.min"] = "0";
    result["memory.low"] = "0";
  }
  const podLimit = parseResourceQuantity(record(record(pod.spec?.resources)?.limits)?.memory, "memory") ?? 0n;
  const skipHigh = limit === 0n && context.podLevelResources && hasPodLevelResources(pod) && podLimit > 0n;
  if (context.throttlingFactor !== undefined && !skipHigh && (request !== limit || request === 0n)) {
    const high = memoryHigh(request, limit || context.allocatableBytes, context.throttlingFactor, context.pageSize);
    if (high !== undefined) result["memory.high"] = high.toString();
  }
  return result;
}

export function podMemoryQoS(pod: KubernetesObject, qos: PodQosClass, context: MemoryQoSContext): {
  memoryMinBytes?: bigint;
  memoryLowBytes?: bigint;
  memoryHighBytes?: bigint;
} {
  if (!context.unified || !context.enabled) return {};
  const request = podRequests(pod).get("memory") ?? 0n;
  const result: { memoryMinBytes?: bigint; memoryLowBytes?: bigint; memoryHighBytes?: bigint } = {};
  if (request > 0n && context.reservationPolicy === "TieredReservation") {
    result[qos === "Guaranteed" ? "memoryMinBytes" : "memoryLowBytes"] = request;
  }
  const spec = record(pod.spec) ?? {};
  if (context.throttlingFactor === undefined || !context.podLevelResources || !hasPodLevelResources(pod)) return result;
  const podLimit = parseResourceQuantity(record(record(spec.resources)?.limits)?.memory, "memory") ?? 0n;
  const containers = [...records(spec.containers), ...records(spec.initContainers)];
  const allLimited = containers.length > 0 && containers.every((container) =>
    (parseResourceQuantity(record(record(container.resources)?.limits)?.memory, "memory") ?? 0n) > 0n);
  if (podLimit === 0n && !allLimited) return result;
  const high = memoryHigh(request, podLimits(pod).get("memory") ?? 0n, context.throttlingFactor, context.pageSize);
  if (high !== undefined) result.memoryHighBytes = high;
  return result;
}
