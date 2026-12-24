import { readFileSync } from "node:fs";
import { record } from "../api/json.js";
import { parseQuantityRatio, parseResourceQuantity } from "../scheduler/quantities.js";
import { parseCgroupDriver, type CgroupDriver } from "./node-cgroups.js";
import { parseCpuSet } from "./cpu-topology.js";
import type { CpuManagerConfiguration } from "./cpu-manager.js";
import type { TopologyManagerConfiguration } from "./topology-manager.js";
import type { MemoryManagerConfiguration } from "./memory-manager.js";
import type { NodeSwapConfiguration } from "./node-swap.js";
import { memoryQuantity, memoryResource, type MemoryReservation } from "./numa-memory.js";
import { validateUserNamespaceIdsPerPod, type UserNamespaceConfiguration } from "./pod-user-namespaces.js";
import { SysctlAllowlist } from "./sysctl-allowlist.js";
import type { MemoryQoSConfiguration } from "./memory-qos.js";
import { clusterDnsAddresses } from "./pod-dns-config.js";
import { parseGoYamlConfiguration } from "../util/go-yaml.js";

export type ReservedResource = "cpu" | "memory" | "ephemeral-storage" | "pid";
export type NodeReservations = Partial<Record<ReservedResource, string>>;

export interface HostCgroupReservation {
  cgroup: string;
  resources: NodeReservations;
  compressible: boolean;
}

export interface NodeKubeletConfiguration extends NodeSwapConfiguration {
  memoryThrottlingFactor?: number;
  memoryReservationPolicy?: MemoryQoSConfiguration["reservationPolicy"];
  systemReserved?: NodeReservations;
  kubeReserved?: NodeReservations;
  evictionHard?: Record<string, string>;
  mergeDefaultEvictionSettings?: boolean;
  maxPods?: number;
  cgroupDriver?: CgroupDriver;
  enforcePodAllocatable?: boolean;
  podPidsLimit?: number;
  hostCgroupReservations?: HostCgroupReservation[];
  cpuManager?: CpuManagerConfiguration;
  topologyManager?: TopologyManagerConfiguration;
  memoryManager?: MemoryManagerConfiguration;
  userNamespaces?: UserNamespaceConfiguration;
  enableSystemLogHandler?: boolean;
  enableDebuggingHandlers?: boolean;
  allowedUnsafeSysctls?: string[];
  runtimeRequestTimeoutMs?: number;
  clusterDomain?: string;
  clusterDns?: string[];
  resolvConf?: string;
  syncFrequencyMs?: number;
  nodeStatusUpdateFrequencyMs?: number;
  nodeStatusReportFrequencyMs?: number;
  nodeLeaseDurationSeconds?: number;
}

const resources = new Set<string>(["cpu", "memory", "ephemeral-storage", "pid"]);

function nodeDuration(value: unknown, field: string): number | undefined {
  if (value === undefined || value === null || value === "" || value === "0") return undefined;
  if (typeof value !== "string") throw new Error(`${field} must be a duration`);
  const units: Record<string, number> = { ns: 0.000001, us: 0.001, "µs": 0.001, "μs": 0.001,
    ms: 1, s: 1000, m: 60_000, h: 3_600_000 };
  const pattern = /(\d+(?:\.\d*)?|\.\d+)(ns|us|µs|μs|ms|s|m|h)/gy;
  let milliseconds = 0;
  let end = 0;
  for (let match = pattern.exec(value); match !== null; match = pattern.exec(value)) {
    milliseconds += Number(match[1]) * (units[match[2] as string] ?? 0);
    end = pattern.lastIndex;
  }
  if (end !== value.length || !Number.isFinite(milliseconds) || milliseconds > 2_147_483_647) {
    throw new Error(`${field} must be a nonnegative duration within the timer range`);
  }
  return milliseconds === 0 ? undefined : Math.ceil(milliseconds);
}

function reservationList(value: unknown, path: string): NodeReservations | undefined {
  if (value === undefined || value === null) return undefined;
  const entries = record(value);
  if (entries === undefined) throw new Error(`${path} must be a resource map`);
  const result: NodeReservations = {};
  for (const [name, quantity] of Object.entries(entries)) {
    if (!resources.has(name)) throw new Error(`${path} cannot reserve ${name}`);
    if (typeof quantity !== "string" || parseQuantityRatio(quantity) === undefined) {
      throw new Error(`${path}.${name} must be a nonnegative resource quantity`);
    }
    result[name as ReservedResource] = quantity;
  }
  return result;
}

export function parseNodeKubeletConfiguration(source: string): NodeKubeletConfiguration {
  let value: unknown;
  try { value = parseGoYamlConfiguration(source); } catch (error) {
    throw new Error(`invalid kubelet configuration: ${error instanceof Error ? error.message : String(error)}`, { cause: error });
  }
  const config = record(value);
  if (config === undefined || config.apiVersion !== "kubelet.config.k8s.io/v1beta1" || config.kind !== "KubeletConfiguration") {
    throw new Error("node configuration must be a kubelet.config.k8s.io/v1beta1 KubeletConfiguration");
  }
  const fields = new Set(["apiVersion", "kind", "systemReserved", "kubeReserved", "evictionHard", "mergeDefaultEvictionSettings",
    "maxPods", "cgroupDriver", "enforceNodeAllocatable", "podPidsLimit", "systemReservedCgroup", "kubeReservedCgroup",
    "cpuManagerPolicy", "cpuManagerPolicyOptions", "cpuManagerReconcilePeriod", "reservedSystemCPUs",
    "topologyManagerPolicy", "topologyManagerScope", "topologyManagerPolicyOptions", "memoryManagerPolicy", "reservedMemory",
    "failSwapOn", "memorySwap", "memoryThrottlingFactor", "memoryReservationPolicy", "userNamespaces", "enableSystemLogHandler", "enableDebuggingHandlers", "allowedUnsafeSysctls", "runtimeRequestTimeout",
    "clusterDomain", "clusterDNS", "resolvConf", "syncFrequency", "nodeStatusUpdateFrequency",
    "nodeStatusReportFrequency", "nodeLeaseDurationSeconds"]);
  for (const field of Object.keys(config)) {
    if (!fields.has(field)) throw new Error(`unsupported kubelet configuration field ${field}`);
  }
  const result: NodeKubeletConfiguration = {
    systemReserved: reservationList(config.systemReserved, "systemReserved"),
    kubeReserved: reservationList(config.kubeReserved, "kubeReserved"),
    cgroupDriver: parseCgroupDriver(config.cgroupDriver, "cgroupDriver"),
    runtimeRequestTimeoutMs: nodeDuration(config.runtimeRequestTimeout, "runtimeRequestTimeout"),
    clusterDns: clusterDnsAddresses(config.clusterDNS),
    syncFrequencyMs: nodeDuration(config.syncFrequency, "syncFrequency"),
    nodeStatusUpdateFrequencyMs: nodeDuration(config.nodeStatusUpdateFrequency, "nodeStatusUpdateFrequency"),
    nodeStatusReportFrequencyMs: nodeDuration(config.nodeStatusReportFrequency, "nodeStatusReportFrequency"),
  };
  if (config.nodeLeaseDurationSeconds != null && config.nodeLeaseDurationSeconds !== 0) {
    const value = config.nodeLeaseDurationSeconds;
    if (typeof value !== "number" || !Number.isSafeInteger(value) || value < 1 || value > 2_147_483_647) {
      throw new Error("nodeLeaseDurationSeconds must be a positive int32");
    }
    result.nodeLeaseDurationSeconds = value;
  }
  for (const field of ["clusterDomain", "resolvConf"] as const) {
    const value = config[field];
    if (value != null) {
      if (typeof value !== "string") throw new Error(`${field} must be a string`);
      result[field] = value;
    }
  }
  if (config.memoryThrottlingFactor !== undefined && config.memoryThrottlingFactor !== null) {
    const factor = config.memoryThrottlingFactor;
    if (typeof factor !== "number" || !Number.isFinite(factor) || factor <= 0 || factor > 1) {
      throw new Error("memoryThrottlingFactor must be greater than 0 and at most 1");
    }
    result.memoryThrottlingFactor = factor;
  }
  if (config.memoryReservationPolicy !== undefined && config.memoryReservationPolicy !== null && config.memoryReservationPolicy !== "") {
    if (config.memoryReservationPolicy !== "None" && config.memoryReservationPolicy !== "TieredReservation") {
      throw new Error("memoryReservationPolicy must be None or TieredReservation");
    }
    result.memoryReservationPolicy = config.memoryReservationPolicy;
  }
  if (config.allowedUnsafeSysctls !== undefined && config.allowedUnsafeSysctls !== null) {
    if (!Array.isArray(config.allowedUnsafeSysctls) || config.allowedUnsafeSysctls.some((value) => typeof value !== "string")) {
      throw new Error("allowedUnsafeSysctls must be an array of strings");
    }
    new SysctlAllowlist(config.allowedUnsafeSysctls);
    result.allowedUnsafeSysctls = config.allowedUnsafeSysctls as string[];
  }
  for (const field of ["enableSystemLogHandler", "enableDebuggingHandlers"] as const) {
    const value = config[field];
    if (value != null) {
      if (typeof value !== "boolean") throw new Error(`${field} must be a boolean`);
      result[field] = value;
    }
  }
  if (config.userNamespaces !== undefined && config.userNamespaces !== null) {
    const userNamespaces = record(config.userNamespaces);
    if (userNamespaces === undefined || Object.keys(userNamespaces).some((key) => key !== "idsPerPod")) {
      throw new Error("userNamespaces must contain only idsPerPod");
    }
    const ids = userNamespaces.idsPerPod;
    if (ids != null && ids !== 0 && typeof ids !== "number") throw new Error("userNamespaces.idsPerPod must be an integer");
    result.userNamespaces = ids == null || ids === 0 ? {} : { idsPerPod: validateUserNamespaceIdsPerPod(ids as number) };
  }
  if (config.failSwapOn !== undefined && config.failSwapOn !== null) {
    if (typeof config.failSwapOn !== "boolean") throw new Error("failSwapOn must be a boolean");
    result.failSwapOn = config.failSwapOn;
  }
  if (config.memorySwap !== undefined && config.memorySwap !== null) {
    const swap = record(config.memorySwap);
    if (swap === undefined || Object.keys(swap).some((key) => key !== "swapBehavior") ||
      (swap.swapBehavior !== undefined && swap.swapBehavior !== null && swap.swapBehavior !== "" &&
        swap.swapBehavior !== "NoSwap" && swap.swapBehavior !== "LimitedSwap")) {
      throw new Error("memorySwap.swapBehavior must be NoSwap or LimitedSwap");
    }
    result.memorySwap = swap.swapBehavior === "LimitedSwap" || swap.swapBehavior === "NoSwap"
      ? { swapBehavior: swap.swapBehavior } : {};
  }
  const cpuManager: CpuManagerConfiguration = {};
  if (config.cpuManagerPolicy !== undefined && config.cpuManagerPolicy !== null && config.cpuManagerPolicy !== "") {
    if (config.cpuManagerPolicy !== "none" && config.cpuManagerPolicy !== "static") {
      throw new Error("cpuManagerPolicy must be none or static");
    }
    cpuManager.policy = config.cpuManagerPolicy;
  }
  if (config.cpuManagerPolicyOptions !== undefined && config.cpuManagerPolicyOptions !== null) {
    const options = record(config.cpuManagerPolicyOptions);
    if (options === undefined || Object.values(options).some((value) => typeof value !== "string")) {
      throw new Error("cpuManagerPolicyOptions must be a map of strings");
    }
    cpuManager.policyOptions = options as Record<string, string>;
  }
  cpuManager.reconcilePeriodMs = nodeDuration(config.cpuManagerReconcilePeriod, "cpuManagerReconcilePeriod");
  const topologyManager: TopologyManagerConfiguration = {};
  if (config.topologyManagerPolicy !== undefined && config.topologyManagerPolicy !== null && config.topologyManagerPolicy !== "") {
    if (config.topologyManagerPolicy !== "none" && config.topologyManagerPolicy !== "best-effort" &&
      config.topologyManagerPolicy !== "restricted" && config.topologyManagerPolicy !== "single-numa-node") {
      throw new Error("topologyManagerPolicy must be none, best-effort, restricted or single-numa-node");
    }
    topologyManager.policy = config.topologyManagerPolicy;
  }
  if (config.topologyManagerScope !== undefined && config.topologyManagerScope !== null && config.topologyManagerScope !== "") {
    if (config.topologyManagerScope !== "container" && config.topologyManagerScope !== "pod") {
      throw new Error("topologyManagerScope must be container or pod");
    }
    topologyManager.scope = config.topologyManagerScope;
  }
  if (config.topologyManagerPolicyOptions !== undefined && config.topologyManagerPolicyOptions !== null) {
    const options = record(config.topologyManagerPolicyOptions);
    if (options === undefined || Object.values(options).some((value) => typeof value !== "string")) {
      throw new Error("topologyManagerPolicyOptions must be a map of strings");
    }
    topologyManager.policyOptions = options as Record<string, string>;
  }
  if (config.reservedSystemCPUs !== undefined && config.reservedSystemCPUs !== null) {
    if (typeof config.reservedSystemCPUs !== "string") throw new Error("reservedSystemCPUs must be a CPU list");
    const reserved = parseCpuSet(config.reservedSystemCPUs);
    if (reserved.size > 0 && (config.systemReservedCgroup || config.kubeReservedCgroup)) {
      throw new Error("reservedSystemCPUs cannot be combined with reserved cgroups");
    }
    if (reserved.size > 0) cpuManager.reservedSystemCpus = config.reservedSystemCPUs;
  }
  result.cpuManager = cpuManager;
  result.topologyManager = topologyManager;
  const memoryManager: MemoryManagerConfiguration = {};
  if (config.memoryManagerPolicy !== undefined && config.memoryManagerPolicy !== null && config.memoryManagerPolicy !== "") {
    if (config.memoryManagerPolicy !== "None" && config.memoryManagerPolicy !== "Static") {
      throw new Error("memoryManagerPolicy must be None or Static on Linux");
    }
    memoryManager.policy = config.memoryManagerPolicy;
  }
  if (config.reservedMemory !== undefined && config.reservedMemory !== null) {
    if (!Array.isArray(config.reservedMemory)) throw new Error("reservedMemory must be a list");
    const reservations: MemoryReservation[] = [];
    const seen = new Set<number>();
    for (const value of config.reservedMemory as unknown[]) {
      const entry = record(value);
      const limits = record(entry?.limits);
      const node = entry?.numaNode;
      if (typeof node !== "number" || !Number.isSafeInteger(node) || node < 0 || seen.has(node) ||
        limits === undefined || Object.keys(limits).length === 0) throw new Error("Invalid reservedMemory entry");
      const resources: Record<string, string> = {};
      for (const [name, quantity] of Object.entries(limits)) {
        const bytes = memoryQuantity(quantity);
        if (!memoryResource(name) || typeof quantity !== "string" || bytes === undefined || bytes === 0n) {
          throw new Error("Invalid reservedMemory resource: " + name);
        }
        resources[name] = quantity;
      }
      seen.add(node);
      reservations.push({ numaNode: node, limits: resources });
    }
    memoryManager.reservedMemory = reservations;
  }
  result.memoryManager = memoryManager;
  if (config.enforceNodeAllocatable !== undefined && config.enforceNodeAllocatable !== null) {
    const values = config.enforceNodeAllocatable;
    const allowed = new Set(["pods", "none", "system-reserved", "system-reserved-compressible", "kube-reserved", "kube-reserved-compressible"]);
    if (!Array.isArray(values) || values.some((value) => typeof value !== "string" || !allowed.has(value))) {
      throw new Error("enforceNodeAllocatable contains an invalid enforcement mode");
    }
    const modes = new Set(values as string[]);
    if (modes.size !== values.length || (modes.has("none") && modes.size !== 1) ||
        (modes.has("system-reserved") && modes.has("system-reserved-compressible")) ||
        (modes.has("kube-reserved") && modes.has("kube-reserved-compressible"))) {
      throw new Error("enforceNodeAllocatable contains conflicting modes");
    }
    result.enforcePodAllocatable = modes.has("pods");
    const host: HostCgroupReservation[] = [];
    for (const [prefix, cgroup, reservation] of [
      ["system", config.systemReservedCgroup, result.systemReserved],
      ["kube", config.kubeReservedCgroup, result.kubeReserved],
    ] as const) {
      const full = modes.has(`${prefix}-reserved`);
      const compressible = modes.has(`${prefix}-reserved-compressible`);
      if (!full && !compressible) continue;
      if (typeof cgroup !== "string" || cgroup.trim() === "" || reservation === undefined || Object.keys(reservation).length === 0) {
        throw new Error(`${prefix} reserved enforcement requires a cgroup and resource reservations`);
      }
      host.push({ cgroup, resources: reservation, compressible });
    }
    result.hostCgroupReservations = host;
  }
  if (config.podPidsLimit !== undefined && config.podPidsLimit !== null) {
    if (typeof config.podPidsLimit !== "number" || !Number.isSafeInteger(config.podPidsLimit) || config.podPidsLimit < -1) {
      throw new Error("podPidsLimit must be an integer of at least -1");
    }
    result.podPidsLimit = config.podPidsLimit;
  }
  if (config.evictionHard !== undefined && config.evictionHard !== null) {
    const thresholds = record(config.evictionHard);
    if (thresholds === undefined || Object.values(thresholds).some((value) => typeof value !== "string")) {
      throw new Error("evictionHard must be a map of string thresholds");
    }
    result.evictionHard = thresholds as Record<string, string>;
  }
  if (config.mergeDefaultEvictionSettings !== undefined && config.mergeDefaultEvictionSettings !== null) {
    if (typeof config.mergeDefaultEvictionSettings !== "boolean") throw new Error("mergeDefaultEvictionSettings must be a boolean");
    result.mergeDefaultEvictionSettings = config.mergeDefaultEvictionSettings;
  }
  if (config.maxPods !== undefined && config.maxPods !== null) {
    if (typeof config.maxPods !== "number" || !Number.isSafeInteger(config.maxPods) || config.maxPods < 0 || config.maxPods > 2_147_483_647) {
      throw new Error("maxPods must be a nonnegative int32");
    }
    result.maxPods = config.maxPods === 0 ? undefined : config.maxPods;
  }
  return result;
}

export function readNodeKubeletConfiguration(path: string | undefined): NodeKubeletConfiguration {
  return path === undefined || path.trim() === "" ? {} : parseNodeKubeletConfiguration(readFileSync(path, "utf8"));
}

export function nodeReservedAmount(resource: ReservedResource, ...reservations: Array<NodeReservations | undefined>): bigint {
  let total = 0n;
  for (const reservation of reservations) {
    const value = reservation?.[resource];
    if (value === undefined) continue;
    const ratio = parseQuantityRatio(value);
    if (ratio === undefined) throw new Error(`invalid node reservation for ${resource}: ${value}`);
    if (resource === "cpu") {
      // Match kubelet's conversion from microcores to millicores.
      const micros = (ratio.numerator * 1_000_000n + ratio.denominator - 1n) / ratio.denominator;
      total += (micros + 500n) / 1_000n;
    } else {
      total += parseResourceQuantity(value, resource) ?? 0n;
    }
  }
  return total;
}

export function allocatableAmount(resource: ReservedResource, capacity: bigint, reserved: bigint, extra = 0n): bigint {
  if (reserved > capacity) throw new Error(`node ${resource} reservation exceeds capacity`);
  return capacity > reserved + extra ? capacity - reserved - extra : 0n;
}
