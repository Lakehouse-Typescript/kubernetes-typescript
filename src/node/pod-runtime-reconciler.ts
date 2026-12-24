import { record, records } from "../api/json.js";
import { readFileSync } from "node:fs";
import { chmod, mkdir, readFile, readdir, rm, stat, statfs, writeFile } from "node:fs/promises";
import { dirname, isAbsolute, join, relative, resolve, sep } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { isDeepStrictEqual } from "node:util";
import { normalizeKubernetesJsonTimes } from "../api/kubernetes-json-times.js";
import { KubernetesApiClient, KubernetesApiError } from "./kubernetes-api-client.js";
import type { NetworkPolicyProtection } from "./network-policy-agent.js";
import { ProbeRunner } from "./probe-runner.js";
import { effectivePodResourceState, podLevelResizeChanged, podWithReportedLevelResources } from "./pod-resource-state.js";
import {
  PodVolumeManager,
  type ContainerRuntimeSettings,
  type CsiVolumeReports,
  type CsiVolumeStats,
  type PreparedPodVolumes,
} from "./pod-volume-manager.js";
import { imagePullCredentials } from "./registry-credentials.js";
import { ImageCredentialProviders } from "./image-credential-providers.js";
import { ImagePullRecords } from "./image-pull-records.js";
import { ImagePullCoordinator } from "./image-pull-coordinator.js";
import { SysctlAllowlist } from "./sysctl-allowlist.js";
import { imageRuntimeKey } from "./image-runtime-key.js";
import type { ImageSpec } from "../runtime/generated/runtime/v1/ImageSpec.js";
import type { Image__Output } from "../runtime/generated/runtime/v1/Image.js";
import { parseImageReference } from "../api/image-reference.js";
import type { TrackedImageCredential } from "./image-pull-credentials.js";
import type { CsiNodePluginManager } from "./csi-node-plugins.js";
import type { DRANodePluginManager } from "./dra-node-plugins.js";
import { CriV1Client } from "../runtime/cri-client.js";
import { parseResourceQuantity } from "../scheduler/quantities.js";
import { podLimits, podRequests, podRequestsForScheduling } from "../scheduler/default-scheduler.js";
import type { KubernetesObject, StatusCause } from "../api/types.js";
import { validateUserNamespaces } from "../api/pod-user-namespaces.js";
import { hostPortReservationsConflict, hostPortsForPod } from "../api/pod-host-ports.js";
import { getPodQosClass, type PodQosOptions } from "../api/pod-qos.js";
import type { NodeSwap } from "./node-swap.js";
import { podCgroupParent, type CgroupDriver } from "./node-cgroups.js";
import { expandedPodCgroupResources, type LinuxPodCgroups, type PodCgroupResources } from "./linux-pod-cgroups.js";
import { CpuManagerAdmissionError, type CpuManager } from "./cpu-manager.js";
import { MemoryManagerAdmissionError, type MemoryManager } from "./memory-manager.js";
import type { DeviceManager } from "./device-manager.js";
import { TopologyAffinityError } from "./topology-manager.js";
import type { ContainerConfig } from "../runtime/generated/runtime/v1/ContainerConfig.js";
import type { CreateContainerRequest } from "../runtime/generated/runtime/v1/CreateContainerRequest.js";
import type { LinuxContainerResources } from "../runtime/generated/runtime/v1/LinuxContainerResources.js";
import type { SecurityProfile } from "../runtime/generated/runtime/v1/SecurityProfile.js";
import type { PodSandboxConfig } from "../runtime/generated/runtime/v1/PodSandboxConfig.js";
import type { UserNamespace } from "../runtime/generated/runtime/v1/UserNamespace.js";
import { Signal as CriSignal } from "../runtime/generated/runtime/v1/Signal.js";
import { parsePodLogOptions } from "../api/pod-log-options.js";
import { requiredNodeFeatures } from "../scheduler/node-declared-features.js";
import { openContainerLogs } from "./container-logs.js";
import { rotateContainerLog } from "./container-log-rotation.js";
import { formPodDnsConfig, parseNodeResolverConfig, type PodDnsSettings } from "./pod-dns-config.js";
import { managedPodHosts, podIpsFromStatus, podKernelHostname } from "./pod-hosts-file.js";
import { hostNetworkPodIps, nodeStatusHostIps, orderedNodeIps, orderedPodIps } from "./pod-network-status.js";
import { createTerminationFile, limitTerminationMessage, terminationContainerPath, terminationFilePath, terminationMessage } from "./termination-message.js";
import { PodUserNamespaces } from "./pod-user-namespaces.js";
import { podReadiness } from "./pod-readiness.js";
import { needsImageUser, runAsNonRootError } from "./run-as-non-root.js";
import { PodEventRecorder } from "./pod-event-recorder.js";
import { containerAnnotations } from "./container-annotations.js";
import { podActiveDeadline } from "./pod-active-deadline.js";
import { decreasingMemoryLimits, memoryResizeError } from "./pod-memory-resize.js";
import { containerMemoryQoS, podMemoryQoS, type MemoryQoSContext } from "./memory-qos.js";
import { PodStreamError } from '../error-definitions.js';


type JsonRecord = Record<string, unknown>;
type ContainerState = "running" | "waiting" | "terminated";
type ProbeType = "startup" | "readiness" | "liveness";

interface ContainerOutcome {
  status: JsonRecord;
  state: ContainerState;
  exitCode?: number;
  runtimeId?: string;
  resourcesApplied?: boolean;
  restartRequested?: boolean;
  restartAllRequested?: boolean;
}

type ImageResolution = { reference: string; runtimeHandler?: string } | { reason: string; message: string };

interface RetryState {
  retryAt: number;
  delayMs: number;
  /** Only for containers: when the last restart was decided, and what the container looked like then. */
  restartedAt?: number;
  configuration?: string;
}

interface PendingPodReconciliation {
  pod: KubernetesObject;
  signal?: AbortSignal;
}

interface ProbeTarget {
  pod: KubernetesObject;
  container: JsonRecord;
  runtimeId: string;
  podIp: string;
  type: ProbeType;
  probe: JsonRecord;
}

interface ProbeState {
  target: ProbeTarget;
  containerId: string;
  nextProbeAt: number;
  consecutiveSuccesses: number;
  consecutiveFailures: number;
  passed: boolean;
  /** The container has to stop. Nothing probes it again until a new one runs. */
  failed: boolean;
  running: boolean;
  stop: AbortController;
}

interface ContainerStorageSample {
  podUid: string;
  containerName: string;
  containerId: string;
  writableBytes: bigint;
  memoryBytes: bigint;
  logDirectory?: string;
  logPathAvailable: boolean;
}

interface ContainerLogPaths {
  expiresAt: number;
  active: boolean;
  paths: Map<string, string | undefined>;
  expiry: NodeJS.Timeout;
}

const containerLogPathCacheDurationMs = 60_000;
const containerLogPathCacheLimit = 4_096;

function containerLogPathKey(sample: ContainerStorageSample): string {
  return `${sample.podUid}\0${sample.containerId}\0${sample.containerName}`;
}

function setContainerLogDirectory(sample: ContainerStorageSample, podLogRoot: string, logPath: string | undefined): void {
  sample.logPathAvailable = true;
  sample.logDirectory = logPath === undefined || logPath === "" ? join(podLogRoot, sample.containerName) :
    isAbsolute(logPath) ? dirname(logPath) : join(podLogRoot, dirname(logPath));
}

interface CachedCsiVolumeReports {
  observedAt: number;
  reports: CsiVolumeReports;
}

interface RuntimeMountCapabilities {
  handlers: Map<string, { recursiveReadOnlyMounts: boolean; userNamespaces: boolean }>;
  mountOptions: boolean;
  userNamespacesHostNetwork: boolean;
}

interface PodResizeAdmission {
  changed: boolean;
  admitted: boolean;
  reason?: "Deferred" | "Infeasible";
  message?: string;
}

interface PodContainerContext {
  pod: KubernetesObject;
  spec: JsonRecord;
  previousStatus: JsonRecord;
  baseStatus: JsonRecord;
  sandbox: { id: string; config: PodSandboxConfig };
  name: string;
  namespace: string;
  uid: string;
  podIp: string | undefined;
  preparedVolumes: PreparedPodVolumes;
  resizeAdmission: PodResizeAdmission;
  initContainers: JsonRecord[];
  signal?: AbortSignal;
}

interface ApplicationContainerResult {
  statuses: JsonRecord[];
  running: boolean;
  waiting: boolean;
  failed: boolean;
  restartRequested: boolean;
  complete: boolean;
}

class PodResizeError extends Error {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = "PodResizeError";
  }
}

class PodStatusNotFoundError extends Error {}

class PodVolumeSetupError extends Error {
  constructor(cause: unknown) {
    super(cause instanceof Error ? cause.message : String(cause), { cause });
    this.name = "PodVolumeSetupError";
  }
}

export type NodePressureResource = "memory" | "nodefs" | "imagefs" | "pid";

export interface PodRuntimeResourceUsage {
  memoryBytes: bigint;
  imageFilesystemBytes: bigint;
  nodeFilesystemBytes?: bigint;
}

export type PodStreamOperation = "exec" | "attach" | "portforward";

export interface PodStreamingRequest {
  operation: PodStreamOperation;
  namespace: string;
  podName: string;
  podUid: string;
  containerName?: string;
  query: URLSearchParams;
  signal?: AbortSignal;
}

export { PodStreamError } from '../error-definitions.js';

// The kubelet's defaults: the first restart comes at once, the next ones wait 10, 20, 40, 80, 160 and then 300 seconds.
const initialRestartDelayMs = 10_000;
const maxRestartDelayMs = 300_000;
const maxPodRetryDelayMs = 10_000;
const maxVolumeRetryDelayMs = 120_000;

const podUidLabel = "io.kubernetes.pod.uid";
const podNameLabel = "io.kubernetes.pod.name";
const podNamespaceLabel = "io.kubernetes.pod.namespace";
const nodeOwnerLabel = "kubernetes-typescript.io/node-name";
const containerNameLabel = "io.kubernetes.container.name";
const containerTypeLabel = "io.kubernetes.container.type";
const initContainerIndexLabel = "io.kubernetes.container.init-index";
const containerRestartPolicyLabel = "io.kubernetes.container.restart-policy";
const defaultProcMaskedPaths = [
  "/proc/asound",
  "/proc/acpi",
  "/proc/interrupts",
  "/proc/kcore",
  "/proc/keys",
  "/proc/latency_stats",
  "/proc/timer_list",
  "/proc/timer_stats",
  "/proc/sched_debug",
  "/proc/scsi",
  "/sys/firmware",
  "/sys/devices/virtual/powercap",
];
const defaultProcReadonlyPaths = [
  "/proc/bus",
  "/proc/fs",
  "/proc/irq",
  "/proc/sys",
  "/proc/sysrq-trigger",
];


function stringValue(value: unknown): string | undefined {
  return typeof value === "string" ? value : undefined;
}

function compareCreatedAtNewestFirst(
  left: { created_at?: string | number | bigint | null },
  right: { created_at?: string | number | bigint | null },
): number {
  const leftCreatedAt = BigInt(left.created_at || "0");
  const rightCreatedAt = BigInt(right.created_at || "0");
  return rightCreatedAt > leftCreatedAt ? 1 : rightCreatedAt < leftCreatedAt ? -1 : 0;
}

function numberValue(value: unknown): number | undefined {
  const result = typeof value === "number" ? value : typeof value === "string" ? Number(value) : Number.NaN;
  return Number.isSafeInteger(result) ? result : undefined;
}

function stringMap(value: unknown): Record<string, string> {
  const result: Record<string, string> = {};
  const source = record(value);
  if (source === undefined) return result;
  for (const [key, entry] of Object.entries(source)) {
    if (typeof entry === "string") result[key] = entry;
  }
  return result;
}

function keyForPod(namespace: string, name: string, uid: string): string {
  return `${namespace}/${name}/${uid}`;
}

function encodePath(value: string): string {
  return encodeURIComponent(value);
}

function quantity(value: unknown, resourceName: string): bigint | undefined {
  return parseResourceQuantity(value, resourceName);
}

function resourceRequirements(value: unknown): JsonRecord {
  return structuredClone(record(value) ?? {});
}

function resourceRequests(value: unknown): JsonRecord {
  return structuredClone(record(record(value)?.requests) ?? {});
}

function withResourceStatus(status: JsonRecord, resources: unknown, allocatedResources?: unknown): JsonRecord {
  const requirements = resourceRequirements(resources);
  return {
    ...status,
    resources: requirements,
    allocatedResources: structuredClone(record(allocatedResources) ?? resourceRequests(requirements)),
  };
}

function resourceQuantity(resources: unknown, section: "requests" | "limits", name: "cpu" | "memory"): bigint | undefined {
  return quantity(record(record(resources)?.[section])?.[name], name);
}

function resizeResourcesChanged(current: unknown, desired: unknown): boolean {
  for (const section of ["requests", "limits"] as const) {
    for (const name of ["cpu", "memory"] as const) {
      if (resourceQuantity(current, section, name) !== resourceQuantity(desired, section, name)) return true;
    }
  }
  return false;
}

function resizeRequiresRestart(spec: JsonRecord, current: unknown, desired: unknown): boolean {
  const policies = records(spec.resizePolicy);
  return policies.some((policy) => {
    const name = stringValue(policy.resourceName);
    return policy.restartPolicy === "RestartContainer" && (name === "cpu" || name === "memory") &&
      (["requests", "limits"] as const).some((section) =>
        resourceQuantity(current, section, name) !== resourceQuantity(desired, section, name));
  });
}

function withContainerResourceState(
  outcome: ContainerOutcome,
  spec: JsonRecord,
  previousStatus: JsonRecord | undefined,
  resizeAdmitted: boolean,
): ContainerOutcome {
  const desired = resourceRequirements(spec.resources);
  const previous = record(previousStatus?.resources);
  const changed = previous !== undefined && resizeResourcesChanged(previous, desired);
  const keepPrevious = changed && (!resizeAdmitted || outcome.resourcesApplied !== true);
  const resources = keepPrevious ? previous : record(outcome.status.resources) ?? desired;
  const allocated = keepPrevious
    ? record(previousStatus?.allocatedResources) ?? resourceRequests(resources)
    : record(outcome.status.allocatedResources) ?? record(previousStatus?.allocatedResources) ?? resourceRequests(resources);
  return { ...outcome, status: withResourceStatus(outcome.status, resources, allocated) };
}

function runtimeTimestamp(value: unknown): string | undefined {
  if (typeof value !== "string" && typeof value !== "number") return undefined;
  try {
    const nanos = BigInt(value);
    if (nanos <= 0n) return undefined;
    const milliseconds = nanos / 1_000_000n;
    if (milliseconds > BigInt(Number.MAX_SAFE_INTEGER)) return undefined;
    return new Date(Number(milliseconds)).toISOString();
  } catch {
    return undefined;
  }
}

function setCondition(
  conditions: JsonRecord[],
  type: string,
  status: "True" | "False" | "Unknown",
  reason: string,
  message: string,
  now: string,
): JsonRecord[] {
  const existing = conditions.find((condition) => condition.type === type);
  const transitionTime = existing?.status === status && typeof existing.lastTransitionTime === "string"
    ? existing.lastTransitionTime
    : now;
  const probeTime = existing?.status === status && existing.reason === reason && existing.message === message &&
    typeof existing.lastProbeTime === "string"
    ? existing.lastProbeTime
    : now;
  const updated = {
    type,
    status,
    reason,
    message,
    lastProbeTime: probeTime,
    lastTransitionTime: transitionTime,
  };
  return [...conditions.filter((condition) => condition.type !== type), updated];
}

function isRestartable(restartPolicy: string, exitCode: number): boolean {
  return restartPolicy === "Always" || (restartPolicy === "OnFailure" && exitCode !== 0);
}

function restartActionForContainer(
  container: JsonRecord,
  podRestartPolicy: string,
  exitCode: number,
  init: boolean,
): "Restart" | "RestartAllContainers" | undefined {
  const restartPolicy = stringValue(container.restartPolicy);
  if (restartPolicy !== undefined) {
    for (const rule of records(container.restartPolicyRules)) {
      const exitCodes = record(rule.exitCodes);
      if (exitCodes === undefined) continue;
      const values = Array.isArray(exitCodes.values)
        ? exitCodes.values.map(numberValue).filter((value): value is number => value !== undefined)
        : [];
      const containsExitCode = values.includes(exitCode);
      const matches = exitCodes.operator === "In"
        ? containsExitCode
        : exitCodes.operator === "NotIn"
          ? !containsExitCode
          : false;
      if (!matches) continue;
      if (rule.action === "Restart") return "Restart";
      if (rule.action === "RestartAllContainers") return "RestartAllContainers";
      break;
    }
  }

  const effectivePolicy = restartPolicy ?? podRestartPolicy;
  if (init && !isRestartableInitContainer(container)) {
    return exitCode !== 0 && effectivePolicy !== "Never" ? "Restart" : undefined;
  }
  return isRestartable(effectivePolicy, exitCode) ? "Restart" : undefined;
}

function isRestartableInitContainer(container: JsonRecord): boolean {
  return stringValue(container.restartPolicy) === "Always";
}

function containerId(runtimeName: string, id: string): string {
  return `${runtimeName || "cri"}://${id}`;
}

function containerState(value: unknown): string {
  return typeof value === "string" ? value : "CONTAINER_UNKNOWN";
}

function criStopSignal(value: string): ContainerConfig["stop_signal"] | undefined {
  const key = `SIGNAL_${value.replaceAll("+", "PLUS").replaceAll("-", "MINUS")}`;
  const signal = (CriSignal as unknown as Record<string, unknown>)[key];
  return typeof signal === "string" ? signal as ContainerConfig["stop_signal"] : undefined;
}

function kubernetesStopSignal(value: unknown): string | undefined {
  if (typeof value !== "string" || value === CriSignal.SIGNAL_RUNTIME_DEFAULT) return undefined;
  const key = Object.entries(CriSignal).find(([, signal]) => signal === value)?.[0];
  return key?.slice("SIGNAL_".length).replaceAll("PLUS", "+").replaceAll("MINUS", "-");
}

function podStatusPath(namespace: string, name: string): string {
  return `/api/v1/namespaces/${encodePath(namespace)}/pods/${encodePath(name)}`;
}

function wrappedBytes(value: unknown): bigint {
  const parsed = record(value)?.value;
  if (typeof parsed !== "string" && typeof parsed !== "number" && typeof parsed !== "bigint") return 0n;
  try {
    const bytes = BigInt(parsed);
    return bytes > 0n ? bytes : 0n;
  } catch {
    return 0n;
  }
}

function wrappedUint64(value: unknown): bigint | undefined {
  const parsed = record(value)?.value;
  if (typeof parsed !== "string" && typeof parsed !== "number" && typeof parsed !== "bigint") return undefined;
  try {
    const result = BigInt(parsed);
    return result >= 0n ? result : undefined;
  } catch {
    return undefined;
  }
}

function criTimestamp(value: unknown, fallback: string): string {
  if (typeof value !== "string" && typeof value !== "number" && typeof value !== "bigint") return fallback;
  try {
    const nanoseconds = BigInt(value);
    if (nanoseconds <= 0n) return fallback;
    const milliseconds = Number(nanoseconds / 1_000_000n);
    return Number.isFinite(milliseconds) ? new Date(milliseconds).toISOString() : fallback;
  } catch {
    return fallback;
  }
}

function criCpuStats(value: unknown, fallbackTime: string): JsonRecord | undefined {
  const cpu = record(value);
  if (cpu === undefined) return undefined;
  const usageCoreNanoSeconds = wrappedUint64(cpu.usage_core_nano_seconds);
  const usageNanoCores = wrappedUint64(cpu.usage_nano_cores);
  return {
    time: criTimestamp(cpu.timestamp, fallbackTime),
    ...(usageCoreNanoSeconds === undefined ? {} : { usageCoreNanoSeconds }),
    ...(usageNanoCores === undefined ? {} : { usageNanoCores }),
  };
}

function criMemoryStats(value: unknown, fallbackTime: string): JsonRecord | undefined {
  const memory = record(value);
  if (memory === undefined) return undefined;
  const availableBytes = wrappedUint64(memory.available_bytes);
  const usageBytes = wrappedUint64(memory.usage_bytes);
  const workingSetBytes = wrappedUint64(memory.working_set_bytes);
  const rssBytes = wrappedUint64(memory.rss_bytes);
  const pageFaults = wrappedUint64(memory.page_faults);
  const majorPageFaults = wrappedUint64(memory.major_page_faults);
  return {
    time: criTimestamp(memory.timestamp, fallbackTime),
    ...(availableBytes === undefined ? {} : { availableBytes }),
    ...(usageBytes === undefined ? {} : { usageBytes }),
    ...(workingSetBytes === undefined ? {} : { workingSetBytes }),
    ...(rssBytes === undefined ? {} : { rssBytes }),
    ...(pageFaults === undefined ? {} : { pageFaults }),
    ...(majorPageFaults === undefined ? {} : { majorPageFaults }),
  };
}

async function criFilesystemStats(
  value: unknown,
  fallbackTime: string,
  filesystemCache: Map<string, Promise<JsonRecord | undefined>>,
): Promise<JsonRecord | undefined> {
  const filesystem = record(value);
  if (filesystem === undefined) return undefined;
  const usedBytes = wrappedUint64(filesystem.used_bytes);
  const inodesUsed = wrappedUint64(filesystem.inodes_used);
  const result: JsonRecord = {
    time: criTimestamp(filesystem.timestamp, fallbackTime),
    ...(usedBytes === undefined ? {} : { usedBytes }),
    ...(inodesUsed === undefined ? {} : { inodesUsed }),
  };
  const mountpoint = stringValue(record(filesystem.fs_id)?.mountpoint);
  if (mountpoint === undefined || mountpoint === "") {
    return usedBytes === undefined && inodesUsed === undefined ? undefined : result;
  }
  let filesystemStats = filesystemCache.get(mountpoint);
  if (filesystemStats === undefined) {
    filesystemStats = statfs(mountpoint, { bigint: true }).then((stats) => ({
      availableBytes: stats.bavail * stats.bsize,
      capacityBytes: stats.blocks * stats.bsize,
      inodesFree: stats.ffree,
      inodes: stats.files,
    })).catch(() => undefined);
    filesystemCache.set(mountpoint, filesystemStats);
  }
  return { ...(await filesystemStats), ...result };
}

function findContainerStatus(value: unknown[] | undefined, name: string): JsonRecord | undefined {
  if (value === undefined) return undefined;
  for (const entry of value) {
    const item = record(entry);
    if (item?.name === name) return item;
  }
  return undefined;
}

function containerStatusForStats(
  pod: KubernetesObject, name: string, indexes: Map<string, Map<string, JsonRecord>>, uid: string,
): JsonRecord | undefined {
  const existing = indexes.get(uid);
  if (existing !== undefined) return existing.get(name);
  const status = record(pod.status) ?? {};
  const init = Array.isArray(status.initContainerStatuses) ? status.initContainerStatuses : undefined;
  const regular = Array.isArray(status.containerStatuses) ? status.containerStatuses : undefined;
  const ephemeral = Array.isArray(status.ephemeralContainerStatuses) ? status.ephemeralContainerStatuses : undefined;
  if ((init?.length ?? 0) + (regular?.length ?? 0) + (ephemeral?.length ?? 0) >= 8) {
    const index = new Map<string, JsonRecord>();
    for (const list of [init, regular, ephemeral]) {
      if (list === undefined) continue;
      for (const entry of list) {
        const item = record(entry), key = stringValue(item?.name);
        if (item !== undefined && key !== undefined && !index.has(key)) index.set(key, item);
      }
    }
    indexes.set(uid, index);
    return index.get(name);
  }
  return findContainerStatus(init, name) ?? findContainerStatus(regular, name) ?? findContainerStatus(ephemeral, name);
}

function criNetworkInterface(value: unknown): JsonRecord | undefined {
  const network = record(value);
  if (network === undefined) return undefined;
  const name = stringValue(network.name);
  if (name === undefined) return undefined;
  const rxBytes = wrappedUint64(network.rx_bytes);
  const rxErrors = wrappedUint64(network.rx_errors);
  const txBytes = wrappedUint64(network.tx_bytes);
  const txErrors = wrappedUint64(network.tx_errors);
  return {
    name,
    ...(rxBytes === undefined ? {} : { rxBytes }),
    ...(rxErrors === undefined ? {} : { rxErrors }),
    ...(txBytes === undefined ? {} : { txBytes }),
    ...(txErrors === undefined ? {} : { txErrors }),
  };
}

function criNetworkStats(value: unknown, fallbackTime: string): JsonRecord | undefined {
  const network = record(value);
  if (network === undefined) return undefined;
  const defaultInterface = criNetworkInterface(network.default_interface);
  const interfaces = records(network.interfaces).flatMap((entry) => {
    const mapped = criNetworkInterface(entry);
    return mapped === undefined ? [] : [mapped];
  });
  return {
    time: criTimestamp(network.timestamp, fallbackTime),
    ...(defaultInterface ?? {}),
    ...(interfaces.length === 0 ? {} : { interfaces }),
  };
}

function criProcessStats(value: unknown): JsonRecord | undefined {
  const count = wrappedUint64(record(value)?.process_count);
  return count === undefined ? undefined : { processCount: count };
}

function containerEphemeralStorageLimit(container: JsonRecord): bigint | undefined {
  const resources = record(container.resources) ?? {};
  const limits = record(resources.limits) ?? {};
  return parseResourceQuantity(limits["ephemeral-storage"], "ephemeral-storage");
}

function podEphemeralStorageLimit(pod: KubernetesObject): bigint | undefined {
  const spec = record(pod.spec)!;
  let total = 0n;
  let restartableInitTotal = 0n;
  let peakInitTotal = 0n;
  let hasLimit = false;
  for (const container of records(spec.containers)) {
    const limit = containerEphemeralStorageLimit(container);
    if (limit !== undefined) hasLimit = true;
    total += limit ?? 0n;
  }
  for (const container of records(spec.initContainers)) {
    const limit = containerEphemeralStorageLimit(container);
    if (limit !== undefined) hasLimit = true;
    if (isRestartableInitContainer(container)) {
      restartableInitTotal += limit ?? 0n;
      total += limit ?? 0n;
      if (restartableInitTotal > peakInitTotal) peakInitTotal = restartableInitTotal;
    } else {
      const initTotal = restartableInitTotal + (limit ?? 0n);
      if (initTotal > peakInitTotal) peakInitTotal = initTotal;
    }
  }
  if (!hasLimit) return undefined;
  if (peakInitTotal > total) total = peakInitTotal;
  const overhead = parseResourceQuantity(record(spec.overhead)?.["ephemeral-storage"], "ephemeral-storage");
  if (total > 0n && overhead !== undefined) total += overhead;
  return total;
}

function podResourceRequest(pod: KubernetesObject, resourceName: string): bigint {
  const spec = record(pod.spec)!;
  if (resourceName === "memory") {
    const podResources = record(spec.resources) ?? {};
    const podRequests = record(podResources.requests) ?? {};
    const podRequest = parseResourceQuantity(podRequests.memory, "memory");
    if (podRequest !== undefined) return podRequest;
  }
  let applicationTotal = 0n;
  let restartableInitTotal = 0n;
  let peakInitTotal = 0n;
  for (const container of records(spec.containers)) {
    const requests = record(record(container.resources)?.requests) ?? {};
    applicationTotal += parseResourceQuantity(requests[resourceName], resourceName) ?? 0n;
  }
  for (const container of records(spec.initContainers)) {
    const requests = record(record(container.resources)?.requests) ?? {};
    const request = parseResourceQuantity(requests[resourceName], resourceName) ?? 0n;
    if (isRestartableInitContainer(container)) {
      restartableInitTotal += request;
      if (restartableInitTotal > peakInitTotal) peakInitTotal = restartableInitTotal;
    } else {
      const initPhaseTotal = restartableInitTotal + request;
      if (initPhaseTotal > peakInitTotal) peakInitTotal = initPhaseTotal;
    }
  }
  let total = applicationTotal + restartableInitTotal;
  if (peakInitTotal > total) total = peakInitTotal;
  const overhead = parseResourceQuantity(record(spec.overhead)?.[resourceName], resourceName);
  if (total > 0n && overhead !== undefined) total += overhead;
  return total;
}

function isCriticalPod(pod: KubernetesObject): boolean {
  const metadata = pod.metadata;
  const spec = record(pod.spec) ?? {};
  const annotations = record(metadata.annotations) ?? {};
  return (numberValue(spec.priority) ?? 0) >= 2_000_000_000 ||
    annotations["scheduler.alpha.kubernetes.io/critical-pod"] === "" ||
    annotations["kubernetes.io/config.source"] === "file" ||
    annotations["kubernetes.io/config.source"] === "http";
}

function humanBytes(value: bigint): string {
  return `${value} bytes`;
}

/** The grace period in seconds of each reconciliation that stops its Pod. */
const stoppingReconciliations = new WeakMap<AbortController, number>();

/** The gRPC codes UNAVAILABLE and DEADLINE_EXCEEDED, as during a restart of the container runtime. */
function isRuntimeUnreachable(error: unknown): boolean {
  return error instanceof Error && "code" in error && (error.code === 14 || error.code === 4);
}

function mustStop(pod: KubernetesObject): boolean {
  const phase = record(pod.status)?.phase;
  const deadline = podActiveDeadline(pod);
  return pod.metadata.deletionTimestamp !== undefined || phase === "Succeeded" || phase === "Failed" ||
    (deadline !== undefined && deadline <= Date.now());
}

export class PodRuntimeReconciler {
  private readonly nodeIps: string[];
  private hostIps: string[];
  private cgroupDriver?: CgroupDriver;
  private cgroups?: LinuxPodCgroups;
  private memoryQoS?: MemoryQoSContext;
  private cpuManager?: CpuManager;
  private memoryManager?: MemoryManager;
  private deviceManager?: DeviceManager;
  private swap?: NodeSwap;
  private resourceHealth = { enabled: true, message: true };
  private resourceManagerOperations: Promise<void> = Promise.resolve();
  private readonly lastCpuSets = new Map<string, string>();
  private readonly retryStates = new Map<string, RetryState>();
  private readonly volumeSetupFailures = new Map<string, string>();
  private readonly probeStates = new Map<string, ProbeState>();
  private sysctlAllowlist = new SysctlAllowlist();
  private podEvents?: PodEventRecorder;
  private readonly activePods = new Map<string, KubernetesObject>();
  private readonly admissionRejections = new Map<string, Promise<void>>();
  private readonly pendingPods = new Map<string, PendingPodReconciliation>();
  private readonly reconciliations = new Map<string, Promise<void>>();
  private readonly reconciliationControllers = new Map<string, AbortController>();
  private readonly retiredPods = new Map<string, number>();
  private readonly retirements = new Map<string, Promise<void>>();
  private readonly stoppingPods = new Set<string>();
  private readonly shutdownPodStatuses = new Map<string, JsonRecord>();
  private nodeShuttingDown = false;
  private readonly evictionsInProgress = new Set<string>();
  private readonly evictedPods = new Set<string>();
  private readonly deadlineExceededPods = new Set<string>();
  private readonly csiVolumeReportsByPod = new Map<string, CachedCsiVolumeReports>();
  private containerLogPaths?: ContainerLogPaths;
  private containerStatsError = "";
  private containerRelistError = "";
  private relistingContainers = false;
  private containerStatsAvailable = false;
  private sandboxStatsError = "";
  private readonly probeRunner: ProbeRunner;
  private readonly volumeManager: PodVolumeManager;

  async volumesInUse(): Promise<string[]> {
    return this.volumeManager.volumesInUse();
  }

  /** Sets how to publish the volumes in use. A mount waits until that is done. */
  configureVolumesInUse(report: (signal?: AbortSignal) => Promise<void>): void {
    this.volumeManager.configureVolumesInUse(report);
  }
  private readonly userNamespaces?: PodUserNamespaces;
  private readonly userNamespacesHostNetwork: boolean;
  private readonly imageCredentialProviders: ImageCredentialProviders;
  private readonly imagePullRecords: ImagePullRecords;
  private readonly imagePullCoordinator: ImagePullCoordinator;
  private readonly imageVolumePulls = new WeakMap<PreparedPodVolumes, Promise<Map<string, ImageResolution>>>();
  private runtimeMountCapabilities?: { expiresAt: number; value: RuntimeMountCapabilities };
  private runtimeMountRefresh?: Promise<RuntimeMountCapabilities>;
  private clusterDnsIps: string[] = [];
  private readonly clusterDomain: string;
  private readonly resolvConf: string;
  private readonly seccompProfileDirectory: string;

  configureCgroups(driver: CgroupDriver, cgroups: LinuxPodCgroups): void {
    if (this.cgroupDriver !== undefined && this.cgroupDriver !== driver) throw new Error("Pod cgroup driver cannot change while running");
    this.cgroupDriver = driver;
    this.cgroups = cgroups;
  }

  configureMemoryQoS(context: MemoryQoSContext): void {
    this.memoryQoS = context;
  }

  configureCpuManager(manager: CpuManager | undefined): void {
    this.cpuManager = manager;
  }

  configureMemoryManager(manager: MemoryManager | undefined): void {
    this.memoryManager = manager;
  }

  configureDeviceManager(manager: DeviceManager): void {
    this.deviceManager = manager;
  }

  configureResourceHealth(options: { enabled: boolean; message: boolean }): void {
    this.resourceHealth = options;
  }

  configureSwap(swap: NodeSwap): void {
    this.swap = swap;
    this.volumeManager.configureTmpfsNoSwap(swap.tmpfsNoSwap);
  }

  private withResourceHealth(pod: KubernetesObject, status: JsonRecord): JsonRecord {
    if (status.phase === "Succeeded" || status.phase === "Failed" || !Array.isArray(status.containerStatuses)) return status;
    const specs = new Map(records(record(pod.spec)?.containers).flatMap((container) =>
      typeof container.name === "string" ? [[container.name, container] as const] : []));
    return {
      ...status,
      containerStatuses: records(status.containerStatuses).map((container) => {
        const name = stringValue(container.name);
        const spec = name === undefined ? undefined : specs.get(name);
        const resources = !this.resourceHealth.enabled || name === undefined || spec === undefined ? [] : [
          ...(this.deviceManager?.resourceStatus(pod.metadata.uid ?? "", name) ?? []),
          ...this.draPlugins.resourceStatus(pod, spec, this.resourceHealth.message),
        ];
        const next = { ...container };
        if (resources.length > 0) next.allocatedResourcesStatus = resources;
        else delete next.allocatedResourcesStatus;
        return next;
      }),
    };
  }

  async refreshResourceHealth(signal: AbortSignal): Promise<void> {
    if (!this.resourceHealth.enabled) return;
    for (const pod of this.activePods.values()) {
      if (signal.aborted) return;
      const status = record(pod.status) ?? {};
      if (JSON.stringify(status.containerStatuses) === JSON.stringify(this.withResourceHealth(pod, status).containerStatuses)) continue;
      const namespace = stringValue(pod.metadata.namespace);
      const name = stringValue(pod.metadata.name);
      if (namespace === undefined || name === undefined) continue;
      const annotations = record(pod.metadata.annotations) ?? {};
      const staticPod = annotations["kubernetes.io/config.source"] === "file" || annotations["kubernetes.io/config.source"] === "http";
      try {
        const current = staticPod ? pod : await this.api.get<KubernetesObject>(podStatusPath(namespace, name), signal);
        if (!staticPod && current.metadata.uid !== pod.metadata.uid) continue;
        await this.writeStatus(current, record(current.status) ?? {}, signal);
      } catch (error) {
        if (signal.aborted) return;
        if (error instanceof PodStatusNotFoundError ||
          (error instanceof KubernetesApiError && (error.statusCode === 404 || error.statusCode === 409))) continue;
        console.error("Resource health status update failed for " + namespace + "/" + name, error);
      }
    }
  }

  private withResourceManagers(work: () => Promise<void>): Promise<void> {
    const task = this.resourceManagerOperations.then(work);
    this.resourceManagerOperations = task.catch(() => {});
    return task;
  }

  private ensurePodResources(pod: KubernetesObject, signal?: AbortSignal): Promise<void> {
    return this.withResourceManagers(async () => {
      signal?.throwIfAborted();
      const memory = this.memoryManager?.plan(pod);
      const devices = this.deviceManager?.plan(pod, signal);
      if (this.cpuManager !== undefined && getPodQosClass(pod, this.podQosOptions) === "Guaranteed") {
        await this.cpuManager.ensurePod(pod, memory, devices);
      } else if (devices !== undefined) await devices.allocateWithoutCpu(memory);
      else memory?.allocateWithoutCpu();
      await memory?.commit();
      await devices?.commit();
    });
  }

  private memoryResources(uid: string, name: string): Pick<LinuxContainerResources, "cpuset_mems"> {
    const nodes = this.memoryManager?.affinity(uid, name);
    return nodes === undefined ? {} : { cpuset_mems: nodes };
  }

  async pruneResourceAssignments(active: ReadonlySet<string>): Promise<void> {
    await this.withResourceManagers(async () => {
      const retained = new Set([...active, ...this.activePods.keys()]);
      await this.cpuManager?.prune(retained);
      await this.memoryManager?.prune(retained);
      await this.deviceManager?.prune(retained);
    });
  }

  async reconcileCpuSets(signal?: AbortSignal): Promise<void> {
    const manager = this.cpuManager;
    if (manager === undefined || signal?.aborted) return;
    const listed = await this.cri.listContainers({ filter: { state: { state: "CONTAINER_RUNNING" } } },
      signal === undefined ? undefined : { signal });
    const running = new Set<string>();
    for (const container of listed.containers ?? []) {
      if (signal?.aborted) return;
      const uid = container.labels[podUidLabel];
      const name = container.metadata?.name;
      if (uid === undefined || name === undefined || !this.activePods.has(uid) || container.id === "") continue;
      running.add(container.id);
      try {
        const cpus = manager.affinity(uid, name);
        if (cpus === "" || this.lastCpuSets.get(container.id) === cpus) continue;
        await this.cri.updateContainerResources({ container_id: container.id, linux: { cpuset_cpus: cpus } },
          signal === undefined ? undefined : { signal });
        this.lastCpuSets.set(container.id, cpus);
      } catch (error) {
        if (!signal?.aborted) console.error("CPU set update failed for container " + container.id, error);
      }
    }
    for (const id of this.lastCpuSets.keys()) if (!running.has(id)) this.lastCpuSets.delete(id);
  }

  constructor(
    private readonly api: KubernetesApiClient,
    private readonly cri: CriV1Client,
    private readonly nodeName: string,
    private readonly hostIp: string,
    csiPlugins: CsiNodePluginManager,
    private readonly draPlugins: DRANodePluginManager,
    private readonly podDataDirectory = "/var/lib/kubernetes-typescript/pods",
    imageCredentialProviderConfigFile?: string,
    imageCredentialProviderBinDir?: string,
    private readonly csiVolumeHealthEnabled = false,
    networkOptions: { clusterDomain?: string; resolvConf?: string; nodeIps?: readonly string[] } = {},
    private readonly networkPolicy?: NetworkPolicyProtection,
    seccompProfileDirectory?: string,
    private readonly seccompDefault = false,
    private readonly podLevelResizeEnabled = true,
    private readonly podLogsDirectory = "/var/log/pods",
    atomicWriteVolumeUserFields = false,
    imagePullRecords?: ImagePullRecords,
    imagePullCoordinator?: ImagePullCoordinator,
    private readonly imageVolumeWithDigest = false,
    private readonly runtimeClassInImage = false,
    services?: () => readonly KubernetesObject[],
    private readonly podQosOptions: PodQosOptions = {},
    private readonly volumeBindMountOptions = false,
    emptyDirVolumeMode = false,
    envFiles = true,
    userNamespaceOptions: { enabled?: boolean; hostNetwork?: boolean; idsPerPod?: number; maxPods?: number } = {},
    private readonly handlerFeatures: { stopSignals?: boolean; grpcTLS?: boolean; h2c?: boolean } = {},
  ) {
    if (!isAbsolute(this.podLogsDirectory)) throw new Error("Pod logs directory must be absolute");
    this.nodeIps = orderedNodeIps([hostIp, ...(networkOptions.nodeIps ?? [])]);
    this.hostIps = this.nodeIps;
    this.clusterDomain = (networkOptions.clusterDomain ?? "cluster.local").replace(/^\.|\.$/g, "").toLowerCase();
    if (this.clusterDomain !== "" && (this.clusterDomain.length > 253 || !/^(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?)(?:\.(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?))*$/.test(this.clusterDomain))) {
      throw new Error("Kubernetes cluster domain must be a DNS subdomain");
    }
    this.resolvConf = networkOptions.resolvConf ?? "/etc/resolv.conf";
    this.seccompProfileDirectory = resolve(
      seccompProfileDirectory ?? join(dirname(podDataDirectory), "seccomp"),
    );
    this.probeRunner = new ProbeRunner(cri, this.handlerFeatures);
    this.userNamespaces = userNamespaceOptions.enabled === false ? undefined :
      new PodUserNamespaces(podDataDirectory, userNamespaceOptions.idsPerPod, userNamespaceOptions.maxPods);
    this.userNamespacesHostNetwork = userNamespaceOptions.hostNetwork === true;
    this.volumeManager = new PodVolumeManager(api, podDataDirectory, csiPlugins, nodeName, atomicWriteVolumeUserFields, services);
    this.volumeManager.configureEmptyDirVolumeMode(emptyDirVolumeMode);
    this.volumeManager.configureEnvFiles(envFiles);
    this.imageCredentialProviders = new ImageCredentialProviders(
      imageCredentialProviderConfigFile,
      imageCredentialProviderBinDir,
    );
    this.imagePullRecords = imagePullRecords ?? new ImagePullRecords(dirname(podDataDirectory));
    this.imagePullCoordinator = imagePullCoordinator ?? new ImagePullCoordinator();
  }

  async initializeUserNamespaces(): Promise<void> {
    await this.userNamespaces?.initialize();
  }

  configureSysctls(allowedUnsafeSysctls: readonly string[]): void {
    this.sysctlAllowlist = new SysctlAllowlist(allowedUnsafeSysctls);
  }

  configureCertificateProjections(enabled: { clusterTrustBundle: boolean; podCertificate: boolean }): void {
    this.volumeManager.configureCertificateProjections(enabled);
  }

  configureClusterDns(serverIps: string[]): void {
    this.clusterDnsIps = [...new Set(serverIps)];
  }

  desiredPods(): KubernetesObject[] {
    return [...this.activePods.values()].map((pod) => structuredClone(pod));
  }

  resourcePods(): readonly KubernetesObject[] {
    return [...this.activePods.values()];
  }

  setNodeShuttingDown(shuttingDown: boolean): void {
    this.nodeShuttingDown = shuttingDown;
    if (!shuttingDown) return;
    this.pendingPods.clear();
    for (const controller of this.reconciliationControllers.values()) controller.abort();
  }

  setNodeStatusAddresses(addresses: unknown): void {
    const hostIps = nodeStatusHostIps(addresses);
    if (hostIps.length > 0) this.hostIps = hostIps;
  }

  async runningPods(): Promise<KubernetesObject[]> {
    const [sandboxes, containers] = await Promise.all([
      this.cri.listPodSandboxes({ filter: { label_selector: { [nodeOwnerLabel]: this.nodeName } } }),
      this.cri.listContainers({ filter: { state: { state: "CONTAINER_RUNNING" } } }),
    ]);
    const bySandbox = new Map<string, { uid: string; name: string; namespace: string }>();
    const pods = new Map<string, KubernetesObject>();
    const ensurePod = (metadata: { uid: string; name: string; namespace: string }): KubernetesObject => {
      let pod = pods.get(metadata.uid);
      if (pod === undefined) {
        pod = { apiVersion: "v1", kind: "Pod", metadata: {
          uid: metadata.uid, name: metadata.name, namespace: metadata.namespace,
        }, spec: { containers: [] } };
        pods.set(metadata.uid, pod);
      }
      return pod;
    };
    for (const sandbox of sandboxes.items ?? []) {
      const metadata = sandbox.metadata;
      if (metadata === null || !metadata.uid || !metadata.name || !metadata.namespace ||
          sandbox.labels[nodeOwnerLabel] !== this.nodeName) continue;
      bySandbox.set(sandbox.id, metadata);
      if (sandbox.state === "SANDBOX_READY") ensurePod(metadata);
    }
    for (const container of containers.containers ?? []) {
      const metadata = bySandbox.get(container.pod_sandbox_id);
      if (metadata === undefined || container.metadata === null || !container.metadata.name || container.state !== "CONTAINER_RUNNING") continue;
      const pod = ensurePod(metadata);
      const entries = pod.spec?.containers as JsonRecord[];
      entries.push({ name: container.metadata.name, image: container.image?.image ?? "" });
    }
    return [...pods.values()];
  }

  async containerLogs(namespace: string, name: string, uid: string | undefined, container: string, query: URLSearchParams, signal: AbortSignal): Promise<AsyncGenerator<Buffer>> {
    if (![namespace, name, container, ...(uid === undefined ? [] : [uid])].every((value) => /^[a-zA-Z0-9][a-zA-Z0-9.-]*$/.test(value))) {
      throw new PodStreamError(400, "invalid Pod log path");
    }
    const options = parsePodLogOptions(query, name);
    const pod = await this.api.get<KubernetesObject>(`/api/v1/namespaces/${encodePath(namespace)}/pods/${encodePath(name)}`, signal);
    const podUid = stringValue(pod.metadata.uid);
    if (podUid === undefined || (uid !== undefined && podUid !== uid) || record(pod.spec)?.nodeName !== this.nodeName) {
      throw new PodStreamError(404, "Pod is not assigned to this node");
    }
    const spec = record(pod.spec) ?? {};
    const names = [...records(spec.containers), ...records(spec.initContainers), ...records(spec.ephemeralContainers)];
    if (!names.some((entry) => entry.name === container)) throw new PodStreamError(404, `container ${container} not found in pod ${name}`);
    const status = record(pod.status) ?? {};
    const current = [...records(status.containerStatuses), ...records(status.initContainerStatuses), ...records(status.ephemeralContainerStatuses)]
      .find((entry) => entry.name === container);
    const state = record(current?.state) ?? {};
    const last = record(record(current?.lastState)?.terminated);
    const attempt = numberValue(current?.restartCount) ?? 0;
    let selected = attempt;
    if (options.previous) {
      if (last === undefined && attempt === 0) throw new PodStreamError(400, `previous terminated container ${container} in pod ${name} not found`);
      selected = state.waiting !== undefined ? attempt : Math.max(0, attempt - 1);
    } else if (state.running === undefined && state.terminated === undefined) {
      if (last === undefined && attempt === 0) throw new PodStreamError(400, `container ${container} in pod ${name} is waiting to start - no logs yet`);
    }
    if (!/^[a-zA-Z0-9][a-zA-Z0-9.-]*$/.test(podUid)) throw new PodStreamError(404, "Pod identity is invalid");
    const path = join(this.podLogsDirectory, `${namespace}_${name}_${podUid}`, container, `${selected}.log`);
    let checkedAt = 0;
    let running = true;
    const isRunning = async (): Promise<boolean> => {
      if (Date.now() - checkedAt < 1000) return running;
      checkedAt = Date.now();
      try {
        const list = await this.cri.listContainers({ filter: { label_selector: { [podUidLabel]: podUid, [containerNameLabel]: container } } }, { signal });
        running = (list.containers ?? []).some((entry) => entry.state === "CONTAINER_RUNNING" && entry.metadata?.attempt === selected);
      } catch (error) {
        if (signal.aborted) throw error;
        running = true;
      }
      return running;
    };
    try { return await openContainerLogs(path, options, isRunning, signal); }
    catch (error) {
      throw new PodStreamError(400, `unable to read container log ${container}: ${error instanceof Error ? error.message : String(error)}`);
    }
  }

  async streamUrl(request: PodStreamingRequest): Promise<string> {
    const pod = this.activePods.get(request.podUid);
    if (
      pod === undefined ||
      stringValue(pod.metadata.namespace) !== request.namespace ||
      stringValue(pod.metadata.name) !== request.podName ||
      stringValue(record(pod.spec)?.nodeName) !== this.nodeName ||
      pod.metadata.deletionTimestamp !== undefined
    ) {
      throw new PodStreamError(404, "Pod is not active on this node");
    }
    if (request.signal?.aborted) throw new PodStreamError(503, "stream request was canceled");
    const signalOptions = request.signal === undefined ? undefined : { signal: request.signal };
    const listedSandboxes = await this.cri.listPodSandboxes({
      filter: { label_selector: { [podUidLabel]: request.podUid } },
    }, signalOptions);
    const sandbox = (listedSandboxes.items ?? [])
      .filter((item) => item.state === "SANDBOX_READY" && item.id !== "")
      .sort(compareCreatedAtNewestFirst)[0];
    if (sandbox === undefined) throw new PodStreamError(404, "Pod sandbox is not running");

    let response: { url?: string };
    if (request.operation === "portforward") {
      const ports = request.query.getAll("port").concat(request.query.getAll("ports"))
        .flatMap((value) => value.split(","))
        .filter((value) => value !== "")
        .map((value) => Number(value));
      if (ports.some((port) => !Number.isInteger(port) || port < 1 || port > 65_535)) {
        throw new PodStreamError(400, "port values must be integers from 1 to 65535");
      }
      response = await this.cri.portForward({ pod_sandbox_id: sandbox.id, port: ports }, signalOptions);
    } else {
      if (request.containerName === undefined || request.containerName === "") {
        throw new PodStreamError(400, "a container name is required");
      }
      const listedContainers = await this.cri.listContainers({
        filter: {
          pod_sandbox_id: sandbox.id,
          label_selector: { [podUidLabel]: request.podUid, [containerNameLabel]: request.containerName },
        },
      }, signalOptions);
      const container = (listedContainers.containers ?? [])
        .filter((item) => item.state === "CONTAINER_RUNNING" &&
          item.labels[podUidLabel] === request.podUid &&
          item.labels[containerNameLabel] === request.containerName)
        .sort(compareCreatedAtNewestFirst)[0];
      if (container === undefined || container.id === "") {
        throw new PodStreamError(404, `running container ${request.containerName} was not found`);
      }
      const stdin = this.streamQueryBoolean(request.query, "stdin");
      const stdout = this.streamQueryBoolean(request.query, "stdout");
      const stderr = this.streamQueryBoolean(request.query, "stderr");
      const tty = this.streamQueryBoolean(request.query, "tty");
      response = request.operation === "exec"
        ? await this.cri.exec({
          container_id: container.id,
          cmd: request.query.getAll("command"),
          stdin,
          stdout,
          stderr: tty ? false : stderr,
          tty,
        }, signalOptions)
        : await this.cri.attach({
          container_id: container.id,
          stdin,
          stdout,
          stderr: tty ? false : stderr,
          tty,
        }, signalOptions);
    }
    if (typeof response.url !== "string" || response.url.trim() === "") {
      throw new PodStreamError(502, "container runtime returned an empty streaming URL");
    }
    let target: URL;
    try {
      target = new URL(response.url);
    } catch {
      throw new PodStreamError(502, "container runtime returned an invalid streaming URL");
    }
    if ((target.protocol !== "http:" && target.protocol !== "https:") || target.username !== "" || target.password !== "") {
      throw new PodStreamError(502, "container runtime returned an unsupported streaming URL");
    }
    return target.toString();
  }

  private streamQueryBoolean(query: URLSearchParams, name: string): boolean {
    const value = query.get(name);
    if (value === null || value === "false") return false;
    if (value === "true") return true;
    throw new PodStreamError(400, `${name} must be true or false`);
  }

  async reconcile(pod: KubernetesObject, signal?: AbortSignal): Promise<void> {
    const namespace = stringValue(pod.metadata.namespace);
    const name = stringValue(pod.metadata.name);
    const uid = stringValue(pod.metadata.uid);
    if (namespace === undefined || name === undefined || uid === undefined) return;
    if (this.retiredPods.has(uid) || this.retirements.has(uid) || this.deadlineExceededPods.has(uid)) return;
    if (this.evictionsInProgress.has(uid)) return;
    const status = record(pod.status) ?? {};
    const phase = stringValue(status.phase);
    if (this.nodeShuttingDown) {
      if (!this.activePods.has(uid) && stringValue(record(pod.spec)?.nodeName) === this.nodeName &&
        phase !== "Succeeded" && phase !== "Failed") {
        const message = "Pod was rejected as the node is shutting down.";
        const rejected = this.shutdownPodStatuses.get(uid) ?? {
          ...status,
          phase: "Failed",
          reason: "NodeShutdown",
          message,
          conditions: this.podConditions(status, false, false, "NodeShutdown", message),
        };
        this.shutdownPodStatuses.set(uid, rejected);
        await this.writeStatus(pod, rejected);
      }
      return;
    }
    const shutdownStatus = this.shutdownPodStatuses.get(uid);
    if (shutdownStatus !== undefined) {
      if (phase === "Succeeded" || phase === "Failed") this.shutdownPodStatuses.delete(uid);
      else {
        await this.writeStatus(pod, shutdownStatus);
        return;
      }
    }
    if (this.evictedPods.has(uid)) {
      this.retryStates.delete(keyForPod(namespace, name, uid));
      await this.terminatePod(uid, 0, undefined, signal);
      return;
    }
    const admissionRejection = this.admissionRejections.get(uid);
    if (admissionRejection !== undefined) return admissionRejection;
    const assignedHere = stringValue(record(pod.spec)?.nodeName) === this.nodeName;
    if (assignedHere && !this.activePods.has(uid) && phase !== "Succeeded" && phase !== "Failed" &&
      pod.metadata.deletionTimestamp === undefined) {
      const requested = hostPortsForPod(pod);
      const used = requested.length === 0 ? [] : [...this.activePods.values()].filter((other) => {
        const otherPhase = stringValue(record(other.status)?.phase);
        return otherPhase !== "Succeeded" && otherPhase !== "Failed";
      }).flatMap(hostPortsForPod);
      if (hostPortReservationsConflict(requested, used)) {
        const reason = "NodePorts";
        const detail = "Predicate NodePorts failed: node(s) didn't have free ports for the requested pod ports";
        const message = "Pod was rejected: " + detail;
        const rejection = (async () => {
          this.recordPodWarningEvent(pod, reason, detail, signal);
          await this.writeStatus(pod, { ...status, phase: "Failed", reason, message,
            conditions: this.podConditions(status, false, false, reason, message) }, signal);
        })();
        this.admissionRejections.set(uid, rejection);
        try { await rejection; }
        finally { this.admissionRejections.delete(uid); }
        return;
      }
    }
    if (assignedHere) {
      this.activePods.set(uid, pod);
      this.stoppingPods.delete(uid);
    } else {
      this.activePods.delete(uid);
      this.clearPodProbeStates(uid);
      this.imagePullCoordinator.clearPod(uid);
    }
    const key = keyForPod(namespace, name, uid);
    this.pendingPods.set(key, { pod, ...(signal === undefined ? {} : { signal }) });
    const active = this.reconciliations.get(key);
    if (active !== undefined) {
      if (mustStop(pod)) this.interruptReconciliation(key, numberValue(pod.metadata.deletionGracePeriodSeconds));
      return active;
    }
    let podDisappeared = false;
    const task = this.processPendingPods(key).catch((error: unknown) => {
      if (!(error instanceof PodStatusNotFoundError)) throw error;
      podDisappeared = true;
      this.retiredPods.set(uid, Date.now());
      this.pendingPods.delete(key);
    }).finally(() => {
      this.reconciliations.delete(key);
      if (podDisappeared) {
        void this.retirePod(uid, 0).catch((error: unknown) => {
          console.error("Deleted Pod runtime cleanup will retry during resync", error);
        });
        return;
      }
      if (this.pendingPods.has(key)) {
        const pending = this.pendingPods.get(key) as PendingPodReconciliation;
        void this.reconcile(pending.pod, pending.signal).catch((error: unknown) => {
          console.error("queued Pod reconciliation failed", error);
        });
      }
    });
    this.reconciliations.set(key, task);
    return task;
  }

  /**
   * Cancels an image pull, hook or probe of a Pod that has to stop. Returns false when the Pod is stopping already,
   * which only a shorter grace period interrupts.
   */
  private interruptReconciliation(key: string, gracePeriodSeconds = Number.POSITIVE_INFINITY): boolean {
    const controller = this.reconciliationControllers.get(key);
    if (controller === undefined) return true;
    const stopping = stoppingReconciliations.get(controller);
    if (stopping !== undefined && gracePeriodSeconds >= stopping) return false;
    controller.abort();
    return true;
  }

  /** Whether a Pod is being worked on, or has to stop and must not be started again by a timer. */
  private isBusy(pod: KubernetesObject): boolean {
    const { namespace, name, uid } = pod.metadata;
    return namespace !== undefined && name !== undefined && uid !== undefined &&
      (this.stoppingPods.has(uid) || this.reconciliations.has(keyForPod(namespace, name, uid)));
  }

  async probeDue(signal?: AbortSignal): Promise<void> {
    if (signal?.aborted) return;
    const now = Date.now();
    for (const state of this.probeStates.values()) this.startProbe(state, signal);
    const imagePullPods = this.imagePullCoordinator.duePods();
    for (const pod of this.activePods.values()) {
      if (this.isBusy(pod)) continue;
      if (!imagePullPods.has(stringValue(pod.metadata.uid) ?? "") && !this.hasPendingProbe(pod) && !this.hasDueRestart(pod, now)) continue;
      // Waiting here would let one slow Pod hold up the probes of every other Pod.
      void this.reconcile(pod, signal).catch((error: unknown) => {
        if (!signal?.aborted) console.error("Pod probe reconciliation failed", error);
      });
    }
    void this.reconcileStoppedContainers(signal);
  }

  /**
   * Like the kubelet's relist, notices within a second or so that a container stopped by itself. Its restart would
   * otherwise wait for the next resync.
   */
  private async reconcileStoppedContainers(signal?: AbortSignal): Promise<void> {
    if (this.relistingContainers) return;
    const expected = new Map<string, KubernetesObject>();
    for (const pod of this.activePods.values()) {
      if (this.isBusy(pod) || mustStop(pod)) continue;
      const status = record(pod.status) ?? {};
      for (const key of ["initContainerStatuses", "containerStatuses", "ephemeralContainerStatuses"]) {
        for (const container of records(status[key])) {
          const id = stringValue(container.containerID);
          if (id && record(record(container.state)?.running) !== undefined) expected.set(id.slice(id.indexOf("://") + 3), pod);
        }
      }
    }
    if (expected.size === 0) return;
    this.relistingContainers = true;
    try {
      const listed = await this.cri.listContainers({ filter: { state: { state: "CONTAINER_RUNNING" } } },
        signal === undefined ? undefined : { signal });
      for (const container of listed.containers ?? []) if (container.state === "CONTAINER_RUNNING") expected.delete(container.id);
      this.containerRelistError = "";
      for (const pod of new Set(expected.values())) if (!this.isBusy(pod)) this.requestReconciliation(pod, signal);
    } catch (error) {
      if (signal?.aborted) return;
      const message = String(error);
      if (message !== this.containerRelistError) console.error("Stopped containers could not be looked up", error);
      this.containerRelistError = message;
    } finally {
      this.relistingContainers = false;
    }
  }

  enforceActiveDeadlines(signal?: AbortSignal): void {
    if (signal?.aborted) return;
    const now = Date.now();
    for (const pod of this.activePods.values()) {
      const deadline = podActiveDeadline(pod);
      const uid = stringValue(pod.metadata.uid);
      const namespace = stringValue(pod.metadata.namespace);
      const name = stringValue(pod.metadata.name);
      const phase = stringValue(record(pod.status)?.phase);
      if (deadline === undefined || deadline > now || uid === undefined || namespace === undefined || name === undefined ||
          phase === "Succeeded" || phase === "Failed" || pod.metadata.deletionTimestamp !== undefined || this.stoppingPods.has(uid)) continue;
      const key = keyForPod(namespace, name, uid);
      if (this.reconciliations.has(key)) {
        this.interruptReconciliation(key);
        continue;
      }
      void this.reconcile(pod, signal).catch((error: unknown) => {
        if (!signal?.aborted) console.error("Pod active deadline reconciliation failed", error);
      });
    }
  }

  resourceMetricsAvailable(): boolean {
    return this.containerStatsAvailable;
  }

  async nodeStatsSummary(startTime: string, resourceMetricsOnly = false): Promise<JsonRecord> {
    const now = new Date().toISOString();
    const activePods = new Map([...this.activePods.values()].flatMap((pod) => {
      const uid = stringValue(pod.metadata.uid);
      return uid === undefined ? [] : [[uid, pod] as const];
    }));
    const containersByPod = new Map<string, JsonRecord[]>();
    const statusIndexes = new Map<string, Map<string, JsonRecord>>();
    const filesystemCache = new Map<string, Promise<JsonRecord | undefined>>();
    const sandboxStatsRequest = Promise.resolve().then(() => this.cri.listPodSandboxStats({}))
      .then((response) => ({ response })).catch((error: unknown) => ({ error }));
    try {
      const response = await this.cri.listContainerStats({});
      this.containerStatsError = "";
      for (const stats of records(response.stats)) {
        const attributes = record(stats.attributes) ?? {};
        const labels = record(attributes.labels) ?? {};
        const uid = stringValue(labels[podUidLabel]);
        if (uid === undefined || !activePods.has(uid)) continue;
        const pod = activePods.get(uid);
        if (pod === undefined) continue;
        const name = stringValue(labels[containerNameLabel]) ?? stringValue(record(attributes.metadata)?.name);
        if (name === undefined) continue;
        const containerStatus = containerStatusForStats(pod, name, statusIndexes, uid);
        const running = record(record(containerStatus?.state)?.running);
        const fallbackStartTime = stringValue(running?.startedAt) ??
          stringValue(pod.metadata.creationTimestamp) ?? startTime;
        const stat: JsonRecord = {
          name,
          startTime: fallbackStartTime,
        };
        const cpu = criCpuStats(stats.cpu, now);
        const memory = criMemoryStats(stats.memory, now);
        if (cpu !== undefined) stat.cpu = cpu;
        if (memory !== undefined) stat.memory = memory;
        if (!resourceMetricsOnly) {
          const rootfs = await criFilesystemStats(stats.writable_layer, now, filesystemCache);
          if (rootfs !== undefined) stat.rootfs = rootfs;
        }
        const swap = record(stats.swap);
        if (swap !== undefined) {
          const swapAvailableBytes = wrappedUint64(swap.swap_available_bytes);
          const swapUsageBytes = wrappedUint64(swap.swap_usage_bytes);
          stat.swap = {
            time: criTimestamp(swap.timestamp, now),
            ...(swapAvailableBytes === undefined ? {} : { swapAvailableBytes }),
            ...(swapUsageBytes === undefined ? {} : { swapUsageBytes }),
          };
        }
        const rows = containersByPod.get(uid) ?? [];
        rows.push(stat);
        containersByPod.set(uid, rows);
      }
      this.containerStatsAvailable = true;
    } catch (error) {
      this.containerStatsAvailable = false;
      const message = error instanceof Error ? error.message : String(error);
      if (message !== this.containerStatsError) console.error("CRI container statistics are unavailable", error);
      this.containerStatsError = message;
    }

    const sandboxStatsByPod = new Map<string, JsonRecord>();
    try {
      const result = await sandboxStatsRequest;
      if ("error" in result) throw result.error;
      const response = result.response;
      this.sandboxStatsError = "";
      for (const stats of records(response.stats)) {
        const attributes = record(stats.attributes) ?? {};
        const labels = record(attributes.labels) ?? {};
        const uid = stringValue(labels[podUidLabel]);
        const linux = record(stats.linux);
        if (uid === undefined || linux === undefined || !activePods.has(uid)) continue;
        const podStats: JsonRecord = {};
        const cpu = criCpuStats(linux.cpu, now);
        const memory = criMemoryStats(linux.memory, now);
        const network = resourceMetricsOnly ? undefined : criNetworkStats(linux.network, now);
        const processStats = resourceMetricsOnly ? undefined : criProcessStats(linux.process);
        if (cpu !== undefined) podStats.cpu = cpu;
        if (memory !== undefined) podStats.memory = memory;
        if (network !== undefined) podStats.network = network;
        if (processStats !== undefined) podStats.process_stats = processStats;
        sandboxStatsByPod.set(uid, podStats);
      }
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      if (message !== this.sandboxStatsError) console.error("CRI Pod sandbox statistics are unavailable", error);
      this.sandboxStatsError = message;
    }

    const pods = [...activePods.values()].flatMap((pod) => {
      const name = stringValue(pod.metadata.name);
      const namespace = stringValue(pod.metadata.namespace);
      const uid = stringValue(pod.metadata.uid);
      if (name === undefined || namespace === undefined || uid === undefined) return [];
      const status = record(pod.status) ?? {};
      const report = resourceMetricsOnly ? undefined : this.csiVolumeReportsByPod.get(uid)?.reports;
      const volume = (report?.stats ?? []).map((stats) => this.summaryVolumeStats(stats));
      const runtimeStats = sandboxStatsByPod.get(uid) ?? {};
      return [{
        podRef: { name, namespace, uid },
        startTime: stringValue(status.startTime) ?? stringValue(pod.metadata.creationTimestamp) ?? startTime,
        containers: containersByPod.get(uid) ?? [],
        ...runtimeStats,
        ...(volume.length === 0 ? {} : { volume }),
      }];
    });
    return {
      node: { nodeName: this.nodeName, startTime },
      pods,
    };
  }

  csiVolumeStats(): CsiVolumeStats[] {
    const active = new Set(this.activePods.keys());
    return [...this.csiVolumeReportsByPod]
      .filter(([uid]) => active.has(uid))
      .flatMap(([, cached]) => cached.reports.stats);
  }

  async refreshCsiVolumeReports(pods: KubernetesObject[], signal?: AbortSignal): Promise<void> {
    for (const pod of pods) {
      if (signal?.aborted) return;
      const namespace = stringValue(pod.metadata.namespace);
      const name = stringValue(pod.metadata.name);
      const uid = stringValue(pod.metadata.uid);
      const spec = record(pod.spec) ?? {};
      const status = record(pod.status) ?? {};
      if (namespace === undefined || name === undefined || uid === undefined ||
        stringValue(spec.nodeName) !== this.nodeName || pod.metadata.deletionTimestamp !== undefined ||
        stringValue(status.phase) === "Succeeded" || stringValue(status.phase) === "Failed") continue;
      const key = keyForPod(namespace, name, uid);
      const inProgress = this.reconciliations.get(key);
      if (inProgress !== undefined) await inProgress.catch(() => undefined);
      if (signal?.aborted) return;
      const current = this.activePods.get(uid) ?? pod;
      try {
        const reports = await this.csiVolumeReports(current, signal);
        if (signal?.aborted) return;
        const currentStatus = record(current.status) ?? {};
        const nextStatus = { ...currentStatus };
        const volumeHealth = this.podVolumeHealthStatus(reports, currentStatus);
        if (this.csiVolumeHealthEnabled && volumeHealth !== undefined && volumeHealth.length > 0) {
          nextStatus.volumeHealth = volumeHealth;
        } else {
          delete nextStatus.volumeHealth;
        }
        await this.writeStatus(current, nextStatus);
      } catch (error) {
        if (signal?.aborted) return;
        console.error(`CSI volume report refresh failed for Pod ${namespace}/${name}`, error);
      }
    }
  }

  private summaryVolumeStats(stats: CsiVolumeStats): JsonRecord {
    return {
      name: stats.name,
      time: stats.time,
      ...(stats.availableBytes === undefined ? {} : { availableBytes: stats.availableBytes }),
      ...(stats.capacityBytes === undefined ? {} : { capacityBytes: stats.capacityBytes }),
      ...(stats.usedBytes === undefined ? {} : { usedBytes: stats.usedBytes }),
      ...(stats.inodesFree === undefined ? {} : { inodesFree: stats.inodesFree }),
      ...(stats.inodes === undefined ? {} : { inodes: stats.inodes }),
      ...(stats.inodesUsed === undefined ? {} : { inodesUsed: stats.inodesUsed }),
      ...(stats.pvcRef === undefined ? {} : { pvcRef: stats.pvcRef }),
    };
  }

  private async csiVolumeReports(pod: KubernetesObject, signal?: AbortSignal): Promise<CsiVolumeReports> {
    const uid = stringValue(pod.metadata.uid);
    if (uid === undefined) {
      return {
        stats: [],
        health: new Map(),
        mountedNames: new Set(),
        statsSupportedNames: new Set(),
        statsUpdatedNames: new Set(),
        driverKnownNames: new Set(),
        healthSupportedNames: new Set(),
        healthUpdatedNames: new Set(),
      };
    }
    const cached = this.csiVolumeReportsByPod.get(uid);
    if (cached !== undefined && Date.now() - cached.observedAt < 60_000) return cached.reports;

    const fresh = await this.volumeManager.csiVolumeReports(pod, this.csiVolumeHealthEnabled, signal);
    if (signal?.aborted) return fresh;
    if (fresh.mountedNames.size === 0) {
      this.csiVolumeReportsByPod.delete(uid);
      return fresh;
    }
    const oldStats = new Map((cached?.reports.stats ?? []).map((stats) => [stats.name, stats]));
    const updatedStats = new Map(fresh.stats.map((stats) => [stats.name, stats]));
    for (const [name, stats] of oldStats) {
      if (!fresh.mountedNames.has(name)) continue;
      if (!fresh.driverKnownNames.has(name) ||
        (fresh.statsSupportedNames.has(name) && !fresh.statsUpdatedNames.has(name))) {
        updatedStats.set(name, stats);
      }
    }
    const reports = { ...fresh, stats: [...updatedStats.values()] };
    this.csiVolumeReportsByPod.set(uid, { observedAt: Date.now(), reports });
    return reports;
  }

  private podVolumeHealthStatus(
    reports: CsiVolumeReports,
    previousStatus: JsonRecord,
  ): JsonRecord[] | undefined {
    if (!this.csiVolumeHealthEnabled) return undefined;
    const previous = new Map(records(previousStatus.volumeHealth).flatMap((entry) => {
      const name = stringValue(entry.name);
      return name === undefined ? [] : [[name, entry] as const];
    }));
    const result: JsonRecord[] = [];
    for (const name of reports.mountedNames) {
      const previousEntry = previous.get(name);
      let healthConditions: JsonRecord[];
      if (reports.healthUpdatedNames.has(name)) {
        healthConditions = (reports.health.get(name) ?? []).map((condition) => ({ ...condition }));
      } else if (previousEntry !== undefined) {
        if (reports.healthSupportedNames.has(name) || !reports.driverKnownNames.has(name)) {
          healthConditions = records(previousEntry.healthConditions);
        } else {
          continue;
        }
      } else {
        continue;
      }
      const identity = (conditions: JsonRecord[]): string => conditions
        .map((condition) => `${stringValue(condition.status) ?? ""}\0${stringValue(condition.reason) ?? ""}`)
        .sort()
        .join("\n");
      const sameConditions = previousEntry !== undefined &&
        identity(records(previousEntry.healthConditions)) === identity(healthConditions);
      const lastTransitionTime = sameConditions && stringValue(previousEntry.lastTransitionTime) !== undefined
        ? stringValue(previousEntry.lastTransitionTime)
        : new Date().toISOString();
      result.push({ name, healthConditions, lastTransitionTime });
    }
    return result;
  }

  async cleanupOrphanedPodVolumes(activePodUids: Iterable<string>, signal?: AbortSignal): Promise<void> {
    const active = new Set([...activePodUids, ...this.activePods.keys()]);
    const orphaned = await this.volumeManager.orphanedPodVolumeUids(active, signal);
    for (const uid of orphaned) {
      if (signal?.aborted) return;
      if (active.has(uid) || this.activePods.has(uid)) continue;
      try {
        await this.terminatePod(uid, 0, undefined, signal);
      } catch (error) {
        if (signal?.aborted) return;
        console.error(`orphaned volume cleanup for Pod UID ${uid} will retry`, error);
      }
    }
  }

  /** Stops a Pod that is gone from the API. Its UID never comes back. */
  async retirePod(uid: string, gracePeriod: unknown, signal?: AbortSignal): Promise<void> {
    this.retiredPods.set(uid, Date.now());
    this.deadlineExceededPods.delete(uid);
    this.shutdownPodStatuses.delete(uid);
    return this.stopPod(uid, gracePeriod, signal);
  }

  /** Drops queued work of a Pod and interrupts running work, so that the Pod can stop now. */
  private async interruptPod(uid: string, gracePeriodSeconds?: number): Promise<void> {
    for (const [key] of this.pendingPods) if (key.endsWith("/" + uid)) this.pendingPods.delete(key);
    const running = [...this.reconciliations].filter(([key]) => key.endsWith("/" + uid));
    for (const [key] of running) this.interruptReconciliation(key, gracePeriodSeconds);
    await Promise.allSettled(running.map(([, reconciliation]) => reconciliation));
  }

  /** Stops a Pod. Until that has succeeded, only an explicit request to run it, such as a restored manifest, starts it again. */
  async stopPod(uid: string, gracePeriod: unknown, signal?: AbortSignal): Promise<void> {
    const existing = this.retirements.get(uid);
    if (existing !== undefined) return existing;
    this.stoppingPods.add(uid);
    const task = (async () => {
      const grace = numberValue(gracePeriod);
      await this.interruptPod(uid, grace);
      // A forced deletion leaves less time than the deletion that the last known Pod describes.
      const known = numberValue(this.activePods.get(uid)?.metadata.deletionGracePeriodSeconds);
      await this.terminatePod(uid, gracePeriod, undefined, signal,
        grace !== undefined && known !== undefined && grace < known ? grace : undefined);
    })();
    this.retirements.set(uid, task);
    try { await task; }
    finally { if (this.retirements.get(uid) === task) this.retirements.delete(uid); }
  }

  async shutdownPod(uid: string, gracePeriodSeconds: number, signal?: AbortSignal): Promise<void> {
    const existing = this.retirements.get(uid);
    if (existing !== undefined) return existing;
    const task = (async () => {
      const spec = record(this.activePods.get(uid)?.spec) ?? {};
      const grace = Math.max(0, Math.min(gracePeriodSeconds, numberValue(spec.terminationGracePeriodSeconds) ?? 30));
      await this.interruptPod(uid, grace);
      const pod = this.activePods.get(uid);
      if (pod === undefined || this.retiredPods.has(uid)) return;
      await this.terminatePod(uid, grace, async (stoppedContainers) => {
        const previous = record(pod.status) ?? {};
        const message = "Pod was terminated in response to imminent node shutdown.";
        const [initContainerStatuses, containerStatuses, ephemeralContainerStatuses] = await Promise.all([
          this.stoppedContainerStatuses(pod, true, stoppedContainers, message, false, "Error"),
          this.stoppedContainerStatuses(pod, false, stoppedContainers, message, false, "Error"),
          this.stoppedContainerStatuses(pod, false, stoppedContainers, message, true, "Error"),
        ]);
        const initialized = records(previous.conditions).some((condition) =>
          condition.type === "Initialized" && condition.status === "True");
        const conditions = this.podConditions(previous, initialized, false, "Terminated", message)
          .filter((condition) => condition.type !== "DisruptionTarget");
        const status = {
          ...previous,
          phase: previous.phase === "Succeeded" ? "Succeeded" : "Failed",
          reason: "Terminated",
          message,
          initContainerStatuses,
          containerStatuses,
          ephemeralContainerStatuses,
          conditions: [...conditions, {
            type: "DisruptionTarget",
            status: "True",
            reason: "TerminationByKubelet",
            message,
            ...(numberValue(pod.metadata.generation) === undefined ? {} : { observedGeneration: pod.metadata.generation }),
            lastTransitionTime: new Date().toISOString(),
          }],
        };
        if (!this.retiredPods.has(uid)) this.shutdownPodStatuses.set(uid, status);
        try {
          await this.writeStatus(pod, status);
        } catch (error) {
          console.error("Pod shutdown status could not be recorded", error);
        }
      }, signal, grace);
    })();
    this.retirements.set(uid, task);
    try { await task; }
    finally { if (this.retirements.get(uid) === task) this.retirements.delete(uid); }
  }

  async cleanupOrphanedPodSandboxes(activePodUids: Iterable<string>, signal?: AbortSignal): Promise<void> {
    const active = new Set(activePodUids);
    const cutoff = Date.now() - 10 * 60_000;
    for (const [uid, retiredAt] of this.retiredPods) if (retiredAt < cutoff) this.retiredPods.delete(uid);
    for (const uid of this.shutdownPodStatuses.keys()) if (!active.has(uid)) this.shutdownPodStatuses.delete(uid);
    const listed = await this.cri.listPodSandboxes({ filter: { label_selector: { [nodeOwnerLabel]: this.nodeName } } },
      signal === undefined ? undefined : { signal });
    const checked = new Set<string>();
    for (const sandbox of listed.items ?? []) {
      if (signal?.aborted) return;
      const labels = record(sandbox.labels) ?? {};
      const uid = stringValue(labels[podUidLabel]);
      const namespace = stringValue(labels[podNamespaceLabel]);
      const name = stringValue(labels[podNameLabel]);
      if (uid === undefined || namespace === undefined || name === undefined || active.has(uid) || checked.has(uid)) continue;
      checked.add(uid);
      try {
        const current = await this.api.get<KubernetesObject>(podStatusPath(namespace, name), signal);
        if (current.metadata.uid === uid) continue;
      } catch (error) {
        if (!(error instanceof KubernetesApiError) || error.statusCode !== 404) throw error;
      }
      try { await this.retirePod(uid, 0, signal); }
      catch (error) {
        if (signal?.aborted) return;
        console.error(`orphaned sandbox cleanup for Pod UID ${uid} will retry`, error);
      }
    }
    if (this.userNamespaces === undefined) return;
    for (const uid of await this.userNamespaces.allocatedPods()) {
      if (signal?.aborted) return;
      if (active.has(uid) || this.activePods.has(uid)) continue;
      const remaining = await this.cri.listPodSandboxes({ filter: { label_selector: { [podUidLabel]: uid } } },
        signal === undefined ? undefined : { signal });
      if ((remaining.items ?? []).length === 0 && !this.activePods.has(uid)) await this.userNamespaces.release(uid);
    }
  }

  async cleanupOrphanedPodLogs(activePodUids: Iterable<string>, signal?: AbortSignal): Promise<void> {
    const active = new Set(activePodUids);
    let entries;
    try { entries = await readdir(this.podLogsDirectory, { withFileTypes: true }); }
    catch (error) {
      if ((error as NodeJS.ErrnoException).code === "ENOENT") return;
      throw error;
    }
    for (const entry of entries) {
      if (signal?.aborted) return;
      const match = /^[a-z0-9][a-z0-9.-]*_[a-z0-9][a-z0-9.-]*_([a-f0-9]{32}|[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12})$/.exec(entry.name);
      const uid = match?.[1];
      if (!entry.isDirectory() || uid === undefined || active.has(uid) || this.activePods.has(uid)) continue;
      const path = join(this.podLogsDirectory, entry.name);
      try {
        const info = await stat(path);
        if (Date.now() - info.mtimeMs < 60_000 || this.activePods.has(uid)) continue;
        await rm(path, { recursive: true, force: true });
      } catch (error) {
        if ((error as NodeJS.ErrnoException).code !== "ENOENT") console.error(`Pod log cleanup will retry for ${uid}`, error);
      }
    }
  }

  async rotatePodContainerLogs(maxSize: number, maxFiles: number, signal?: AbortSignal): Promise<void> {
    const response = await this.cri.listContainers({ filter: { state: { state: "CONTAINER_RUNNING" } } },
      signal === undefined ? undefined : { signal });
    for (const container of response.containers ?? []) {
      if (signal?.aborted) return;
      const uid = container.labels[podUidLabel];
      const pod = uid === undefined ? undefined : this.activePods.get(uid);
      const namespace = stringValue(pod?.metadata.namespace);
      const name = stringValue(pod?.metadata.name);
      const containerName = container.metadata?.name;
      const attempt = container.metadata?.attempt;
      if (!uid || !namespace || !name || !containerName || attempt === undefined || !container.id ||
          ![uid, namespace, name, containerName].every((value) => /^[a-zA-Z0-9][a-zA-Z0-9.-]*$/.test(value))) continue;
      const path = join(this.podLogsDirectory, `${namespace}_${name}_${uid}`, containerName, `${attempt}.log`);
      try {
        await rotateContainerLog(path, maxSize, maxFiles, async () => {
          await this.cri.reopenContainerLog({ container_id: container.id }, signal === undefined ? undefined : { signal });
        }, signal);
      } catch (error) {
        if (signal?.aborted) return;
        console.error(`Container log rotation will retry for ${namespace}/${name}/${containerName}`, error);
      }
    }
  }

  private currentContainerLogPaths(): Map<string, string | undefined> {
    const now = Date.now();
    const cached = this.containerLogPaths;
    if (cached?.active === true && cached.expiresAt > now && cached.expiresAt - now <= containerLogPathCacheDurationMs) {
      return cached.paths;
    }
    if (cached !== undefined) {
      cached.active = false;
      clearTimeout(cached.expiry);
      cached.paths.clear();
    }
    const paths = new Map<string, string | undefined>();
    const cache: ContainerLogPaths = {
      expiresAt: now + containerLogPathCacheDurationMs, active: true, paths,
      expiry: setTimeout(() => { cache.active = false; paths.clear(); }, containerLogPathCacheDurationMs),
    };
    cache.expiry.unref();
    this.containerLogPaths = cache;
    return paths;
  }

  async enforceLocalStorageLimits(
    pods: KubernetesObject[],
    signal?: AbortSignal,
  ): Promise<Map<string, PodRuntimeResourceUsage>> {
    const usageByPodUid = new Map<string, PodRuntimeResourceUsage>();
    if (signal?.aborted) return usageByPodUid;
    const podLogRoots = new Map<string, string>();
    for (const pod of pods) {
      const uid = stringValue(pod.metadata.uid);
      const namespace = stringValue(pod.metadata.namespace);
      const name = stringValue(pod.metadata.name);
      if (uid !== undefined && namespace !== undefined && name !== undefined) {
        podLogRoots.set(uid, join(this.podLogsDirectory, `${namespace}_${name}_${uid}`));
      }
    }
    const statsResponse = await this.cri.listContainerStats({}, { signal });
    const samples: ContainerStorageSample[] = [];
    for (const stat of records(statsResponse.stats)) {
      const attributes = record(stat.attributes) ?? {};
      const labels = record(attributes.labels) ?? {};
      const podUid = stringValue(labels[podUidLabel]);
      const containerName = stringValue(labels[containerNameLabel]) ?? stringValue(record(attributes.metadata)?.name);
      const containerId = stringValue(attributes.id);
      if (podUid === undefined || containerName === undefined || containerName === "") continue;
      samples.push({
        podUid,
        containerName,
        containerId: containerId ?? "",
        writableBytes: wrappedBytes(record(stat.writable_layer)?.used_bytes),
        memoryBytes: wrappedBytes(record(stat.memory)?.working_set_bytes),
        logPathAvailable: false,
      });
    }

    const logPaths = this.currentContainerLogPaths();
    const presentCachedIds = new Set<string>();
    for (const sample of samples) {
      const key = containerLogPathKey(sample);
      if (podLogRoots.has(sample.podUid) && logPaths.has(key)) presentCachedIds.add(key);
    }
    for (const id of logPaths.keys()) if (!presentCachedIds.has(id)) logPaths.delete(id);

    for (let offset = 0; offset < samples.length; offset += 16) {
      if (signal?.aborted) return usageByPodUid;
      let pending: Promise<void>[] | undefined;
      for (let index = offset; index < Math.min(offset + 16, samples.length); index++) {
        const sample = samples[index]!;
        if (sample.containerId === "") continue;
        const podLogRoot = podLogRoots.get(sample.podUid);
        if (podLogRoot === undefined) continue;
        const key = containerLogPathKey(sample);
        if (logPaths.has(key)) {
          setContainerLogDirectory(sample, podLogRoot, logPaths.get(key));
          continue;
        }
        (pending ??= []).push((async () => {
          try {
            const response = await this.cri.containerStatus({ container_id: sample.containerId }, { signal });
            const logPath = stringValue(record(response.status)?.log_path);
            if (this.containerLogPaths?.paths === logPaths && this.containerLogPaths.active &&
              logPaths.size < containerLogPathCacheLimit && (logPath === undefined || logPath.length <= 4096)) {
              logPaths.set(key, logPath);
            }
            setContainerLogDirectory(sample, podLogRoot, logPath);
          } catch (error) {
            if (signal?.aborted) throw error;
          }
        })());
      }
      if (pending !== undefined) await Promise.all(pending);
    }

    const logDirectories = [...new Set(samples.flatMap((sample) => sample.logDirectory === undefined ? [] : [sample.logDirectory]))];
    const logUsage = new Map<string, bigint>();
    const unreadableLogDirectories = new Set<string>();
    for (let offset = 0; offset < logDirectories.length; offset += 16) {
      const batch = logDirectories.slice(offset, offset + 16);
      const results = await Promise.all(batch.map(async (directory) => {
        try {
          return { directory, bytes: await this.volumeManager.pathUsage(directory) };
        } catch {
          return { directory, error: true as const };
        }
      }));
      for (const result of results) {
        if (!("error" in result)) logUsage.set(result.directory, result.bytes);
        else unreadableLogDirectories.add(result.directory);
      }
    }

    const samplesByPod = new Map<string, ContainerStorageSample[]>();
    for (const sample of samples) {
      if (sample.logDirectory !== undefined && unreadableLogDirectories.has(sample.logDirectory)) {
        logPaths.delete(containerLogPathKey(sample));
      }
      const current = samplesByPod.get(sample.podUid) ?? [];
      current.push(sample);
      samplesByPod.set(sample.podUid, current);
    }
    for (const [uid, podSamples] of samplesByPod) {
      usageByPodUid.set(uid, {
        memoryBytes: podSamples.reduce((sum, sample) => sum + sample.memoryBytes, 0n),
        imageFilesystemBytes: podSamples.reduce((sum, sample) => sum + sample.writableBytes, 0n),
      });
    }

    for (const pod of pods) {
      if (signal?.aborted) return usageByPodUid;
      const uid = stringValue(pod.metadata.uid);
      const namespace = stringValue(pod.metadata.namespace);
      const name = stringValue(pod.metadata.name);
      const spec = record(pod.spec) ?? {};
      const status = record(pod.status) ?? {};
      const phase = stringValue(status.phase);
      if (uid === undefined || namespace === undefined || name === undefined ||
        stringValue(spec.nodeName) !== this.nodeName || isCriticalPod(pod) ||
        pod.metadata.deletionTimestamp !== undefined || phase === "Succeeded" || phase === "Failed") continue;

      let volumeUsages: Awaited<ReturnType<PodVolumeManager["localVolumeUsage"]>>;
      try {
        volumeUsages = await this.volumeManager.localVolumeUsage(pod);
      } catch (error) {
        console.error(`Pod ${namespace}/${name} local storage usage could not be read`, error);
        continue;
      }

      let evictionMessage: string | undefined;
      for (const volume of volumeUsages) {
        if (volume.kind === "emptyDir" && volume.sizeLimitBytes !== undefined && volume.sizeLimitBytes > 0n &&
          volume.usedBytes > volume.sizeLimitBytes) {
          evictionMessage = `Usage of EmptyDir volume ${JSON.stringify(volume.name)} exceeds the limit ${humanBytes(volume.sizeLimitBytes)}`;
          break;
        }
      }

      const containerUsage = new Map<string, bigint>();
      const containerLogsReadable = new Map<string, boolean>();
      const directoriesByContainer = new Map<string, Set<string>>();
      const podSamples = samplesByPod.get(uid) ?? [];
      for (const sample of podSamples) {
        containerUsage.set(sample.containerName, (containerUsage.get(sample.containerName) ?? 0n) + sample.writableBytes);
        containerLogsReadable.set(sample.containerName,
          (containerLogsReadable.get(sample.containerName) ?? true) && sample.logPathAvailable);
        if (sample.logDirectory !== undefined) {
          const directories = directoriesByContainer.get(sample.containerName) ?? new Set<string>();
          directories.add(sample.logDirectory);
          directoriesByContainer.set(sample.containerName, directories);
        }
      }
      for (const [containerName, directories] of directoriesByContainer) {
        for (const directory of directories) {
          const usedBytes = logUsage.get(directory);
          if (usedBytes === undefined || unreadableLogDirectories.has(directory)) {
            containerLogsReadable.set(containerName, false);
          } else {
            containerUsage.set(containerName, (containerUsage.get(containerName) ?? 0n) + usedBytes);
          }
        }
      }

      const volumeBytes = volumeUsages.reduce((sum, volume) => sum + volume.usedBytes, 0n);
      const podLogsReadable = podSamples.every((sample) => sample.logPathAvailable) &&
        [...directoriesByContainer.values()].every((directories) => [...directories].every((directory) =>
          logUsage.has(directory) && !unreadableLogDirectories.has(directory),
        ));
      const logBytes = [...directoriesByContainer.values()].reduce((sum, directories) => {
        for (const directory of directories) sum += logUsage.get(directory) ?? 0n;
        return sum;
      }, 0n);
      const sampledUsage = usageByPodUid.get(uid) ?? { memoryBytes: 0n, imageFilesystemBytes: 0n };
      usageByPodUid.set(uid, {
        ...sampledUsage,
        ...(podLogsReadable ? { nodeFilesystemBytes: volumeBytes + logBytes } : {}),
      });

      if (evictionMessage === undefined) {
        const containers = records(spec.containers);
        const restartableInitContainers = records(spec.initContainers).filter(isRestartableInitContainer);
        for (const container of [...containers, ...restartableInitContainers]) {
          const containerName = stringValue(container.name);
          const limit = containerEphemeralStorageLimit(container);
          const usedBytes = containerName === undefined ? undefined : containerUsage.get(containerName);
          if (containerName !== undefined && limit !== undefined && limit > 0n && usedBytes !== undefined &&
            containerLogsReadable.get(containerName) !== false && usedBytes > limit) {
            evictionMessage = `Container ${containerName} exceeds its ephemeral-storage limit of ${humanBytes(limit)}`;
            break;
          }
        }
      }

      if (evictionMessage === undefined) {
        const runningNames = [...records(status.containerStatuses), ...records(status.initContainerStatuses)]
          .filter((containerStatus) => record(record(containerStatus.state)?.running) !== undefined)
          .map((containerStatus) => stringValue(containerStatus.name))
          .filter((containerName): containerName is string => containerName !== undefined);
        const sampledNames = new Set(podSamples.map((sample) => sample.containerName));
        const completeContainerUsage = runningNames.every((containerName) =>
          sampledNames.has(containerName) && containerLogsReadable.get(containerName) !== false,
        );
        const limit = podEphemeralStorageLimit(pod);
        if (limit !== undefined && limit > 0n && completeContainerUsage) {
          const totalContainerBytes = [...containerUsage.values()].reduce((sum, value) => sum + value, 0n);
          const totalBytes = totalContainerBytes + volumeBytes;
          if (totalBytes > limit) {
            evictionMessage = `Pod ephemeral-storage usage ${humanBytes(totalBytes)} exceeds its limit of ${humanBytes(limit)}`;
          }
        }
      }

      if (evictionMessage !== undefined) await this.evictPod(pod, evictionMessage, signal);
    }
    return usageByPodUid;
  }

  async evictForNodePressure(
    pods: KubernetesObject[],
    resource: NodePressureResource,
    usageByPodUid: Map<string, PodRuntimeResourceUsage>,
    processCountsByPodUid: Map<string, number> = new Map(),
    signal?: AbortSignal,
  ): Promise<void> {
    if (signal?.aborted) return;
    const candidates = pods.filter((pod) => {
      const uid = stringValue(pod.metadata.uid);
      const spec = record(pod.spec) ?? {};
      const status = record(pod.status) ?? {};
      const phase = stringValue(status.phase);
      return uid !== undefined && stringValue(spec.nodeName) === this.nodeName && !isCriticalPod(pod) &&
        pod.metadata.deletionTimestamp === undefined && phase !== "Succeeded" && phase !== "Failed" &&
        !this.evictionsInProgress.has(uid) && !this.evictedPods.has(uid);
    });
    const priority = (pod: KubernetesObject): number => numberValue(record(pod.spec)?.priority) ?? 0;
    const compareUsage = (
      leftPod: KubernetesObject,
      rightPod: KubernetesObject,
      left: bigint | undefined,
      right: bigint | undefined,
      requestLeft: bigint,
      requestRight: bigint,
    ): number => {
      if (left === undefined || right === undefined) return left === right ? 0 : left === undefined ? -1 : 1;
      const leftExceedsRequest = left > requestLeft;
      const rightExceedsRequest = right > requestRight;
      if (leftExceedsRequest !== rightExceedsRequest) return leftExceedsRequest ? -1 : 1;
      if (priority(leftPod) !== priority(rightPod)) return priority(leftPod) - priority(rightPod);
      const leftRelative = left - requestLeft;
      const rightRelative = right - requestRight;
      return leftRelative === rightRelative ? 0 : leftRelative > rightRelative ? -1 : 1;
    };

    candidates.sort((leftPod, rightPod) => {
      if (resource === "pid") {
        const leftPriority = priority(leftPod);
        const rightPriority = priority(rightPod);
        if (leftPriority !== rightPriority) return leftPriority - rightPriority;
        const leftUid = leftPod.metadata.uid!;
        const rightUid = rightPod.metadata.uid!;
        const leftCount = processCountsByPodUid.get(leftUid);
        const rightCount = processCountsByPodUid.get(rightUid);
        if (leftCount === undefined || rightCount === undefined) return leftCount === rightCount ? 0 : leftCount === undefined ? -1 : 1;
        return rightCount - leftCount;
      }
      const leftUid = leftPod.metadata.uid!;
      const rightUid = rightPod.metadata.uid!;
      const leftUsage = usageByPodUid.get(leftUid);
      const rightUsage = usageByPodUid.get(rightUid);
      const resourceName = resource === "memory" ? "memory" : "ephemeral-storage";
      const leftValue = resource === "memory"
        ? leftUsage?.memoryBytes
        : resource === "nodefs" ? leftUsage?.nodeFilesystemBytes : leftUsage?.imageFilesystemBytes;
      const rightValue = resource === "memory"
        ? rightUsage?.memoryBytes
        : resource === "nodefs" ? rightUsage?.nodeFilesystemBytes : rightUsage?.imageFilesystemBytes;
      return compareUsage(
        leftPod,
        rightPod,
        leftValue,
        rightValue,
        podResourceRequest(leftPod, resourceName),
        podResourceRequest(rightPod, resourceName),
      );
    });
    const selected = candidates[0];
    if (selected === undefined) return;
    const reason = resource === "pid" ? "process ID capacity" : resource === "memory" ? "memory" : "ephemeral-storage";
    await this.evictPod(selected, `The node was low on resource: ${reason}.`, signal);
  }

  /** Whether a running container still lacks its probes, or a probe result waits to be acted upon. */
  private hasPendingProbe(pod: KubernetesObject): boolean {
    const spec = record(pod.spec) ?? {};
    const uid = stringValue(pod.metadata.uid);
    if (uid === undefined) return false;
    const init = Array.isArray(spec.initContainers) ? spec.initContainers : undefined;
    const containers = Array.isArray(spec.containers) ? spec.containers : undefined;
    const initCount = init?.length ?? 0;
    let statuses: JsonRecord[] | undefined;
    for (let index = 0; index < initCount + (containers?.length ?? 0); index++) {
      const container = record(index < initCount ? init![index] : containers![index - initCount]);
      if (container === undefined || (container.startupProbe === undefined && container.readinessProbe === undefined &&
        container.livenessProbe === undefined)) continue;
      const name = stringValue(container.name);
      if (name === undefined) continue;
      if (statuses === undefined) {
        const status = record(pod.status) ?? {};
        statuses = [...records(status.initContainerStatuses), ...records(status.containerStatuses)];
      }
      const containerStatus = statuses.find((entry) => entry.name === name);
      if (record(record(containerStatus?.state)?.running) === undefined) continue;
      const containerId = stringValue(containerStatus?.containerID);
      if (containerId === undefined) continue;
      const startupProbe = record(container.startupProbe);
      const probeTypes: ProbeType[] = startupProbe !== undefined && containerStatus?.started !== true
        ? ["startup"]
        : ["readiness", "liveness"];
      for (const type of probeTypes) {
        const probe = record(container[`${type}Probe`]);
        if (probe === undefined) continue;
        const state = this.probeStates.get(`${uid}/${name}/${type}`);
        if (state === undefined || state.containerId !== containerId || state.failed || (type === "startup" && state.passed)) return true;
      }
    }
    return false;
  }

  private hasDueRestart(pod: KubernetesObject, now: number): boolean {
    if (this.retryStates.size === 0) return false;
    const { namespace, name: podName, uid } = pod.metadata;
    if (uid === undefined) return false;
    const podRetryAt = this.retryStates.get(keyForPod(namespace ?? "", podName ?? "", uid))?.retryAt ?? 0;
    if (podRetryAt > 0 && podRetryAt <= now) return true;
    const spec = record(pod.spec) ?? {};
    const init = Array.isArray(spec.initContainers) ? spec.initContainers : undefined;
    const containers = Array.isArray(spec.containers) ? spec.containers : undefined;
    const initCount = init?.length ?? 0;
    for (let index = 0; index < initCount + (containers?.length ?? 0); index++) {
      const container = record(index < initCount ? init![index] : containers![index - initCount]);
      const name = stringValue(container?.name);
      const retryAt = name === undefined ? undefined : this.retryStates.get(`${uid}/${name}`)?.retryAt;
      if (retryAt !== undefined && retryAt > 0 && retryAt <= now) return true;
    }
    return false;
  }

  private async applyProbes(
    pod: KubernetesObject,
    container: JsonRecord,
    outcome: ContainerOutcome,
    previousStatus: JsonRecord | undefined,
    podIp: string,
    init: boolean,
    signal?: AbortSignal,
  ): Promise<ContainerOutcome> {
    if (outcome.state !== "running") {
      const uid = stringValue(pod.metadata.uid);
      const name = stringValue(container.name);
      if (uid !== undefined && name !== undefined) this.clearContainerProbeStates(uid, name);
    }
    if (outcome.state === "terminated") {
      const completedInit = init && !isRestartableInitContainer(container) && outcome.exitCode === 0;
      return { ...outcome, status: { ...outcome.status, ready: completedInit, started: false } };
    }
    if (outcome.state === "running" && init && !isRestartableInitContainer(container)) {
      return { ...outcome, status: { ...outcome.status, ready: false, started: true } };
    }
    if (outcome.state !== "running" || outcome.runtimeId === undefined) return outcome;
    const uid = stringValue(pod.metadata.uid);
    const name = stringValue(container.name);
    if (uid === undefined || name === undefined) return outcome;
    const status = { ...outcome.status };
    const statusContainerId = stringValue(status.containerID) ?? outcome.runtimeId;
    const sameContainer = previousStatus?.containerID === statusContainerId;
    const previousStarted = sameContainer && previousStatus?.started === true;
    const previousReady = sameContainer && previousStatus?.ready === true;
    const runningState = record(record(status.state)?.running);
    const startedAt = stringValue(runningState?.startedAt);
    const startedAtMs = startedAt === undefined ? Date.now() : Date.parse(startedAt);

    const target = { pod, container, runtimeId: outcome.runtimeId, podIp };

    const startupProbe = record(container.startupProbe);
    if (startupProbe !== undefined) {
      const startup = this.probeStateFor(uid, name, statusContainerId, { ...target, type: "startup", probe: startupProbe },
        previousStarted, startedAtMs);
      if (startup.failed) return this.stopAfterProbeFailure(pod, container, outcome, init, "startup", startupProbe, podIp, signal);
      this.startProbe(startup, signal);
      status.started = startup.passed;
      if (!startup.passed) {
        status.ready = false;
        return { ...outcome, status };
      }
    } else {
      status.started = true;
    }

    const readinessProbe = record(container.readinessProbe);
    if (readinessProbe === undefined) {
      status.ready = true;
    } else {
      const readiness = this.probeStateFor(uid, name, statusContainerId, { ...target, type: "readiness", probe: readinessProbe },
        previousReady, startedAtMs);
      this.startProbe(readiness, signal);
      status.ready = readiness.passed;
    }

    const livenessProbe = record(container.livenessProbe);
    if (livenessProbe !== undefined) {
      const liveness = this.probeStateFor(uid, name, statusContainerId, { ...target, type: "liveness", probe: livenessProbe },
        true, startedAtMs);
      if (liveness.failed) return this.stopAfterProbeFailure(pod, container, outcome, init, "liveness", livenessProbe, podIp, signal);
      this.startProbe(liveness, signal);
    }
    return { ...outcome, status };
  }

  private probeStateFor(
    uid: string,
    name: string,
    containerId: string,
    target: ProbeTarget,
    initiallyPassed: boolean,
    startedAtMs: number,
  ): ProbeState {
    const key = `${uid}/${name}/${target.type}`;
    const existing = this.probeStates.get(key);
    if (existing !== undefined && existing.containerId === containerId) {
      existing.target = target;
      return existing;
    }
    existing?.stop.abort();
    const delaySeconds = Math.max(0, numberValue(target.probe.initialDelaySeconds) ?? 0);
    const nextProbeAt = Number.isFinite(startedAtMs)
      ? startedAtMs + delaySeconds * 1_000
      : Date.now() + delaySeconds * 1_000;
    const state: ProbeState = {
      target,
      containerId,
      nextProbeAt,
      consecutiveSuccesses: 0,
      consecutiveFailures: 0,
      passed: initiallyPassed,
      failed: false,
      running: false,
      stop: new AbortController(),
    };
    this.probeStates.set(key, state);
    return state;
  }

  /**
   * Runs a due probe on its own, like the kubelet's worker per container and probe type: a slow readiness probe delays
   * neither the liveness probe nor the Pod. The Pod is reconciled only when the result changes something.
   */
  private startProbe(state: ProbeState, signal?: AbortSignal): void {
    const { type, pod } = state.target;
    if (state.running || state.failed || (type === "startup" && state.passed) || state.nextProbeAt > Date.now()) return;
    const latest = this.activePods.get(stringValue(pod.metadata.uid) ?? "");
    if (latest === undefined || mustStop(latest)) return;
    const probeSignal = signal === undefined ? state.stop.signal : AbortSignal.any([signal, state.stop.signal]);
    void this.evaluateProbe(state, probeSignal).then(() => {
      if (!probeSignal.aborted && this.probeChangesStatus(state)) this.requestReconciliation(pod, signal);
    }, (error: unknown) => {
      if (!probeSignal.aborted) console.error(`${type} probe of ${pod.metadata.namespace}/${pod.metadata.name} could not run`, error);
    });
  }

  private probeChangesStatus(state: ProbeState): boolean {
    const { type, pod, container } = state.target;
    if (state.failed) return true;
    if (type !== "readiness") return type === "startup" && state.passed;
    const status = record((this.activePods.get(stringValue(pod.metadata.uid) ?? "") ?? pod).status) ?? {};
    const reported = [...records(status.initContainerStatuses), ...records(status.containerStatuses)]
      .find((entry) => entry.name === container.name);
    return reported?.containerID !== state.containerId || (reported.ready === true) !== state.passed;
  }

  private async evaluateProbe(state: ProbeState, signal: AbortSignal): Promise<void> {
    const { container, runtimeId, podIp, type, probe } = state.target;
    const successThreshold = Math.max(1, numberValue(probe.successThreshold) ?? 1);
    const failureThreshold = Math.max(1, numberValue(probe.failureThreshold) ?? 3);
    const startedAt = Date.now();
    let success: boolean | undefined;
    state.running = true;
    try {
      success = await this.probeRunner.run({
        action: probe,
        container,
        containerId: runtimeId,
        podIp,
        timeoutSeconds: Math.max(1, numberValue(probe.timeoutSeconds) ?? 1),
        signal,
      });
    } finally {
      state.running = false;
      // The period runs from start to start, so slow probes do not delay the failure threshold.
      if (!signal.aborted) {
        state.nextProbeAt = Math.max(Date.now(), startedAt + Math.max(1, numberValue(probe.periodSeconds) ?? 10) * 1_000);
      }
    }
    if (signal.aborted || success === undefined) return;
    if (success) {
      state.consecutiveFailures = 0;
      state.consecutiveSuccesses += 1;
      if (state.consecutiveSuccesses >= successThreshold) state.passed = true;
      return;
    }
    state.consecutiveSuccesses = 0;
    state.consecutiveFailures += 1;
    if (state.consecutiveFailures < failureThreshold) return;
    state.passed = false;
    state.failed = type !== "readiness";
  }

  private async stopAfterProbeFailure(
    pod: KubernetesObject,
    container: JsonRecord,
    outcome: ContainerOutcome,
    init: boolean,
    type: "startup" | "liveness",
    probe: JsonRecord,
    podIp: string,
    signal?: AbortSignal,
  ): Promise<ContainerOutcome> {
    const name = stringValue(container.name) ?? "container";
    const uid = stringValue(pod.metadata.uid);
    const podSpec = record(pod.spec) ?? {};
    const grace = Math.max(
      0,
      numberValue(probe.terminationGracePeriodSeconds) ?? numberValue(podSpec.terminationGracePeriodSeconds) ?? 30,
    );
    if (outcome.runtimeId !== undefined) {
      await this.stopContainerWithPreStop(pod, container, outcome.runtimeId, podIp, grace, true, signal);
    }
    // Only now: a container that could not be stopped has still failed its probe.
    if (uid !== undefined) this.clearContainerProbeStates(uid, name);
    const restartCount = numberValue(outcome.status.restartCount) ?? 0;
    const waiting = this.waitingOutcome(
      name,
      stringValue(outcome.status.image) ?? stringValue(container.image) ?? "",
      restartCount,
      init,
      type === "startup" ? "StartupProbeFailed" : "LivenessProbeFailed",
      `Container was stopped after its ${type} probe reached the failure threshold`,
    );
    return { ...waiting, restartRequested: true };
  }

  private clearContainerProbeStates(uid: string, name: string): void {
    for (const type of ["startup", "readiness", "liveness"]) {
      const key = `${uid}/${name}/${type}`;
      this.probeStates.get(key)?.stop.abort();
      this.probeStates.delete(key);
    }
  }

  private clearPodProbeStates(uid: string): void {
    const prefix = `${uid}/`;
    for (const [key, state] of this.probeStates) {
      if (!key.startsWith(prefix)) continue;
      state.stop.abort();
      this.probeStates.delete(key);
    }
  }

  private requestReconciliation(pod: KubernetesObject, signal?: AbortSignal): void {
    const latest = this.activePods.get(stringValue(pod.metadata.uid) ?? "");
    // The Pod may have been stopped since the event that led here.
    if (latest === undefined || this.stoppingPods.has(stringValue(pod.metadata.uid) ?? "")) return;
    void this.reconcile(latest, signal).catch((error: unknown) => {
      if (!signal?.aborted) console.error("Requested Pod reconciliation failed", error);
    });
  }

  private async restartAllContainers(pod: KubernetesObject, sandboxId: string, signal?: AbortSignal): Promise<void> {
    const uid = stringValue(pod.metadata.uid);
    if (uid === undefined) return;
    const currentStatus = record(pod.status) ?? {};
    const currentConditions = records(currentStatus.conditions);
    const initialized = currentConditions.some((condition) =>
      condition.type === "Initialized" && condition.status === "True",
    );
    const alreadyRestarting = currentConditions.some((condition) =>
      condition.type === "AllContainersRestarting" && condition.status === "True",
    );
    if (!alreadyRestarting) {
      let conditions = this.podConditions(currentStatus, initialized, false, "RestartAllContainers", "The Pod is restarting all containers");
      conditions = setCondition(
        conditions,
        "AllContainersRestarting",
        "True",
        "RestartAllContainers",
        "The Pod is restarting all containers",
        new Date().toISOString(),
      );
      await this.writeStatus(pod, { ...currentStatus, phase: "Pending", conditions });
    }

    const listed = await this.cri.listContainers({ filter: { pod_sandbox_id: sandboxId } }, signal === undefined ? undefined : { signal });
    const containers = records(listed.containers).filter((container) => {
      const labels = record(container.labels) ?? {};
      return labels[podUidLabel] === uid && labels[containerTypeLabel] !== "ephemeral";
    });
    const stopResults = await Promise.allSettled(containers.map(async (container) => {
      const id = stringValue(container.id);
      const state = stringValue(container.state);
      if (id !== undefined && id !== "" && (state === "CONTAINER_RUNNING" || state === "CONTAINER_CREATED")) {
        await this.cri.stopContainer(
          { container_id: id, timeout: 0 },
          signal === undefined ? undefined : { signal },
        );
      }
    }));
    const failedStop = stopResults.find((result): result is PromiseRejectedResult => result.status === "rejected");
    if (failedStop !== undefined) throw failedStop.reason;
    const attemptsByName = new Map<string, number>();
    for (const container of containers) {
      const id = stringValue(container.id);
      if (id !== undefined && id !== "") await this.cri.removeContainer({ container_id: id }, signal === undefined ? undefined : { signal });
      const labels = record(container.labels) ?? {};
      const name = stringValue(record(container.metadata)?.name) ?? stringValue(labels[containerNameLabel]);
      if (name !== undefined) {
        attemptsByName.set(name, Math.max(attemptsByName.get(name) ?? 0, numberValue(record(container.metadata)?.attempt) ?? 0));
        this.clearContainerProbeStates(uid, name);
      }
    }

    this.clearPodProbeStates(uid);
    const statusAfterStop = record(pod.status) ?? currentStatus;
    const restartStatuses = (value: unknown): JsonRecord[] => records(value).map((status) => {
      const name = stringValue(status.name);
      const attempt = name === undefined ? undefined : attemptsByName.get(name);
      if (attempt === undefined) return status;
      const restartedStatus: JsonRecord = {
        ...status,
        ready: false,
        started: false,
        restartCount: Math.max(numberValue(status.restartCount) ?? 0, attempt) + 1,
        state: { waiting: { reason: "ContainerCreating", message: "All containers are restarting" } },
      };
      delete restartedStatus.containerID;
      return restartedStatus;
    });
    const afterStop: JsonRecord = {
      ...statusAfterStop,
      initContainerStatuses: restartStatuses(statusAfterStop.initContainerStatuses),
      containerStatuses: restartStatuses(statusAfterStop.containerStatuses),
    };
    const afterConditions = records(afterStop.conditions);
    const wasInitialized = afterConditions.some((condition) =>
      condition.type === "Initialized" && condition.status === "True",
    );
    let conditions = this.podConditions(afterStop, wasInitialized, false, "RestartAllContainers", "All containers are ready to restart");
    conditions = setCondition(
      conditions,
      "AllContainersRestarting",
      "False",
      "RestartAllContainersComplete",
      "All containers have been stopped for restart",
      new Date().toISOString(),
    );
    await this.writeStatus(pod, { ...afterStop, phase: "Pending", conditions });
    this.requestReconciliation(pod, signal);
  }

  private async processPendingPods(key: string): Promise<void> {
    while (this.pendingPods.has(key)) {
      const pending = this.pendingPods.get(key);
      if (pending === undefined) return;
      this.pendingPods.delete(key);
      const controller = new AbortController();
      const signal = pending.signal === undefined ? controller.signal : AbortSignal.any([pending.signal, controller.signal]);
      this.reconciliationControllers.set(key, controller);
      if (mustStop(pending.pod)) {
        stoppingReconciliations.set(controller, numberValue(pending.pod.metadata.deletionGracePeriodSeconds) ??
          numberValue(record(pending.pod.spec)?.terminationGracePeriodSeconds) ?? 30);
      }
      try {
        await this.reconcilePod(pending.pod, signal);
      } catch (error) {
        if (controller.signal.aborted) return;
        if (error instanceof PodStatusNotFoundError) throw error;
        if (!this.pendingPods.has(key)) throw error;
      } finally {
        if (this.reconciliationControllers.get(key) === controller) this.reconciliationControllers.delete(key);
      }
    }
  }

  private async reconcileInitContainers(context: PodContainerContext): Promise<{
    statuses: JsonRecord[];
    restartRequested: boolean;
    complete: boolean;
  }> {
    const {
      pod, spec, previousStatus, baseStatus, sandbox, name, namespace, uid, podIp,
      preparedVolumes, resizeAdmission, initContainers, signal,
    } = context;
    const oldInitStatuses = records(previousStatus.initContainerStatuses);
    const initStatuses: JsonRecord[] = [];
    let restartRequested = false;
    const pendingStatus = (phase: string, reason: string, message: string): JsonRecord => {
      const pending = (container: JsonRecord, init: boolean): JsonRecord => this.waitingOutcome(
        stringValue(container.name) ?? "", stringValue(container.image) ?? "", 0, init, "PodInitializing", "",
      ).status;
      const allInitStatuses = initContainers.map((container) => initStatuses.find((status) => status.name === container.name) ?? pending(container, true));
      const oldContainers = records(previousStatus.containerStatuses);
      const containerStatuses = records(spec.containers).map((container) =>
        oldContainers.find((status) => status.name === container.name) ?? pending(container, false));
      const incomplete = initContainers.filter((container) => {
        const status = allInitStatuses.find((entry) => entry.name === container.name);
        return isRestartableInitContainer(container) ? status?.started !== true : status?.ready !== true;
      }).map((container) => String(container.name));
      const now = new Date().toISOString();
      const conditions = setCondition(this.podConditions(baseStatus, false, false, reason, message),
        "Initialized", "False", "ContainersNotInitialized", `containers with incomplete status: [${incomplete.join(" ")}]`, now);
      return { ...baseStatus, phase, initContainerStatuses: allInitStatuses, containerStatuses, conditions };
    };
    for (const container of initContainers) {
      const containerName = stringValue(container.name);
      if (containerName === undefined) continue;
      const oldStatus = oldInitStatuses.find((entry) => entry.name === containerName);
      const ensured = await this.ensureContainer(
        pod, container, sandbox.id, sandbox.config, name, namespace, uid, true,
        preparedVolumes, oldStatus, podIp ?? "", signal, false, resizeAdmission.admitted, podIpsFromStatus(baseStatus),
      );
      const created = this.withVolumeMountStatus(
        withContainerResourceState(ensured, container, oldStatus, resizeAdmission.admitted), container, preparedVolumes, oldStatus,
      );
      const outcome = await this.applyProbes(pod, container, created, oldStatus, podIp ?? "", true, signal);
      if (outcome.restartAllRequested) {
        await this.restartAllContainers(pod, sandbox.id, signal);
        return { statuses: initStatuses, restartRequested, complete: false };
      }
      restartRequested ||= outcome.restartRequested === true;
      initStatuses.push(outcome.status);
      const restartableSidecar = isRestartableInitContainer(container);
      const sidecarHasStarted = restartableSidecar && (outcome.status.started === true || oldStatus?.started === true);
      if (sidecarHasStarted) continue;
      if (outcome.state === "running") {
        await this.writeStatus(pod, pendingStatus("Pending", "InitContainerRunning", "An init container is running"));
        return { statuses: initStatuses, restartRequested, complete: false };
      }
      if (outcome.state === "waiting") {
        await this.writeStatus(pod, pendingStatus("Pending", "InitContainerStarting", "An init container is starting"));
        if (restartRequested) this.requestReconciliation(pod, signal);
        return { statuses: initStatuses, restartRequested, complete: false };
      }
      if (outcome.exitCode !== 0) {
        const restartPolicy = stringValue(spec.restartPolicy) ?? "Always";
        const restartAction = restartActionForContainer(container, restartPolicy, outcome.exitCode ?? 1, true);
        if (restartAction === undefined) {
          await this.writeStatus(pod, {
            ...pendingStatus("Failed", "InitContainerFailed", "An init container failed"),
            reason: "InitContainerFailed",
            message: `Init container ${containerName} exited with code ${outcome.exitCode ?? 1}`,
          });
          return { statuses: initStatuses, restartRequested, complete: false };
        }
        await this.writeStatus(pod, pendingStatus("Pending", "InitContainerFailed", "An init container failed"));
        this.requestReconciliation(pod, signal);
        return { statuses: initStatuses, restartRequested, complete: false };
      }
    }

    return { statuses: initStatuses, restartRequested, complete: true };
  }

  private async reconcileApplicationContainers(
    context: PodContainerContext,
    containers: JsonRecord[],
    restartRequested: boolean,
  ): Promise<ApplicationContainerResult> {
    const { pod, previousStatus, baseStatus, sandbox, name, namespace, uid, preparedVolumes, podIp, signal, resizeAdmission } = context;
    const oldContainerStatuses = records(previousStatus.containerStatuses);
    const containerStatuses: JsonRecord[] = [];
    let hasRunning = false;
    let hasWaiting = false;
    let hasFailed = false;
    for (const container of containers) {
      const containerName = stringValue(container.name);
      if (containerName === undefined) continue;
      const oldStatus = oldContainerStatuses.find((entry) => entry.name === containerName);
      const ensured = await this.ensureContainer(
        pod, container, sandbox.id, sandbox.config, name, namespace, uid, false,
        preparedVolumes, oldStatus, podIp ?? "", signal, false, resizeAdmission.admitted, podIpsFromStatus(baseStatus),
      );
      const created = this.withVolumeMountStatus(
        withContainerResourceState(ensured, container, oldStatus, resizeAdmission.admitted), container, preparedVolumes, oldStatus,
      );
      const outcome = await this.applyProbes(pod, container, created, oldStatus, podIp ?? "", false, signal);
      if (outcome.restartAllRequested) {
        await this.restartAllContainers(pod, sandbox.id, signal);
        return { statuses: containerStatuses, running: hasRunning, waiting: hasWaiting, failed: hasFailed, restartRequested, complete: false };
      }
      restartRequested ||= outcome.restartRequested === true || outcome.state === "terminated" &&
        restartActionForContainer(container, stringValue(record(pod.spec)?.restartPolicy) ?? "Always", outcome.exitCode ?? 0, false) !== undefined;
      containerStatuses.push(outcome.status);
      if (outcome.state === "running") hasRunning = true;
      else if (outcome.state === "waiting") hasWaiting ||= record(record(outcome.status.lastState)?.terminated) === undefined;
      else if ((outcome.exitCode ?? 0) !== 0) hasFailed = true;
    }

    return { statuses: containerStatuses, running: hasRunning, waiting: hasWaiting, failed: hasFailed, restartRequested, complete: true };
  }

  private async finishPodReconciliation(
    context: PodContainerContext,
    initStatuses: JsonRecord[],
    result: ApplicationContainerResult,
  ): Promise<void> {
    const { pod, spec, previousStatus, baseStatus, sandbox, uid, initContainers, resizeAdmission, signal } = context;
    const { statuses: containerStatuses, running: hasRunning, waiting: hasWaiting, failed: hasFailed, restartRequested } = result;
    const allTerminated = !restartRequested && containerStatuses.length > 0 &&
      containerStatuses.every((status) => record(status.state)?.terminated !== undefined);
    const resultPhase = allTerminated
      ? hasFailed ? "Failed" : "Succeeded"
      // Containers between two runs, such as in a crash loop, leave a Pod running.
      : !hasWaiting && (hasRunning || containerStatuses.length > 0) ? "Running" : "Pending";
    const oldConditions = records(previousStatus.conditions);
    const wasInitialized = oldConditions.some((condition) => condition.type === "Initialized" && condition.status === "True");
    const initialized = wasInitialized || initStatuses.every((status) => {
      const initContainer = initContainers.find((container) => container.name === status.name);
      if (initContainer !== undefined && isRestartableInitContainer(initContainer)) return status.started === true;
      const terminated = record(record(status.state)?.terminated);
      return terminated !== undefined && numberValue(terminated.exitCode) === 0;
    });
    const conditions = this.podContainerConditions(baseStatus, initialized, spec, initStatuses, containerStatuses, resultPhase);
    let finalConditions = conditions.filter((condition) =>
      condition.type !== "PodResizePending" && condition.type !== "PodResizeInProgress",
    );
    if (resizeAdmission.changed && !resizeAdmission.admitted) {
      finalConditions = setCondition(
        finalConditions,
        "PodResizePending",
        "True",
        resizeAdmission.reason ?? "Deferred",
        resizeAdmission.message ?? "Pod resource resize is waiting for node capacity",
        new Date().toISOString(),
      );
    } else if (resizeAdmission.changed) {
      await this.updateSandboxResourcesForResize(pod, sandbox.id, previousStatus, "after", signal);
      if (this.podLevelResizeEnabled) Object.assign(baseStatus, effectivePodResourceState(pod));
    }
    await this.writeStatus(pod, {
      ...baseStatus,
      phase: resultPhase,
      ...(resultPhase === "Failed" ? { reason: "ContainerFailed", message: "A container exited with a non-zero status" } : {}),
      initContainerStatuses: initStatuses,
      containerStatuses,
      conditions: finalConditions,
    });
    if (restartRequested) this.requestReconciliation(pod, signal);
    if (allTerminated && !hasFailed) await this.terminatePod(uid, 0, undefined, signal);
  }

  private async preparePodSandbox(
    pod: KubernetesObject, spec: JsonRecord, uid: string, namespace: string, name: string,
    previousStatus: JsonRecord, signal?: AbortSignal,
  ): Promise<{ sandbox: { id: string; config: PodSandboxConfig }; podIp: string | undefined;
    preparedVolumes: PreparedPodVolumes; baseStatus: JsonRecord }> {
    const sandbox = await this.ensureSandbox(pod, spec, uid, namespace, name, signal);
    const sandboxStatusResponse = await this.cri.podSandboxStatus({ pod_sandbox_id: sandbox.id });
    const sandboxStatus = record(sandboxStatusResponse.status) ?? {};
    const sandboxNetwork = record(sandboxStatus.network);
    const additionalPodIps = records(sandboxNetwork?.additional_ips)
      .map((address) => stringValue(address.ip))
      .filter((address): address is string => address !== undefined && address !== "");
    const podIps = spec.hostNetwork === true
      ? hostNetworkPodIps(previousStatus, this.hostIps)
      : orderedPodIps([stringValue(sandboxNetwork?.ip) ?? "", ...additionalPodIps], this.hostIp);
    const podIp = podIps[0];
    await this.networkPolicy?.protectPod(pod, podIps, signal);
    let preparedVolumes: PreparedPodVolumes;
    try {
      const recursiveReadOnlySupported = await this.supportsRecursiveReadOnlyMounts(spec, signal);
      preparedVolumes = await this.volumeManager.prepare(pod, signal, {
        hostIP: this.hostIps[0] ?? this.hostIp,
        hostIPs: this.hostIps,
        ...(podIp === undefined ? {} : { podIP: podIp }),
        podIPs: podIps,
      }, recursiveReadOnlySupported);
      this.volumeSetupFailures.delete(uid);
    } catch (error) {
      if (signal?.aborted) throw error;
      throw new PodVolumeSetupError(error);
    }
    const baseStatus: JsonRecord = {
      ...previousStatus,
      hostIP: this.hostIps[0] ?? this.hostIp,
      hostIPs: this.hostIps.map((ip) => ({ ip })),
      ...(podIp === undefined ? {} : { podIP: podIp, podIPs: podIps.map((ip) => ({ ip })) }),
      startTime: stringValue(previousStatus.startTime) ?? new Date().toISOString(),
      conditions: setCondition(records(previousStatus.conditions), "PodReadyToStartContainers", "True", "", "", new Date().toISOString()),
    };
    delete baseStatus.reason;
    delete baseStatus.message;

    return { sandbox, podIp, preparedVolumes, baseStatus };
  }

  private async preparePodResize(
    pod: KubernetesObject, previousStatus: JsonRecord, baseStatus: JsonRecord, sandboxId: string, signal?: AbortSignal,
  ): Promise<PodResizeAdmission> {
    let resizeAdmission = await this.admitPodResize(pod, previousStatus, signal);
    if (resizeAdmission.changed && resizeAdmission.admitted) {
      const memoryError = await this.validateMemoryResize(pod, previousStatus, sandboxId, signal);
      if (memoryError !== undefined) {
        resizeAdmission = { changed: true, admitted: false, reason: "Deferred", message: memoryError };
      }
    }
    if (this.podLevelResizeEnabled) {
      const state = effectivePodResourceState(pod);
      if (!resizeAdmission.changed) Object.assign(baseStatus, state);
      else if (resizeAdmission.admitted) baseStatus.allocatedResources = state.allocatedResources;
    }
    if (resizeAdmission.changed && resizeAdmission.admitted) {
      const conditions = setCondition(
        records(baseStatus.conditions).filter((condition) => condition.type !== "PodResizePending"),
        "PodResizeInProgress",
        "True",
        "InProgress",
        "Pod resources are being applied",
        new Date().toISOString(),
      );
      previousStatus.conditions = conditions;
      baseStatus.conditions = conditions;
      await this.writeStatus(pod, { ...baseStatus, conditions });
      await this.updateSandboxResourcesForResize(pod, sandboxId, previousStatus, "before", signal);
    } else if (resizeAdmission.changed && !resizeAdmission.admitted) {
      const conditions = setCondition(
        records(baseStatus.conditions).filter((condition) => condition.type !== "PodResizeInProgress"),
        "PodResizePending",
        "True",
        resizeAdmission.reason ?? "Deferred",
        resizeAdmission.message ?? "Pod resource resize is waiting for node capacity",
        new Date().toISOString(),
      );
      previousStatus.conditions = conditions;
      baseStatus.conditions = conditions;
      await this.writeStatus(pod, { ...baseStatus, conditions });
    }

    return resizeAdmission;
  }

  private async validateMemoryResize(
    pod: KubernetesObject, previousStatus: JsonRecord, sandboxId: string, signal?: AbortSignal,
  ): Promise<string | undefined> {
    const previous = this.podWithReportedContainerResources({ ...pod, status: previousStatus });
    const limits = decreasingMemoryLimits(previous, pod,
      this.podCgroupResources(previous).memoryLimitBytes, this.podCgroupResources(pod).memoryLimitBytes);
    if (limits.pod === undefined && limits.containers.size === 0) return undefined;
    let podUsage: bigint | undefined;
    const containerUsage = new Map<string, bigint>();
    try {
      if (limits.pod !== undefined) {
        const uid = stringValue(pod.metadata.uid);
        if (uid !== undefined) podUsage = await this.cgroups?.podMemoryUsage(uid, getPodQosClass(pod, this.podQosOptions));
        if (podUsage === undefined) {
          const response = await this.cri.listPodSandboxStats({ filter: { id: sandboxId } }, { signal });
          const stats = records(response.stats).find((entry) => record(entry.attributes)?.id === sandboxId);
          podUsage = wrappedUint64(record(record(stats?.linux)?.memory)?.usage_bytes);
        }
      }
      if (limits.containers.size > 0) {
        const response = await this.cri.listContainerStats({ filter: { pod_sandbox_id: sandboxId } }, { signal });
        for (const stats of records(response.stats)) {
          const attributes = record(stats.attributes);
          const name = stringValue(record(attributes?.labels)?.[containerNameLabel]) ??
            stringValue(record(attributes?.metadata)?.name);
          const usage = wrappedUint64(record(stats.memory)?.usage_bytes);
          if (name !== undefined && usage !== undefined) containerUsage.set(name, usage);
        }
      }
    } catch (error) {
      if (signal?.aborted) throw error;
      return `unable to read memory usage for pod "${String(pod.metadata.name)}"`;
    }
    return memoryResizeError(limits, podUsage, containerUsage);
  }

  private async reconcileEphemeralContainers(
    context: Omit<PodContainerContext, "resizeAdmission" | "initContainers">,
    ephemeralStatuses: JsonRecord[],
  ): Promise<void> {
    const { pod, spec, previousStatus, baseStatus, sandbox, name, namespace, uid, podIp, preparedVolumes, signal } = context;
    const oldEphemeralStatuses = records(previousStatus.ephemeralContainerStatuses);
    const ephemeralContainers = records(spec.ephemeralContainers)
      .filter((container) => stringValue(container.name) !== undefined);
    ephemeralStatuses.splice(0, ephemeralStatuses.length, ...ephemeralContainers.map((container) => {
      const oldStatus = oldEphemeralStatuses.find((entry) => entry.name === container.name);
      return oldStatus ?? this.waitingOutcome(
        stringValue(container.name) ?? "ephemeral",
        stringValue(container.image) ?? "",
        0,
        false,
        "ContainerCreating",
        "Ephemeral container is waiting to start",
      ).status;
    }));
    for (const [index, container] of ephemeralContainers.entries()) {
      const containerName = stringValue(container.name);
      if (containerName === undefined) continue;
      const oldStatus = oldEphemeralStatuses.find((entry) => entry.name === containerName);
      const outcome = await this.ensureContainer(
        pod,
        container,
        sandbox.id,
        sandbox.config,
        name,
        namespace,
        uid,
        false,
        preparedVolumes,
        oldStatus,
        podIp ?? "",
        signal,
        true,
        false,
        podIpsFromStatus(baseStatus),
      );
      ephemeralStatuses[index] = { ...this.withVolumeMountStatus(outcome, container, preparedVolumes, oldStatus).status, ready: false };
    }
    baseStatus.ephemeralContainerStatuses = ephemeralStatuses;
  }

  private async reconcilePod(pod: KubernetesObject, signal?: AbortSignal): Promise<void> {
    const metadata = pod.metadata;
    const spec = record(pod.spec);
    const namespace = stringValue(metadata.namespace);
    const name = stringValue(metadata.name);
    const uid = stringValue(metadata.uid);
    if (namespace === undefined || name === undefined || uid === undefined || spec === undefined) return;
    if (stringValue(spec.nodeName) !== this.nodeName) return;

    const retryKey = keyForPod(namespace, name, uid);
    const previousStatus = record(pod.status) ?? {};
    const phase = stringValue(previousStatus.phase);
    const restartingAll = records(previousStatus.conditions).some((condition) =>
      condition.type === "AllContainersRestarting" && condition.status === "True",
    );
    const deleting = metadata.deletionTimestamp !== undefined;
    if (deleting && phase !== "Succeeded" && phase !== "Failed") {
      await this.finishDeletingPod(pod, uid, metadata.deletionGracePeriodSeconds ?? spec.terminationGracePeriodSeconds, signal);
      this.retryStates.delete(retryKey);
      return;
    }
    if (phase === "Succeeded" || phase === "Failed") {
      await this.terminatePod(uid, metadata.deletionGracePeriodSeconds ?? spec.terminationGracePeriodSeconds, undefined, signal);
      if (deleting) await this.completePodDeletion(pod, signal);
      this.retryStates.delete(retryKey);
      return;
    }

    const deadline = podActiveDeadline(pod);
    if (deadline !== undefined && deadline <= Date.now()) {
      if (!this.deadlineExceededPods.has(uid)) await this.finishExpiredPod(pod, uid, signal);
      this.retryStates.delete(retryKey);
      return;
    }

    const retryState = this.retryStates.get(retryKey);
    if (!restartingAll && retryState !== undefined && retryState.retryAt > Date.now()) return;
    // This is the retry. Left due, it would reconcile a Pod that is still starting every second.
    if (retryState !== undefined) retryState.retryAt = 0;

    const ephemeralStatuses = records(previousStatus.ephemeralContainerStatuses);
    try {
      const forbiddenSysctl = this.sysctlAllowlist.forbidden(spec);
      if (forbiddenSysctl !== undefined) {
        await this.terminatePod(uid, 0, undefined, signal);
        this.retryStates.delete(retryKey);
        this.recordPodWarningEvent(pod, "SysctlForbidden", forbiddenSysctl, signal);
        await this.writeStatus(pod, { ...previousStatus, phase: "Failed", reason: "SysctlForbidden", message: forbiddenSysctl,
          conditions: this.podConditions(previousStatus, false, false, "SysctlForbidden", forbiddenSysctl) });
        return;
      }
      if (requiredNodeFeatures(pod).includes("VolumeBindMountOptions") &&
        (!this.volumeBindMountOptions || !(await this.mountCapabilities(signal)).mountOptions)) {
        const message = "Pod requires node features that are not available: VolumeBindMountOptions";
        await this.terminatePod(uid, 0, undefined, signal);
        this.retryStates.delete(retryKey);
        this.recordPodWarningEvent(pod, "PodFeatureUnsupported", message, signal);
        await this.writeStatus(pod, { ...previousStatus, phase: "Failed", reason: "PodFeatureUnsupported", message,
          hostIP: this.hostIp, conditions: this.podConditions(previousStatus, false, false, "PodFeatureUnsupported", message) });
        return;
      }
      await this.draPlugins.preparePod(pod, signal);
      const containers = records(spec.containers);
      const initContainers = records(spec.initContainers);
      if (containers.length === 0) throw new Error("Pod spec must contain at least one application container");
      const { sandbox, podIp, preparedVolumes, baseStatus } = await this.preparePodSandbox(
        pod, spec, uid, namespace, name, previousStatus, signal,
      );

      if (restartingAll) {
        await this.restartAllContainers(pod, sandbox.id, signal);
        return;
      }

      const resizeAdmission = await this.preparePodResize(pod, previousStatus, baseStatus, sandbox.id, signal);
      await this.reconcileEphemeralContainers({
        pod, spec, previousStatus, baseStatus, sandbox, name, namespace, uid, podIp, preparedVolumes, signal,
      }, ephemeralStatuses);

      const containerContext: PodContainerContext = {
        pod, spec, previousStatus, baseStatus, sandbox, name, namespace, uid, podIp,
        preparedVolumes, resizeAdmission, initContainers, signal,
      };
      const initResult = await this.reconcileInitContainers(containerContext);
      if (!initResult.complete) return;

      const applicationResult = await this.reconcileApplicationContainers(containerContext, containers, initResult.restartRequested);
      if (!applicationResult.complete) return;
      await this.finishPodReconciliation(containerContext, initResult.statuses, applicationResult);
      this.retryStates.delete(retryKey);
    } catch (error) {
      // An interrupted Pod did not fail, so there is nothing to back off from or report.
      if (error instanceof PodStatusNotFoundError || signal?.aborted) throw error;
      if (error instanceof KubernetesApiError) {
        if (error.statusCode === 404 || error.statusCode === 409) return;
        throw error;
      }
      const failure = error instanceof Error ? error.message : String(error);
      if (error instanceof CpuManagerAdmissionError || error instanceof MemoryManagerAdmissionError ||
        error instanceof TopologyAffinityError) {
        await this.terminatePod(uid, 0, undefined, signal);
        this.retryStates.delete(retryKey);
        this.recordPodWarningEvent(pod, error.reason, failure, signal);
        await this.writeStatus(pod, {
          ...previousStatus, phase: "Failed", reason: error.reason, message: failure, hostIP: this.hostIp,
          conditions: this.podConditions(previousStatus, false, false, error.reason, failure),
        });
        return;
      }
      const backoff = this.retryStates.get(retryKey);
      const unreachable = isRuntimeUnreachable(error);
      const delayMs = unreachable || !backoff?.delayMs ? 1_000 :
        Math.min(backoff.delayMs * 2, error instanceof PodVolumeSetupError ? maxVolumeRetryDelayMs : maxPodRetryDelayMs);
      this.retryStates.set(retryKey, { retryAt: Date.now() + delayMs, delayMs });
      // Nothing is known about the containers of a running Pod until the runtime answers again.
      if (unreachable && previousStatus.phase === "Running") {
        if (backoff === undefined) console.error(`Pod ${namespace}/${name} waits for the container runtime`, failure);
        return;
      }
      const currentStatus = record(pod.status) ?? previousStatus;
      const restartAllInProgress = records(currentStatus.conditions).some((condition) =>
        condition.type === "AllContainersRestarting" && condition.status === "True",
      );
      if (restartAllInProgress) {
        const initialized = records(currentStatus.conditions).some((condition) =>
          condition.type === "Initialized" && condition.status === "True",
        );
        let conditions = this.podConditions(currentStatus, initialized, false, "ContainerRuntimeError", failure);
        conditions = setCondition(
          conditions,
          "AllContainersRestarting",
          "True",
          "RestartAllContainers",
          "The Pod is restarting all containers",
          new Date().toISOString(),
        );
        await this.writeStatus(pod, {
          ...currentStatus,
          phase: "Pending",
          hostIP: this.hostIp,
          conditions,
        });
        return;
      }
      if (error instanceof PodResizeError) {
        const initialized = records(currentStatus.conditions).some((condition) =>
          condition.type === "Initialized" && condition.status === "True",
        );
        const conditions = setCondition(
          this.podConditions(currentStatus, initialized, false, "PodResizeError", failure)
            .filter((condition) => condition.type !== "PodResizePending"),
          "PodResizeInProgress",
          "True",
          "Error",
          failure,
          new Date().toISOString(),
        );
        await this.writeStatus(pod, {
          ...currentStatus,
          phase: stringValue(currentStatus.phase) ?? "Pending",
          hostIP: this.hostIp,
          conditions,
        });
        return;
      }
      if (error instanceof PodVolumeSetupError) {
        if (this.volumeSetupFailures.get(uid) !== failure) {
          this.volumeSetupFailures.set(uid, failure);
          this.recordPodWarningEvent(pod, "FailedMount", failure, signal);
        }
        if (previousStatus.phase === "Running") return;
        const spec = record(pod.spec) ?? {};
        const initContainers = records(spec.initContainers);
        const pending = (containers: JsonRecord[], old: JsonRecord[], init: boolean): JsonRecord[] =>
          containers.flatMap((container) => {
            const name = stringValue(container.name);
            if (name === undefined) return [];
            return [old.find((status) => status.name === name) ?? this.waitingOutcome(
              name, stringValue(container.image) ?? "", 0, init,
              !init && initContainers.length > 0 ? "PodInitializing" : "ContainerCreating", "",
            ).status];
          });
        const initStatuses = pending(initContainers, records(previousStatus.initContainerStatuses), true);
        const containerStatuses = pending(records(spec.containers), records(previousStatus.containerStatuses), false);
        const initialized = initContainers.length === 0 || records(previousStatus.conditions)
          .some((condition) => condition.type === "Initialized" && condition.status === "True");
        await this.writeStatus(pod, {
          ...previousStatus, phase: "Pending", hostIP: this.hostIp,
          initContainerStatuses: initStatuses, containerStatuses, ephemeralContainerStatuses: ephemeralStatuses,
          conditions: this.podContainerConditions(previousStatus, initialized, spec, initStatuses, containerStatuses, "Pending"),
        });
        return;
      }
      const previousContainers = records(previousStatus.containerStatuses);
      const waiting = previousContainers.map((status) => ({
        ...status,
        ready: false,
        state: { waiting: { reason: "ContainerCreating", message: failure } },
      }));
      const conditions = this.podConditions(previousStatus, false, false, "ContainerRuntimeError", failure);
      await this.writeStatus(pod, {
        ...previousStatus,
        phase: "Pending",
        hostIP: this.hostIp,
        initContainerStatuses: records(previousStatus.initContainerStatuses),
        containerStatuses: waiting,
        ephemeralContainerStatuses: ephemeralStatuses,
        conditions,
      });
    }
  }

  async evictPod(pod: KubernetesObject, message: string, signal?: AbortSignal): Promise<void> {
    if (signal?.aborted || isCriticalPod(pod)) return;
    const uid = stringValue(pod.metadata.uid);
    const namespace = stringValue(pod.metadata.namespace);
    const name = stringValue(pod.metadata.name);
    if (uid === undefined || namespace === undefined || name === undefined ||
      this.evictionsInProgress.has(uid) || this.evictedPods.has(uid)) return;
    this.evictionsInProgress.add(uid);
    const key = keyForPod(namespace, name, uid);
    try {
      const reconciliation = this.reconciliations.get(key);
      if (reconciliation !== undefined) {
        if (!this.interruptReconciliation(key)) return;
        await reconciliation;
      }
      if (signal?.aborted) return;

      let currentPod: KubernetesObject;
      try {
        currentPod = await this.api.get<KubernetesObject>(podStatusPath(namespace, name), signal);
      } catch (error) {
        if (error instanceof KubernetesApiError && error.statusCode === 404) {
          this.activePods.delete(uid);
          await this.terminatePod(uid, 0, undefined, signal);
          return;
        }
        throw error;
      }
      const currentSpec = record(currentPod.spec) ?? {};
      const currentStatus = record(currentPod.status) ?? {};
      const currentPhase = stringValue(currentStatus.phase);
      if (stringValue(currentPod.metadata.uid) !== uid || stringValue(currentSpec.nodeName) !== this.nodeName ||
        currentPod.metadata.deletionTimestamp !== undefined || currentPhase === "Succeeded" || currentPhase === "Failed" ||
        isCriticalPod(currentPod)) return;
      this.activePods.set(uid, currentPod);
      await this.recordEvictionEvent(currentPod, message, signal);
      await this.terminatePod(uid, 0, async (stoppedContainers) => {
        const previousStatus = record(currentPod.status) ?? {};
        const [initContainerStatuses, containerStatuses, ephemeralContainerStatuses] = await Promise.all([
          this.stoppedContainerStatuses(currentPod, true, stoppedContainers, message),
          this.stoppedContainerStatuses(currentPod, false, stoppedContainers, message),
          this.stoppedContainerStatuses(currentPod, false, stoppedContainers, message, true),
        ]);
        const wasInitialized = records(previousStatus.conditions).some((condition) =>
          condition.type === "Initialized" && condition.status === "True",
        );
        let conditions = this.podConditions(previousStatus, wasInitialized, false, "Evicted", message);
        conditions = [
          ...conditions.filter((condition) => condition.type !== "DisruptionTarget"),
          {
            type: "DisruptionTarget",
            status: "True",
            reason: "TerminationByKubelet",
            message,
            ...(numberValue(currentPod.metadata.generation) === undefined ? {} : { observedGeneration: numberValue(currentPod.metadata.generation) }),
            lastTransitionTime: new Date().toISOString(),
          },
        ];
        try {
          await this.writeStatus(currentPod, {
            ...previousStatus,
            phase: "Failed",
            reason: "Evicted",
            message,
            initContainerStatuses,
            containerStatuses,
            ephemeralContainerStatuses,
            conditions,
          });
        } catch (error) {
          if (!(error instanceof PodStatusNotFoundError)) throw error;
          this.retiredPods.set(uid, Date.now());
          return;
        }
        this.evictedPods.add(uid);
      }, signal);
    } finally {
      this.evictionsInProgress.delete(uid);
    }
  }

  async terminatePod(
    uid: string,
    gracePeriodSeconds: unknown,
    afterStop?: (containers: JsonRecord[]) => Promise<void>,
    signal?: AbortSignal,
    graceOverrideSeconds?: number,
  ): Promise<void> {
    const pod = this.activePods.get(uid);
    this.clearPodProbeStates(uid);
    const grace = Math.max(0, graceOverrideSeconds ??
      numberValue(pod?.metadata.deletionGracePeriodSeconds) ?? numberValue(gracePeriodSeconds) ?? 30);
    const podSpec = record(pod?.spec) ?? {};
    const containersByName = new Map<string, JsonRecord>();
    for (const container of [...records(podSpec.initContainers), ...records(podSpec.containers)]) {
      const containerName = stringValue(container.name);
      if (containerName !== undefined) containersByName.set(containerName, container);
    }
    const deletionTime = Date.parse(stringValue(pod?.metadata.deletionTimestamp) ?? "");
    const terminationDeadline = graceOverrideSeconds === undefined && Number.isFinite(deletionTime)
      ? deletionTime : Date.now() + grace * 1_000;
    const sandboxes = await this.cri.listPodSandboxes({ filter: { label_selector: { [podUidLabel]: uid } } });
    const sandboxesToRemove: Array<{ id: string; containers: JsonRecord[] }> = [];
    const stoppedContainers: JsonRecord[] = [];
    for (const sandbox of sandboxes.items ?? []) {
      if (sandbox.id === "") continue;
      let podIp = stringValue(record(pod?.status)?.podIP) ?? "";
      if (podSpec.hostNetwork === true) podIp = this.hostIps[0] ?? this.hostIp;
      else {
        try {
          const sandboxStatus = await this.cri.podSandboxStatus({ pod_sandbox_id: sandbox.id });
          podIp = stringValue(record(record(sandboxStatus.status)?.network)?.ip) ?? podIp;
        } catch {
          // Keep the last Pod IP when the runtime has already removed network details.
        }
      }
      const listed = await this.cri.listContainers({ filter: { pod_sandbox_id: sandbox.id } });
      const containers = records(listed.containers);
      const applicationAndInitContainers = containers.filter((container) =>
        !(record(container.labels)?.[containerTypeLabel] === "init" && record(container.labels)?.[containerRestartPolicyLabel] === "Always"),
      );
      const sidecars = containers
        .filter((container) =>
          record(container.labels)?.[containerTypeLabel] === "init" && record(container.labels)?.[containerRestartPolicyLabel] === "Always",
        )
        .sort((left, right) => {
          const leftLabels = record(left.labels) ?? {};
          const rightLabels = record(right.labels) ?? {};
          const leftIndex = numberValue(leftLabels[initContainerIndexLabel]) ?? -1;
          const rightIndex = numberValue(rightLabels[initContainerIndexLabel]) ?? -1;
          if (leftIndex !== rightIndex) return rightIndex - leftIndex;
          const leftCreated = BigInt(stringValue(left.created_at) ?? "0");
          const rightCreated = BigInt(stringValue(right.created_at) ?? "0");
          return leftCreated === rightCreated ? 0 : leftCreated > rightCreated ? -1 : 1;
        });
      const orderedContainers = [...applicationAndInitContainers, ...sidecars];
      const stopContainer = async (container: JsonRecord): Promise<void> => {
        const id = stringValue(container.id);
        if (id === undefined || id === "") return;
        if (container.state === "CONTAINER_RUNNING" || container.state === "CONTAINER_CREATED") {
          const labels = record(container.labels) ?? {};
          const containerName = stringValue(record(container.metadata)?.name) ?? stringValue(labels[containerNameLabel]);
          const containerSpec = containerName === undefined ? undefined : containersByName.get(containerName);
          const remainingMs = (terminationDeadline - Date.now()) / 1_000;
          const remainingGraceSeconds = Math.max(0, Math.ceil(remainingMs));
          await this.stopContainerWithPreStop(
            pod,
            containerSpec,
            id,
            podIp,
            remainingGraceSeconds,
            container.state === "CONTAINER_RUNNING",
            signal,
          );
        }
      };
      await Promise.all(applicationAndInitContainers.map(stopContainer));
      for (const container of sidecars) await stopContainer(container);
      stoppedContainers.push(...orderedContainers);
      sandboxesToRemove.push({ id: sandbox.id, containers: orderedContainers });
    }
    if (afterStop !== undefined) await afterStop(stoppedContainers);
    for (const sandbox of sandboxesToRemove) {
      for (const container of sandbox.containers) {
        const id = stringValue(container.id);
        if (id !== undefined && id !== "") await this.removeStoppedContainer(id);
      }
      await this.cri.stopPodSandbox({ pod_sandbox_id: sandbox.id });
      await this.cri.removePodSandbox({ pod_sandbox_id: sandbox.id });
    }
    await this.networkPolicy?.releasePod(uid, signal);
    await this.volumeManager.cleanupPod(uid, signal);
    await this.draPlugins.unpreparePod(uid, signal);
    await this.cgroups?.removePod(uid, signal);
    await this.withResourceManagers(async () => {
      await this.cpuManager?.removePod(uid);
      await this.memoryManager?.removePod(uid);
      await this.deviceManager?.removePod(uid);
    });
    await this.userNamespaces?.release(uid);
    this.activePods.delete(uid);
    this.stoppingPods.delete(uid);
    this.csiVolumeReportsByPod.delete(uid);
    this.volumeSetupFailures.delete(uid);
    for (const key of this.retryStates.keys()) if (key.startsWith(`${uid}/`)) this.retryStates.delete(key);
    this.imagePullCoordinator.clearPod(uid);
  }

  private async finishDeletingPod(pod: KubernetesObject, uid: string, gracePeriod: unknown, signal?: AbortSignal): Promise<void> {
    await this.terminatePod(uid, gracePeriod, async (stoppedContainers) => {
      const previous = record(pod.status) ?? {};
      const message = "The Pod was terminated";
      const [initContainerStatuses, containerStatuses, ephemeralContainerStatuses] = await Promise.all([
        this.stoppedContainerStatuses(pod, true, stoppedContainers, message, false, "Error"),
        this.stoppedContainerStatuses(pod, false, stoppedContainers, message, false, "Error"),
        this.stoppedContainerStatuses(pod, false, stoppedContainers, message, true, "Error"),
      ]);
      const containers = records(record(pod.spec)?.containers);
      const succeeded = containers.length > 0 && containers.every((container) => {
        const status = containerStatuses.find((entry) => entry.name === container.name);
        return record(record(status?.state)?.terminated)?.exitCode === 0;
      });
      const initialized = records(previous.conditions).some((condition) =>
        condition.type === "Initialized" && condition.status === "True");
      try {
        await this.writeStatus(pod, {
          ...previous,
          phase: succeeded ? "Succeeded" : "Failed",
          ...(succeeded ? {} : { reason: "Terminated", message }),
          initContainerStatuses,
          containerStatuses,
          ephemeralContainerStatuses,
          conditions: this.podConditions(previous, initialized, false, succeeded ? "PodCompleted" : "PodFailed", message),
        });
      } catch (error) {
        if (!(error instanceof PodStatusNotFoundError)) throw error;
      }
    }, signal);
    await this.completePodDeletion(pod, signal);
  }

  private async completePodDeletion(pod: KubernetesObject, signal?: AbortSignal): Promise<void> {
    const annotations = record(pod.metadata.annotations) ?? {};
    if (annotations["kubernetes.io/config.mirror"] !== undefined ||
      annotations["kubernetes.io/config.source"] === "file" || annotations["kubernetes.io/config.source"] === "http" ||
      pod.metadata.deletionGracePeriodSeconds === 0) return;
    const namespace = stringValue(pod.metadata.namespace);
    const name = stringValue(pod.metadata.name);
    const uid = stringValue(pod.metadata.uid);
    if (namespace === undefined || name === undefined || uid === undefined) return;
    try {
      await this.api.delete(podStatusPath(namespace, name), {
        apiVersion: "v1", kind: "DeleteOptions", gracePeriodSeconds: 0, preconditions: { uid },
      }, signal);
    } catch (error) {
      if (error instanceof KubernetesApiError && error.statusCode === 404) return;
      throw error;
    }
  }

  private async finishExpiredPod(pod: KubernetesObject, uid: string, signal?: AbortSignal): Promise<void> {
    const message = "Pod was active on the node longer than the specified deadline";
    this.recordPodEvent(pod, "Normal", "DeadlineExceeded", message, signal);
    await this.terminatePod(uid, record(pod.spec)?.terminationGracePeriodSeconds, async (stoppedContainers) => {
      const previous = record(pod.status) ?? {};
      const [initContainerStatuses, containerStatuses, ephemeralContainerStatuses] = await Promise.all([
        this.stoppedContainerStatuses(pod, true, stoppedContainers, message, false, "Error"),
        this.stoppedContainerStatuses(pod, false, stoppedContainers, message, false, "Error"),
        this.stoppedContainerStatuses(pod, false, stoppedContainers, message, true, "Error"),
      ]);
      const initialized = records(previous.conditions).some((condition) =>
        condition.type === "Initialized" && condition.status === "True");
      await this.writeStatus(pod, {
        ...previous, phase: "Failed", reason: "DeadlineExceeded", message,
        initContainerStatuses, containerStatuses, ephemeralContainerStatuses,
        conditions: this.podConditions(previous, initialized, false, "PodFailed", message),
      }, signal);
    }, signal);
    this.deadlineExceededPods.add(uid);
  }

  private podHasResizeRequest(pod: KubernetesObject, previousStatus: JsonRecord): boolean {
    if (this.podLevelResizeEnabled && podLevelResizeChanged(pod, previousStatus)) return true;
    const spec = record(pod.spec) ?? {};
    for (const [field, statusField, resizable] of [
      ["containers", "containerStatuses", true],
      ["initContainers", "initContainerStatuses", false],
    ] as const) {
      const statuses = records(previousStatus[statusField]);
      for (const container of records(spec[field])) {
        if (!resizable && !isRestartableInitContainer(container)) continue;
        const name = stringValue(container.name);
        if (name === undefined) continue;
        const prior = statuses.find((entry) => entry.name === name);
        if (prior !== undefined && prior.resources !== undefined && resizeResourcesChanged(prior.resources, container.resources)) return true;
      }
    }
    return false;
  }

  private podWithReportedContainerResources(pod: KubernetesObject): KubernetesObject {
    const result = this.podLevelResizeEnabled
      ? podWithReportedLevelResources(pod, record(pod.status) ?? {}, "reported")
      : structuredClone(pod);
    const spec = record(result.spec);
    const status = record(result.status) ?? {};
    if (spec === undefined) return result;
    for (const [containerField, statusField] of [
      ["containers", "containerStatuses"],
      ["initContainers", "initContainerStatuses"],
    ] as const) {
      const statuses = records(status[statusField]);
      if (!Array.isArray(spec[containerField])) continue;
      spec[containerField] = (spec[containerField] as unknown[]).map((rawContainer) => {
        const container = record(rawContainer);
        if (container === undefined) return rawContainer;
        const name = stringValue(container.name);
        const reported = name === undefined ? undefined : statuses.find((entry) => entry.name === name);
        const desiredResources = record(container.resources) ?? {};
        const reportedResources = record(reported?.resources);
        if (reportedResources !== undefined) {
          return { ...container, resources: structuredClone(reportedResources) };
        }
        const allocated = record(reported?.allocatedResources);
        return allocated === undefined ? container
          : { ...container, resources: { ...desiredResources, requests: structuredClone(allocated) } };
      });
    }
    return result;
  }

  private async admitPodResize(
    pod: KubernetesObject,
    previousStatus: JsonRecord,
    signal?: AbortSignal,
  ): Promise<PodResizeAdmission> {
    const changed = this.podHasResizeRequest(pod, previousStatus);
    if (!changed) return { changed: false, admitted: true };
    if ((this.cpuManager !== undefined || this.memoryManager !== undefined) &&
      getPodQosClass(pod, this.podQosOptions) === "Guaranteed") {
      return { changed: true, admitted: false, reason: "Infeasible",
        message: "In-place resize is unavailable for Guaranteed Pods with a static resource manager policy" };
    }
    try {
      const [node, podList] = await Promise.all([
        this.api.get<KubernetesObject>(`/api/v1/nodes/${encodePath(this.nodeName)}`, signal),
        this.api.list<KubernetesObject>(`/api/v1/pods?fieldSelector=${encodeURIComponent(`spec.nodeName=${this.nodeName}`)}`, signal),
      ]);
      const allocatable = record(record(node.status)?.allocatable) ?? {};
      const desired = podRequests(pod);
      const currentUid = stringValue(pod.metadata.uid);
      const used: Map<string, bigint> = new Map();
      for (const other of podList.items) {
        if (stringValue(other.metadata.uid) === currentUid) continue;
        const phase = stringValue(record(other.status)?.phase);
        if (phase === "Succeeded" || phase === "Failed") continue;
        for (const [name, value] of podRequestsForScheduling(other, {
          useDesired: false, podLevelResize: this.podLevelResizeEnabled,
        })) {
          used.set(name, (used.get(name) ?? 0n) + value);
        }
      }
      let deferred: string | undefined;
      for (const [name, value] of desired) {
        const capacity = parseResourceQuantity(allocatable[name], name);
        if (capacity === undefined) {
          deferred ??= `Node allocatable ${name} is not available yet`;
        } else if (value > capacity) {
          return {
            changed,
            admitted: false,
            reason: "Infeasible",
            message: `Pod resource request ${name} exceeds node allocatable capacity`,
          };
        } else if ((used.get(name) ?? 0n) + value > capacity) {
          deferred ??= `Node does not currently have enough allocatable ${name}`;
        }
      }
      return deferred === undefined
        ? { changed, admitted: true }
        : { changed, admitted: false, reason: "Deferred", message: deferred };
    } catch (error) {
      if (signal?.aborted) throw error;
      return {
        changed,
        admitted: false,
        reason: "Deferred",
        message: error instanceof Error ? error.message : "Node resource availability could not be checked",
      };
    }
  }

  private sandboxResizeResources(pod: KubernetesObject): {
    resources: LinuxContainerResources;
    overhead?: LinuxContainerResources;
  } {
    const spec = record(pod.spec) ?? {};
    const requests = podRequests(pod, { excludeOverhead: true });
    const limits = podLimits(pod, { excludeOverhead: true });
    const overhead = record(spec.overhead) ?? {};
    const overheadCpu = quantity(overhead.cpu, "cpu");
    const overheadMemory = quantity(overhead.memory, "memory");
    return {
      resources: this.completeLinuxResourceUpdate(
        this.linuxResources(requests.get("cpu"), this.cpuManager?.disablePodQuota(pod) ? undefined : limits.get("cpu"), limits.get("memory")),
      ),
      ...(overheadCpu === undefined && overheadMemory === undefined
        ? { overhead: undefined }
        : { overhead: this.completeLinuxResourceUpdate(this.linuxResources(overheadCpu, overheadCpu, overheadMemory)) }),
    };
  }

  private podCgroupResources(pod: KubernetesObject): PodCgroupResources {
    const spec = record(pod.spec) ?? {};
    const requests = podRequests(pod);
    const limits = podLimits(pod);
    const containers = [...records(spec.initContainers), ...records(spec.containers)];
    const podLimitsConfig = this.podQosOptions.podLevelResources === false ? undefined : record(record(spec.resources)?.limits);
    const hasLimit = (name: "cpu" | "memory"): boolean =>
      (quantity(podLimitsConfig?.[name], name) ?? 0n) > 0n || (containers.length > 0 && containers.every((container) =>
        (quantity(record(record(container.resources)?.limits)?.[name], name) ?? 0n) > 0n));
    const hugePages = new Map<bigint, bigint>();
    for (const [name, limit] of requests) {
      if (!name.startsWith("hugepages-")) continue;
      const size = quantity(name.slice("hugepages-".length), "memory");
      if (size !== undefined && size > 0n && limit > 0n) hugePages.set(size, limit);
    }
    return {
      cpuRequestMilli: getPodQosClass(pod, this.podQosOptions) === "BestEffort" ? 0n : requests.get("cpu") ?? 0n,
      cpuLimitMilli: hasLimit("cpu") && !this.cpuManager?.disablePodQuota(pod) ? limits.get("cpu") : undefined,
      memoryLimitBytes: hasLimit("memory") ? limits.get("memory") : undefined,
      ...(this.memoryQoS === undefined ? {} : podMemoryQoS(pod, getPodQosClass(pod, this.podQosOptions), this.memoryQoS)),
      hugePages,
    };
  }

  private async updateSandboxResourcesForResize(
    pod: KubernetesObject,
    sandboxId: string,
    previousStatus: JsonRecord,
    phase: "before" | "after",
    signal?: AbortSignal,
  ): Promise<void> {
    const previousPod = this.podWithReportedContainerResources({ ...pod, status: previousStatus });
    const previous = this.sandboxResizeResources(previousPod);
    const desired = this.sandboxResizeResources(pod);
    const uid = stringValue(pod.metadata.uid);
    const applyCgroups = async (): Promise<void> => {
      if (this.cgroups === undefined || uid === undefined) return;
      const current = this.podCgroupResources(previousPod);
      const next = this.podCgroupResources(pod);
      await this.cgroups.ensurePod(uid, getPodQosClass(pod, this.podQosOptions),
        phase === "before" ? expandedPodCgroupResources(current, next) : next, signal);
    };
    const compareQuantity = (oldValue: unknown, newValue: unknown): -1 | 0 | 1 => {
      const oldQuantity = BigInt(String(oldValue));
      const newQuantity = BigInt(String(newValue));
      return newQuantity > oldQuantity ? 1 : newQuantity < oldQuantity ? -1 : 0;
    };
    const compareLimit = (oldValue: unknown, newValue: unknown, unlimited: string): -1 | 0 | 1 => {
      const oldText = String(oldValue);
      const newText = String(newValue);
      if (oldText === newText) return 0;
      if (oldText === unlimited) return -1;
      if (newText === unlimited) return 1;
      return compareQuantity(oldText, newText);
    };
    const directions = {
      cpu_shares: compareQuantity(previous.resources.cpu_shares ?? "2", desired.resources.cpu_shares ?? "2"),
      cpu_quota: compareLimit(previous.resources.cpu_quota ?? "-1", desired.resources.cpu_quota ?? "-1", "-1"),
      memory_limit_in_bytes: compareLimit(
        previous.resources.memory_limit_in_bytes ?? "0",
        desired.resources.memory_limit_in_bytes ?? "0",
        "0",
      ),
    };
    const increased = Object.values(directions).some((direction) => direction > 0);
    const decreased = Object.values(directions).some((direction) => direction < 0);
    if ((!increased && !decreased) || (phase === "before" ? !increased : !decreased)) {
      await applyCgroups();
      return;
    }
    let runtimeNotified = false;
    try {
      const resources = phase === "before"
        ? {
            ...desired.resources,
            cpu_shares: directions.cpu_shares > 0
              ? desired.resources.cpu_shares
              : previous.resources.cpu_shares,
            cpu_quota: directions.cpu_quota > 0
              ? desired.resources.cpu_quota
              : previous.resources.cpu_quota,
            memory_limit_in_bytes: directions.memory_limit_in_bytes > 0
              ? desired.resources.memory_limit_in_bytes
              : previous.resources.memory_limit_in_bytes,
          }
        : desired.resources;
      await this.cri.updatePodSandboxResources({
        pod_sandbox_id: sandboxId,
        resources,
        ...(desired.overhead === undefined ? {} : { overhead: desired.overhead }),
      }, signal === undefined ? undefined : { signal });
      runtimeNotified = true;
    } catch (error) {
      if (this.podLevelResizeEnabled && podLevelResizeChanged(pod, previousStatus)) {
        throw new PodResizeError(`Pod-level resource update failed: ${error instanceof Error ? error.message : String(error)}`, { cause: error });
      }
      // CRI defines this update as best effort; container resource updates still proceed.
    }
    try {
      await applyCgroups();
    } catch (error) {
      if (runtimeNotified) {
        try {
          await this.cri.updatePodSandboxResources({
            pod_sandbox_id: sandboxId,
            resources: previous.resources,
            ...(previous.overhead === undefined ? {} : { overhead: previous.overhead }),
          }, signal === undefined ? undefined : { signal });
        } catch (rollbackError) {
          console.error("Pod sandbox resource rollback failed", rollbackError);
        }
      }
      throw error;
    }
  }

  private updateResourcesForContainer(value: unknown, pod: KubernetesObject, container: JsonRecord): LinuxContainerResources {
    return this.completeLinuxResourceUpdate(this.containerResources(value, pod, container));
  }

  private completeLinuxResourceUpdate(resources: LinuxContainerResources): LinuxContainerResources {
    return {
      ...resources,
      cpu_period: resources.cpu_period ?? "100000",
      cpu_quota: resources.cpu_quota ?? "-1",
      cpu_shares: resources.cpu_shares ?? "2",
      memory_limit_in_bytes: resources.memory_limit_in_bytes ?? "0",
    };
  }

  private async stoppedContainerStatuses(
    pod: KubernetesObject,
    init: boolean,
    stoppedContainers: JsonRecord[],
    message: string,
    ephemeral = false,
    fallbackReason = "Evicted",
  ): Promise<JsonRecord[]> {
    const spec = record(pod.spec) ?? {};
    const containerSpecs = records(spec[ephemeral ? "ephemeralContainers" : init ? "initContainers" : "containers"]);
    const status = record(pod.status) ?? {};
    const oldStatuses = records(status[ephemeral ? "ephemeralContainerStatuses" : init ? "initContainerStatuses" : "containerStatuses"]);
    const now = new Date().toISOString();
    const byName = new Map<string, JsonRecord[]>();
    for (const container of stoppedContainers) {
      const labels = record(container.labels) ?? {};
      const name = stringValue(labels[containerNameLabel]) ?? stringValue(record(container.metadata)?.name);
      if (name === undefined) continue;
      const current = byName.get(name) ?? [];
      current.push(container);
      byName.set(name, current);
    }

    const results: JsonRecord[] = [];
    for (const containerSpec of containerSpecs) {
      const name = stringValue(containerSpec.name);
      if (name === undefined) continue;
      const completedInit = init && !isRestartableInitContainer(containerSpec);
      const oldStatus = oldStatuses.find((entry) => entry.name === name);
      const candidates = (byName.get(name) ?? []).sort((left, right) => {
        const leftCreated = BigInt(stringValue(left.created_at) ?? "0");
        const rightCreated = BigInt(stringValue(right.created_at) ?? "0");
        return leftCreated === rightCreated ? 0 : leftCreated > rightCreated ? -1 : 1;
      });
      const runtimeId = stringValue(candidates[0]?.id);
      if (runtimeId !== undefined && runtimeId !== "") {
        try {
          const outcome = await this.readContainerOutcome(
            runtimeId,
            name,
            stringValue(containerSpec.image) ?? "",
            numberValue(oldStatus?.restartCount) ?? numberValue(record(candidates[0]?.metadata)?.attempt) ?? 0,
            containerSpec,
            pod,
          );
          if (outcome.state === "terminated") {
            results.push({ ...outcome.status, ready: completedInit && outcome.exitCode === 0, started: false });
            continue;
          }
        } catch {
          if (oldStatus === undefined) continue;
        }
      }
      if (oldStatus === undefined) continue;
      const state = record(oldStatus.state) ?? {};
      if (state.terminated !== undefined) {
        results.push({ ...oldStatus, ready: completedInit && numberValue(record(state.terminated)?.exitCode) === 0, started: false });
      } else if (state.running !== undefined) {
        results.push({
          ...oldStatus,
          ready: false,
          state: {
            terminated: {
              exitCode: 137,
              reason: fallbackReason,
              message,
              containerID: stringValue(oldStatus.containerID) ?? "",
              image: stringValue(oldStatus.image) ?? stringValue(containerSpec.image) ?? "",
              imageID: stringValue(oldStatus.imageID) ?? "",
              ...(stringValue(record(state.running)?.startedAt) === undefined ? {} : { startedAt: record(state.running)?.startedAt }),
              finishedAt: now,
            },
          },
        });
      } else {
        results.push({ ...oldStatus, ready: false });
      }
    }
    return results;
  }

  private async recordEvictionEvent(pod: KubernetesObject, message: string, signal?: AbortSignal): Promise<void> {
    if (signal?.aborted) return;
    const namespace = stringValue(pod.metadata.namespace);
    const name = stringValue(pod.metadata.name);
    const uid = stringValue(pod.metadata.uid);
    if (namespace === undefined || name === undefined || uid === undefined) return;
    const now = new Date().toISOString();
    try {
      await this.api.create(`/api/v1/namespaces/${encodePath(namespace)}/events`, {
        apiVersion: "v1",
        kind: "Event",
        metadata: { generateName: `kubelet-${uid.slice(0, 8)}-`, namespace },
        involvedObject: {
          apiVersion: "v1",
          kind: "Pod",
          namespace,
          name,
          uid,
          ...(stringValue(pod.metadata.resourceVersion) === undefined ? {} : { resourceVersion: pod.metadata.resourceVersion }),
        },
        reason: "Evicted",
        message,
        source: { component: "kubelet", host: this.nodeName },
        firstTimestamp: now,
        lastTimestamp: now,
        count: 1,
        type: "Warning",
        reportingComponent: "kubelet",
        reportingInstance: this.nodeName,
      }, signal);
    } catch (error) {
      console.error(`Pod ${namespace}/${name} eviction event could not be recorded`, error);
    }
  }

  private async startContainerWithLifecycle(
    pod: KubernetesObject,
    container: JsonRecord,
    containerId: string,
    podIp: string,
    signal?: AbortSignal,
    lifecycleHooks = true,
  ): Promise<boolean> {
    const uid = pod.metadata.uid;
    if (uid !== undefined && typeof container.name === "string") await this.deviceManager?.preStart(uid, container.name, signal);
    this.recordContainerEvent(pod, container, "Created", "Container created", signal);
    await this.cri.startContainer({ container_id: containerId }, signal === undefined ? undefined : { signal });
    this.recordContainerEvent(pod, container, "Started", "Container started", signal);
    if (!lifecycleHooks) return true;
    const postStart = record(record(container.lifecycle)?.postStart);
    if (postStart === undefined) return true;
    const succeeded = await this.probeRunner.runLifecycle({
      action: postStart,
      container,
      containerId,
      podIp,
      ...(signal === undefined ? {} : { signal }),
    });
    if (succeeded) return true;
    signal?.throwIfAborted();
    this.recordPodWarningEvent(pod, "FailedPostStartHook", "PostStartHook failed", signal);
    const podSpec = record(pod.spec) ?? {};
    const grace = Math.max(0, numberValue(podSpec.terminationGracePeriodSeconds) ?? 30);
    await this.stopContainerWithPreStop(pod, container, containerId, podIp, grace, true, signal);
    return false;
  }

  private async stopContainerWithPreStop(
    pod: KubernetesObject | undefined,
    container: JsonRecord | undefined,
    containerId: string,
    podIp: string,
    gracePeriodSeconds: number,
    containerIsRunning = true,
    signal?: AbortSignal,
  ): Promise<void> {
    let remainingGraceSeconds = Math.max(0, gracePeriodSeconds);
    const preStop = record(record(container?.lifecycle)?.preStop);
    if (pod !== undefined && container !== undefined && containerIsRunning && preStop !== undefined && remainingGraceSeconds > 0) {
      const startedAt = Date.now();
      const timeoutController = new AbortController();
      const timeout = setTimeout(() => timeoutController.abort(), Math.min(remainingGraceSeconds * 1_000, 2_147_000_000));
      const hookSignal = signal === undefined
        ? timeoutController.signal
        : AbortSignal.any([signal, timeoutController.signal]);
      const succeeded = await this.probeRunner.runLifecycle({
        action: preStop,
        container,
        containerId,
        podIp,
        timeoutMs: remainingGraceSeconds * 1_000,
        signal: hookSignal,
      });
      clearTimeout(timeout);
      // Whoever interrupted this stop runs the hook again, and the container must not be stopped before it.
      signal?.throwIfAborted();
      const elapsedSeconds = Math.floor((Date.now() - startedAt) / 1_000);
      remainingGraceSeconds = Math.max(0, remainingGraceSeconds - elapsedSeconds);
      if (!succeeded) {
        this.recordPodWarningEvent(pod, "FailedPreStopHook", "PreStopHook failed", signal);
      }
    }
    await this.cri.stopContainer(
      { container_id: containerId, timeout: Math.max(2, remainingGraceSeconds) },
      signal === undefined || signal.aborted ? undefined : { signal },
    );
  }

  private async removeStoppedContainer(id: string, signal?: AbortSignal): Promise<void> {
    for (let attempt = 0; ; attempt++) {
      try {
        await this.cri.removeContainer({ container_id: id }, signal === undefined ? undefined : { signal });
        return;
      } catch (error) {
        const message = error instanceof Error ? error.message : String(error);
        if (attempt >= 5 || !/container is still running|container is running|stop.*first/i.test(message)) throw error;
        await this.cri.stopContainer({ container_id: id, timeout: 0 }, signal === undefined ? undefined : { signal });
        await delay(100 * (attempt + 1), undefined, signal === undefined ? undefined : { signal });
      }
    }
  }

  private recordPodWarningEvent(
    pod: KubernetesObject,
    reason: string,
    message: string,
    signal?: AbortSignal,
  ): void {
    this.recordPodEvent(pod, "Warning", reason, message, signal);
  }

  private recordPodEvent(
    pod: KubernetesObject, type: "Normal" | "Warning", reason: string, message: string, signal?: AbortSignal, fieldPath?: string,
  ): void {
    if (signal?.aborted) return;
    this.podEvents ??= new PodEventRecorder(this.api, this.nodeName);
    const event = type === "Normal" ? this.podEvents.normal(pod, reason, message, signal, fieldPath) : this.podEvents.warning(pod, reason, message, signal);
    void event.catch((error: unknown) => {
      if (!signal?.aborted) console.error(`Pod ${pod.metadata.namespace}/${pod.metadata.name} event could not be recorded`, error);
    });
  }

  private recordContainerEvent(pod: KubernetesObject, container: JsonRecord, reason: string, message: string, signal?: AbortSignal): void {
    const name = stringValue(container.name);
    if (name === undefined) return;
    const spec = record(pod.spec) ?? {};
    const group = ["containers", "initContainers", "ephemeralContainers"]
      .find((key) => records(spec[key]).some((entry) => entry.name === name));
    if (group !== undefined) this.recordPodEvent(pod, "Normal", reason, message, signal, `spec.${group}{${name}}`);
  }

  private async ensureSandbox(
    pod: KubernetesObject,
    spec: JsonRecord,
    uid: string,
    namespace: string,
    name: string,
    signal?: AbortSignal,
  ): Promise<{ id: string; config: PodSandboxConfig }> {
    await this.ensurePodResources(this.podWithReportedContainerResources(pod), signal);
    const labels = { [podUidLabel]: uid };
    const existing = await this.cri.listPodSandboxes({ filter: { label_selector: labels } });
    const sandboxes = [...(existing.items ?? [])]
      .sort((left, right) => BigInt(right.created_at || "0") > BigInt(left.created_at || "0") ? 1
        : BigInt(right.created_at || "0") < BigInt(left.created_at || "0") ? -1 : 0);
    const latest = sandboxes[0];
    let ready = latest?.state === "SANDBOX_READY" && latest.id !== "" &&
      sandboxes.filter((sandbox) => sandbox.state === "SANDBOX_READY").length === 1 ? latest : undefined;
    if (ready !== undefined && spec.hostNetwork !== true) {
      const response = await this.cri.podSandboxStatus({ pod_sandbox_id: ready.id });
      const network = record(record(response.status)?.network);
      if (network !== undefined && (stringValue(network.ip) ?? "") === "") ready = undefined;
    }
    if (spec.hostUsers != null && this.userNamespaces === undefined) {
      throw new Error("the UserNamespacesSupport feature is disabled");
    }
    const runtimeHandler = ready === undefined || spec.hostUsers === false ? await this.runtimeHandlerForPod(spec, signal) : "";
    let allowHostNetwork = false;
    if (spec.hostUsers === false) {
      const capabilities = await this.mountCapabilities(signal);
      if (capabilities.handlers.get(runtimeHandler)?.userNamespaces !== true) {
        throw new Error(`runtime handler ${JSON.stringify(runtimeHandler)} does not support user namespaces`);
      }
      allowHostNetwork = this.userNamespacesHostNetwork && capabilities.userNamespacesHostNetwork;
    }
    const causes: StatusCause[] = [];
    validateUserNamespaces(spec, "spec", causes, allowHostNetwork);
    if (causes.length > 0) throw new Error(causes.map((cause) => cause.field + ": " + cause.message).join("; "));
    const reuse = ready !== undefined && (spec.hostUsers !== false || await this.userNamespaces?.hasAllocation(uid) === true);
    const dns = reuse ? undefined : this.podDnsConfig(spec, namespace);
    if (!reuse) {
      for (const warning of dns?.warnings ?? []) this.recordPodWarningEvent(pod, warning.reason, warning.message, signal);
      for (const sandbox of existing.items ?? []) {
        if (sandbox.id === "") continue;
        await this.cri.stopPodSandbox({ pod_sandbox_id: sandbox.id });
        await this.cri.removePodSandbox({ pod_sandbox_id: sandbox.id });
      }
    }
    await this.cgroups?.ensurePod(uid, getPodQosClass(pod, this.podQosOptions), this.podCgroupResources(pod), signal);
    await mkdir(join(this.podDataDirectory, uid), { recursive: true, mode: 0o700 });
    const userNamespace: UserNamespace | undefined = this.userNamespaces === undefined ? undefined :
      spec.hostUsers === false ? await this.userNamespaces.getOrCreate(uid) : { mode: "NODE" };
    const attempt = latest === undefined ? 0 : (numberValue(record(latest.metadata)?.attempt) ?? sandboxes.length - 1) + 1;
    const sandboxConfig = this.buildSandboxConfig(pod, spec, uid, namespace, name, attempt, dns?.config, userNamespace);
    if (reuse && ready !== undefined) return { id: ready.id, config: sandboxConfig };
    const created = await this.cri.runPodSandbox({ config: sandboxConfig, runtime_handler: runtimeHandler });
    if (!created.pod_sandbox_id) throw new Error("CRI returned an empty Pod sandbox ID");
    return { id: created.pod_sandbox_id, config: sandboxConfig };
  }

  private async runtimeHandlerForPod(spec: JsonRecord, signal?: AbortSignal): Promise<string> {
    const runtimeClassName = stringValue(spec.runtimeClassName);
    if (runtimeClassName === undefined || runtimeClassName === "") return "";
    const runtimeClass = await this.api.get<KubernetesObject>(
      "/apis/node.k8s.io/v1/runtimeclasses/" + encodePath(runtimeClassName),
      signal,
    );
    const handler = stringValue(runtimeClass.handler);
    if (handler === undefined || handler === "") {
      throw new Error("RuntimeClass " + runtimeClassName + " does not define a CRI handler");
    }
    return handler;
  }

  private async supportsRecursiveReadOnlyMounts(spec: JsonRecord, signal?: AbortSignal): Promise<boolean> {
    const requested = ["containers", "initContainers", "ephemeralContainers"].some((group) =>
      records(spec[group]).some((container) => records(container.volumeMounts).some((mount) =>
        mount.recursiveReadOnly === "Enabled" || mount.recursiveReadOnly === "IfPossible")));
    if (!requested) return false;
    const handler = await this.runtimeHandlerForPod(spec, signal);
    try {
      return (await this.mountCapabilities(signal)).handlers.get(handler)?.recursiveReadOnlyMounts === true;
    } catch {
      signal?.throwIfAborted();
      return false;
    }
  }

  private async mountCapabilities(signal?: AbortSignal): Promise<RuntimeMountCapabilities> {
    signal?.throwIfAborted();
    if (this.runtimeMountCapabilities !== undefined && this.runtimeMountCapabilities.expiresAt > Date.now()) {
      return this.runtimeMountCapabilities.value;
    }
    if (this.runtimeMountRefresh === undefined) {
      this.runtimeMountRefresh = this.cri.runtimeStatus({}, { timeoutMs: 5_000 }).then((status) => {
        const handlers = new Map(records(status.runtime_handlers).map((entry) => {
          const features = record(entry.features);
          return [stringValue(entry.name) ?? "", {
            recursiveReadOnlyMounts: features?.recursive_read_only_mounts === true,
            userNamespaces: features?.user_namespaces === true,
          }] as const;
        }));
        const value = { handlers, mountOptions: status.features?.mount_options === true,
          userNamespacesHostNetwork: status.features?.user_namespaces_host_network === true };
        this.runtimeMountCapabilities = { expiresAt: Date.now() + 30_000, value };
        return value;
      });
    }
    const refresh = this.runtimeMountRefresh;
    try {
      const value = await refresh;
      signal?.throwIfAborted();
      return value;
    } finally {
      if (this.runtimeMountRefresh === refresh) this.runtimeMountRefresh = undefined;
    }
  }

  private async ensureContainer(
    pod: KubernetesObject,
    spec: JsonRecord,
    sandboxId: string,
    sandboxConfig: PodSandboxConfig,
    podName: string,
    namespace: string,
    uid: string,
    init: boolean,
    preparedVolumes: PreparedPodVolumes,
    previousStatus: JsonRecord | undefined,
    podIp: string,
    signal?: AbortSignal,
    ephemeral = false,
    resizeAdmitted = true,
    podIPs: string[] = [],
  ): Promise<ContainerOutcome> {
    const name = stringValue(spec.name);
    const image = stringValue(spec.image);
    if (name === undefined || image === undefined || image === "") throw new Error("Container name and image are required");
    const podLabels = stringMap(pod.metadata.labels);
    const labels = {
      ...podLabels,
      [podUidLabel]: uid,
      [podNameLabel]: podName,
      [podNamespaceLabel]: namespace,
      [containerNameLabel]: name,
    };
    const expectedContainerType = ephemeral ? "ephemeral" : init ? "init" : "container";
    const listed = await this.cri.listContainers({
      filter: { pod_sandbox_id: sandboxId, label_selector: { [containerNameLabel]: name } },
    });
    const existing = (listed.containers ?? [])
      .filter((container) =>
        container.labels[podUidLabel] === uid &&
        container.labels[containerTypeLabel] === expectedContainerType &&
        container.metadata?.name === name,
      )
      .sort(compareCreatedAtNewestFirst);
    const latest = existing[0];
    const priorRestartCount = Math.max(
      numberValue(previousStatus?.restartCount) ?? 0,
      latest?.metadata?.attempt ?? 0,
    );
    const restartPolicy = stringValue(record(pod.spec)?.restartPolicy) ?? "Always";
    const restartableSidecar = init && isRestartableInitContainer(spec);
    const preserveLastState = (outcome: ContainerOutcome): ContainerOutcome => {
      if (previousStatus?.lastState !== undefined) outcome.status.lastState = previousStatus.lastState;
      return outcome;
    };

    if (latest !== undefined && latest.id !== "") {
      if (latest.state === "CONTAINER_RUNNING") {
        const backoff = this.retryStates.get(`${uid}/${name}`);
        if (backoff !== undefined && backoff.retryAt !== 0) backoff.retryAt = 0;
        const outcome = preserveLastState(await this.readContainerOutcome(latest.id, name, image, priorRestartCount, spec, pod));
        if (ephemeral) return this.ephemeralContainerOutcome(outcome);
        const desiredResources = resourceRequirements(spec.resources);
        const currentResources = record(previousStatus?.resources) ?? desiredResources;
        const currentAllocated = record(previousStatus?.allocatedResources) ?? resourceRequests(currentResources);
        if (resizeResourcesChanged(currentResources, desiredResources)) {
          if (!resizeAdmitted) {
            outcome.status = withResourceStatus(outcome.status, currentResources, currentAllocated);
            return outcome;
          }
          if (resizeRequiresRestart(spec, currentResources, desiredResources)) {
            try {
              const grace = Math.max(0, numberValue(record(pod.spec)?.terminationGracePeriodSeconds) ?? 30);
              await this.stopContainerWithPreStop(pod, spec, latest.id, podIp, grace, true, signal);
              await this.cri.removeContainer({ container_id: latest.id }, signal === undefined ? undefined : { signal });
              this.clearContainerProbeStates(uid, name);
              const restarted = await this.createAndStartContainer(
                pod, spec, sandboxId, sandboxConfig, name, podName, namespace, uid, image, labels,
                priorRestartCount + 1, init, preparedVolumes, podIp, signal, ephemeral, podIPs,
              );
              restarted.status = withResourceStatus(restarted.status, desiredResources);
              return restarted;
            } catch (error) {
              throw new PodResizeError(`Container ${name} could not be restarted for its resource resize`, { cause: error });
            }
          }
          try {
            await this.cri.updateContainerResources({
              container_id: latest.id,
              linux: {
                ...this.updateResourcesForContainer(spec.resources, pod, spec),
                ...(this.cpuManager === undefined ? {} : { cpuset_cpus: this.cpuManager.affinity(uid, name) }),
                ...this.memoryResources(uid, name),
              },
            }, signal === undefined ? undefined : { signal });
          } catch (error) {
            throw new PodResizeError(`Container ${name} resource update failed: ${error instanceof Error ? error.message : String(error)}`, { cause: error });
          }
          outcome.status = withResourceStatus(outcome.status, desiredResources);
          return { ...outcome, resourcesApplied: true };
        }
        outcome.status = withResourceStatus(outcome.status, currentResources, currentAllocated);
        return { ...outcome, resourcesApplied: true };
      }
      if (latest.state === "CONTAINER_CREATED") {
        if (!ephemeral) {
          const desiredResources = resourceRequirements(spec.resources);
          const currentResources = record(previousStatus?.resources) ?? desiredResources;
          const resizeChanged = resizeResourcesChanged(currentResources, desiredResources);
          if (resizeChanged && resizeAdmitted) {
            try {
              await this.cri.removeContainer({ container_id: latest.id }, signal === undefined ? undefined : { signal });
              const recreated = await this.createAndStartContainer(
                pod, spec, sandboxId, sandboxConfig, name, podName, namespace, uid, image, labels,
                priorRestartCount, init, preparedVolumes, podIp, signal, false, podIPs,
              );
              recreated.status = withResourceStatus(recreated.status, desiredResources);
              return recreated;
            } catch (error) {
              throw new PodResizeError(`Container ${name} could not be recreated with its resized resources`, { cause: error });
            }
          }
        }
        const postStartSucceeded = await this.startContainerWithLifecycle(pod, spec, latest.id, podIp, signal, !ephemeral);
        const outcome = await this.readContainerOutcome(latest.id, name, image, priorRestartCount, spec, pod);
        const startedOutcome = postStartSucceeded ? outcome : { ...outcome, restartRequested: true };
        if (ephemeral) return this.ephemeralContainerOutcome(startedOutcome);
        const desiredResources = resourceRequirements(spec.resources);
        const currentResources = record(previousStatus?.resources) ?? desiredResources;
        return {
          ...startedOutcome,
          resourcesApplied: !resizeResourcesChanged(currentResources, desiredResources),
        };
      }
      if (latest.state === "CONTAINER_EXITED") {
        const result = preserveLastState(await this.readContainerOutcome(latest.id, name, image, priorRestartCount, spec, pod));
        if (ephemeral) return this.ephemeralContainerOutcome(result);
        const restartAction = restartActionForContainer(spec, restartPolicy, result.exitCode ?? 0, init);
        if (restartAction === undefined) {
          this.retryStates.delete(`${uid}/${name}`);
          return result;
        }
        // Every container is removed before any of them starts again, so upstream finds nothing to back off from.
        if (restartAction === "RestartAllContainers") return { ...result, restartAllRequested: true };
        const terminated = record(record(result.status.state)?.terminated);
        const withTermination = (outcome: ContainerOutcome): ContainerOutcome => {
          if (terminated !== undefined) outcome.status.lastState = { terminated };
          return outcome;
        };
        const restartKey = `${uid}/${name}`;
        const now = Date.now();
        const finishedAt = Date.parse(stringValue(terminated?.finishedAt) ?? "");
        // A new image or new resources may cure the crash, so they start the backoff over.
        const configuration = JSON.stringify([image, resourceRequirements(spec.resources)]);
        let backoff = this.retryStates.get(restartKey);
        // A container that lasted ten minutes since its last restart starts over too, or a daily crash would end at five minutes.
        if (backoff?.configuration !== configuration || finishedAt - (backoff.restartedAt ?? 0) > 2 * maxRestartDelayMs) backoff = undefined;
        if (backoff !== undefined) {
          const retryAt = (Number.isFinite(finishedAt) ? finishedAt : backoff.restartedAt ?? 0) + backoff.delayMs;
          if (retryAt > now) {
            if (backoff.retryAt !== retryAt) {
              backoff.retryAt = retryAt;
              this.recordPodWarningEvent(pod, "BackOff",
                `Back-off restarting failed container ${name} in pod ${podName}_${namespace}(${uid})`, signal);
            }
            const seconds = Math.round(backoff.delayMs / 1_000);
            const delayText = seconds < 60 ? `${seconds}s` : `${Math.floor(seconds / 60)}m${seconds % 60}s`;
            return withTermination(this.waitingOutcome(name, image, priorRestartCount, init, "CrashLoopBackOff",
              `back-off ${delayText} restarting failed container=${name} pod=${podName}_${namespace}(${uid})`,
              restartableSidecar && previousStatus?.started === true));
          }
        }
        this.retryStates.set(restartKey, {
          retryAt: 0,
          delayMs: backoff === undefined ? initialRestartDelayMs : Math.min(backoff.delayMs * 2, maxRestartDelayMs),
          restartedAt: now,
          configuration,
        });
        await this.cri.removeContainer({ container_id: latest.id });
        const restartCount = priorRestartCount + 1;
        return withTermination(await this.createAndStartContainer(pod, spec, sandboxId, sandboxConfig, name, podName, namespace, uid, image, labels, restartCount, init, preparedVolumes, podIp, signal, false, podIPs));
      }
      if (ephemeral) {
        const outcome = await this.readContainerOutcome(latest.id, name, image, priorRestartCount, spec, pod);
        return this.ephemeralContainerOutcome(outcome);
      }
      await this.cri.removeContainer({ container_id: latest.id });
      return this.createAndStartContainer(pod, spec, sandboxId, sandboxConfig, name, podName, namespace, uid, image, labels, priorRestartCount + 1, init, preparedVolumes, podIp, signal, false, podIPs);
    }

    const previousState = record(previousStatus?.state);
    if (ephemeral && previousStatus !== undefined &&
      (stringValue(previousStatus.containerID) !== undefined || previousState?.running !== undefined || previousState?.terminated !== undefined)) {
      return this.ephemeralContainerOutcome({
        state: previousState?.terminated !== undefined ? "terminated" : previousState?.running !== undefined ? "running" : "waiting",
        status: previousStatus,
        ...(numberValue(record(previousState?.terminated)?.exitCode) === undefined
          ? {}
          : { exitCode: numberValue(record(previousState?.terminated)?.exitCode) }),
      });
    }
    const restartCount = latest === undefined
      ? priorRestartCount + Number(stringValue(previousStatus?.containerID) !== undefined &&
        (previousState?.running !== undefined || previousState?.terminated !== undefined))
      : Math.max(priorRestartCount, latest.metadata?.attempt ?? 0);
    return this.createAndStartContainer(pod, spec, sandboxId, sandboxConfig, name, podName, namespace, uid, image, labels, restartCount, init, preparedVolumes, podIp, signal, ephemeral, podIPs);
  }

  private async createAndStartContainer(
    pod: KubernetesObject,
    spec: JsonRecord,
    sandboxId: string,
    sandboxConfig: PodSandboxConfig,
    name: string,
    podName: string,
    namespace: string,
    uid: string,
    image: string,
    labels: Record<string, string>,
    attempt: number,
    init: boolean,
    preparedVolumes: PreparedPodVolumes,
    podIp: string,
    signal?: AbortSignal,
    ephemeral = false,
    podIPs: string[] = [],
  ): Promise<ContainerOutcome> {
    const targetContainerName = ephemeral ? stringValue(spec.targetContainerName) : undefined;
    const podSpec = record(pod.spec) ?? {};
    const hostPid = podSpec.hostPID === true;
    let targetContainerId: string | undefined;
    if (targetContainerName !== undefined && !hostPid) {
      const targetList = await this.cri.listContainers({
        filter: { pod_sandbox_id: sandboxId, label_selector: { [containerNameLabel]: targetContainerName } },
      }, signal === undefined ? undefined : { signal });
      const target = records(targetList.containers)
        .filter((container) => {
          const targetLabels = record(container.labels) ?? {};
          return targetLabels[podUidLabel] === uid &&
            targetLabels[containerTypeLabel] !== "ephemeral" &&
            stringValue(record(container.metadata)?.name) === targetContainerName &&
            (container.state === "CONTAINER_RUNNING" || container.state === "CONTAINER_CREATED");
        })
        .sort(compareCreatedAtNewestFirst)[0];
      targetContainerId = stringValue(target?.id);
      if (targetContainerId === undefined || targetContainerId === "") {
        return this.waitingOutcome(
          name,
          image,
          attempt,
          false,
          "ContainerCreating",
          `Target container ${targetContainerName} is not available for namespace sharing`,
        );
      }
    }
    const volumePulls = await this.ensureImageVolumes(pod, preparedVolumes, sandboxConfig, signal);
    for (const mount of records(spec.volumeMounts)) {
      const result = volumePulls.get(stringValue(mount.name) ?? "");
      if (result !== undefined && "reason" in result) {
        return this.waitingOutcome(name, image, attempt, init, result.reason, result.message);
      }
    }
    let runtimeSettings: ContainerRuntimeSettings;
    try {
      runtimeSettings = await this.volumeManager.containerSettings(spec, preparedVolumes);
    } catch (error) {
      signal?.throwIfAborted();
      return this.waitingOutcome(name, image, attempt, init, "CreateContainerConfigError", error instanceof Error ? error.message : String(error));
    }
    const imageResolution = await this.ensureImageForPod(
      pod, image, stringValue(spec.imagePullPolicy) ?? "IfNotPresent", sandboxConfig, signal,
    );
    if ("reason" in imageResolution) {
      return this.waitingOutcome(name, image, attempt, init, imageResolution.reason, imageResolution.message);
    }

    const podSecurity = record(record(pod.spec)?.securityContext) ?? {};
    const containerSecurity = record(spec.securityContext) ?? {};
    const security: JsonRecord = { ...podSecurity };
    for (const [key, value] of Object.entries(containerSecurity)) {
      if (value !== null && value !== undefined) security[key] = value;
    }
    let imageUser: Image__Output | null | undefined;
    if (needsImageUser(security)) {
      try {
        const result = await this.cri.imageStatus({ image: {
          image: imageResolution.reference,
          ...(imageResolution.runtimeHandler ? { runtime_handler: imageResolution.runtimeHandler } : {}),
        } }, { signal });
        imageUser = result.image;
      } catch (error) {
        signal?.throwIfAborted();
        const message = error instanceof Error ? error.message : String(error);
        this.recordPodWarningEvent(pod, "Failed", `Error: ${message}`, signal);
        return this.waitingOutcome(name, image, attempt, init, "CreateContainerConfigError", message);
      }
    }
    const nonRootError = runAsNonRootError(security, imageUser, `${podName}_${namespace}(${uid})`, name);
    if (nonRootError !== undefined) {
      this.recordPodWarningEvent(pod, "Failed", `Error: ${nonRootError}`, signal);
      return this.waitingOutcome(name, image, attempt, init, "CreateContainerConfigError", nonRootError);
    }
    const selinuxOptions = record(containerSecurity.seLinuxOptions) ?? record(podSecurity.seLinuxOptions);
    const appArmorSecurity = this.appArmorSecurityProfile(
      stringMap(pod.metadata.annotations),
      name,
      podSecurity,
      containerSecurity,
    );
    const supplementalGroups = [
      numberValue(podSecurity.fsGroup),
      ...(Array.isArray(podSecurity.supplementalGroups)
        ? podSecurity.supplementalGroups.map(numberValue)
        : []),
    ].filter((value): value is number => value !== undefined);
    const supplementalGroupsPolicy = this.supplementalGroupsPolicy(podSecurity);
    const procMountUnmasked = stringValue(containerSecurity.procMount) === "Unmasked";
    const restartableSidecar = init && isRestartableInitContainer(spec);
    const initIndex = init
      ? records(record(pod.spec)?.initContainers).findIndex((container) => container.name === name)
      : -1;
    const containerLabels = {
      ...labels,
      [containerTypeLabel]: ephemeral ? "ephemeral" : init ? "init" : "container",
      ...(init && initIndex >= 0 ? { [initContainerIndexLabel]: String(initIndex) } : {}),
      ...(restartableSidecar ? { [containerRestartPolicyLabel]: "Always" } : {}),
    };
    const configuredStopSignal = this.handlerFeatures.stopSignals === true ? stringValue(record(spec.lifecycle)?.stopSignal) : undefined;
    const runtimeStopSignal = configuredStopSignal === undefined ? undefined : criStopSignal(configuredStopSignal);
    if (configuredStopSignal !== undefined && runtimeStopSignal === undefined) {
      throw new Error(`Container ${name} has an unsupported stop signal ${JSON.stringify(configuredStopSignal)}`);
    }
    const deviceOptions = this.deviceManager?.options(uid, name);
    const cdiDevices = [...new Set([
      ...this.draPlugins.containerDevices(pod, spec).map((device) => device.name),
      ...(deviceOptions?.cdiDevices ?? []),
    ])].map((device) => ({ name: device }));
    const mounts = [...runtimeSettings.mounts, ...(deviceOptions?.mounts ?? [])];
    const terminationPath = terminationContainerPath(spec);
    if (terminationPath !== "" && !mounts.some((mount) => mount.container_path === terminationPath)) {
      const hostPath = terminationFilePath(this.podDataDirectory, uid, name, attempt);
      await createTerminationFile(hostPath);
      mounts.push({ container_path: terminationPath, host_path: hostPath, readonly: false, selinux_relabel: true });
    }
    if ((podIPs.length > 0 || podSpec.hostNetwork === true) && !mounts.some((mount) => mount.container_path === "/etc/hosts")) {
      const hostsDirectory = join(this.podDataDirectory, encodeURIComponent(uid));
      const hostsPath = join(hostsDirectory, "etc-hosts");
      const nodeHosts = podSpec.hostNetwork === true ? await readFile("/etc/hosts", "utf8") : undefined;
      await mkdir(hostsDirectory, { recursive: true, mode: 0o700 });
      await writeFile(hostsPath, managedPodHosts(pod, podIPs, this.clusterDomain, nodeHosts), { mode: 0o644 });
      await chmod(hostsPath, 0o644);
      mounts.push({ container_path: "/etc/hosts", host_path: hostsPath, readonly: false, selinux_relabel: true });
    }
    const config: ContainerConfig = {
      metadata: { name, attempt },
      image: { image: imageResolution.reference, user_specified_image: image },
      command: runtimeSettings.command,
      args: runtimeSettings.args,
      working_dir: stringValue(spec.workingDir) ?? "",
      envs: [...runtimeSettings.envs, ...Object.entries(deviceOptions?.envs ?? {})
        .map(([key, value]) => ({ key, value: Buffer.from(value, "utf8") }))],
      mounts,
      devices: [...runtimeSettings.devices, ...(deviceOptions?.devices ?? [])],
      labels: containerLabels,
      annotations: containerAnnotations(pod, spec, attempt, deviceOptions?.annotations),
      log_path: `${name}/${attempt}.log`,
      stdin: spec.stdin === true,
      stdin_once: spec.stdinOnce === true,
      tty: spec.tty === true,
      ...(cdiDevices.length === 0 ? {} : { CDI_devices: cdiDevices }),
      ...(runtimeStopSignal === undefined ? {} : { stop_signal: runtimeStopSignal }),
      linux: {
        resources: {
          ...this.containerResources(spec.resources, pod, spec),
          ...(this.cpuManager === undefined ? {} : { cpuset_cpus: this.cpuManager.affinity(uid, name) }),
          ...this.memoryResources(uid, name),
          ...(this.cpuManager?.disableContainerQuota(pod, name) ? { cpu_quota: "-1", cpu_period: "100000" } : {}),
        },
        security_context: {
          privileged: security.privileged === true,
          readonly_rootfs: security.readOnlyRootFilesystem === true,
          no_new_privs: security.allowPrivilegeEscalation === false,
          ...(numberValue(security.runAsUser) === undefined
            ? {}
            : { run_as_user: { value: numberValue(security.runAsUser) } }),
          ...(numberValue(security.runAsGroup) === undefined
            ? {}
            : { run_as_group: { value: numberValue(security.runAsGroup) } }),
          ...(this.capabilities(security.capabilities) ?? {}),
          ...(selinuxOptions === undefined
            ? {}
            : {
                selinux_options: {
                  user: stringValue(selinuxOptions.user),
                  role: stringValue(selinuxOptions.role),
                  type: stringValue(selinuxOptions.type),
                  level: stringValue(selinuxOptions.level),
                },
              }),
          ...(supplementalGroups.length === 0 ? {} : { supplemental_groups: supplementalGroups }),
          ...(supplementalGroupsPolicy === undefined ? {} : { supplemental_groups_policy: supplementalGroupsPolicy }),
          ...(appArmorSecurity ?? {}),
          seccomp: this.seccompProfile(podSecurity, containerSecurity),
          masked_paths: procMountUnmasked ? [] : defaultProcMaskedPaths,
          readonly_paths: procMountUnmasked ? [] : defaultProcReadonlyPaths,
          namespace_options: {
            network: record(pod.spec)?.hostNetwork === true ? "NODE" : "POD",
            pid: targetContainerId !== undefined
              ? "TARGET"
              : hostPid
                ? "NODE"
                : podSpec.shareProcessNamespace === true
                  ? "POD"
                  : "CONTAINER",
            ipc: record(pod.spec)?.hostIPC === true ? "NODE" : "POD",
            ...(sandboxConfig.linux?.security_context?.namespace_options?.userns_options == null ? {} : {
              userns_options: sandboxConfig.linux.security_context.namespace_options.userns_options,
            }),
            ...(targetContainerId === undefined ? {} : { target_id: targetContainerId }),
          },
        },
      },
    };
    const request: CreateContainerRequest = {
      pod_sandbox_id: sandboxId,
      config,
      sandbox_config: sandboxConfig,
    };
    await mkdir(join(this.podLogsDirectory, `${namespace}_${podName}_${uid}`, name), { recursive: true, mode: 0o755 });
    const created = await this.cri.createContainer(request);
    if (!created.container_id) throw new Error(`CRI returned an empty ID for container ${name}`);
    const postStartSucceeded = await this.startContainerWithLifecycle(pod, spec, created.container_id, podIp, signal, !ephemeral);
    const outcome = await this.readContainerOutcome(created.container_id, name, image, attempt, spec, pod);
    const startedOutcome = postStartSucceeded ? outcome : { ...outcome, restartRequested: true };
    return ephemeral
      ? this.ephemeralContainerOutcome(startedOutcome)
      : { ...startedOutcome, resourcesApplied: true };
  }

  private ephemeralContainerOutcome(outcome: ContainerOutcome): ContainerOutcome {
    return {
      state: outcome.state,
      status: { ...outcome.status, ready: false },
      ...(outcome.exitCode === undefined ? {} : { exitCode: outcome.exitCode }),
      ...(outcome.runtimeId === undefined ? {} : { runtimeId: outcome.runtimeId }),
    };
  }

  private async imageCredentialsForPod(
    pod: KubernetesObject,
    image: string,
    signal?: AbortSignal,
  ): Promise<TrackedImageCredential[]> {
    return [
      ...await imagePullCredentials(this.api, pod, image, signal),
      ...await this.imageCredentialProviders.trackedCredentialsForImage(this.api, pod, image, signal),
    ];
  }

  private withVolumeMountStatus(
    outcome: ContainerOutcome, container: JsonRecord, prepared: PreparedPodVolumes, previous?: JsonRecord,
  ): ContainerOutcome {
    const mounts = records(container.volumeMounts);
    if (mounts.length === 0) return outcome;
    const sameContainer = outcome.status.containerID !== undefined && outcome.status.containerID === previous?.containerID;
    const previousMounts = sameContainer ? records(previous?.volumeMounts) : [];
    const volumeMounts = mounts.map((mount) => {
      const name = stringValue(mount.name) ?? "";
      const readOnly = mount.readOnly === true;
      const old = previousMounts.find((entry) => entry.name === name && entry.mountPath === mount.mountPath);
      const image = prepared.imageSpecs.get(name);
      const oldVolumeStatus = record(old?.volumeStatus);
      const volumeStatus = this.imageVolumeWithDigest
        ? oldVolumeStatus ?? (image?.image ? { image: { imageRef: image.image } } : undefined)
        : undefined;
      return { name, mountPath: mount.mountPath, readOnly,
        ...(readOnly ? { recursiveReadOnly: prepared.recursiveReadOnlySupported &&
          (mount.recursiveReadOnly === "Enabled" || mount.recursiveReadOnly === "IfPossible") ? "Enabled" : "Disabled" } : {}),
        ...(volumeStatus === undefined ? {} : { volumeStatus }) };
    });
    return { ...outcome, status: { ...outcome.status, volumeMounts } };
  }

  private ensureImageVolumes(
    pod: KubernetesObject, prepared: PreparedPodVolumes, sandboxConfig: PodSandboxConfig, signal?: AbortSignal,
  ): Promise<Map<string, ImageResolution>> {
    let pending = this.imageVolumePulls.get(prepared);
    if (pending !== undefined) return pending;
    pending = (async () => {
      const results = new Map<string, ImageResolution>();
      for (const [name, volume] of prepared.volumes) {
        if (volume.image === undefined) continue;
        const result = await this.ensureImageForPod(pod, volume.image.reference, volume.image.pullPolicy, sandboxConfig, signal);
        results.set(name, result);
        if ("reference" in result) {
          prepared.imageSpecs.set(name, {
            image: result.reference, user_specified_image: volume.image.reference,
            annotations: stringMap(pod.metadata.annotations),
            ...(result.runtimeHandler ? { runtime_handler: result.runtimeHandler } : {}),
          });
        }
      }
      return results;
    })();
    this.imageVolumePulls.set(prepared, pending);
    return pending;
  }

  private async ensureImageForPod(
    pod: KubernetesObject, image: string, policy: string, sandboxConfig: PodSandboxConfig, signal?: AbortSignal,
  ): Promise<ImageResolution> {
    let runtimeImage: string;
    try { runtimeImage = parseImageReference(image).image; }
    catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      this.recordPodWarningEvent(pod, "InspectFailed", message, signal);
      return { reason: "InvalidImageName", message };
    }
    let credentials: Promise<TrackedImageCredential[]> | undefined;
    const getCredentials = (): Promise<TrackedImageCredential[]> => {
      credentials ??= this.imageCredentialsForPod(pod, image, signal);
      return credentials;
    };
    const podUid = stringValue(pod.metadata.uid) ?? "";
    const runtimeHandler = this.runtimeClassInImage ? await this.runtimeHandlerForPod(record(pod.spec) ?? {}, signal) : "";
    const imageSpec: ImageSpec = {
      image: runtimeImage, annotations: stringMap(pod.metadata.annotations),
      ...(runtimeHandler === "" ? {} : { runtime_handler: runtimeHandler }),
    };
    if (policy !== "Always") {
      let imageId: string;
      try {
        const result = await this.cri.imageStatus({ image: imageSpec }, { signal });
        imageId = stringValue(result.image?.id) ?? "";
      } catch (error) {
        if (signal?.aborted) throw error;
        const message = error instanceof Error ? error.message : String(error);
        this.recordPodWarningEvent(pod, "InspectFailed", message, signal);
        return { reason: "ErrImageInspect", message };
      }
      if (imageId !== "" && !await this.imagePullRecords.mustPull(image, imageRuntimeKey(imageId, runtimeHandler), getCredentials, runtimeHandler)) {
        this.imagePullCoordinator.clear(podUid, image);
        return { reference: imageId, runtimeHandler };
      }
      if (policy === "Never") {
        return { reason: "ErrImageNeverPull", message: `Container image "${image}" is not present with pull policy of Never` };
      }
    }
    let reference = "";
    const failure = await this.imagePullCoordinator.attempt(podUid, image, async () => {
      reference = await this.pullImageForPod(image, imageSpec, sandboxConfig, await getCredentials(), runtimeHandler, signal);
    }, signal);
    if (failure !== undefined) {
      if (failure.reason === "ErrImagePull") this.recordPodWarningEvent(pod, "Failed", failure.message, signal);
      return failure;
    }
    return { reference, runtimeHandler };
  }

  private async pullImageForPod(
    image: string, imageSpec: ImageSpec, sandboxConfig: PodSandboxConfig,
    credentials: TrackedImageCredential[], runtimeHandler: string, signal?: AbortSignal,
  ): Promise<string> {
    this.imagePullRecords.begin(image, runtimeHandler);
    let finished = false;
    try {
      if (credentials.length === 0) {
        const response = await this.cri.pullImage({ image: imageSpec, sandbox_config: sandboxConfig }, { signal });
        if (!response.image_ref) throw new Error("CRI returned an empty image reference");
        this.imagePullRecords.finish(image, imageRuntimeKey(response.image_ref, runtimeHandler), { kind: "Node" }, runtimeHandler);
        finished = true;
        return response.image_ref;
      }
      let lastError: unknown;
      for (const { auth, source } of credentials) {
        try {
          const response = await this.cri.pullImage({ image: imageSpec, auth, sandbox_config: sandboxConfig }, { signal });
          if (!response.image_ref) throw new Error("CRI returned an empty image reference");
          this.imagePullRecords.finish(image, imageRuntimeKey(response.image_ref, runtimeHandler), source, runtimeHandler);
          finished = true;
          return response.image_ref;
        } catch (error) {
          if (signal?.aborted) throw error;
          lastError = error;
        }
      }
      throw lastError;
    } finally {
      if (!finished) this.imagePullRecords.finish(image, undefined, undefined, runtimeHandler);
    }
  }

  private async readContainerOutcome(
    id: string,
    name: string,
    image: string,
    restartCount: number,
    spec: JsonRecord,
    pod: KubernetesObject,
  ): Promise<ContainerOutcome> {
    const response = await this.cri.containerStatus({ container_id: id });
    const status = record(response.status);
    if (status === undefined) return this.waitingOutcome(name, image, restartCount, false, "ContainerCreating", "CRI has not reported container status");
    const state = containerState(status.state);
    const fullId = containerId((await this.cri.ensureCompatible()).runtime_name, id);
    const imageID = stringValue(status.image_id) ?? stringValue(status.image_ref) ?? "";
    const stopSignal = this.handlerFeatures.stopSignals === true ? kubernetesStopSignal(status.stop_signal) : undefined;
    const startedAt = runtimeTimestamp(status.started_at);
    const finishedAt = runtimeTimestamp(status.finished_at);
    if (state === "CONTAINER_RUNNING") {
      const isReady = spec.readinessProbe === undefined;
      return {
        state: "running",
        runtimeId: id,
        status: {
          name,
          ready: isReady,
          started: true,
          restartCount,
          image,
          imageID,
          containerID: fullId,
          ...(stopSignal === undefined ? {} : { stopSignal }),
          state: { running: { ...(startedAt === undefined ? {} : { startedAt }) } },
          ...withResourceStatus({}, spec.resources),
        },
      };
    }
    if (state === "CONTAINER_EXITED") {
      const exitCode = numberValue(status.exit_code) ?? 0;
      const uid = stringValue(pod.metadata.uid) ?? "";
      const namespace = stringValue(pod.metadata.namespace) ?? "default";
      const podName = stringValue(pod.metadata.name) ?? "";
      const message = await terminationMessage({
        spec, status,
        filePath: terminationFilePath(this.podDataDirectory, uid, name, restartCount),
        logPath: join(this.podLogsDirectory, `${namespace}_${podName}_${uid}`, name, `${restartCount}.log`),
      });
      const runtimeMessage = stringValue(status.message) ?? "";
      const terminated = {
        exitCode,
        reason: stringValue(status.reason) ?? (exitCode === 0 ? "Completed" : "Error"),
        message: limitTerminationMessage(runtimeMessage && message ? `${runtimeMessage}: ${message}` : runtimeMessage || message, pod),
        containerID: fullId,
        image,
        imageID,
        ...(startedAt === undefined ? {} : { startedAt }),
        ...(finishedAt === undefined ? {} : { finishedAt }),
      };
      return {
        state: "terminated",
        exitCode,
        status: {
          name,
          ready: false,
          started: startedAt !== undefined,
          restartCount,
          image,
          imageID,
          containerID: fullId,
          ...(stopSignal === undefined ? {} : { stopSignal }),
          state: { terminated },
          ...withResourceStatus({}, spec.resources),
        },
      };
    }
    return this.waitingOutcome(name, image, restartCount, false, "ContainerCreating", "Container has not entered the running state");
  }

  private waitingOutcome(
    name: string,
    image: string,
    restartCount: number,
    init: boolean,
    reason: string,
    message: string,
    started = false,
  ): ContainerOutcome {
    return {
      state: "waiting",
      status: {
        name,
        ready: false,
        started,
        restartCount,
        image,
        imageID: "",
        ...(init ? { containerID: "" } : {}),
        state: { waiting: { reason, message } },
      },
    };
  }

  private async writeStatus(pod: KubernetesObject, status: JsonRecord, signal?: AbortSignal): Promise<void> {
    const now = new Date().toISOString();
    status = { ...status, startTime: stringValue(record(pod.status)?.startTime) ?? stringValue(status.startTime) ?? now,
      hostIP: this.hostIps[0] ?? this.hostIp, hostIPs: this.hostIps.map((ip) => ({ ip })) };
    let conditions = records(status.conditions);
    if (!conditions.some((condition) => condition.type === "PodScheduled")) {
      conditions = setCondition(conditions, "PodScheduled", "True", "", "", now);
    }
    if (!conditions.some((condition) => condition.type === "PodReadyToStartContainers")) {
      conditions = setCondition(conditions, "PodReadyToStartContainers", "False", "PodSandboxNotReady", "no pod sandbox exists", now);
    }
    const generation = numberValue(pod.metadata.generation);
    if (generation !== undefined && generation > 0) {
      const owned = new Set(["PodScheduled", "PodReadyToStartContainers", "Initialized", "ContainersReady", "Ready",
        "AllContainersRestarting", "PodResizePending", "PodResizeInProgress", "DisruptionTarget"]);
      conditions = conditions.map((condition) => owned.has(String(condition.type))
        ? { ...condition, observedGeneration: generation } : condition);
      status.observedGeneration = Math.max(numberValue(status.observedGeneration) ?? 0, generation);
    }
    status.conditions = conditions;
    if (record(pod.spec)?.hostNetwork === true) {
      const podIps = hostNetworkPodIps(status, this.hostIps);
      if (podIps[0] !== undefined) status = { ...status, podIP: podIps[0], podIPs: podIps.map((ip) => ({ ip })) };
    }
    status = this.withResourceHealth(pod, { ...status, qosClass: getPodQosClass(pod, this.podQosOptions) });
    const currentStatus = record(pod.status) ?? {};
    const comparableStatus = (value: JsonRecord): unknown =>
      record(normalizeKubernetesJsonTimes({ apiVersion: "v1", kind: "Pod", status: value }))?.status;
    if (isDeepStrictEqual(currentStatus, status) || isDeepStrictEqual(comparableStatus(currentStatus), comparableStatus(status))) return;
    const namespace = stringValue(pod.metadata.namespace);
    const name = stringValue(pod.metadata.name);
    if (namespace === undefined || name === undefined) return;
    let updated: KubernetesObject;
    try {
      updated = await this.api.patchStatus<KubernetesObject>(
        podStatusPath(namespace, name),
        stringValue(pod.metadata.resourceVersion),
        status,
        signal,
      );
    } catch (error) {
      const annotations = record(pod.metadata.annotations) ?? {};
      const staticPod = annotations["kubernetes.io/config.source"] === "file" ||
        annotations["kubernetes.io/config.source"] === "http";
      const mirrorUnavailable = error instanceof KubernetesApiError &&
        (error.statusCode === 404 || error.statusCode === 409 || error.statusCode === 429 || error.statusCode >= 500);
      if (staticPod && (mirrorUnavailable || error instanceof TypeError || error instanceof DOMException)) return;
      if (error instanceof KubernetesApiError && error.statusCode === 404) throw new PodStatusNotFoundError();
      throw error;
    }
    pod.status = record(updated.status) ?? status;
    const resourceVersion = stringValue(updated.metadata?.resourceVersion);
    if (resourceVersion !== undefined) pod.metadata.resourceVersion = resourceVersion;
    const uid = stringValue(pod.metadata.uid);
    const active = uid === undefined ? undefined : this.activePods.get(uid);
    if (active !== undefined && active !== pod) {
      active.status = pod.status;
      if (resourceVersion !== undefined) active.metadata.resourceVersion = resourceVersion;
    }
  }

  private podConditions(
    previousStatus: JsonRecord,
    initialized: boolean,
    ready: boolean,
    reason: string,
    message: string,
  ): JsonRecord[] {
    const now = new Date().toISOString();
    let conditions = records(previousStatus.conditions);
    conditions = setCondition(conditions, "Initialized", initialized ? "True" : "False", initialized ? "PodInitialized" : "InitContainersNotReady", message, now);
    conditions = setCondition(conditions, "ContainersReady", ready ? "True" : "False", reason, message, now);
    conditions = setCondition(conditions, "Ready", ready ? "True" : "False", reason, message, now);
    return conditions;
  }

  private podContainerConditions(
    previousStatus: JsonRecord, initialized: boolean, spec: JsonRecord, initStatuses: JsonRecord[],
    containerStatuses: JsonRecord[], phase: string,
  ): JsonRecord[] {
    const readiness = podReadiness(spec, initStatuses, containerStatuses, phase, records(previousStatus.conditions));
    const conditions = this.podConditions(
      previousStatus, initialized, readiness.containers.ready, readiness.containers.reason, readiness.containers.message,
    );
    if (readiness.pod.ready === readiness.containers.ready) return conditions;
    return setCondition(conditions, "Ready", readiness.pod.ready ? "True" : "False",
      readiness.pod.reason, readiness.pod.message, new Date().toISOString());
  }

  private portMappings(containers: JsonRecord[]): NonNullable<PodSandboxConfig["port_mappings"]> {
    return containers.flatMap((container) => records(container.ports).flatMap((port) => {
      const hostPort = numberValue(port.hostPort);
      const containerPort = numberValue(port.containerPort);
      if (containerPort === undefined || hostPort === undefined || hostPort === 0) return [];
      return [{
        container_port: containerPort,
        host_port: hostPort,
        host_ip: stringValue(port.hostIP) ?? "",
        protocol: stringValue(port.protocol)?.toUpperCase() === "UDP"
          ? "UDP"
          : stringValue(port.protocol)?.toUpperCase() === "SCTP"
            ? "SCTP"
            : "TCP",
      }];
    }));
  }

  private podDnsConfig(spec: JsonRecord, namespace: string): ReturnType<typeof formPodDnsConfig> {
    let host: PodDnsSettings = { servers: [], searches: [], options: [] };
    if (this.resolvConf !== "") {
      try { host = parseNodeResolverConfig(readFileSync(this.resolvConf, "utf8")); }
      catch (error) {
        throw new Error("Could not load node resolver configuration: " + (error instanceof Error ? error.message : String(error)), { cause: error });
      }
    }
    return formPodDnsConfig(spec, namespace, this.clusterDomain, this.clusterDnsIps, host,
      this.resolvConf === "" ? this.nodeIps : undefined);
  }

  private containerResources(value: unknown, pod: KubernetesObject, container: JsonRecord): LinuxContainerResources {
    const resources = record(value) ?? {};
    const limits = record(resources.limits) ?? {};
    const requests = record(resources.requests) ?? {};
    let result = this.linuxResources(
      quantity(requests.cpu, "cpu"),
      quantity(limits.cpu, "cpu"),
      quantity(limits.memory, "memory"),
    );
    const qos = getPodQosClass(pod, this.podQosOptions);
    if (this.memoryQoS !== undefined) {
      const unified = containerMemoryQoS(pod, container, qos, this.memoryQoS);
      if (Object.keys(unified).length > 0) result = { ...result, unified };
    }
    result = this.swap?.containerResources(pod, container, qos, result) ?? result;
    return result;
  }

  private linuxResources(
    cpuRequest: bigint | undefined,
    cpuLimit: bigint | undefined,
    memoryLimit: bigint | undefined,
  ): LinuxContainerResources {
    const period = 100_000n;
    const result: LinuxContainerResources = {};
    if (cpuLimit !== undefined) {
      result.cpu_period = period.toString();
      const quota = (cpuLimit * period + 1_000n - 1n) / 1_000n;
      result.cpu_quota = (quota < 1_000n ? 1_000n : quota).toString();
    }
    const shares = (cpuRequest ?? cpuLimit ?? 0n) * 1_024n / 1_000n;
    result.cpu_shares = (shares < 2n ? 2n : shares > 262_144n ? 262_144n : shares).toString();
    if (memoryLimit !== undefined) result.memory_limit_in_bytes = memoryLimit.toString();
    return result;
  }

  private podSysctls(securityContext: JsonRecord): Record<string, string> {
    const result: Record<string, string> = {};
    for (const entry of records(securityContext.sysctls)) {
      const name = stringValue(entry.name);
      const value = stringValue(entry.value);
      if (name === undefined || value === undefined) continue;
      result[name] = value;
    }
    return result;
  }

  private seccompProfile(
    podSecurityContext: JsonRecord,
    containerSecurityContext: JsonRecord,
  ): SecurityProfile {
    const profile = record(containerSecurityContext.seccompProfile) ?? record(podSecurityContext.seccompProfile);
    if (profile === undefined) {
      return { profile_type: this.seccompDefault ? "RuntimeDefault" : "Unconfined" };
    }
    const type = stringValue(profile.type);
    if (type === "RuntimeDefault" || type === "Unconfined") return { profile_type: type };
    if (type === "Localhost") {
      const profilePath = stringValue(profile.localhostProfile);
      if (profilePath === undefined || profilePath.length === 0) {
        throw new Error("localhostProfile must be set when seccompProfile type is Localhost");
      }
      if (isAbsolute(profilePath)) throw new Error("seccomp localhostProfile must be a relative path");
      const profileReference = resolve(this.seccompProfileDirectory, profilePath);
      const relativeReference = relative(this.seccompProfileDirectory, profileReference);
      if (relativeReference.length === 0 || relativeReference === ".." ||
        relativeReference.startsWith(`..${sep}`) || isAbsolute(relativeReference)) {
        throw new Error("seccomp localhostProfile must stay within the configured profile directory");
      }
      return { profile_type: "Localhost", localhost_ref: profileReference };
    }
    throw new Error(`Unsupported seccomp profile type ${JSON.stringify(type)}`);
  }

  private appArmorSecurityProfile(
    annotations: Record<string, string>,
    containerName: string,
    podSecurityContext: JsonRecord,
    containerSecurityContext: JsonRecord,
  ): { apparmor: SecurityProfile; apparmor_profile: string } | undefined {
    let profile = record(containerSecurityContext.appArmorProfile);
    if (profile === undefined) {
      const legacy = annotations[`container.apparmor.security.beta.kubernetes.io/${containerName}`];
      if (legacy === "runtime/default") profile = { type: "RuntimeDefault" };
      else if (legacy === "unconfined") profile = { type: "Unconfined" };
      else if (legacy?.startsWith("localhost/") === true && legacy.length > "localhost/".length) {
        profile = { type: "Localhost", localhostProfile: legacy.slice("localhost/".length) };
      }
    }
    profile ??= record(podSecurityContext.appArmorProfile);
    if (profile === undefined) return undefined;

    const type = stringValue(profile.type);
    if (type === "RuntimeDefault") {
      return {
        apparmor: { profile_type: "RuntimeDefault" },
        apparmor_profile: "runtime/default",
      };
    }
    if (type === "Unconfined") {
      return {
        apparmor: { profile_type: "Unconfined" },
        apparmor_profile: "unconfined",
      };
    }
    if (type === "Localhost") {
      const profileName = stringValue(profile.localhostProfile);
      if (profileName === undefined || profileName.length === 0) {
        throw new Error("localhostProfile must be set when appArmorProfile type is Localhost");
      }
      return {
        apparmor: { profile_type: "Localhost", localhost_ref: profileName },
        apparmor_profile: `localhost/${profileName}`,
      };
    }
    throw new Error(`Unsupported AppArmor profile type ${JSON.stringify(type)}`);
  }

  private supplementalGroupsPolicy(securityContext: JsonRecord): "Merge" | "Strict" | undefined {
    const policy = stringValue(securityContext.supplementalGroupsPolicy);
    if (policy === undefined) return undefined;
    if (policy === "Merge" || policy === "Strict") return policy;
    throw new Error(`Unsupported supplementalGroupsPolicy ${JSON.stringify(policy)}`);
  }

  private capabilities(value: unknown): NonNullable<ContainerConfig["linux"]>["security_context"] {
    const capabilities = record(value);
    if (capabilities === undefined) return undefined;
    return {
      capabilities: {
        add_capabilities: Array.isArray(capabilities.add) ? capabilities.add.filter((entry): entry is string => typeof entry === "string") : [],
        drop_capabilities: Array.isArray(capabilities.drop) ? capabilities.drop.filter((entry): entry is string => typeof entry === "string") : [],
      },
    };
  }

  private buildSandboxConfig(
    pod: KubernetesObject,
    spec: JsonRecord,
    uid: string,
    namespace: string,
    name: string,
    attempt: number,
    dnsConfig: PodDnsSettings | undefined,
    userNamespace: UserNamespace | undefined,
  ): PodSandboxConfig {
    const securityContext = record(spec.securityContext) ?? {};
    const hostname = podKernelHostname(pod, this.clusterDomain);
    const supplementalGroups = [
      numberValue(securityContext.fsGroup),
      ...(Array.isArray(securityContext.supplementalGroups)
        ? securityContext.supplementalGroups.map(numberValue)
        : []),
    ].filter((value): value is number => value !== undefined);
    const requests = podRequests(pod, { excludeOverhead: true });
    const limits = podLimits(pod, { excludeOverhead: true });
    const overhead = record(spec.overhead) ?? {};
    const overheadCpu = quantity(overhead.cpu, "cpu");
    const overheadMemory = quantity(overhead.memory, "memory");
    const privileged = [
      ...records(spec.containers),
      ...records(spec.initContainers),
      ...records(spec.ephemeralContainers),
    ].some((container) => record(container.securityContext)?.privileged === true);
    const supplementalGroupsPolicy = this.supplementalGroupsPolicy(securityContext);
    const selinuxOptions = record(securityContext.seLinuxOptions);
    return {
      metadata: { name, namespace, uid, attempt },
      ...(hostname === undefined ? {} : { hostname }),
      log_directory: join(this.podLogsDirectory, `${namespace}_${name}_${uid}`),
      labels: {
        ...stringMap(pod.metadata.labels),
        [podUidLabel]: uid,
        [podNameLabel]: name,
        [podNamespaceLabel]: namespace,
        [nodeOwnerLabel]: this.nodeName,
      },
      annotations: stringMap(pod.metadata.annotations),
      port_mappings: spec.hostNetwork === true ? [] : this.portMappings(records(spec.containers)),
      linux: {
        ...(this.cgroupDriver === undefined ? {} : { cgroup_parent: podCgroupParent(this.cgroupDriver, getPodQosClass(pod, this.podQosOptions), uid) }),
        security_context: {
          privileged,
          seccomp: { profile_type: "RuntimeDefault" },
          namespace_options: {
            network: spec.hostNetwork === true ? "NODE" : "POD",
            pid: spec.hostPID === true ? "NODE" : spec.shareProcessNamespace === true ? "POD" : "CONTAINER",
            ipc: spec.hostIPC === true ? "NODE" : "POD",
            ...(userNamespace === undefined ? {} : { userns_options: userNamespace }),
          },
          ...(numberValue(securityContext.runAsUser) === undefined
            ? {}
            : { run_as_user: { value: numberValue(securityContext.runAsUser) } }),
          ...(numberValue(securityContext.runAsGroup) === undefined
            ? {}
            : { run_as_group: { value: numberValue(securityContext.runAsGroup) } }),
          ...(supplementalGroups.length === 0 ? {} : { supplemental_groups: supplementalGroups }),
          ...(supplementalGroupsPolicy === undefined ? {} : { supplemental_groups_policy: supplementalGroupsPolicy }),
          ...(selinuxOptions === undefined
            ? {}
            : {
                selinux_options: {
                  user: stringValue(selinuxOptions.user),
                  role: stringValue(selinuxOptions.role),
                  type: stringValue(selinuxOptions.type),
                  level: stringValue(selinuxOptions.level),
                },
              }),
        },
        sysctls: this.podSysctls(securityContext),
        resources: this.linuxResources(requests.get("cpu"), this.cpuManager?.disablePodQuota(pod) ? undefined : limits.get("cpu"), limits.get("memory")),
        ...(overheadCpu === undefined && overheadMemory === undefined
          ? {}
          : { overhead: this.linuxResources(overheadCpu, overheadCpu, overheadMemory) }),
      },
      ...(dnsConfig === undefined ? {} : { dns_config: dnsConfig }),
    };
  }
}
