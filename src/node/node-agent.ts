import { withAbortSignal } from "../storage/abortable.js";
import { record, records } from "../api/json.js";
import { availableParallelism, cpus, hostname, networkInterfaces, platform, release, arch, uptime, version as osVersion } from "node:os";
import { isIP } from "node:net";
import { readFileSync } from "node:fs";
import { readFile, readdir, statfs } from "node:fs/promises";
import { dirname, join } from "node:path";
import { KubernetesApiClient, KubernetesApiError, type KubernetesWatchEvent } from "./kubernetes-api-client.js";
import {
  PodRuntimeReconciler,
  type NodePressureResource,
} from "./pod-runtime-reconciler.js";
import { ImageGarbageCollector } from "./image-garbage-collector.js";
import { imagesForNodeStatus } from "./node-image-status.js";
import { nodeStatusHasChanged } from "./node-status-report.js";
import { ImagePullRecords } from "./image-pull-records.js";
import { ImagePullCoordinator, type ImagePullOptions } from "./image-pull-coordinator.js";
import { CsiNodePluginManager } from "./csi-node-plugins.js";
import { DRANodePluginManager } from "./dra-node-plugins.js";
import { StaticPodManager } from "./static-pod-manager.js";
import {
  GracefulNodeShutdown,
  groupShutdownPods,
  type GracefulNodeShutdownOptions,
} from "./graceful-node-shutdown.js";
import { NodeStatsServer } from "./node-stats-server.js";
import { readNodeHugePages, readNodeMemoryStats } from "./node-memory-stats.js";
import { NodeSwap, type NodeSwapConfiguration } from "./node-swap.js";
import { allocatableAmount, nodeReservedAmount, type HostCgroupReservation, type NodeReservations } from "./node-allocatable.js";
import { resolveCgroupDriver, type CgroupDriver } from "./node-cgroups.js";
import { LinuxPodCgroups } from "./linux-pod-cgroups.js";
import { CpuManager, type CpuManagerConfiguration } from "./cpu-manager.js";
import { TopologyManager, type TopologyManagerConfiguration } from "./topology-manager.js";
import { MemoryManager, type MemoryManagerConfiguration } from "./memory-manager.js";
import { DeviceManager } from "./device-manager.js";
import { PodResourcesServer, type PodResourcesOptions } from "./pod-resources-server.js";
import { parseCpuSet } from "./cpu-topology.js";
import { orderedNodeIps } from "./pod-network-status.js";
import { ClusterDnsServer, type DnsPodMode } from "./cluster-dns-server.js";
import { clusterDnsAddresses } from "./pod-dns-config.js";
import type { DnsForwardPolicy } from "./dns-upstream-pool.js";
import { NetworkPolicyAgent, type NetworkPolicyBackend } from "./network-policy-agent.js";
import { createLinuxNetworkPolicyBackend, type NetworkPolicyMode } from "./nftables-network-policy.js";
import { CriV1Client } from "../runtime/cri-client.js";
import { isKubernetesObject, type KubernetesObject } from "../api/types.js";
import { parseResourceQuantity } from "../scheduler/quantities.js";
import { externalCloudTaint } from "../cloud/cloud-controller.js";
import { providedNodeIPAnnotation } from "../cloud/node-addresses.js";
import { podResizeDeferred } from "../cluster/pod-resize.js";
import type { UserNamespaceConfiguration } from "./pod-user-namespaces.js";
import { systemPageSize, type MemoryQoSConfiguration } from "./memory-qos.js";

type JsonRecord = Record<string, unknown>;

type ConditionStatus = "True" | "False" | "Unknown";

interface PressureCondition {
  status: ConditionStatus;
  reason: string;
  message: string;
  active: boolean;
}

interface FilesystemPressure {
  mountpoint: string;
  availableBytes: bigint;
  capacityBytes: bigint;
  freeInodes: bigint;
  totalInodes: bigint;
  availableBytesPressure: boolean;
  freeInodesPressure: boolean;
}

interface NodeResourcePressure {
  memory: PressureCondition & { availableBytes: bigint };
  disk: PressureCondition;
  pid: PressureCondition;
  nodeFs?: FilesystemPressure;
  imageFs?: FilesystemPressure;
  containerFs?: FilesystemPressure;
  evictionResource?: NodePressureResource;
}

const defaultEvictionHard: Record<string, string> = {
  "memory.available": "100Mi",
  "nodefs.available": "10%",
  "nodefs.inodesFree": "5%",
  "imagefs.available": "15%",
  "imagefs.inodesFree": "5%",
};

const supportedEvictionSignals = new Set([
  "memory.available",
  "nodefs.available",
  "nodefs.inodesFree",
  "imagefs.available",
  "imagefs.inodesFree",
  "pid.available",
]);


function stringValue(value: unknown): string | undefined {
  return typeof value === "string" ? value : undefined;
}

function pathPart(value: string): string {
  return encodeURIComponent(value);
}

function waitForInterval(signal: AbortSignal, intervalMs: number): Promise<void> {
  if (signal.aborted) return Promise.resolve();
  return new Promise((resolvePromise) => {
    const finish = (): void => {
      clearTimeout(timer);
      signal.removeEventListener("abort", finish);
      resolvePromise();
    };
    const timer = setTimeout(finish, intervalMs);
    signal.addEventListener("abort", finish, { once: true });
  });
}

function waitForShutdownGroup(tasks: Promise<void>[], seconds: number, signal: AbortSignal): Promise<boolean> {
  return new Promise((resolve) => {
    const deadline = performance.now() + seconds * 1_000;
    let timer: NodeJS.Timeout | undefined;
    let finished = false;
    const finish = (completed: boolean): void => {
      if (finished) return;
      finished = true;
      if (timer !== undefined) clearTimeout(timer);
      signal.removeEventListener("abort", aborted);
      resolve(completed);
    };
    const aborted = (): void => finish(false);
    const schedule = (): void => {
      const remaining = deadline - performance.now();
      if (remaining <= 0) finish(false);
      else timer = setTimeout(schedule, Math.min(2_147_483_647, Math.ceil(remaining)));
    };
    signal.addEventListener("abort", aborted, { once: true });
    void Promise.all(tasks).then(() => finish(true), () => finish(true));
    if (signal.aborted) aborted();
    else schedule();
  });
}

function nodeAddresses(): string[] {
  const candidates = Object.values(networkInterfaces()).flatMap((entries) => entries ?? [])
    .filter((entry) => !entry.internal && !(entry.family === "IPv6" && entry.scopeid !== 0) &&
      isIP(entry.address.split("%")[0] ?? "") !== 0)
    .sort((left, right) => Number(right.family === "IPv4") - Number(left.family === "IPv4"));
  const addresses = [...new Set(candidates.flatMap((entry) => {
    const address = entry.address.split("%")[0];
    return address === undefined || address === "" ? [] : [address];
  }))];
  const ipv4 = addresses.find((address) => isIP(address) === 4);
  const ipv6 = addresses.find((address) => isIP(address) === 6);
  return [ipv4, ipv6].filter((address): address is string => address !== undefined).length > 0
    ? [ipv4, ipv6].filter((address): address is string => address !== undefined)
    : ["127.0.0.1"];
}

function networkPolicyNodeAddresses(): string[] {
  const addresses = Object.values(networkInterfaces()).flatMap((entries) => entries ?? [])
    .filter((entry) => !(entry.family === "IPv6" && entry.scopeid !== 0) && isIP(entry.address.split("%")[0] ?? "") !== 0)
    .map((entry) => entry.address.split("%")[0])
    .filter((address): address is string => address !== undefined && address !== "");
  return [...new Set(addresses)];
}

function nodeArchitecture(): string {
  const architectures: Record<string, string> = {
    x64: "amd64",
    arm64: "arm64",
    arm: "arm",
    ia32: "386",
    ppc64: "ppc64le",
    s390x: "s390x",
  };
  return architectures[arch()] ?? arch();
}

function readSystemFile(path: string): string | undefined {
  try {
    const value = readFileSync(path, "utf8").trim();
    return value === "" ? undefined : value;
  } catch {
    return undefined;
  }
}

function nodeCpuCount(): number {
  const online = readSystemFile("/sys/devices/system/cpu/online");
  return online === undefined ? availableParallelism() : parseCpuSet(online).size || availableParallelism();
}

function osImage(): string {
  const releaseFile = readSystemFile("/etc/os-release");
  const prettyName = releaseFile?.split("\n").find((line) => line.startsWith("PRETTY_NAME="))?.slice("PRETTY_NAME=".length);
  if (prettyName !== undefined) {
    const unquoted = prettyName.replace(/^(["'])(.*)\1$/, "$2");
    if (unquoted !== "") return unquoted;
  }
  return osVersion();
}

function nodeResourcePath(name: string): string {
  return `/api/v1/nodes/${pathPart(name)}`;
}

function podCollectionPath(): string {
  return "/api/v1/pods";
}

function isMirrorPod(pod: KubernetesObject): boolean {
  return Object.hasOwn(record(pod.metadata.annotations) ?? {}, "kubernetes.io/config.mirror");
}

function comparePodAdmissionOrder(left: KubernetesObject, right: KubernetesObject): number {
  const running = (pod: KubernetesObject): number => record(pod.status)?.phase === "Running" ? 0 : 1;
  const leftTime = Date.parse(stringValue(left.metadata.creationTimestamp) ?? "") || 0;
  const rightTime = Date.parse(stringValue(right.metadata.creationTimestamp) ?? "") || 0;
  return running(left) - running(right) || leftTime - rightTime ||
    String(left.metadata.uid ?? "").localeCompare(String(right.metadata.uid ?? ""));
}

function leasePath(name: string): string {
  return `/apis/coordination.k8s.io/v1/namespaces/kube-node-lease/leases/${pathPart(name)}`;
}

function nodeCondition(
  existing: JsonRecord[],
  type: string,
  conditionStatus: ConditionStatus,
  reason: string,
  message: string,
  now: string,
): JsonRecord {
  const prior = existing.find((condition) => condition.type === type);
  return {
    type,
    status: conditionStatus,
    reason,
    message,
    lastHeartbeatTime: now,
    lastTransitionTime: prior?.status === conditionStatus && typeof prior.lastTransitionTime === "string"
      ? prior.lastTransitionTime
      : now,
  };
}

function thresholdPercent(value: string): number | undefined {
  const match = /^(\d+(?:\.\d+)?)%$/.exec(value.trim());
  if (match === null) return undefined;
  const parsed = Number(match[1]);
  return Number.isFinite(parsed) && parsed >= 0 && parsed <= 100 ? parsed : undefined;
}

function thresholdReached(available: bigint, capacity: bigint, threshold: string, resourceName: string): boolean {
  const percent = thresholdPercent(threshold);
  if (percent !== undefined) {
    const basisPoints = BigInt(Math.round(percent * 100));
    return available * 10_000n < capacity * basisPoints;
  }
  const quantity = parseResourceQuantity(threshold, resourceName);
  return quantity !== undefined && available < quantity;
}

function thresholdReserve(capacity: bigint, threshold: string, resourceName: string): bigint {
  const percent = thresholdPercent(threshold);
  if (percent !== undefined) return capacity * BigInt(Math.round(percent * 100)) / 10_000n;
  return parseResourceQuantity(threshold, resourceName) ?? 0n;
}

function validatedEvictionHard(overrides: Record<string, string> | undefined, mergeDefaults: boolean): Record<string, string> {
  const result = overrides === undefined ? { ...defaultEvictionHard } : {
    ...(mergeDefaults ? defaultEvictionHard : {}), ...overrides,
  };
  for (const [signal, value] of Object.entries(result)) {
    if (!supportedEvictionSignals.has(signal)) throw new Error(`unsupported node eviction signal ${JSON.stringify(signal)}`);
    const resourceName = signal === "memory.available" ? "memory" : signal === "pid.available" ? "pods" : "ephemeral-storage";
    if (thresholdPercent(value) === undefined && parseResourceQuantity(value, resourceName) === undefined) {
      throw new Error(`node eviction threshold ${signal} has an invalid quantity ${JSON.stringify(value)}`);
    }
  }
  return result;
}

export interface NodeAgentOptions extends NodeSwapConfiguration {
  memoryQoS?: MemoryQoSConfiguration;
  allowedUnsafeSysctls?: readonly string[];
  clusterTrustBundleProjection?: boolean;
  podCertificateRequest?: boolean;
  containerStopSignals?: boolean;
  grpcContainerProbeTLS?: boolean;
  h2cContainerProbe?: boolean;
  nodeName?: string;
  nodeIps?: string[];
  apiEndpoint: string;
  apiToken: string;
  networkApiToken?: string;
  runtimeEndpoint?: string;
  imageEndpoint?: string;
  maxPods?: number;
  nodeStatusMaxImages?: number;
  leaseDurationSeconds?: number;
  leaseRenewIntervalMs?: number;
  nodeStatusIntervalMs?: number;
  nodeStatusReportIntervalMs?: number;
  gracefulNodeShutdown?: GracefulNodeShutdownOptions;
  podResyncIntervalMs?: number;
  storageCheckIntervalMs?: number;
  evictionHard?: Record<string, string>;
  mergeDefaultEvictionSettings?: boolean;
  systemReserved?: NodeReservations;
  kubeReserved?: NodeReservations;
  cgroupDriver?: CgroupDriver;
  enforcePodAllocatable?: boolean;
  podPidsLimit?: number;
  hostCgroupReservations?: HostCgroupReservation[];
  cpuManager?: CpuManagerConfiguration;
  topologyManager?: TopologyManagerConfiguration;
  memoryManager?: MemoryManagerConfiguration;
  devicePluginDirectory?: string;
  podResourcesDirectory?: string;
  podResources?: PodResourcesOptions;
  resourceHealth?: { enabled: boolean; message: boolean };
  imageGCHighThresholdPercent?: number;
  imageGCLowThresholdPercent?: number;
  imageMinimumGCAgeMs?: number;
  imageMaximumGCAgeMs?: number;
  requestTimeoutMs?: number;
  runtimeRequestTimeoutMs?: number;
  podDataDirectory?: string;
  seccompProfileDirectory?: string;
  seccompDefault?: boolean;
  csiPluginRegistrationDirectory?: string;
  imageCredentialProviderConfigFile?: string;
  imageCredentialProviderBinDir?: string;
  ensureSecretPulledImages?: boolean;
  imageVolumeWithDigest?: boolean;
  runtimeClassInImage?: boolean;
  imagePullCredentialsVerificationPolicy?: string;
  imagePullPreloadedImagesAllowList?: string[];
  imagePullOptions?: ImagePullOptions;
  staticPodPath?: string;
  staticPodURL?: string;
  staticPodURLHeaders?: Record<string, string>;
  staticPodSyncIntervalMs?: number;
  csiVolumeHealthEnabled?: boolean;
  podLevelResizeEnabled?: boolean;
  resizePreemption?: boolean;
  podLevelResources?: boolean;
  fixPodLevelQosClass?: boolean;
  atomicWriteVolumeUserFields?: boolean;
  volumeBindMountOptions?: boolean;
  emptyDirVolumeMode?: boolean;
  envFiles?: boolean;
  userNamespaces?: UserNamespaceConfiguration;
  userNamespacesSupport?: boolean;
  userNamespacesHostNetworkSupport?: boolean;
  hugepageAwareEviction?: boolean;
  podLogsDirectory?: string;
  systemLogDirectory?: string;
  enableSystemLogHandler?: boolean;
  enableDebuggingHandlers?: boolean;
  containerLogMaxSizeBytes?: number;
  containerLogMaxFiles?: number;
  statsAddress?: string;
  statsPort?: number;
  statsTlsCertificateFile?: string;
  statsTlsKeyFile?: string;
  statsTlsReloadIntervalMs?: number;
  statsBearerToken?: string;
  clusterDomain?: string;
  clusterDns?: string[];
  bundledDns?: boolean;
  resolvConf?: string;
  dnsForwardClientCidrs?: string[];
  dnsPodMode?: DnsPodMode;
  dnsEndpointPodNames?: boolean;
  dnsForwardConfigMap?: string;
  dnsCacheTtlSeconds?: number;
  dnsForwardPolicy?: DnsForwardPolicy;
  externalCloudProvider?: boolean;
  networkPolicyIptablesSaveBinary?: string;
  networkPolicyIptablesRestoreBinary?: string;
  networkPolicyIp6tablesSaveBinary?: string;
  networkPolicyIp6tablesRestoreBinary?: string;
  networkPolicyMode?: NetworkPolicyMode;
  networkPolicyNftBinary?: string;
  networkPolicyBackend?: NetworkPolicyBackend;
}

export class NodeAgent {
  readonly nodeName: string;
  readonly api: KubernetesApiClient;
  readonly cri: CriV1Client;
  private readonly podRuntime: PodRuntimeReconciler;
  private readonly hostIp: string;
  private readonly hostIps: string[];
  private readonly maxPods: number;
  private readonly nodeStatusMaxImages: number;
  private readonly statsPort: number;
  private readonly leaseDurationSeconds: number;
  private readonly leaseRenewIntervalMs: number;
  private readonly nodeStatusIntervalMs: number;
  private readonly nodeStatusReportIntervalMs: number;
  private readonly podResyncIntervalMs: number;
  private readonly storageCheckIntervalMs: number;
  private readonly evictionHard: Record<string, string>;
  private readonly reserved: Record<"cpu" | "memory" | "ephemeral-storage" | "pid", bigint>;
  private readonly memoryQoS: MemoryQoSConfiguration;
  private readonly cgroupDriver: CgroupDriver;
  private readonly enforcePodAllocatable: boolean;
  private readonly podPidsLimit: number;
  private readonly hostCgroupReservations: HostCgroupReservation[];
  private readonly cpuManagerConfig: CpuManagerConfiguration;
  private readonly topologyManagerConfig: TopologyManagerConfiguration;
  private readonly memoryManagerConfig: MemoryManagerConfiguration;
  private readonly swapConfig: NodeSwapConfiguration;
  private readonly nodeDataRoot: string;
  private readonly devicePluginDirectory: string;
  private readonly devicePluginRegistry: string;
  private readonly podResourcesDirectory: string;
  private readonly podResourcesOptions: PodResourcesOptions;
  private readonly resourceHealthOptions: { enabled: boolean; message: boolean };
  private deviceManager?: DeviceManager;
  private podResources?: PodResourcesServer;
  private deviceStatusTimer?: NodeJS.Timeout;
  private resourceHealthTimer?: NodeJS.Timeout;
  private resourceHealthRefresh?: Promise<void>;
  private resourceHealthDirty = false;
  private assignedPodResync?: Promise<string>;
  private readonly podWork = new Set<Promise<void>>();
  private readonly podVersions = new Map<string, bigint>();
  private runSignal?: AbortSignal;
  private readonly cpuManagerStateDirectory: string;
  private readonly podQosOptions: { podLevelResources: boolean; fixPodLevelQosClass: boolean };
  private readonly imageGarbageCollector: ImageGarbageCollector;
  private readonly csiPlugins: CsiNodePluginManager;
  private readonly draPlugins: DRANodePluginManager;
  private readonly staticPods: StaticPodManager;
  private readonly gracefulNodeShutdown: GracefulNodeShutdown;
  private readonly statsServer: NodeStatsServer;
  private readonly clusterDns: ClusterDnsServer;
  private readonly networkPolicies: NetworkPolicyAgent;
  private readonly clusterDomain: string;
  private readonly configuredClusterDns?: string[];
  private readonly bundledDns: boolean;
  private readonly resolvConf: string;
  private readonly externalCloudProvider: boolean;
  private readonly providedNodeIP?: string;
  private readonly podLevelResizeEnabled: boolean;
  private readonly volumeBindMountOptions: boolean;
  private readonly userNamespacesHostNetworkSupport: boolean;
  private readonly resizePreemption: boolean;
  private readonly hugepageAwareEviction: boolean;
  private readonly containerLogMaxSizeBytes: number;
  private readonly containerLogMaxFiles: number;
  private readonly nodeStartTime = new Date(Date.now() - uptime() * 1_000).toISOString();
  private podCgroups?: LinuxPodCgroups;
  private lastNodeCpuSample?: { observedAt: number; usageCoreNanoSeconds: bigint };
  private nodeShuttingDown = false;
  private nodeStatusUpdate = Promise.resolve();
  private queuedNodeStatus?: Promise<void>;
  private lastNodeStatusReportAt?: number;
  private nodeStatusReportDelayMs = 0;
  private readonly pendingDeletedPods = new Map<string, unknown>();

  constructor(options: NodeAgentOptions) {
    this.nodeName = options.nodeName ?? hostname();
    if (!/^(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?)(?:\.(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?))*$/.test(this.nodeName) || this.nodeName.length > 253) {
      throw new Error("Kubernetes node name must be a DNS subdomain using lowercase letters, digits, dots, or hyphens");
    }
    if (platform() !== "linux") throw new Error("The node runtime currently targets Linux worker nodes");
    this.api = new KubernetesApiClient(options.apiEndpoint, options.apiToken, options.requestTimeoutMs);
    const networkApi = options.networkApiToken === undefined ? this.api :
      new KubernetesApiClient(options.apiEndpoint, options.networkApiToken, options.requestTimeoutMs);
    this.cri = new CriV1Client({
      runtimeEndpoint: options.runtimeEndpoint,
      imageEndpoint: options.imageEndpoint,
      requestTimeoutMs: options.runtimeRequestTimeoutMs ?? options.requestTimeoutMs,
    });
    const configuredNodeIps = options.nodeIps === undefined ? undefined : orderedNodeIps(options.nodeIps);
    if (options.nodeIps !== undefined && (options.nodeIps.length === 0 ||
      configuredNodeIps?.length !== options.nodeIps.length ||
      (configuredNodeIps.length > 1 && configuredNodeIps.some((address) => address === "0.0.0.0" || address === "::")))) {
      throw new Error("Node IPs must contain at most one valid address per IP family");
    }
    this.hostIps = configuredNodeIps ?? nodeAddresses();
    this.hostIp = this.hostIps[0] ?? "127.0.0.1";
    this.clusterDomain = options.clusterDomain ?? "cluster.local";
    this.configuredClusterDns = clusterDnsAddresses(options.clusterDns);
    this.bundledDns = options.bundledDns ?? true;
    this.resolvConf = options.resolvConf ?? "/etc/resolv.conf";
    this.externalCloudProvider = options.externalCloudProvider ?? false;
    if (this.externalCloudProvider && configuredNodeIps !== undefined &&
      !configuredNodeIps.some((address) => address === "0.0.0.0" || address === "::")) {
      this.providedNodeIP = configuredNodeIps.join(",");
    }
    this.podLevelResizeEnabled = options.podLevelResizeEnabled ?? true;
    this.volumeBindMountOptions = options.volumeBindMountOptions ?? false;
    this.userNamespacesHostNetworkSupport = (options.userNamespacesSupport ?? true) && (options.userNamespacesHostNetworkSupport ?? false);
    this.resizePreemption = options.resizePreemption ?? false;
    this.hugepageAwareEviction = options.hugepageAwareEviction ?? true;
    this.cgroupDriver = options.cgroupDriver ?? "cgroupfs";
    this.enforcePodAllocatable = options.enforcePodAllocatable ?? true;
    this.podPidsLimit = options.podPidsLimit ?? -1;
    this.hostCgroupReservations = options.hostCgroupReservations ?? [];
    this.cpuManagerConfig = options.cpuManager ?? {};
    this.topologyManagerConfig = options.topologyManager ?? {};
    this.memoryManagerConfig = options.memoryManager ?? {};
    this.swapConfig = { failSwapOn: options.failSwapOn, memorySwap: options.memorySwap };
    this.memoryQoS = options.memoryQoS ?? { enabled: false, reservationPolicy: "None" };
    this.podQosOptions = {
      podLevelResources: options.podLevelResources ?? true,
      fixPodLevelQosClass: options.fixPodLevelQosClass ?? true,
    };
    const reservedCpus = parseCpuSet(this.cpuManagerConfig.reservedSystemCpus ?? "");
    if (reservedCpus.size > 0 && this.hostCgroupReservations.length > 0) {
      throw new Error("reservedSystemCPUs cannot be combined with reserved cgroups");
    }
    if (!Number.isSafeInteger(this.podPidsLimit) || this.podPidsLimit < -1) throw new Error("node Pod PID limit must be an integer of at least -1");
    this.containerLogMaxSizeBytes = this.positiveInteger(options.containerLogMaxSizeBytes ?? 10 * 1024 * 1024, "container log maximum size");
    this.containerLogMaxFiles = this.positiveInteger(options.containerLogMaxFiles ?? 5, "container log maximum files");
    if (this.containerLogMaxFiles < 2) throw new Error("node container log maximum files must be at least 2");
    this.clusterDns = new ClusterDnsServer(networkApi, {
      bindAddresses: this.hostIps,
      clusterDomain: this.clusterDomain || "cluster.local",
      resolvConf: this.resolvConf,
      forwardClientCidrs: options.dnsForwardClientCidrs,
      podMode: options.dnsPodMode,
      endpointPodNames: options.dnsEndpointPodNames,
      forwardConfigMap: options.dnsForwardConfigMap,
      cacheTtlSeconds: options.dnsCacheTtlSeconds,
      forwardPolicy: options.dnsForwardPolicy,
    });
    const policyOptions = {
      iptablesSaveBinary: options.networkPolicyIptablesSaveBinary,
      iptablesRestoreBinary: options.networkPolicyIptablesRestoreBinary,
      ip6tablesSaveBinary: options.networkPolicyIp6tablesSaveBinary,
      ip6tablesRestoreBinary: options.networkPolicyIp6tablesRestoreBinary,
      nftBinary: options.networkPolicyNftBinary,
    };
    this.networkPolicies = new NetworkPolicyAgent(networkApi, this.nodeName, networkPolicyNodeAddresses(), {
      ...policyOptions,
      backend: options.networkPolicyBackend ?? createLinuxNetworkPolicyBackend(options.networkPolicyMode ?? "iptables", policyOptions),
    });
    this.maxPods = this.positiveInteger(options.maxPods ?? 110, "maximum Pods");
    this.nodeStatusMaxImages = options.nodeStatusMaxImages ?? 50;
    if (!Number.isSafeInteger(this.nodeStatusMaxImages) || this.nodeStatusMaxImages < -1) {
      throw new Error("maximum node status images must be -1 or greater");
    }
    this.statsPort = this.positiveInteger(options.statsPort ?? 10_250, "node stats port");
    this.leaseDurationSeconds = this.positiveInteger(options.leaseDurationSeconds ?? 40, "Lease duration");
    this.leaseRenewIntervalMs = this.positiveInteger(options.leaseRenewIntervalMs ??
      Math.min(2_147_483_647, this.leaseDurationSeconds * 250), "Lease renew interval");
    this.nodeStatusIntervalMs = this.positiveInteger(options.nodeStatusIntervalMs ?? 10_000, "Node status interval");
    this.nodeStatusReportIntervalMs = this.positiveInteger(
      options.nodeStatusReportIntervalMs ?? options.nodeStatusIntervalMs ?? 300_000, "Node status report interval");
    this.podResyncIntervalMs = this.positiveInteger(options.podResyncIntervalMs ?? 30_000, "Pod resync interval");
    this.storageCheckIntervalMs = this.positiveInteger(options.storageCheckIntervalMs ?? 10_000, "local storage check interval");
    this.evictionHard = validatedEvictionHard(options.evictionHard, options.mergeDefaultEvictionSettings ?? true);
    this.reserved = {
      cpu: reservedCpus.size > 0 ? BigInt(reservedCpus.size) * 1000n :
        nodeReservedAmount("cpu", options.systemReserved, options.kubeReserved),
      memory: nodeReservedAmount("memory", options.systemReserved, options.kubeReserved),
      "ephemeral-storage": nodeReservedAmount("ephemeral-storage", options.systemReserved, options.kubeReserved),
      pid: nodeReservedAmount("pid", options.systemReserved, options.kubeReserved),
    };
    const podDataDirectory = options.podDataDirectory ?? "/var/lib/kubernetes-typescript/pods";
    this.nodeDataRoot = dirname(podDataDirectory);
    this.cpuManagerStateDirectory = dirname(podDataDirectory);
    const imagePullRecords = new ImagePullRecords(dirname(podDataDirectory), {
      enabled: options.ensureSecretPulledImages,
      policy: options.imagePullCredentialsVerificationPolicy,
      allowList: options.imagePullPreloadedImagesAllowList,
    });
    const imagePullCoordinator = new ImagePullCoordinator(options.imagePullOptions);
    const pluginRegistrationDirectory = options.csiPluginRegistrationDirectory ?? join(dirname(podDataDirectory), "plugins_registry");
    this.devicePluginDirectory = options.devicePluginDirectory ?? join(dirname(podDataDirectory), "device-plugins");
    this.devicePluginRegistry = pluginRegistrationDirectory;
    this.podResourcesDirectory = options.podResourcesDirectory ?? join(dirname(podDataDirectory), "pod-resources");
    this.podResourcesOptions = options.podResources ?? {};
    this.resourceHealthOptions = options.resourceHealth ?? { enabled: true, message: true };
    this.csiPlugins = new CsiNodePluginManager(
      this.api,
      this.nodeName,
      pluginRegistrationDirectory,
      options.requestTimeoutMs,
    );
    this.draPlugins = new DRANodePluginManager(
      this.api,
      pluginRegistrationDirectory,
      join(podDataDirectory, "dra_manager_state.json"),
      { enabled: this.resourceHealthOptions.enabled, changed: () => this.scheduleResourceHealthUpdate() },
    );
    this.imageGarbageCollector = new ImageGarbageCollector(this.cri, {
      highThresholdPercent: options.imageGCHighThresholdPercent,
      lowThresholdPercent: options.imageGCLowThresholdPercent,
      minimumAgeMs: options.imageMinimumGCAgeMs,
      maximumAgeMs: options.imageMaximumGCAgeMs,
      runtimeClassInImage: options.runtimeClassInImage,
    }, imagePullRecords);
    this.podRuntime = new PodRuntimeReconciler(
      this.api,
      this.cri,
      this.nodeName,
      this.hostIp,
      this.csiPlugins,
      this.draPlugins,
      podDataDirectory,
      options.imageCredentialProviderConfigFile,
      options.imageCredentialProviderBinDir,
      options.csiVolumeHealthEnabled,
      { clusterDomain: this.clusterDomain, resolvConf: this.resolvConf, nodeIps: this.hostIps },
      this.networkPolicies,
      options.seccompProfileDirectory,
      options.seccompDefault,
      options.podLevelResizeEnabled,
      options.podLogsDirectory,
      options.atomicWriteVolumeUserFields,
      imagePullRecords,
      imagePullCoordinator,
      options.imageVolumeWithDigest,
      options.runtimeClassInImage,
      () => this.clusterDns.serviceSnapshot(),
      this.podQosOptions,
      this.volumeBindMountOptions,
      options.emptyDirVolumeMode,
      options.envFiles,
      {
        enabled: options.userNamespacesSupport ?? true,
        hostNetwork: this.userNamespacesHostNetworkSupport,
        idsPerPod: options.userNamespaces?.idsPerPod,
        maxPods: this.maxPods,
      },
      { stopSignals: options.containerStopSignals, grpcTLS: options.grpcContainerProbeTLS, h2c: options.h2cContainerProbe },
    );
    this.podRuntime.configureSysctls(options.allowedUnsafeSysctls ?? []);
    this.podRuntime.configureCertificateProjections({
      clusterTrustBundle: options.clusterTrustBundleProjection ?? true,
      podCertificate: options.podCertificateRequest ?? true,
    });
    this.staticPods = new StaticPodManager(this.api, this.podRuntime, {
      nodeName: this.nodeName,
      manifestPath: options.staticPodPath,
      manifestUrl: options.staticPodURL,
      manifestUrlHeaders: options.staticPodURLHeaders,
      syncIntervalMs: options.staticPodSyncIntervalMs,
      requestTimeoutMs: options.requestTimeoutMs,
    });
    this.statsServer = new NodeStatsServer({
      host: options.statsAddress,
      port: this.statsPort,
      tlsCertificateFile: options.statsTlsCertificateFile,
      tlsKeyFile: options.statsTlsKeyFile,
      tlsReloadIntervalMs: options.statsTlsReloadIntervalMs,
      bearerToken: options.statsBearerToken,
      systemLogDirectory: options.systemLogDirectory,
      enableSystemLogHandler: options.enableSystemLogHandler,
      enableDebuggingHandlers: options.enableDebuggingHandlers,
    },
    (resourceMetricsOnly) => this.nodeStatsSummary(resourceMetricsOnly),
    () => this.podRuntime.csiVolumeStats(),
    (request) => this.podRuntime.streamUrl(request),
    (namespace, name, uid, container, query, signal) => this.podRuntime.containerLogs(namespace, name, uid, container, query, signal),
    (running) => running ? this.podRuntime.runningPods() : this.podRuntime.desiredPods(),
    () => this.podRuntime.resourceMetricsAvailable());
    this.gracefulNodeShutdown = new GracefulNodeShutdown(
      options.gracefulNodeShutdown ?? {},
      (shuttingDown, signal) => {
        this.nodeShuttingDown = shuttingDown;
        this.podRuntime.setNodeShuttingDown(shuttingDown);
        const update = shuttingDown ? this.markNodeShuttingDown(signal) : this.updateNodeStatus(signal);
        void update.catch((error: unknown) => {
          if (!signal.aborted) console.error("Node shutdown status update failed", error);
        });
        void this.recordNodeShutdownEvent(shuttingDown, signal);
      },
      (signal) => this.shutdownPods(signal),
    );
  }

  async run(signal: AbortSignal): Promise<void> {
    // When one part fails for good, all of it stops: a node that only renews its Lease looks healthy.
    const stop = new AbortController();
    try {
      await this.runUntilStopped(AbortSignal.any([signal, stop.signal]));
    } finally {
      stop.abort();
      await Promise.allSettled([...this.podWork]);
    }
  }

  private async runUntilStopped(signal: AbortSignal): Promise<void> {
    this.runSignal = signal;
    // Several Pods share an update, so the end of one of them must not cancel it.
    this.podRuntime.configureVolumesInUse((podSignal) => {
      const report = this.reportVolumesInUse(signal);
      return podSignal === undefined ? report : withAbortSignal(report, podSignal);
    });
    await this.podRuntime.initializeUserNamespaces();
    this.podRuntime.configureResourceHealth(this.resourceHealthOptions);
    const swap = await NodeSwap.create(this.swapConfig, readNodeMemoryStats(false), this.nodeDataRoot);
    this.podRuntime.configureSwap(swap);
    const cgroupDriver = await resolveCgroupDriver(this.cri, this.cgroupDriver, signal);
    const topologyManager = await TopologyManager.create(this.topologyManagerConfig);
    const memoryCapacityForReservation = readNodeMemoryStats(false).capacityBytes;
    const memoryThreshold = this.evictionHard["memory.available"];
    const memoryReservation = this.reserved.memory + (memoryThreshold === undefined ? 0n :
      thresholdReserve(memoryCapacityForReservation, memoryThreshold, "memory"));
    const memoryManager = await MemoryManager.create(this.memoryManagerConfig, memoryReservation,
      this.cpuManagerStateDirectory, this.podQosOptions, topologyManager);
    const cpuManager = await CpuManager.create(this.cpuManagerConfig, this.reserved.cpu, this.cpuManagerStateDirectory, this.podQosOptions, topologyManager);
    this.deviceManager = await DeviceManager.create(this.cpuManagerStateDirectory, this.devicePluginDirectory,
      this.devicePluginRegistry, topologyManager, () => {
        this.scheduleResourceHealthUpdate();
        if (signal.aborted || this.deviceStatusTimer !== undefined) return;
        this.deviceStatusTimer = setTimeout(() => {
          this.deviceStatusTimer = undefined;
          if (!signal.aborted) void this.updateNodeStatus(signal).catch((error: unknown) => {
            if (!signal.aborted) console.error("Device status update failed", error);
          });
        }, 100);
        this.deviceStatusTimer.unref();
      });
    this.podRuntime.configureCpuManager(cpuManager);
    this.podRuntime.configureMemoryManager(memoryManager);
    this.podRuntime.configureDeviceManager(this.deviceManager);
    const cpuCapacity = BigInt(nodeCpuCount()) * 1_000n;
    const memoryCapacity = readNodeMemoryStats(false).capacityBytes;
    let pidsLimit: bigint | undefined;
    if (this.enforcePodAllocatable && this.reserved.pid > 0n) {
      const limits = ["/proc/sys/kernel/pid_max", "/proc/sys/kernel/threads-max"].flatMap((path) => {
        const value = readSystemFile(path);
        return value !== undefined && /^\d+$/.test(value) ? [BigInt(value)] : [];
      });
      if (limits.length === 0) throw new Error("Node PID capacity could not be determined");
      const capacity = limits.reduce((a, b) => a < b ? a : b);
      pidsLimit = allocatableAmount("pid", capacity, this.reserved.pid);
    }
    const cgroups = await LinuxPodCgroups.create(cgroupDriver, {
      cpuMilli: allocatableAmount("cpu", cpuCapacity, this.enforcePodAllocatable ? this.reserved.cpu : 0n),
      memoryBytes: allocatableAmount("memory", memoryCapacity, this.enforcePodAllocatable ? this.reserved.memory : 0n),
      podPidsLimit: this.podPidsLimit,
      pidsLimit,
    }, signal);
    this.podCgroups = cgroups;
    await cgroups.applyHostReservations(this.hostCgroupReservations, signal);
    await cgroups.configureMemoryQoS(this.memoryQoS.enabled && this.memoryQoS.reservationPolicy === "TieredReservation", signal);
    this.podRuntime.configureCgroups(cgroupDriver, cgroups);
    const memoryReserve = this.reserved.memory + (memoryThreshold === undefined ? 0n :
      thresholdReserve(memoryCapacity, memoryThreshold, "memory"));
    this.podRuntime.configureMemoryQoS({
      ...this.memoryQoS,
      unified: cgroups.unified,
      podLevelResources: this.podQosOptions.podLevelResources,
      allocatableBytes: allocatableAmount("memory", memoryCapacity, memoryReserve, readNodeHugePages()?.totalBytes ?? 0n),
      pageSize: this.memoryQoS.enabled && cgroups.unified && this.memoryQoS.throttlingFactor !== undefined ? systemPageSize() : 4096n,
    });
    await this.initializeClusterDns(signal);
    await this.networkPolicies.initialize(signal);
    await this.staticPods.sync(signal);
    await this.bootstrapNode(signal);
    if (swap.warnAboutVolumes) await this.recordSwapVolumeWarning(signal);
    await this.csiPlugins.start(signal);
    await this.draPlugins.start(signal);
    await this.deviceManager.start(signal);
    this.podResources = new PodResourcesServer(this.podResourcesDirectory, () => this.podRuntime.resourcePods(),
      cpuManager, memoryManager, this.deviceManager, this.draPlugins, this.podResourcesOptions);
    await this.podResources.start(signal);
    await this.statsServer.listen();
    await Promise.all([
      this.runPodWatch(signal),
      this.networkPolicies.run(signal),
      this.staticPods.run(signal),
      this.runLeaseLoop(signal),
      this.runNodeStatusLoop(signal),
      this.runProbeLoop(signal),
      this.runActiveDeadlineLoop(signal),
      this.runPodResyncLoop(signal),
      this.runCsiVolumeReportLoop(signal),
      this.runStorageLimitLoop(signal),
      this.runImageGarbageCollectionLoop(signal),
      this.runContainerLogRotationLoop(signal),
      ...(cpuManager === undefined ? [] : [this.runPeriodic(signal, this.cpuManagerConfig.reconcilePeriodMs ?? 10_000,
        "CPU Manager", async () => this.podRuntime.reconcileCpuSets(signal))]),
      this.bundledDns ? this.clusterDns.run(signal) : this.clusterDns.runServiceCache(signal),
      this.gracefulNodeShutdown.run(signal),
    ]);
  }

  private async initializeClusterDns(signal: AbortSignal): Promise<void> {
    let dnsServerIps = this.configuredClusterDns ?? [];
    if (this.configuredClusterDns === undefined && this.bundledDns) {
      const dnsService = await this.api.get<KubernetesObject>("/api/v1/namespaces/kube-system/services/kube-dns", signal);
      const dnsSpec = record(dnsService.spec) ?? {};
      dnsServerIps = [...new Set([
        stringValue(dnsSpec.clusterIP),
        ...(Array.isArray(dnsSpec.clusterIPs) ? dnsSpec.clusterIPs.filter((address): address is string => typeof address === "string") : []),
      ].filter((address): address is string => address !== undefined && address !== "" && address !== "None" && isIP(address) !== 0))];
      if (dnsServerIps.length === 0) throw new Error("kube-system/kube-dns must have a ClusterIP before the node agent starts");
    }
    this.podRuntime.configureClusterDns(dnsServerIps);
    if (this.bundledDns) await this.clusterDns.listen(signal);
    else await this.clusterDns.initializeServiceCache(signal);
  }

  close(): void {
    this.runSignal = undefined;
    if (this.resourceHealthTimer !== undefined) clearTimeout(this.resourceHealthTimer);
    this.clusterDns.close();
    this.statsServer.close();
    this.csiPlugins.close();
    this.draPlugins.close();
    this.podResources?.close();
    this.deviceManager?.close();
    if (this.deviceStatusTimer !== undefined) clearTimeout(this.deviceStatusTimer);
    this.cri.close();
  }

  private scheduleResourceHealthUpdate(): void {
    const signal = this.runSignal;
    if (!this.resourceHealthOptions.enabled || signal === undefined || signal.aborted) return;
    this.resourceHealthDirty = true;
    if (this.resourceHealthTimer !== undefined || this.resourceHealthRefresh !== undefined) return;
    this.resourceHealthTimer = setTimeout(() => {
      this.resourceHealthTimer = undefined;
      this.resourceHealthDirty = false;
      const task = this.podRuntime.refreshResourceHealth(signal).catch((error: unknown) => {
        if (!signal.aborted) console.error("Resource health refresh failed", error);
      }).finally(() => {
        this.resourceHealthRefresh = undefined;
        if (this.resourceHealthDirty) this.scheduleResourceHealthUpdate();
      });
      this.resourceHealthRefresh = task;
    }, 100);
    this.resourceHealthTimer.unref();
  }

  private async shutdownPods(signal: AbortSignal): Promise<void> {
    const byUid = new Map<string, KubernetesObject>();
    for (const pod of [...this.podRuntime.desiredPods(), ...this.staticPods.getPods()]) {
      const uid = stringValue(pod.metadata.uid);
      if (uid !== undefined) byUid.set(uid, pod);
    }
    const groups = groupShutdownPods(this.gracefulNodeShutdown.periods, [...byUid.values()], (pod) => {
      const priority = record(pod.spec)?.priority;
      return typeof priority === "number" && Number.isInteger(priority) ? priority : 0;
    });
    for (const group of groups) {
      if (signal.aborted) return;
      if (group.pods.length === 0) continue;
      const tasks = group.pods.map(async (pod) => {
        const uid = stringValue(pod.metadata.uid);
        if (uid === undefined) return;
        try {
          await this.podRuntime.shutdownPod(uid, group.shutdownGracePeriodSeconds, signal);
        } catch (error) {
          if (!signal.aborted) console.error("Pod shutdown failed for " + uid, error);
        }
      });
      const completed = await waitForShutdownGroup(tasks, group.shutdownGracePeriodSeconds, signal);
      if (!completed && !signal.aborted) {
        console.error("Node shutdown continued after the grace period for priority " + group.priority);
      }
    }
  }

  private async recordNodeShutdownEvent(shuttingDown: boolean, signal: AbortSignal): Promise<void> {
    try {
      const node = await this.api.get<KubernetesObject>(nodeResourcePath(this.nodeName), signal);
      const now = new Date().toISOString();
      await this.api.create("/api/v1/namespaces/default/events", {
        apiVersion: "v1",
        kind: "Event",
        metadata: { generateName: "node-shutdown-", namespace: "default" },
        involvedObject: {
          apiVersion: "v1",
          kind: "Node",
          name: this.nodeName,
          ...(node.metadata.uid === undefined ? {} : { uid: node.metadata.uid }),
        },
        reason: "NodeShutdown",
        message: shuttingDown ? "Shutdown manager detected shutdown event" : "Shutdown manager detected shutdown cancellation",
        source: { component: "kubelet", host: this.nodeName },
        firstTimestamp: now,
        lastTimestamp: now,
        count: 1,
        type: "Normal",
        reportingComponent: "kubelet",
        reportingInstance: this.nodeName,
      }, signal);
    } catch (error) {
      if (!signal.aborted) console.error("Node shutdown event could not be recorded", error);
    }
  }

  private async recordSwapVolumeWarning(signal: AbortSignal): Promise<void> {
    try {
      const node = await this.api.get<KubernetesObject>(nodeResourcePath(this.nodeName), signal);
      const now = new Date().toISOString();
      await this.api.create("/api/v1/namespaces/default/events", {
        apiVersion: "v1",
        kind: "Event",
        metadata: { generateName: "node-swap-", namespace: "default" },
        involvedObject: { apiVersion: "v1", kind: "Node", name: this.nodeName, uid: node.metadata.uid },
        reason: "PossibleMemoryBackedVolumesOnDisk",
        message: "The tmpfs noswap option is unavailable. Memory-backed volumes may be swapped to disk.",
        source: { component: "kubelet", host: this.nodeName },
        firstTimestamp: now,
        lastTimestamp: now,
        count: 1,
        type: "Warning",
        reportingComponent: "kubelet",
        reportingInstance: this.nodeName,
      }, signal);
    } catch (error) {
      if (!signal.aborted) console.error("Node swap warning could not be recorded", error);
    }
  }

  private async markNodeShuttingDown(signal: AbortSignal): Promise<void> {
    const path = nodeResourcePath(this.nodeName);
    for (let attempt = 0; ; attempt++) {
      const node = await this.api.get<KubernetesObject>(path, signal);
      if (!this.nodeShuttingDown) return;
      const conditions = records(record(node.status)?.conditions);
      const updated = nodeCondition(conditions, "Ready", "False", "KubeletNotReady", "Node is shutting down", new Date().toISOString());
      try {
        await this.api.patchStatus(path, stringValue(node.metadata.resourceVersion), {
          conditions: [...conditions.filter((condition) => condition.type !== "Ready"), updated],
        }, signal);
        if (!this.nodeShuttingDown) await this.updateNodeStatus(signal);
        return;
      } catch (error) {
        if (!(error instanceof KubernetesApiError) || error.statusCode !== 409 || attempt >= 3) throw error;
      }
    }
  }

  private async ensureNode(signal: AbortSignal): Promise<void> {
    const path = nodeResourcePath(this.nodeName);
    try {
      await this.api.get(path, signal);
      return;
    } catch (error) {
      if (!(error instanceof KubernetesApiError) || error.statusCode !== 404) throw error;
    }

    const labels = {
      "kubernetes.io/hostname": this.nodeName,
      "kubernetes.io/os": platform(),
      "kubernetes.io/arch": nodeArchitecture(),
    };
    try {
      await this.api.create("/api/v1/nodes", {
        apiVersion: "v1",
        kind: "Node",
        metadata: { name: this.nodeName, labels, ...(this.providedNodeIP === undefined ? {} : {
          annotations: { [providedNodeIPAnnotation]: this.providedNodeIP },
        }) },
        ...(this.externalCloudProvider ? { spec: { taints: [{ key: externalCloudTaint, value: "true", effect: "NoSchedule" }] } } : {}),
      }, signal);
    } catch (error) {
      if (!(error instanceof KubernetesApiError) || error.statusCode !== 409) throw error;
      await this.api.get(path, signal);
    }
  }

  private updateNodeStatus(signal: AbortSignal): Promise<void> {
    // An update that has not started yet will include everything that is known now.
    if (this.queuedNodeStatus !== undefined) return this.queuedNodeStatus;
    const task = this.nodeStatusUpdate.then(() => {
      this.queuedNodeStatus = undefined;
      return this.writeNodeStatus(signal);
    });
    this.queuedNodeStatus = task;
    this.nodeStatusUpdate = task.catch(() => {});
    return task;
  }

  private async reportVolumesInUse(signal: AbortSignal): Promise<void> {
    for (let attempt = 0; ; attempt++) {
      try { return await this.updateNodeStatus(signal); }
      catch (error) {
        // Controllers write to the Node as well.
        if (!(error instanceof KubernetesApiError) || error.statusCode !== 409 || attempt >= 3) throw error;
      }
    }
  }

  private async writeNodeStatus(signal: AbortSignal): Promise<void> {
    await this.ensureNode(signal);
    let runtimeName = "unknown";
    let runtimeVersion = "unknown";
    let runtimeConditions: JsonRecord[] = [];
    let runtimeError: string | undefined;
    let runtimeMountOptions = false;
    let runtimeUserNamespacesHostNetwork = false;
    try {
      const runtimeInfo = await this.cri.ensureCompatible();
      runtimeName = stringValue(runtimeInfo.runtime_name) ?? runtimeName;
      runtimeVersion = stringValue(runtimeInfo.runtime_version) ?? runtimeVersion;
      const runtime = await this.cri.runtimeStatus({}, { signal });
      runtimeConditions = records(record(runtime.status)?.conditions);
      runtimeMountOptions = runtime.features?.mount_options === true;
      runtimeUserNamespacesHostNetwork = runtime.features?.user_namespaces_host_network === true;
    } catch (error) {
      runtimeError = error instanceof Error ? error.message : String(error);
    }
    const runtimeReady = runtimeConditions.find((condition) => condition.type === "RuntimeReady")?.status === true;
    const networkReady = runtimeConditions.find((condition) => condition.type === "NetworkReady")?.status === true;
    const now = new Date().toISOString();

    let node = await this.api.get<KubernetesObject>(nodeResourcePath(this.nodeName), signal);
    if (node.metadata.annotations?.[providedNodeIPAnnotation] !== this.providedNodeIP) {
      node = await this.api.patch<KubernetesObject>(nodeResourcePath(this.nodeName), {
        metadata: { resourceVersion: node.metadata.resourceVersion,
          annotations: { [providedNodeIPAnnotation]: this.providedNodeIP ?? null } },
      }, signal);
    }
    const oldStatus = record(node.status) ?? {};
    let images = oldStatus.images;
    if (this.nodeStatusMaxImages === 0) images = [];
    else {
      try {
        const response = await this.cri.listImages({}, { signal });
        images = imagesForNodeStatus(response.images, this.nodeStatusMaxImages);
      } catch {
        // Keep the last reported inventory while the image service is unavailable.
      }
    }
    const oldConditions = records(oldStatus.conditions);
    const pressure = await this.resourcePressure(signal);
    const ready = runtimeReady && networkReady && !this.nodeShuttingDown;
    const readyMessage = this.nodeShuttingDown ? "Node is shutting down" : ready
      ? "Container runtime and pod network are ready"
      : runtimeError ??
        stringValue(runtimeConditions.find((condition) => condition.type === "RuntimeReady" && condition.status !== true)?.message) ??
        stringValue(runtimeConditions.find((condition) => condition.type === "NetworkReady" && condition.status !== true)?.message) ??
        "Container runtime or pod network is not ready";
    const conditions = [
      nodeCondition(oldConditions, "MemoryPressure", pressure.memory.status, pressure.memory.reason, pressure.memory.message, now),
      nodeCondition(oldConditions, "DiskPressure", pressure.disk.status, pressure.disk.reason, pressure.disk.message, now),
      nodeCondition(oldConditions, "PIDPressure", pressure.pid.status, pressure.pid.reason, pressure.pid.message, now),
      nodeCondition(oldConditions, "Ready", ready ? "True" : "False", ready ? "KubeletReady" : "KubeletNotReady", readyMessage, now),
      ...oldConditions.filter((condition) => !["MemoryPressure", "DiskPressure", "PIDPressure", "Ready"].includes(String(condition.type))),
    ];
    const cpu = String(nodeCpuCount());
    const cpuAllocatable = allocatableAmount("cpu", BigInt(cpu) * 1_000n, this.reserved.cpu);
    const cpuAllocatableQuantity = cpuAllocatable % 1_000n === 0n ?
      (cpuAllocatable / 1_000n).toString() : `${cpuAllocatable}m`;
    const memoryCapacity = readNodeMemoryStats(false).capacityBytes;
    const hugePages = readNodeHugePages();
    const deviceCapacity = this.deviceManager?.capacity();
    const previousCapacity = record(oldStatus.capacity) ?? {};
    const previousHugePageBytes = Object.entries(previousCapacity).reduce((total, [name, value]) => {
      if (!name.startsWith("hugepages-") || typeof value !== "string") return total;
      return total + (parseResourceQuantity(value, "memory") ?? 0n);
    }, 0n);
    const removedHugePages = hugePages === undefined ? {} : Object.fromEntries(
      [...new Set([...Object.keys(previousCapacity), ...Object.keys(record(oldStatus.allocatable) ?? {})])]
        .filter((name) => name.startsWith("hugepages-") && !Object.hasOwn(hugePages.capacity, name))
        .map((name) => [name, null]),
    );
    const memoryThreshold = this.evictionHard["memory.available"];
    const memoryReserve = this.reserved.memory + (memoryThreshold === undefined ? 0n :
      thresholdReserve(memoryCapacity, memoryThreshold, "memory"));
    const memoryAllocatable = allocatableAmount("memory", memoryCapacity, memoryReserve, hugePages?.totalBytes ?? previousHugePageBytes);
    const memoryKi = `${memoryCapacity / 1024n}Ki`;
    const memoryAllocatableQuantity = memoryAllocatable % 1024n === 0n ? `${memoryAllocatable / 1024n}Ki` : memoryAllocatable.toString();
    const nodeFsCapacity = pressure.nodeFs?.capacityBytes;
    const nodeFsThreshold = this.evictionHard["nodefs.available"];
    const nodeFsReserve = this.reserved["ephemeral-storage"] + (nodeFsCapacity === undefined || nodeFsThreshold === undefined ? 0n :
      thresholdReserve(nodeFsCapacity, nodeFsThreshold, "ephemeral-storage"));
    const nodeFsAllocatable = nodeFsCapacity === undefined ? undefined :
      allocatableAmount("ephemeral-storage", nodeFsCapacity, nodeFsReserve).toString();
    const volumesInUse = await this.podRuntime.volumesInUse();
    const status = {
      capacity: {
        cpu,
        memory: memoryKi,
        pods: String(this.maxPods),
        ...removedHugePages,
        ...hugePages?.capacity,
        ...deviceCapacity?.capacity,
        ...(nodeFsCapacity === undefined ? {} : { "ephemeral-storage": nodeFsCapacity.toString() }),
      },
      allocatable: {
        cpu: cpuAllocatableQuantity,
        memory: memoryAllocatableQuantity,
        pods: String(this.maxPods),
        ...removedHugePages,
        ...hugePages?.capacity,
        ...deviceCapacity?.allocatable,
        ...(nodeFsAllocatable === undefined ? {} : { "ephemeral-storage": nodeFsAllocatable }),
      },
      addresses: this.externalCloudProvider && node.spec?.providerID && records(oldStatus.addresses).length > 0 ? oldStatus.addresses : [
        { type: "Hostname", address: this.nodeName },
        ...this.hostIps.map((address) => ({ type: "InternalIP", address })),
      ],
      daemonEndpoints: { kubeletEndpoint: { Port: this.statsPort } },
      nodeInfo: {
        machineID: readSystemFile("/etc/machine-id") ?? "",
        systemUUID: readSystemFile("/sys/class/dmi/id/product_uuid") ?? "",
        bootID: readSystemFile("/proc/sys/kernel/random/boot_id") ?? "",
        kernelVersion: release(),
        osImage: osImage(),
        containerRuntimeVersion: `${runtimeName}://${runtimeVersion}`,
        kubeletVersion: "v1.37.0",
        kubeProxyVersion: "",
        operatingSystem: platform(),
        architecture: nodeArchitecture(),
      },
      conditions,
      ...(volumesInUse.length > 0 || oldStatus.volumesInUse !== undefined ? { volumesInUse } : {}),
      ...(images === undefined ? {} : { images }),
      declaredFeatures: [
        ...(this.podLevelResizeEnabled ? ["InPlacePodLevelResourcesVerticalScaling"] : []),
        ...(this.userNamespacesHostNetworkSupport && runtimeUserNamespacesHostNetwork ? ["UserNamespacesHostNetworkSupport"] : []),
        ...(this.volumeBindMountOptions && runtimeMountOptions ? ["VolumeBindMountOptions"] : []),
      ],
    };
    const changed = nodeStatusHasChanged(oldStatus, status);
    const lastReportAt = this.lastNodeStatusReportAt;
    const firstReport = lastReportAt === undefined;
    const reportDue = lastReportAt === undefined ||
      Date.now() - lastReportAt >= this.nodeStatusReportIntervalMs + this.nodeStatusReportDelayMs;
    if (!changed && !reportDue) {
      this.podRuntime.setNodeStatusAddresses(oldStatus.addresses);
      return;
    }
    const updated = await this.api.patchStatus<KubernetesObject>(
      nodeResourcePath(this.nodeName), stringValue(node.metadata.resourceVersion), status, signal,
    );
    this.lastNodeStatusReportAt = Date.now();
    this.nodeStatusReportDelayMs = changed || firstReport
      ? this.nodeStatusReportIntervalMs * (Math.random() - 0.5)
      : 0;
    this.podRuntime.setNodeStatusAddresses(record(updated.status)?.addresses);
  }

  private async renewLease(signal: AbortSignal): Promise<void> {
    const now = new Date().toISOString();
    const path = leasePath(this.nodeName);
    const lease = {
      apiVersion: "coordination.k8s.io/v1",
      kind: "Lease",
      metadata: { name: this.nodeName, namespace: "kube-node-lease" },
      spec: {
        holderIdentity: this.nodeName,
        leaseDurationSeconds: this.leaseDurationSeconds,
        acquireTime: now,
        renewTime: now,
        leaseTransitions: 0,
      },
    };
    try {
      const current = await this.api.get<KubernetesObject>(path, signal);
      const spec = record(current.spec) ?? {};
      await this.api.patch(path, {
        metadata: { resourceVersion: current.metadata.resourceVersion },
        spec: {
          holderIdentity: this.nodeName,
          leaseDurationSeconds: this.leaseDurationSeconds,
          acquireTime: stringValue(spec.acquireTime) ?? now,
          renewTime: now,
          leaseTransitions: typeof spec.leaseTransitions === "number" ? spec.leaseTransitions : 0,
        },
      }, signal);
    } catch (error) {
      if (!(error instanceof KubernetesApiError) || error.statusCode !== 404) throw error;
      try {
        await this.api.create("/apis/coordination.k8s.io/v1/namespaces/kube-node-lease/leases", lease, signal);
      } catch (createError) {
        if (!(createError instanceof KubernetesApiError) || createError.statusCode !== 409) throw createError;
      }
    }
  }

  private async runPodWatch(signal: AbortSignal): Promise<void> {
    const fieldSelector = `spec.nodeName=${this.nodeName}`;
    let resourceVersion: string | undefined;
    let relist = true;
    let retryDelayMs = 250;
    while (!signal.aborted) {
      try {
        if (relist) {
          resourceVersion = await this.resyncAssignedPods(signal);
          relist = false;
        }
        if (resourceVersion === undefined) throw new Error("Assigned Pod list is missing its resource version");
        const query = { fieldSelector, resourceVersion };
        for await (const event of this.api.watch(podCollectionPath(), query, signal, { restartOnExpired: true })) {
          if (signal.aborted) return;
          retryDelayMs = 250;
          try {
            this.handlePodEvent(event, signal);
          } catch (error) {
            console.error("Pod event reconciliation failed; the watch will continue", error);
          }
        }
        if (!signal.aborted) throw new Error("Pod watch ended unexpectedly");
      } catch (error) {
        if (signal.aborted) return;
        relist = true;
        if (error instanceof KubernetesApiError && error.statusCode === 410) {
          retryDelayMs = 250;
          continue;
        }
        console.error("Pod watch failed; reconnecting", error);
        await waitForInterval(signal, retryDelayMs);
        retryDelayMs = Math.min(retryDelayMs * 2, 5_000);
      }
    }
  }

  private handlePodEvent(event: KubernetesWatchEvent, signal: AbortSignal): void {
    const object = event.object;
    if (!isKubernetesObject(object) || object.kind !== "Pod") return;
    const pod = object;
    if (isMirrorPod(pod)) return;
    if (event.type === "DELETED") {
      const uid = stringValue(pod.metadata.uid);
      if (uid !== undefined) {
        const gracePeriod = pod.metadata.deletionGracePeriodSeconds ?? record(pod.spec)?.terminationGracePeriodSeconds;
        if (this.pendingDeletedPods.has(uid)) return;
        this.pendingDeletedPods.set(uid, gracePeriod);
        this.trackPodWork(this.podRuntime.retirePod(uid, gracePeriod, signal).then(async () => {
          this.pendingDeletedPods.delete(uid);
          this.podVersions.delete(uid);
          if (this.resizePreemption) await this.retryDeferredResizes(signal);
        }), signal, "Pod runtime cleanup");
      }
      return;
    }
    if (event.type === "ADDED" || event.type === "MODIFIED") this.queueAssignedPod(pod, signal);
  }

  private reconcileAssignedPod(pod: KubernetesObject, signal: AbortSignal): Promise<void> {
    const uid = stringValue(pod.metadata.uid);
    const version = stringValue(pod.metadata.resourceVersion);
    if (uid !== undefined && version !== undefined && /^\d+$/.test(version)) {
      const current = BigInt(version);
      const previous = this.podVersions.get(uid);
      if (previous !== undefined && current < previous) return Promise.resolve();
      this.podVersions.set(uid, current);
    }
    return this.podRuntime.reconcile(pod, signal);
  }

  private queueAssignedPod(pod: KubernetesObject, signal: AbortSignal): void {
    this.trackPodWork(this.reconcileAssignedPod(pod, signal), signal, "Pod reconciliation");
  }

  private trackPodWork(work: Promise<void>, signal: AbortSignal, label: string): void {
    const task = work.catch((error: unknown) => {
      if (!signal.aborted) console.error(label + " failed and will retry", error);
    }).finally(() => this.podWork.delete(task));
    this.podWork.add(task);
  }

  private async retryDeferredResizes(signal: AbortSignal): Promise<void> {
    const query = new URLSearchParams({ fieldSelector: `spec.nodeName=${this.nodeName}` });
    const pods = await this.api.list<KubernetesObject>(podCollectionPath() + "?" + query.toString(), signal);
    const priority = (pod: KubernetesObject): number => {
      const value = record(pod.spec)?.priority;
      return typeof value === "number" ? value : 0;
    };
    for (const pod of pods.items.filter((item) => item.metadata.deletionTimestamp === undefined && podResizeDeferred(item))
      .sort((left, right) => priority(right) - priority(left))) {
      if (signal.aborted) return;
      try { await this.reconcileAssignedPod(pod, signal); }
      catch (error) { if (!signal.aborted) console.error("Deferred Pod resize retry failed", error); }
    }
  }

  private async runLeaseLoop(signal: AbortSignal): Promise<void> {
    await this.runPeriodic(signal, this.leaseRenewIntervalMs, "node Lease", async () => this.renewLease(signal));
  }

  private async runNodeStatusLoop(signal: AbortSignal): Promise<void> {
    await this.runPeriodic(signal, this.nodeStatusIntervalMs, "node status", async () => this.updateNodeStatus(signal));
  }

  private async runProbeLoop(signal: AbortSignal): Promise<void> {
    await this.runPeriodic(signal, 1_000, "container probe", async () => this.podRuntime.probeDue(signal));
  }

  private async runActiveDeadlineLoop(signal: AbortSignal): Promise<void> {
    await this.runPeriodic(signal, 1_000, "Pod active deadline", async () => this.podRuntime.enforceActiveDeadlines(signal));
  }

  private async runPodResyncLoop(signal: AbortSignal): Promise<void> {
    await this.runPeriodic(signal, this.podResyncIntervalMs, "assigned Pod resync", async () => {
      await this.resyncAssignedPods(signal);
    });
  }

  private async resyncAssignedPods(signal: AbortSignal): Promise<string> {
    if (this.assignedPodResync !== undefined) return this.assignedPodResync;
    const task = this.performAssignedPodResync(signal);
    this.assignedPodResync = task;
    try { return await task; }
    finally { if (this.assignedPodResync === task) this.assignedPodResync = undefined; }
  }

  private async performAssignedPodResync(signal: AbortSignal): Promise<string> {
    await this.podRuntime.refreshResourceHealth(signal);
    for (const [uid, gracePeriod] of this.pendingDeletedPods) {
      signal.throwIfAborted();
      // Not awaited: new Pods must not wait for the grace period of a deleted one.
      this.trackPodWork(this.podRuntime.retirePod(uid, gracePeriod, signal).then(() => {
        this.pendingDeletedPods.delete(uid);
        this.podVersions.delete(uid);
      }), signal, "Pod runtime cleanup retry");
    }
    const query = new URLSearchParams({ fieldSelector: `spec.nodeName=${this.nodeName}` });
    const snapshot = await this.api.list<KubernetesObject>(podCollectionPath() + "?" + query.toString(), signal);
    const version = stringValue(snapshot.metadata?.resourceVersion);
    if (version === undefined || version === "") throw new Error("Assigned Pod list is missing its resource version");
    const activePodUids = new Set<string>();
    for (const pod of snapshot.items) {
      if (isMirrorPod(pod)) continue;
      const uid = stringValue(pod.metadata.uid);
      if (uid !== undefined) activePodUids.add(uid);
    }
    for (const pod of this.staticPods.getPods()) {
      const uid = stringValue(pod.metadata.uid);
      if (uid !== undefined) activePodUids.add(uid);
    }
    for (const uid of this.pendingDeletedPods.keys()) activePodUids.add(uid);
    for (const uid of this.podVersions.keys()) if (!activePodUids.has(uid)) this.podVersions.delete(uid);
    await this.podRuntime.cleanupOrphanedPodSandboxes(activePodUids, signal);
    await this.podRuntime.pruneResourceAssignments(activePodUids);
    await this.draPlugins.reconcileActivePods(activePodUids, signal);
    await this.podRuntime.cleanupOrphanedPodVolumes(activePodUids, signal);
    try { await this.podRuntime.cleanupOrphanedPodLogs(activePodUids, signal); }
    catch (error) { if (!signal.aborted) console.error("Pod log cleanup failed", error); }
    for (const pod of [...snapshot.items].sort(comparePodAdmissionOrder)) {
      if (isMirrorPod(pod) || signal.aborted) continue;
      this.queueAssignedPod(pod, signal);
    }
    signal.throwIfAborted();
    return version;
  }

  private async runCsiVolumeReportLoop(signal: AbortSignal): Promise<void> {
    await this.runPeriodic(signal, 60_000, "CSI volume reports", async () => {
      const query = new URLSearchParams({ fieldSelector: `spec.nodeName=${this.nodeName}` });
      const snapshot = await this.api.list<KubernetesObject>(podCollectionPath() + "?" + query.toString(), signal);
      const pods = snapshot.items.filter((pod) => !isMirrorPod(pod)).concat(this.staticPods.getPods());
      await this.podRuntime.refreshCsiVolumeReports(pods, signal);
    });
  }

  private async runStorageLimitLoop(signal: AbortSignal): Promise<void> {
    await this.runPeriodic(signal, this.storageCheckIntervalMs, "local storage and node pressure", async () => {
      const query = new URLSearchParams({ fieldSelector: `spec.nodeName=${this.nodeName}` });
      const snapshot = await this.api.list<KubernetesObject>(podCollectionPath() + "?" + query.toString(), signal);
      const localPods = snapshot.items.filter((pod) => !isMirrorPod(pod)).concat(this.staticPods.getPods());
      let pressure = await this.resourcePressure(signal);
      const usageByPodUid = await this.podRuntime.enforceLocalStorageLimits(localPods, signal);
      const imageFilesystemPressure = pressure.imageFs !== undefined &&
        (pressure.imageFs.availableBytesPressure || pressure.imageFs.freeInodesPressure);
      if (imageFilesystemPressure) {
        try {
          await this.imageGarbageCollector.collectIfNeeded(snapshot.items, pressure.imageFs, signal);
          pressure = await this.resourcePressure(signal);
        } catch (error) {
          console.error("image garbage collection before pressure eviction failed", error);
        }
      }
      if (pressure.evictionResource !== undefined) {
        const processCounts = pressure.evictionResource === "pid"
          ? await this.processCountsByPodUid(localPods, signal)
          : new Map<string, number>();
        await this.podRuntime.evictForNodePressure(
          localPods,
          pressure.evictionResource,
          usageByPodUid,
          processCounts,
          signal,
        );
      }
    });
  }

  private async runImageGarbageCollectionLoop(signal: AbortSignal): Promise<void> {
    await this.runPeriodic(signal, 5 * 60_000, "image garbage collection", async () => {
      const query = new URLSearchParams({ fieldSelector: `spec.nodeName=${this.nodeName}` });
      const snapshot = await this.api.list<KubernetesObject>(podCollectionPath() + "?" + query.toString(), signal);
      const pressure = await this.resourcePressure(signal);
      try {
        await this.imageGarbageCollector.collectIfNeeded(snapshot.items, pressure.imageFs, signal);
      } catch (error) {
        console.error("image garbage collection failed", error);
      }
    });
  }

  private async runContainerLogRotationLoop(signal: AbortSignal): Promise<void> {
    await this.runPeriodic(signal, 10_000, "container log rotation", async () => {
      try { await this.podRuntime.rotatePodContainerLogs(this.containerLogMaxSizeBytes, this.containerLogMaxFiles, signal); }
      catch (error) { if (!signal.aborted) console.error("Container log rotation failed", error); }
    });
  }

  private async runPeriodic(
    signal: AbortSignal,
    intervalMs: number,
    label: string,
    action: () => Promise<void>,
  ): Promise<void> {
    while (!signal.aborted) {
      let delayMs = intervalMs;
      try {
        await action();
      } catch (error) {
        if (signal.aborted) return;
        // Never fatal: the container runtime and the API server both come back after a restart.
        console.error(`node ${label} update failed`, error);
        delayMs = Math.min(intervalMs, 30_000);
      }
      await waitForInterval(signal, delayMs);
    }
  }

  private positiveInteger(value: number, label: string): number {
    if (!Number.isSafeInteger(value) || value <= 0) throw new Error(`node ${label} must be a positive integer`);
    return value;
  }

  private async bootstrapNode(signal: AbortSignal): Promise<void> {
    let retryDelayMs = 1_000;
    while (!signal.aborted) {
      try {
        await this.ensureNode(signal);
        await this.updateNodeStatus(signal);
        await this.renewLease(signal);
        return;
      } catch (error) {
        if (!this.isRetryable(error)) throw error;
        console.error("node registration will retry", error);
        await waitForInterval(signal, retryDelayMs);
        retryDelayMs = Math.min(retryDelayMs * 2, 30_000);
      }
    }
  }

  private isRetryable(error: unknown): boolean {
    if (error instanceof KubernetesApiError) return error.statusCode === 409 || error.statusCode === 429 || error.statusCode >= 500;
    return error instanceof TypeError || error instanceof DOMException;
  }

  private async resourcePressure(signal?: AbortSignal): Promise<NodeResourcePressure> {
    const memoryStats = readNodeMemoryStats(this.hugepageAwareEviction);
    const memoryAvailableBytes = memoryStats.availableBytes;
    const memoryThreshold = this.evictionHard["memory.available"];
    const nodeMemoryPressure = memoryThreshold !== undefined && thresholdReached(
      memoryAvailableBytes, memoryAvailableBytes + memoryStats.workingSetBytes, memoryThreshold, "memory",
    );
    const podMemory = this.enforcePodAllocatable && memoryThreshold !== undefined ? (await this.podCgroups?.podStats())?.memory : undefined;
    const podMemoryPressure = podMemory !== undefined && memoryThreshold !== undefined && thresholdReached(
      podMemory.availableBytes, podMemory.availableBytes + podMemory.workingSetBytes, memoryThreshold, "memory",
    );
    const memoryPressure = nodeMemoryPressure || podMemoryPressure;
    const memory: NodeResourcePressure["memory"] = {
      status: memoryPressure ? "True" : "False",
      reason: memoryPressure ? "KubeletHasInsufficientMemory" : "KubeletHasSufficientMemory",
      message: memoryPressure
        ? `${podMemoryPressure ? "Allocatable Pod memory" : "Node available memory"} is below ${memoryThreshold}`
        : "Node has sufficient available memory",
      active: memoryPressure,
      availableBytes: memoryAvailableBytes,
    };

    const readFilesystem = async (
      mountpoint: string,
      availableSignal: string,
      inodeSignal: string,
    ): Promise<FilesystemPressure> => {
      const filesystem = await statfs(mountpoint, { bigint: true });
      const availableBytes = filesystem.bavail * filesystem.bsize;
      const capacityBytes = filesystem.blocks * filesystem.bsize;
      const freeInodes = filesystem.ffree;
      const totalInodes = filesystem.files;
      const availableThreshold = this.evictionHard[availableSignal];
      const inodeThreshold = this.evictionHard[inodeSignal];
      return {
        mountpoint,
        availableBytes,
        capacityBytes,
        freeInodes,
        totalInodes,
        availableBytesPressure: availableThreshold !== undefined && thresholdReached(
          availableBytes, capacityBytes, availableThreshold, "ephemeral-storage",
        ),
        freeInodesPressure: inodeThreshold !== undefined && thresholdReached(
          freeInodes, totalInodes, inodeThreshold, "ephemeral-storage",
        ),
      };
    };

    let nodeFs: FilesystemPressure | undefined;
    try {
      nodeFs = await readFilesystem("/", "nodefs.available", "nodefs.inodesFree");
    } catch {
      // Leave filesystem pressure unknown when filesystem statistics are unavailable.
    }

    let imageFs: FilesystemPressure | undefined;
    let containerFs: FilesystemPressure | undefined;
    if (!signal?.aborted) {
      try {
        const runtimeFilesystems = await this.cri.imageFsInfo({}, { signal });
        const imageMount = stringValue(record(records(runtimeFilesystems.image_filesystems)[0]?.fs_id)?.mountpoint);
        const containerMount = stringValue(record(records(runtimeFilesystems.container_filesystems)[0]?.fs_id)?.mountpoint);
        if (imageMount !== undefined && imageMount !== "") {
          imageFs = await readFilesystem(imageMount, "imagefs.available", "imagefs.inodesFree");
        }
        if (containerMount !== undefined && containerMount !== "" && containerMount !== imageMount) {
          containerFs = await readFilesystem(containerMount, "imagefs.available", "imagefs.inodesFree");
        }
      } catch {
        // The node filesystem remains available as a pressure signal when runtime filesystem data is unavailable.
      }
    }

    const nodeFsPressure = nodeFs !== undefined && (nodeFs.availableBytesPressure || nodeFs.freeInodesPressure);
    const imageFsPressure = [imageFs, containerFs].some((filesystem) => filesystem !== undefined &&
      (filesystem.availableBytesPressure || filesystem.freeInodesPressure));
    const anyFilesystem = nodeFs !== undefined || imageFs !== undefined || containerFs !== undefined;
    const diskPressure = nodeFsPressure || imageFsPressure;
    const disk: PressureCondition = {
      status: diskPressure ? "True" : anyFilesystem ? "False" : "Unknown",
      reason: diskPressure ? "KubeletHasDiskPressure" : anyFilesystem ? "KubeletHasNoDiskPressure" : "NodeDiskPressureCheckUnavailable",
      message: nodeFsPressure
        ? "Node filesystem available bytes or inodes are below the eviction threshold"
        : imageFsPressure
          ? "Image or container filesystem available bytes or inodes are below the eviction threshold"
          : anyFilesystem ? "Node filesystems have sufficient available bytes and inodes" : "Disk availability could not be read",
      active: diskPressure,
    };

    let pid: PressureCondition = {
      status: "False",
      reason: "KubeletHasSufficientPID",
      message: "No PID eviction threshold is configured",
      active: false,
    };
    const pidThreshold = this.evictionHard["pid.available"];
    if (pidThreshold !== undefined && platform() === "linux") {
      const maximumProcesses = Number(readSystemFile("/proc/sys/kernel/pid_max"));
      if (Number.isSafeInteger(maximumProcesses) && maximumProcesses > 0) {
        try {
          const processCount = (await readdir("/proc")).filter((entry) => /^\d+$/.test(entry)).length;
          const availableProcesses = Math.max(0, maximumProcesses - processCount);
          const pidPressure = thresholdReached(BigInt(availableProcesses), BigInt(maximumProcesses), pidThreshold, "pods");
          pid = {
            status: pidPressure ? "True" : "False",
            reason: pidPressure ? "KubeletHasPIDPressure" : "KubeletHasSufficientPID",
            message: pidPressure ? `Available process IDs are below ${pidThreshold}` : "Node has sufficient process capacity",
            active: pidPressure,
          };
        } catch {
          pid = {
            status: "Unknown",
            reason: "NodePIDPressureCheckUnavailable",
            message: "Process capacity could not be read",
            active: false,
          };
        }
      } else {
        pid = {
          status: "Unknown",
          reason: "NodePIDPressureCheckUnavailable",
          message: "The kernel process limit could not be read",
          active: false,
        };
      }
    }

    const evictionResource: NodePressureResource | undefined = memory.active
      ? "memory"
      : nodeFsPressure ? "nodefs"
        : imageFsPressure ? "imagefs"
          : pid.active ? "pid" : undefined;
    return {
      memory,
      disk,
      pid,
      ...(nodeFs === undefined ? {} : { nodeFs }),
      ...(imageFs === undefined ? {} : { imageFs }),
      ...(containerFs === undefined ? {} : { containerFs }),
      ...(evictionResource === undefined ? {} : { evictionResource }),
    };
  }

  private async nodeStatsSummary(resourceMetricsOnly = false): Promise<JsonRecord> {
    const summary = await this.podRuntime.nodeStatsSummary(this.nodeStartTime, resourceMetricsOnly);
    const node = record(summary.node) ?? {};
    const now = new Date().toISOString();

    const cpuTimes = cpus().map(({ times }) => times.user + times.nice + times.sys + times.irq);
    if (cpuTimes.length > 0) {
      const usageCoreNanoSeconds = BigInt(Math.round(cpuTimes.reduce((sum, value) => sum + value, 0) * 1_000_000));
      const observedAt = Date.now();
      const previous = this.lastNodeCpuSample;
      const usageNanoCores = previous === undefined || observedAt <= previous.observedAt ||
        usageCoreNanoSeconds < previous.usageCoreNanoSeconds
        ? undefined
        : (usageCoreNanoSeconds - previous.usageCoreNanoSeconds) * 1_000n / BigInt(observedAt - previous.observedAt);
      this.lastNodeCpuSample = { observedAt, usageCoreNanoSeconds };
      node.cpu = {
        time: now,
        usageCoreNanoSeconds,
        ...(usageNanoCores === undefined ? {} : { usageNanoCores }),
      };
    }

    const memory = readNodeMemoryStats(this.hugepageAwareEviction);
    if (memory.capacityBytes > 0n) {
      node.memory = {
        time: now,
        availableBytes: memory.availableBytes,
        capacityBytes: memory.capacityBytes,
        usageBytes: memory.usageBytes,
        workingSetBytes: memory.workingSetBytes,
      };
    }
    if (memory.swap !== undefined) {
      node.swap = { time: now, swapAvailableBytes: memory.swap.availableBytes, swapUsageBytes: memory.swap.usageBytes };
    }
    if (resourceMetricsOnly) return { ...summary, node };
    const podCgroupStats = await this.podCgroups?.podStats();
    if (podCgroupStats !== undefined) {
      node.systemContainers = [
        ...records(node.systemContainers).filter((container) => container.name !== "pods"),
        { name: "pods", ...podCgroupStats },
      ];
    }

    const toFsStats = async (mountpoint: string, reported: unknown = undefined): Promise<JsonRecord | undefined> => {
      try {
        const filesystem = await statfs(mountpoint, { bigint: true });
        const capacityBytes = filesystem.blocks * filesystem.bsize;
        const availableBytes = filesystem.bavail * filesystem.bsize;
        const inodes = filesystem.files;
        const inodesFree = filesystem.ffree;
        const reportedStats = record(reported) ?? {};
        const readUint64 = (value: unknown): bigint | undefined => {
          const parsed = record(value)?.value;
          if (typeof parsed !== "string" && typeof parsed !== "number" && typeof parsed !== "bigint") return undefined;
          try {
            const result = BigInt(parsed);
            return result >= 0n ? result : undefined;
          } catch {
            return undefined;
          }
        };
        const usedBytes = readUint64(reportedStats.used_bytes) ?? capacityBytes - filesystem.bfree * filesystem.bsize;
        const reportedInodesUsed = readUint64(reportedStats.inodes_used);
        return {
          time: now,
          availableBytes,
          capacityBytes,
          usedBytes,
          inodesFree,
          inodes,
          inodesUsed: reportedInodesUsed ?? (inodes >= inodesFree ? inodes - inodesFree : 0n),
        };
      } catch {
        return undefined;
      }
    };

    const rootFs = await toFsStats("/");
    if (rootFs !== undefined) node.fs = rootFs;
    try {
      const imageFsInfo = await this.cri.imageFsInfo({});
      const imageFs = records(imageFsInfo.image_filesystems)[0];
      const containerFs = records(imageFsInfo.container_filesystems)[0];
      const imageMountpoint = stringValue(record(imageFs?.fs_id)?.mountpoint);
      const containerMountpoint = stringValue(record(containerFs?.fs_id)?.mountpoint);
      const imageStats = imageMountpoint === undefined ? undefined : await toFsStats(imageMountpoint, imageFs);
      const containerStats = containerMountpoint === undefined ? undefined : await toFsStats(containerMountpoint, containerFs);
      const runtime = {
        ...(imageStats === undefined ? {} : { imageFs: imageStats }),
        ...(containerStats === undefined ? {} : { containerFs: containerStats }),
      };
      if (Object.keys(runtime).length > 0) node.runtime = runtime;
    } catch {}

    return { ...summary, node };
  }

  private async processCountsByPodUid(pods: KubernetesObject[], signal: AbortSignal): Promise<Map<string, number>> {
    const podUids = new Set(pods.map((pod) => stringValue(pod.metadata.uid)).filter((uid): uid is string => uid !== undefined));
    const uidByCompactId = new Map([...podUids].map((uid) => [uid.replace(/[-_]/g, "").toLowerCase(), uid]));
    const processCounts = new Map([...podUids].map((uid) => [uid, 0]));
    let processIds: string[];
    try {
      processIds = (await readdir("/proc")).filter((entry) => /^\d+$/.test(entry));
    } catch {
      return processCounts;
    }
    for (let offset = 0; offset < processIds.length; offset += 64) {
      if (signal.aborted) return processCounts;
      const batch = processIds.slice(offset, offset + 64);
      const results = await Promise.all(batch.map(async (processId) => {
        try {
          const cgroups = await readFile(`/proc/${processId}/cgroup`, "utf8");
          const match = /pod([a-fA-F0-9_-]{32,36})(?=[./:-]|$)/.exec(cgroups);
          if (match?.[1] === undefined) return undefined;
          return uidByCompactId.get(match[1].replace(/[-_]/g, "").toLowerCase());
        } catch {
          return undefined;
        }
      }));
      for (const uid of results) {
        if (uid !== undefined) processCounts.set(uid, (processCounts.get(uid) ?? 0) + 1);
      }
    }
    return processCounts;
  }
}
