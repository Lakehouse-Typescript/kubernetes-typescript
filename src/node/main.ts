import { NodeAgent } from "./node-agent.js";
import type { DnsPodMode } from "./cluster-dns-server.js";
import type { DnsForwardPolicy } from "./dns-upstream-pool.js";
import type { NetworkPolicyMode } from "./nftables-network-policy.js";
import { parseShutdownPriorities } from "./graceful-node-shutdown.js";
import { readNodeKubeletConfiguration } from "./node-allocatable.js";
import { parseCgroupDriver } from "./node-cgroups.js";
import { installStructuredLogging } from "../observability/structured-logger.js";
import { parseFeatureGates, resolveFeatureGates } from "../config/feature-gates.js";

installStructuredLogging();

function readPositiveInteger(value: string | undefined, name: string): number | undefined {
  if (value === undefined || value === "") return undefined;
  const parsed = Number(value);
  if (!Number.isSafeInteger(parsed) || parsed <= 0) throw new Error(name + " must be a positive integer");
  return parsed;
}

function readNonNegativeInteger(value: string | undefined, name: string): number | undefined {
  if (value === undefined || value === "") return undefined;
  const parsed = Number(value);
  if (!Number.isSafeInteger(parsed) || parsed < 0) throw new Error(name + " must be a non-negative integer");
  return parsed;
}

function readNodeStatusMaxImages(value: string | undefined): number | undefined {
  if (value === undefined || value === "") return undefined;
  const parsed = Number(value);
  if (!Number.isSafeInteger(parsed) || parsed < -1) throw new Error("KUBERNETES_NODE_STATUS_MAX_IMAGES must be -1 or greater");
  return parsed;
}

function readPercent(value: string | undefined, name: string): number | undefined {
  if (value === undefined || value === "") return undefined;
  const parsed = Number(value);
  if (!Number.isSafeInteger(parsed) || parsed < 0 || parsed > 100) {
    throw new Error(name + " must be an integer between 0 and 100");
  }
  return parsed;
}

function readBoolean(value: string | undefined, name: string): boolean | undefined {
  if (value === undefined || value === "") return undefined;
  if (value === "true") return true;
  if (value === "false") return false;
  throw new Error(`${name} must be true or false`);
}

function readDnsPodMode(value: string | undefined): DnsPodMode | undefined {
  if (value === undefined || value === "") return undefined;
  if (value === "disabled" || value === "verified" || value === "insecure") return value;
  throw new Error("KUBERNETES_NODE_DNS_POD_MODE must be disabled, verified or insecure");
}

function readDnsForwardPolicy(value: string | undefined): DnsForwardPolicy | undefined {
  if (value === undefined || value === "") return undefined;
  if (value === "random" || value === "round_robin" || value === "sequential") return value;
  throw new Error("KUBERNETES_NODE_DNS_FORWARD_POLICY must be random, round_robin or sequential");
}

function readNetworkPolicyMode(value: string | undefined): NetworkPolicyMode | undefined {
  if (value === undefined || value === "") return undefined;
  if (value === "iptables" || value === "nftables") return value;
  throw new Error("KUBERNETES_NETWORK_POLICY_MODE must be iptables or nftables");
}

function readEvictionHard(value: string | undefined): Record<string, string> | undefined {
  if (value === undefined || value.trim() === "") return undefined;
  let parsed: unknown;
  try {
    parsed = JSON.parse(value);
  } catch {
    throw new Error("KUBERNETES_NODE_EVICTION_HARD must be a JSON object with string thresholds");
  }
  if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) {
    throw new Error("KUBERNETES_NODE_EVICTION_HARD must be a JSON object with string thresholds");
  }
  const result: Record<string, string> = {};
  for (const [signal, threshold] of Object.entries(parsed)) {
    if (typeof threshold !== "string") throw new Error(`KUBERNETES_NODE_EVICTION_HARD.${signal} must be a string`);
    result[signal] = threshold;
  }
  return result;
}

function readStringHeaders(value: string | undefined): Record<string, string> | undefined {
  if (value === undefined || value.trim() === "") return undefined;
  let parsed: unknown;
  try {
    parsed = JSON.parse(value);
  } catch {
    throw new Error("KUBERNETES_NODE_STATIC_POD_URL_HEADERS must be a JSON object with string values");
  }
  if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) {
    throw new Error("KUBERNETES_NODE_STATIC_POD_URL_HEADERS must be a JSON object with string values");
  }
  const result: Record<string, string> = {};
  for (const [name, header] of Object.entries(parsed)) {
    if (typeof header !== "string") throw new Error(`KUBERNETES_NODE_STATIC_POD_URL_HEADERS.${name} must be a string`);
    result[name] = header;
  }
  return result;
}

const apiToken = process.env.KUBERNETES_NODE_API_TOKEN ?? process.env.KUBERNETES_API_TOKEN;
const featureGates = resolveFeatureGates(parseFeatureGates(process.env.KUBERNETES_FEATURE_GATES),
  process.env.KUBERNETES_FEATURE_GATE_VERSION || "1.37");
const nodeConfiguration = readNodeKubeletConfiguration(process.env.KUBERNETES_NODE_CONFIG_FILE);
if (featureGates.MemoryQoS !== true) {
  if (nodeConfiguration.memoryReservationPolicy === "TieredReservation") {
    throw new Error("TieredReservation requires the MemoryQoS feature gate");
  }
  if (nodeConfiguration.memoryThrottlingFactor !== undefined && nodeConfiguration.memoryThrottlingFactor !== 0.9) {
    throw new Error("memoryThrottlingFactor requires the MemoryQoS feature gate");
  }
}
const evictionHardOverride = readEvictionHard(process.env.KUBERNETES_NODE_EVICTION_HARD);
if (apiToken === undefined || apiToken.trim() === "") {
  throw new Error("KUBERNETES_NODE_API_TOKEN must provide a bearer token for the API server");
}

const agent = new NodeAgent({
  memoryQoS: {
    enabled: featureGates.MemoryQoS === true,
    reservationPolicy: nodeConfiguration.memoryReservationPolicy ?? "None",
    throttlingFactor: featureGates.MemoryQoS === true ? nodeConfiguration.memoryThrottlingFactor : undefined,
  },
  clusterTrustBundleProjection: featureGates.ClusterTrustBundleProjection === true,
  podCertificateRequest: featureGates.PodCertificateRequest === true,
  containerStopSignals: featureGates.ContainerStopSignals === true,
  grpcContainerProbeTLS: featureGates.GRPCContainerProbeTLS === true,
  h2cContainerProbe: featureGates.H2CContainerProbe === true,
  nodeName: process.env.KUBERNETES_NODE_NAME,
  nodeIps: process.env.KUBERNETES_NODE_IPS?.split(",").map((address) => address.trim()),
  apiEndpoint: process.env.KUBERNETES_API_SERVER ?? "http://127.0.0.1:6443",
  apiToken,
  networkApiToken: process.env.KUBERNETES_NODE_NETWORK_API_TOKEN,
  runtimeEndpoint: process.env.KUBERNETES_RUNTIME_ENDPOINT,
  imageEndpoint: process.env.KUBERNETES_IMAGE_ENDPOINT,
  maxPods: readPositiveInteger(process.env.KUBERNETES_NODE_MAX_PODS, "KUBERNETES_NODE_MAX_PODS") ?? nodeConfiguration.maxPods,
  userNamespaces: nodeConfiguration.userNamespaces,
  allowedUnsafeSysctls: nodeConfiguration.allowedUnsafeSysctls,
  userNamespacesSupport: featureGates.UserNamespacesSupport === true,
  userNamespacesHostNetworkSupport: featureGates.UserNamespacesHostNetworkSupport === true,
  systemReserved: nodeConfiguration.systemReserved,
  kubeReserved: nodeConfiguration.kubeReserved,
  cpuManager: {
    ...nodeConfiguration.cpuManager,
    alphaOptions: featureGates.CPUManagerPolicyAlphaOptions === true,
    betaOptions: featureGates.CPUManagerPolicyBetaOptions === true,
    podLevelResourceManagers: featureGates.PodLevelResourceManagers === true,
    disableQuotaWithExclusiveCpus: featureGates.DisableCPUQuotaWithExclusiveCPUs === true,
  },
  topologyManager: nodeConfiguration.topologyManager,
  memoryManager: {
    ...nodeConfiguration.memoryManager,
    podLevelResourceManagers: featureGates.PodLevelResourceManagers === true,
  },
  failSwapOn: nodeConfiguration.failSwapOn,
  memorySwap: nodeConfiguration.memorySwap,
  cgroupDriver: parseCgroupDriver(process.env.KUBERNETES_NODE_CGROUP_DRIVER, "KUBERNETES_NODE_CGROUP_DRIVER") ?? nodeConfiguration.cgroupDriver,
  enforcePodAllocatable: nodeConfiguration.enforcePodAllocatable,
  podPidsLimit: nodeConfiguration.podPidsLimit,
  hostCgroupReservations: nodeConfiguration.hostCgroupReservations,
  nodeStatusMaxImages: readNodeStatusMaxImages(process.env.KUBERNETES_NODE_STATUS_MAX_IMAGES),
  leaseDurationSeconds: readPositiveInteger(process.env.KUBERNETES_NODE_LEASE_DURATION_SECONDS, "KUBERNETES_NODE_LEASE_DURATION_SECONDS") ??
    nodeConfiguration.nodeLeaseDurationSeconds,
  leaseRenewIntervalMs: readPositiveInteger(process.env.KUBERNETES_NODE_LEASE_RENEW_INTERVAL_MS, "KUBERNETES_NODE_LEASE_RENEW_INTERVAL_MS"),
  nodeStatusIntervalMs: readPositiveInteger(process.env.KUBERNETES_NODE_STATUS_INTERVAL_MS, "KUBERNETES_NODE_STATUS_INTERVAL_MS") ??
    nodeConfiguration.nodeStatusUpdateFrequencyMs,
  nodeStatusReportIntervalMs: readPositiveInteger(process.env.KUBERNETES_NODE_STATUS_REPORT_INTERVAL_MS, "KUBERNETES_NODE_STATUS_REPORT_INTERVAL_MS") ??
    nodeConfiguration.nodeStatusReportFrequencyMs,
  gracefulNodeShutdown: {
    enabled: featureGates.GracefulNodeShutdown === true,
    priorityEnabled: featureGates.GracefulNodeShutdownBasedOnPodPriority === true,
    gracePeriodSeconds: readNonNegativeInteger(process.env.KUBERNETES_NODE_SHUTDOWN_GRACE_PERIOD_SECONDS, "KUBERNETES_NODE_SHUTDOWN_GRACE_PERIOD_SECONDS"),
    criticalPodsGracePeriodSeconds: readNonNegativeInteger(process.env.KUBERNETES_NODE_SHUTDOWN_CRITICAL_PODS_SECONDS, "KUBERNETES_NODE_SHUTDOWN_CRITICAL_PODS_SECONDS"),
    gracePeriodByPriority: parseShutdownPriorities(process.env.KUBERNETES_NODE_SHUTDOWN_GRACE_PERIOD_BY_PRIORITY),
  },
  podResyncIntervalMs: readPositiveInteger(process.env.KUBERNETES_NODE_POD_RESYNC_INTERVAL_MS, "KUBERNETES_NODE_POD_RESYNC_INTERVAL_MS") ??
    nodeConfiguration.syncFrequencyMs,
  storageCheckIntervalMs: readPositiveInteger(process.env.KUBERNETES_NODE_STORAGE_CHECK_INTERVAL_MS, "KUBERNETES_NODE_STORAGE_CHECK_INTERVAL_MS"),
  evictionHard: evictionHardOverride ?? nodeConfiguration.evictionHard,
  mergeDefaultEvictionSettings: evictionHardOverride !== undefined || nodeConfiguration.mergeDefaultEvictionSettings === true,
  imageGCHighThresholdPercent: readPercent(process.env.KUBERNETES_NODE_IMAGE_GC_HIGH_THRESHOLD_PERCENT, "KUBERNETES_NODE_IMAGE_GC_HIGH_THRESHOLD_PERCENT"),
  imageGCLowThresholdPercent: readPercent(process.env.KUBERNETES_NODE_IMAGE_GC_LOW_THRESHOLD_PERCENT, "KUBERNETES_NODE_IMAGE_GC_LOW_THRESHOLD_PERCENT"),
  imageMinimumGCAgeMs: readNonNegativeInteger(process.env.KUBERNETES_NODE_IMAGE_GC_MINIMUM_AGE_MS, "KUBERNETES_NODE_IMAGE_GC_MINIMUM_AGE_MS"),
  imageMaximumGCAgeMs: readNonNegativeInteger(process.env.KUBERNETES_NODE_IMAGE_GC_MAXIMUM_AGE_MS, "KUBERNETES_NODE_IMAGE_GC_MAXIMUM_AGE_MS"),
  requestTimeoutMs: readPositiveInteger(process.env.KUBERNETES_NODE_REQUEST_TIMEOUT_MS, "KUBERNETES_NODE_REQUEST_TIMEOUT_MS"),
  runtimeRequestTimeoutMs: readPositiveInteger(process.env.KUBERNETES_NODE_RUNTIME_REQUEST_TIMEOUT_MS, "KUBERNETES_NODE_RUNTIME_REQUEST_TIMEOUT_MS") ?? nodeConfiguration.runtimeRequestTimeoutMs,
  podDataDirectory: process.env.KUBERNETES_NODE_POD_DATA_DIRECTORY,
  seccompProfileDirectory: process.env.KUBERNETES_NODE_SECCOMP_PROFILE_DIRECTORY,
  seccompDefault: readBoolean(process.env.KUBERNETES_NODE_SECCOMP_DEFAULT, "KUBERNETES_NODE_SECCOMP_DEFAULT"),
  csiPluginRegistrationDirectory: process.env.KUBERNETES_NODE_CSI_PLUGIN_REGISTRATION_DIRECTORY,
  devicePluginDirectory: process.env.KUBERNETES_NODE_DEVICE_PLUGIN_DIRECTORY,
  podResourcesDirectory: process.env.KUBERNETES_NODE_POD_RESOURCES_DIRECTORY,
  podResources: {
    listActivePods: featureGates.KubeletPodResourcesListUseActivePods !== false,
    getEnabled: featureGates.KubeletPodResourcesGet !== false,
    dynamicResources: featureGates.KubeletPodResourcesDynamicResources !== false,
  },
  resourceHealth: {
    enabled: featureGates.ResourceHealthStatus === true,
    message: featureGates.ResourceHealthStatusMessage === true,
  },
  imageCredentialProviderConfigFile: process.env.KUBERNETES_NODE_IMAGE_CREDENTIAL_PROVIDER_CONFIG_FILE,
  imageCredentialProviderBinDir: process.env.KUBERNETES_NODE_IMAGE_CREDENTIAL_PROVIDER_BIN_DIR,
  ensureSecretPulledImages: featureGates.KubeletEnsureSecretPulledImages === true,
  imageVolumeWithDigest: featureGates.ImageVolumeWithDigest === true,
  runtimeClassInImage: featureGates.RuntimeClassInImageCriApi === true,
  imagePullCredentialsVerificationPolicy: process.env.KUBERNETES_NODE_IMAGE_PULL_CREDENTIALS_VERIFICATION_POLICY,
  imagePullPreloadedImagesAllowList: process.env.KUBERNETES_NODE_IMAGE_PULL_PRELOADED_IMAGES_ALLOW_LIST
    ?.split(",").map((value) => value.trim()),
  imagePullOptions: {
    serialize: readBoolean(process.env.KUBERNETES_NODE_SERIALIZE_IMAGE_PULLS, "KUBERNETES_NODE_SERIALIZE_IMAGE_PULLS"),
    maxParallel: readPositiveInteger(process.env.KUBERNETES_NODE_MAX_PARALLEL_IMAGE_PULLS, "KUBERNETES_NODE_MAX_PARALLEL_IMAGE_PULLS"),
    qps: readNonNegativeInteger(process.env.KUBERNETES_NODE_REGISTRY_PULL_QPS, "KUBERNETES_NODE_REGISTRY_PULL_QPS"),
    burst: readNonNegativeInteger(process.env.KUBERNETES_NODE_REGISTRY_BURST, "KUBERNETES_NODE_REGISTRY_BURST"),
  },
  staticPodPath: process.env.KUBERNETES_NODE_STATIC_POD_PATH,
  staticPodURL: process.env.KUBERNETES_NODE_STATIC_POD_URL,
  staticPodURLHeaders: readStringHeaders(process.env.KUBERNETES_NODE_STATIC_POD_URL_HEADERS),
  staticPodSyncIntervalMs: readPositiveInteger(process.env.KUBERNETES_NODE_STATIC_POD_SYNC_INTERVAL_MS, "KUBERNETES_NODE_STATIC_POD_SYNC_INTERVAL_MS"),
  csiVolumeHealthEnabled: readBoolean(process.env.KUBERNETES_NODE_CSI_VOLUME_HEALTH, "KUBERNETES_NODE_CSI_VOLUME_HEALTH"),
  podLevelResizeEnabled: readBoolean(process.env.KUBERNETES_NODE_POD_LEVEL_RESIZE, "KUBERNETES_NODE_POD_LEVEL_RESIZE"),
  resizePreemption: featureGates.InPlacePodVerticalScalingSchedulerPreemption === true,
  podLevelResources: featureGates.PodLevelResources === true,
  fixPodLevelQosClass: featureGates.PodLevelResourcesFixKubeletQOSClass === true,
  atomicWriteVolumeUserFields: featureGates.AtomicWriteVolumeUserFields === true,
  volumeBindMountOptions: featureGates.VolumeBindMountOptions === true,
  emptyDirVolumeMode: featureGates.EmptyDirVolumeMode === true,
  envFiles: featureGates.EnvFiles === true,
  hugepageAwareEviction: featureGates.HugepageAwareEviction === true,
  podLogsDirectory: process.env.KUBERNETES_NODE_POD_LOGS_DIRECTORY,
  systemLogDirectory: process.env.KUBERNETES_NODE_SYSTEM_LOGS_DIRECTORY,
  enableSystemLogHandler: nodeConfiguration.enableSystemLogHandler,
  enableDebuggingHandlers: nodeConfiguration.enableDebuggingHandlers,
  containerLogMaxSizeBytes: readPositiveInteger(process.env.KUBERNETES_NODE_CONTAINER_LOG_MAX_SIZE_BYTES, "KUBERNETES_NODE_CONTAINER_LOG_MAX_SIZE_BYTES"),
  containerLogMaxFiles: readPositiveInteger(process.env.KUBERNETES_NODE_CONTAINER_LOG_MAX_FILES, "KUBERNETES_NODE_CONTAINER_LOG_MAX_FILES"),
  statsAddress: process.env.KUBERNETES_NODE_STATS_ADDRESS,
  statsPort: readPositiveInteger(process.env.KUBERNETES_NODE_STATS_PORT, "KUBERNETES_NODE_STATS_PORT"),
  statsTlsCertificateFile: process.env.KUBERNETES_NODE_STATS_TLS_CERT_FILE,
  statsTlsKeyFile: process.env.KUBERNETES_NODE_STATS_TLS_KEY_FILE,
  statsTlsReloadIntervalMs: readPositiveInteger(process.env.KUBERNETES_NODE_TLS_RELOAD_INTERVAL_MS, "KUBERNETES_NODE_TLS_RELOAD_INTERVAL_MS"),
  statsBearerToken: process.env.KUBERNETES_NODE_STATS_BEARER_TOKEN,
  clusterDomain: process.env.KUBERNETES_CLUSTER_DOMAIN ?? nodeConfiguration.clusterDomain,
  clusterDns: process.env.KUBERNETES_NODE_CLUSTER_DNS === undefined ? nodeConfiguration.clusterDns :
    process.env.KUBERNETES_NODE_CLUSTER_DNS.split(",").map((address) => address.trim()).filter(Boolean),
  bundledDns: readBoolean(process.env.KUBERNETES_NODE_BUNDLED_DNS, "KUBERNETES_NODE_BUNDLED_DNS"),
  resolvConf: process.env.KUBERNETES_NODE_RESOLV_CONF ?? nodeConfiguration.resolvConf,
  dnsForwardClientCidrs: process.env.KUBERNETES_NODE_DNS_FORWARD_CIDRS?.split(",").map((cidr) => cidr.trim()).filter(Boolean),
  dnsPodMode: readDnsPodMode(process.env.KUBERNETES_NODE_DNS_POD_MODE),
  dnsEndpointPodNames: readBoolean(process.env.KUBERNETES_NODE_DNS_ENDPOINT_POD_NAMES, "KUBERNETES_NODE_DNS_ENDPOINT_POD_NAMES"),
  dnsForwardConfigMap: process.env.KUBERNETES_NODE_DNS_CONFIG_MAP || undefined,
  dnsCacheTtlSeconds: readNonNegativeInteger(process.env.KUBERNETES_NODE_DNS_CACHE_TTL_SECONDS, "KUBERNETES_NODE_DNS_CACHE_TTL_SECONDS"),
  dnsForwardPolicy: readDnsForwardPolicy(process.env.KUBERNETES_NODE_DNS_FORWARD_POLICY),
  externalCloudProvider: readBoolean(process.env.KUBERNETES_NODE_EXTERNAL_CLOUD_PROVIDER, "KUBERNETES_NODE_EXTERNAL_CLOUD_PROVIDER"),
  networkPolicyIptablesSaveBinary: process.env.KUBERNETES_NETWORK_POLICY_IPTABLES_SAVE,
  networkPolicyIptablesRestoreBinary: process.env.KUBERNETES_NETWORK_POLICY_IPTABLES_RESTORE,
  networkPolicyIp6tablesSaveBinary: process.env.KUBERNETES_NETWORK_POLICY_IP6TABLES_SAVE,
  networkPolicyIp6tablesRestoreBinary: process.env.KUBERNETES_NETWORK_POLICY_IP6TABLES_RESTORE,
  networkPolicyMode: readNetworkPolicyMode(process.env.KUBERNETES_NETWORK_POLICY_MODE),
  networkPolicyNftBinary: process.env.KUBERNETES_NETWORK_POLICY_NFT,
});

const abortController = new AbortController();
const stop = (): void => abortController.abort();
process.once("SIGINT", stop);
process.once("SIGTERM", stop);

console.log("Kubernetes TypeScript node agent starting for " + agent.nodeName);
try {
  await agent.run(abortController.signal);
} catch (error) {
  if (!abortController.signal.aborted) {
    console.error("Kubernetes node agent stopped unexpectedly", error);
    process.exitCode = 1;
  }
} finally {
  agent.close();
  process.removeListener("SIGINT", stop);
  process.removeListener("SIGTERM", stop);
}
