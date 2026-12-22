import { readFileSync } from "node:fs";
import { parseFeatureGates, resolveFeatureGates } from "./config/feature-gates.js";
import { parseEmulationVersion } from "./config/effective-version.js";
import { randomUUID } from "node:crypto";
import { hostname } from "node:os";
import { startApiServer } from "./server/kube-api-server.js";
import { ComponentHealthServer } from "./server/component-health-server.js";
import { DefaultScheduler } from "./scheduler/default-scheduler.js";
import { readSchedulerConfiguration } from "./scheduler/scheduler-config.js";
import { LeaseLeaderElection } from "./cluster/lease-leader-election.js";
import { coordinatedCandidateIdentity, CoordinatedLeaderElectionController } from "./cluster/coordinated-leader-election.js";
import { NodeCidrController } from "./cluster/node-cidr-controller.js";
import { ServiceCIDRController } from "./cluster/service-cidr-controller.js";
import { NodeLifecycleController } from "./cluster/node-lifecycle-controller.js";
import { PodGarbageCollector } from "./cluster/pod-garbage-collector.js";
import { TaintEvictionController } from "./cluster/taint-eviction-controller.js";
import { CloudController } from "./cloud/cloud-controller.js";
import { UnixCloudProvider } from "./cloud/cloud-provider.js";
import { waitForAbort } from "./storage/watch-loop.js";
import { ServiceAccountController } from "./cluster/service-account-controller.js";
import { RootCaPublisher, validateRootCaBundle } from "./cluster/root-ca-publisher.js";
import { ServiceAccountTokenController } from "./cluster/service-account-token-controller.js";
import { LegacyTokenCleaner } from "./cluster/legacy-token-cleaner.js";
import { ClusterRoleAggregationController } from "./cluster/cluster-role-aggregation-controller.js";
import { PersistentVolumeController } from "./cluster/persistent-volume-controller.js";
import { FlexVolumeController } from "./cluster/flex-volume-controller.js";
import { VolumeProtectionController } from "./cluster/volume-protection-controller.js";
import { EphemeralVolumeController } from "./cluster/ephemeral-volume-controller.js";
import { ResourceClaimController } from "./cluster/resource-claim-controller.js";
import { WorkloadProtectionController } from "./cluster/workload-protection-controller.js";
import { CsiControllerManager } from "./cluster/csi-controller-manager.js";
import { SnapshotCommonController } from "./cluster/snapshot-common-controller.js";
import { ServiceEndpointController } from "./cluster/service-endpoint-controller.js";
import { EndpointSliceMirroringController } from "./cluster/endpoint-slice-mirroring.js";
import { ClusterDnsEndpointController } from "./cluster/cluster-dns-endpoint-controller.js";
import { ReplicaController } from "./cluster/replica-controller.js";
import { DeploymentController } from "./cluster/deployment-controller.js";
import { DaemonSetController } from "./cluster/daemon-set-controller.js";
import { StatefulSetController } from "./cluster/stateful-set-controller.js";
import { JobController } from "./cluster/job-controller.js";
import { CronJobController } from "./cluster/cron-job-controller.js";
import { GarbageCollectorController } from "./cluster/garbage-collector.js";
import { NamespaceController } from "./cluster/namespace-controller.js";
import { DisruptionBudgetController } from "./cluster/disruption-budget-controller.js";
import { HorizontalPodAutoscalerController } from "./cluster/horizontal-pod-autoscaler-controller.js";
import { ApiServiceAvailabilityController } from "./cluster/api-service-controller.js";
import { ValidatingPolicyStatusController } from "./cluster/validating-policy-status-controller.js";
import { StorageVersionMigrationController } from "./cluster/storage-version-migration-controller.js";
import { CertificateController } from "./cluster/certificate-controller.js";
import { readCertificateAuthorities } from "./config/certificate-signing.js";
import { EtcdV3ObjectStore } from "./storage/etcd-v3-object-store.js";
import { MemoryObjectStore } from "./storage/memory-object-store.js";
import { eventTtlSeconds as validateEventTtlSeconds } from "./storage/event-ttl.js";
import { AesGcmStorageTransformer, type StorageEncryptionKey } from "./storage/storage-encryption.js";
import { EncryptionConfigurationTransformer } from "./storage/encryption-configuration.js";
import type { StorageValueTransformer } from "./storage/storage-encryption.js";
import type { TokenWebhookReviewVersion } from "./auth/token-webhook.js";
import { installStructuredLogging } from "./observability/structured-logger.js";

installStructuredLogging();

function readPort(value: string | undefined): number {
  if (value === undefined || value === "") return 6443;
  const port = Number(value);
  if (!Number.isInteger(port) || port < 1 || port > 65535) {
    throw new Error("KUBERNETES_API_PORT must be an integer from 1 to 65535");
  }
  return port;
}

function readList(value: string | undefined): string[] | undefined {
  if (value === undefined || value.trim() === "") return undefined;
  return value.split(",").map((entry) => entry.trim()).filter((entry) => entry !== "");
}

function readOptionalInteger(value: string | undefined, name: string): number | undefined {
  if (value === undefined || value === "") return undefined;
  const parsed = Number(value);
  if (!Number.isSafeInteger(parsed) || parsed < 1) throw new Error(name + " must be a positive integer");
  return parsed;
}

function readBoolean(value: string | undefined, name: string, defaultValue: boolean): boolean {
  if (value === undefined || value.trim() === "") return defaultValue;
  if (value === "true") return true;
  if (value === "false") return false;
  throw new Error(name + " must be true or false");
}

function readOptionalNonNegativeInteger(value: string | undefined, name: string): number | undefined {
  if (value === undefined || value === "") return undefined;
  const parsed = Number(value);
  if (!Number.isSafeInteger(parsed) || parsed < 0) throw new Error(name + " must be a non-negative integer");
  return parsed;
}

function componentPort(value: string | undefined, name: string, defaultPort: number): number {
  const port = readOptionalNonNegativeInteger(value, name) ?? defaultPort;
  if (port > 65_535) throw new Error(name + " must be a port from 0 to 65535");
  return port;
}

function readCsiControllerEndpoints(value: string | undefined): Record<string, string> | undefined {
  if (value === undefined || value.trim() === "") return undefined;
  let parsed: unknown;
  try {
    parsed = JSON.parse(value) as unknown;
  } catch (error) {
    const detail = error instanceof Error ? error.message : "invalid JSON";
    throw new Error("KUBERNETES_CSI_CONTROLLER_ENDPOINTS must be a JSON object: " + detail, { cause: error });
  }
  if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) {
    throw new Error("KUBERNETES_CSI_CONTROLLER_ENDPOINTS must be a JSON object of driver names to Unix socket endpoints");
  }
  const endpoints: Record<string, string> = {};
  for (const [driver, endpoint] of Object.entries(parsed)) {
    if (driver.trim() === "" || typeof endpoint !== "string" || endpoint.trim() === "") {
      throw new Error("KUBERNETES_CSI_CONTROLLER_ENDPOINTS values must be non-empty Unix socket endpoints keyed by driver name");
    }
    endpoints[driver] = endpoint;
  }
  return endpoints;
}

function readTokenWebhookVersion(value: string | undefined): TokenWebhookReviewVersion | undefined {
  if (value === undefined || value === "") return undefined;
  if (value === "v1" || value === "v1beta1") return value;
  throw new Error("KUBERNETES_AUTHENTICATION_TOKEN_WEBHOOK_VERSION must be v1 or v1beta1");
}

function readNodeStreamScheme(value: string | undefined): "http" | "https" | undefined {
  if (value === undefined || value === "") return undefined;
  if (value === "http" || value === "https") return value;
  throw new Error("KUBERNETES_API_NODE_SCHEME must be http or https");
}

function readStorageEncryptionKey(path: string): StorageEncryptionKey {
  let value: unknown;
  try {
    value = JSON.parse(readFileSync(path, "utf8")) as unknown;
  } catch (error) {
    const detail = error instanceof Error ? error.message : "invalid key file";
    throw new Error("could not read storage encryption key file " + path + ": " + detail, { cause: error });
  }
  if (typeof value !== "object" || value === null) {
    throw new Error("storage encryption key files must contain JSON with string id and key fields");
  }
  const record = value as Record<string, unknown>;
  const id = record.id;
  const encodedKey = record.key;
  if (typeof id !== "string" || typeof encodedKey !== "string") {
    throw new Error("storage encryption key files must contain JSON with string id and key fields");
  }
  const key = Buffer.from(encodedKey, "base64");
  if (
    key.byteLength !== 32 ||
    key.toString("base64").replace(/=+$/, "") !== encodedKey.replace(/=+$/, "")
  ) {
    throw new Error("storage encryption key file key must be base64 for exactly 32 bytes");
  }
  return { id, key };
}

function createStorageTransformer(): StorageValueTransformer | undefined {
  const activeKeyFile = process.env.KUBERNETES_STORAGE_ENCRYPTION_KEY_FILE?.trim();
  const previousKeyFiles = readList(process.env.KUBERNETES_STORAGE_ENCRYPTION_KEY_FILES) ?? [];
  let legacyTransformer: AesGcmStorageTransformer | undefined;
  if (activeKeyFile === undefined || activeKeyFile === "") {
    if (previousKeyFiles.length > 0) {
      throw new Error("KUBERNETES_STORAGE_ENCRYPTION_KEY_FILE is required when previous encryption keys are configured");
    }
  } else {
    legacyTransformer = new AesGcmStorageTransformer([
      readStorageEncryptionKey(activeKeyFile),
      ...previousKeyFiles.map(readStorageEncryptionKey),
    ]);
  }
  const encryptionConfigurationFile = process.env.KUBERNETES_ENCRYPTION_PROVIDER_CONFIG_FILE?.trim();
  if (encryptionConfigurationFile === undefined || encryptionConfigurationFile === "") return legacyTransformer;
  let configuration: string;
  try {
    configuration = readFileSync(encryptionConfigurationFile, "utf8");
  } catch (error) {
    const detail = error instanceof Error ? error.message : "file could not be read";
    throw new Error("could not read encryption provider configuration file " + encryptionConfigurationFile + ": " + detail, { cause: error });
  }
  return EncryptionConfigurationTransformer.fromYaml(configuration, legacyTransformer);
}

function createStore(eventTtlSeconds: number): EtcdV3ObjectStore | MemoryObjectStore {
  const backend = process.env.KUBERNETES_STORAGE_BACKEND ?? "etcd";
  const transformer = createStorageTransformer();
  if (backend === "memory") {
    if (transformer !== undefined) throw new Error("storage encryption is configured for the etcd backend");
    return new MemoryObjectStore(10_000, eventTtlSeconds);
  }
  if (backend !== "etcd") {
    throw new Error("KUBERNETES_STORAGE_BACKEND must be etcd or memory");
  }
  const endpoints = (process.env.ETCD_ENDPOINTS ?? "http://127.0.0.1:2379")
    .split(",")
    .map((endpoint) => endpoint.trim())
    .filter((endpoint) => endpoint !== "");
  return new EtcdV3ObjectStore({
    endpoints,
    eventTtlSeconds,
    requestTimeoutMs: readOptionalInteger(process.env.ETCD_REQUEST_TIMEOUT_MS, "ETCD_REQUEST_TIMEOUT_MS"),
    compactionIntervalMs: readOptionalNonNegativeInteger(process.env.ETCD_COMPACTION_INTERVAL_MS, "ETCD_COMPACTION_INTERVAL_MS"),
    prefix: process.env.KUBERNETES_STORAGE_PREFIX,
    authorization: process.env.ETCD_AUTH_TOKEN,
    tls: {
      caFile: process.env.ETCD_CA_FILE || undefined,
      certificateFile: process.env.ETCD_CERT_FILE || undefined,
      keyFile: process.env.ETCD_KEY_FILE || undefined,
      reloadIntervalMs: readOptionalInteger(process.env.ETCD_TLS_RELOAD_INTERVAL_MS, "ETCD_TLS_RELOAD_INTERVAL_MS"),
    },
    ...(transformer === undefined ? {} : { transformer }),
  });
}

const emulationVersion = parseEmulationVersion(process.env.KUBERNETES_EMULATION_VERSION);
const concurrentServiceEndpointSyncs = readOptionalInteger(
  process.env.KUBERNETES_CONCURRENT_SERVICE_ENDPOINT_SYNCS, "KUBERNETES_CONCURRENT_SERVICE_ENDPOINT_SYNCS",
) ?? 5;
if (concurrentServiceEndpointSyncs > 50) {
  throw new Error("KUBERNETES_CONCURRENT_SERVICE_ENDPOINT_SYNCS must be between 1 and 50");
}
const configuredEventTtlSeconds = validateEventTtlSeconds(readOptionalNonNegativeInteger(
  process.env.KUBERNETES_API_EVENT_TTL_SECONDS, "KUBERNETES_API_EVENT_TTL_SECONDS",
));
const shutdownDelayMs = readOptionalNonNegativeInteger(
  process.env.KUBERNETES_SHUTDOWN_DELAY_MS, "KUBERNETES_SHUTDOWN_DELAY_MS",
) ?? 0;
const shutdownGracePeriodMs = readOptionalNonNegativeInteger(
  process.env.KUBERNETES_SHUTDOWN_GRACE_PERIOD_MS, "KUBERNETES_SHUTDOWN_GRACE_PERIOD_MS",
) ?? 30_000;
const terminatedPodGcThreshold = readOptionalNonNegativeInteger(
  process.env.KUBERNETES_TERMINATED_POD_GC_THRESHOLD, "KUBERNETES_TERMINATED_POD_GC_THRESHOLD",
) ?? 12_500;
const gateOverrides = parseFeatureGates(process.env.KUBERNETES_FEATURE_GATES);
for (const [gate, variable] of Object.entries({
  GenericWorkload: "KUBERNETES_GENERIC_WORKLOAD",
  CompositePodGroup: "KUBERNETES_COMPOSITE_POD_GROUP",
  TopologyAwareWorkloadScheduling: "KUBERNETES_TOPOLOGY_AWARE_WORKLOAD_SCHEDULING",
  TaintTolerationComparisonOperators: "KUBERNETES_TAINT_TOLERATION_COMPARISON_OPERATORS",
})) {
  const value = process.env[variable];
  if (value === undefined || value.trim() === "") continue;
  const enabled = readBoolean(value, variable, false);
  if (gateOverrides[gate] !== undefined && gateOverrides[gate] !== enabled) {
    throw new Error(`${variable} conflicts with KUBERNETES_FEATURE_GATES for ${gate}`);
  }
  gateOverrides[gate] = enabled;
}
const featureGates = resolveFeatureGates(gateOverrides, process.env.KUBERNETES_FEATURE_GATE_VERSION || emulationVersion);
const genericWorkloadEnabled = featureGates.GenericWorkload === true;
const compositePodGroupEnabled = featureGates.CompositePodGroup === true;
const topologyAwareWorkloadScheduling = featureGates.TopologyAwareWorkloadScheduling === true;
const taintTolerationComparisonOperators = featureGates.TaintTolerationComparisonOperators === true;
const csiVolumeGroupSnapshotEnabled = featureGates.CSIVolumeGroupSnapshot === true;
const schedulerConfiguration = readSchedulerConfiguration(process.env.KUBERNETES_SCHEDULER_CONFIG_FILE, {
  nodeDeclaredFeatures: featureGates.NodeDeclaredFeatures === true,
  storageCapacityScoring: featureGates.StorageCapacityScoring === true,
  resizePreemption: featureGates.InPlacePodVerticalScalingSchedulerPreemption === true,
  genericWorkload: genericWorkloadEnabled,
  topologyAwareWorkloadScheduling,
});

const rootCaFile = process.env.KUBERNETES_ROOT_CA_FILE;
const rootCaBundle = rootCaFile ? validateRootCaBundle(readFileSync(rootCaFile, "utf8")) : undefined;
const componentCertificate = process.env.KUBERNETES_COMPONENT_TLS_CERT_FILE || undefined;
const componentKey = process.env.KUBERNETES_COMPONENT_TLS_KEY_FILE || undefined;
if ((componentCertificate === undefined) !== (componentKey === undefined)) {
  throw new Error("KUBERNETES_COMPONENT_TLS_CERT_FILE and KUBERNETES_COMPONENT_TLS_KEY_FILE must be set together");
}
const componentTlsCertificate = componentCertificate ?? (process.env.KUBERNETES_TLS_CERT_FILE || undefined);
const componentTlsKey = componentKey ?? (process.env.KUBERNETES_TLS_KEY_FILE || undefined);
const componentTls = componentTlsCertificate === undefined || componentTlsKey === undefined ? undefined : {
  certificate: componentTlsCertificate,
  key: componentTlsKey,
  clientCa: process.env.KUBERNETES_CLIENT_CA_FILE || undefined,
  requestHeaderCa: process.env.KUBERNETES_REQUESTHEADER_CLIENT_CA_FILE || undefined,
};
const componentHost = process.env.KUBERNETES_COMPONENT_BIND?.trim() || "127.0.0.1";
const schedulerSecurePort = componentPort(process.env.KUBERNETES_SCHEDULER_SECURE_PORT, "KUBERNETES_SCHEDULER_SECURE_PORT", 10259);
const controllerSecurePort = componentPort(
  process.env.KUBERNETES_CONTROLLER_MANAGER_SECURE_PORT, "KUBERNETES_CONTROLLER_MANAGER_SECURE_PORT", 10257,
);
const componentTlsReloadIntervalMs = readOptionalInteger(
  process.env.KUBERNETES_TLS_RELOAD_INTERVAL_MS, "KUBERNETES_TLS_RELOAD_INTERVAL_MS",
);
const server = await startApiServer({
  clusterTrustBundle: featureGates.ClusterTrustBundle === true,
  clusterTrustBundleProjection: featureGates.ClusterTrustBundleProjection === true,
  podCertificateRequest: featureGates.PodCertificateRequest === true,
  coordinatedLeaderElection: featureGates.CoordinatedLeaderElection === true,
  runtimeConfig: process.env.KUBERNETES_RUNTIME_CONFIG,
  emulationVersion,
  runtimeConfigEmulationForwardCompatible: readBoolean(process.env.KUBERNETES_RUNTIME_CONFIG_EMULATION_FORWARD_COMPATIBLE,
    "KUBERNETES_RUNTIME_CONFIG_EMULATION_FORWARD_COMPATIBLE", false),
  genericWorkload: genericWorkloadEnabled,
  compositePodGroup: compositePodGroupEnabled,
  podGroupPreemptionPolicy: featureGates.PodGroupPreemptionPolicy === true,
  resizePreemption: featureGates.InPlacePodVerticalScalingSchedulerPreemption === true,
  topologyAwareWorkloadScheduling,
  statefulSetRecreateStrategy: featureGates.StatefulSetRecreateStrategy === true,
  maxUnavailableStatefulSet: featureGates.MaxUnavailableStatefulSet === true,
  taintTolerationComparisonOperators,
  atomicWriteVolumeUserFields: featureGates.AtomicWriteVolumeUserFields === true,
  volumeBindMountOptions: featureGates.VolumeBindMountOptions === true,
  emptyDirVolumeMode: featureGates.EmptyDirVolumeMode === true,
  envFiles: featureGates.EnvFiles === true,
  userNamespacesSupport: featureGates.UserNamespacesSupport === true,
  userNamespacesHostNetworkSupport: featureGates.UserNamespacesHostNetworkSupport === true,
  procMountType: featureGates.ProcMountType === true,
  h2cContainerProbe: featureGates.H2CContainerProbe === true,
  containerStopSignals: featureGates.ContainerStopSignals === true,
  grpcContainerProbeTLS: featureGates.GRPCContainerProbeTLS === true,
  imageVolume: featureGates.ImageVolume === true,
  hostnameOverride: featureGates.HostnameOverride === true,
  podLevelResources: featureGates.PodLevelResources === true,
  podDeletionCost: featureGates.PodDeletionCost === true,
  sizeBasedListCostEstimate: featureGates.SizeBasedListCostEstimate === true,
  podLevelResourcesFixDefaulting: featureGates.PodLevelResourcesFixDefaulting === true,
  podLevelResourcesFixKubeletQosClass: featureGates.PodLevelResourcesFixKubeletQOSClass === true,
  inPlacePodLevelResourcesVerticalScaling: featureGates.InPlacePodLevelResourcesVerticalScaling === true,
  hpaScaleToZero: featureGates.HPAScaleToZero === true,
  hpaGeneration: featureGates.HPAGeneration === true,
  hpaConfigurableTolerance: featureGates.HPAConfigurableTolerance === true,
  nodeDeclaredFeatures: featureGates.NodeDeclaredFeatures === true,
  serviceAccountNodeAudienceRestriction: featureGates.ServiceAccountNodeAudienceRestriction === true,
  strictIPCIDRValidation: featureGates.StrictIPCIDRValidation === true,
  host: process.env.KUBERNETES_API_BIND ?? "127.0.0.1",
  embeddedServiceAccountController: false,
  port: readPort(process.env.KUBERNETES_API_PORT),
  corsAllowedOrigins: readList(process.env.KUBERNETES_API_CORS_ALLOWED_ORIGINS),
  advertiseAddress: process.env.KUBERNETES_API_ADVERTISE_ADDRESS || undefined,
  advertisePort: readOptionalInteger(process.env.KUBERNETES_API_ADVERTISE_PORT, "KUBERNETES_API_ADVERTISE_PORT"),
  bearerToken: process.env.KUBERNETES_API_TOKEN,
  tokenAuthFile: process.env.KUBERNETES_TOKEN_AUTH_FILE || undefined,
  tokenWebhookConfigFile: process.env.KUBERNETES_AUTHENTICATION_TOKEN_WEBHOOK_CONFIG_FILE || undefined,
  authenticationConfigFile: process.env.KUBERNETES_AUTHENTICATION_CONFIG_FILE || undefined,
  egressSelectorConfigFile: process.env.KUBERNETES_EGRESS_SELECTOR_CONFIG_FILE || undefined,
  tokenWebhookCacheTtlMs: readOptionalNonNegativeInteger(
    process.env.KUBERNETES_AUTHENTICATION_TOKEN_WEBHOOK_CACHE_TTL_MS,
    "KUBERNETES_AUTHENTICATION_TOKEN_WEBHOOK_CACHE_TTL_MS",
  ),
  tokenWebhookTimeoutMs: readOptionalInteger(
    process.env.KUBERNETES_AUTHENTICATION_TOKEN_WEBHOOK_TIMEOUT_MS,
    "KUBERNETES_AUTHENTICATION_TOKEN_WEBHOOK_TIMEOUT_MS",
  ),
  tokenWebhookVersion: readTokenWebhookVersion(process.env.KUBERNETES_AUTHENTICATION_TOKEN_WEBHOOK_VERSION),
  serviceClusterIPRanges: readList(process.env.KUBERNETES_SERVICE_CLUSTER_IP_RANGES),
  serviceNodePortRange: process.env.KUBERNETES_SERVICE_NODE_PORT_RANGE?.trim() || undefined,
  nodeStreamScheme: readNodeStreamScheme(process.env.KUBERNETES_API_NODE_SCHEME),
  nodeStreamPort: readOptionalInteger(process.env.KUBERNETES_API_NODE_PORT, "KUBERNETES_API_NODE_PORT"),
  nodeStreamPreferredAddressTypes: readList(process.env.KUBERNETES_API_NODE_PREFERRED_ADDRESS_TYPES),
  nodeStreamBearerToken: process.env.KUBERNETES_API_NODE_BEARER_TOKEN || undefined,
  nodeStreamTlsCaFile: process.env.KUBERNETES_API_NODE_TLS_CA_FILE || undefined,
  clientCaFile: process.env.KUBERNETES_CLIENT_CA_FILE || undefined,
  requestHeaderClientCaFile: process.env.KUBERNETES_REQUESTHEADER_CLIENT_CA_FILE || undefined,
  requestHeaderAllowedNames: readList(process.env.KUBERNETES_REQUESTHEADER_ALLOWED_NAMES),
  requestHeaderUsernameHeaders: readList(process.env.KUBERNETES_REQUESTHEADER_USERNAME_HEADERS),
  requestHeaderUidHeaders: readList(process.env.KUBERNETES_REQUESTHEADER_UID_HEADERS),
  requestHeaderGroupHeaders: readList(process.env.KUBERNETES_REQUESTHEADER_GROUP_HEADERS),
  requestHeaderExtraHeaderPrefixes: readList(process.env.KUBERNETES_REQUESTHEADER_EXTRA_HEADER_PREFIXES),
  aggregationProxyClientCertFile: process.env.KUBERNETES_AGGREGATION_PROXY_CLIENT_CERT_FILE || undefined,
  aggregationProxyClientKeyFile: process.env.KUBERNETES_AGGREGATION_PROXY_CLIENT_KEY_FILE || undefined,
  tlsCertificateFile: process.env.KUBERNETES_TLS_CERT_FILE,
  tlsKeyFile: process.env.KUBERNETES_TLS_KEY_FILE,
  tlsReloadIntervalMs: readOptionalInteger(process.env.KUBERNETES_TLS_RELOAD_INTERVAL_MS, "KUBERNETES_TLS_RELOAD_INTERVAL_MS"),
  serviceAccountSigningKeyFile: process.env.KUBERNETES_SERVICE_ACCOUNT_SIGNING_KEY_FILE || undefined,
  serviceAccountKeyFiles: readList(process.env.KUBERNETES_SERVICE_ACCOUNT_KEY_FILES),
  serviceAccountIssuer: process.env.KUBERNETES_SERVICE_ACCOUNT_ISSUER || undefined,
  apiAudiences: readList(process.env.KUBERNETES_API_AUDIENCES),
  serviceAccountJwksUri: process.env.KUBERNETES_SERVICE_ACCOUNT_JWKS_URI || undefined,
  serviceAccountMaxTokenExpirationSeconds: readOptionalInteger(
    process.env.KUBERNETES_SERVICE_ACCOUNT_MAX_TOKEN_EXPIRATION_SECONDS,
    "KUBERNETES_SERVICE_ACCOUNT_MAX_TOKEN_EXPIRATION_SECONDS",
  ),
  auditPolicyFile: process.env.KUBERNETES_AUDIT_POLICY_FILE || undefined,
  podSecurityConfigFile: process.env.KUBERNETES_POD_SECURITY_CONFIG_FILE || undefined,
  auditLogPath: process.env.KUBERNETES_AUDIT_LOG_PATH || undefined,
  auditLogMaxSizeBytes: readOptionalInteger(
    process.env.KUBERNETES_AUDIT_LOG_MAX_SIZE_BYTES,
    "KUBERNETES_AUDIT_LOG_MAX_SIZE_BYTES",
  ),
  auditLogMaxBackups: readOptionalNonNegativeInteger(
    process.env.KUBERNETES_AUDIT_LOG_MAX_BACKUPS,
    "KUBERNETES_AUDIT_LOG_MAX_BACKUPS",
  ),
  auditWebhookConfigFile: process.env.KUBERNETES_AUDIT_WEBHOOK_CONFIG_FILE || undefined,
  auditWebhookTimeoutMs: readOptionalInteger(
    process.env.KUBERNETES_AUDIT_WEBHOOK_TIMEOUT_MS,
    "KUBERNETES_AUDIT_WEBHOOK_TIMEOUT_MS",
  ),
  auditWebhookBatchSize: readOptionalInteger(
    process.env.KUBERNETES_AUDIT_WEBHOOK_BATCH_SIZE,
    "KUBERNETES_AUDIT_WEBHOOK_BATCH_SIZE",
  ),
  auditWebhookBufferSize: readOptionalInteger(
    process.env.KUBERNETES_AUDIT_WEBHOOK_BUFFER_SIZE,
    "KUBERNETES_AUDIT_WEBHOOK_BUFFER_SIZE",
  ),
  auditWebhookMaxWaitMs: readOptionalInteger(
    process.env.KUBERNETES_AUDIT_WEBHOOK_MAX_WAIT_MS,
    "KUBERNETES_AUDIT_WEBHOOK_MAX_WAIT_MS",
  ),
  auditWebhookInitialBackoffMs: readOptionalInteger(
    process.env.KUBERNETES_AUDIT_WEBHOOK_INITIAL_BACKOFF_MS,
    "KUBERNETES_AUDIT_WEBHOOK_INITIAL_BACKOFF_MS",
  ),
  apiPriorityAndFairnessMaxRequestsInFlight: readOptionalNonNegativeInteger(
    process.env.KUBERNETES_APF_MAX_REQUESTS_INFLIGHT,
    "KUBERNETES_APF_MAX_REQUESTS_INFLIGHT",
  ),
  apiPriorityAndFairnessMaxMutatingRequestsInFlight: readOptionalNonNegativeInteger(
    process.env.KUBERNETES_APF_MAX_MUTATING_REQUESTS_INFLIGHT,
    "KUBERNETES_APF_MAX_MUTATING_REQUESTS_INFLIGHT",
  ),
  apiPriorityAndFairnessQueueWaitMs: readOptionalInteger(
    process.env.KUBERNETES_APF_QUEUE_WAIT_MS,
    "KUBERNETES_APF_QUEUE_WAIT_MS",
  ),
  shutdownDelayMs,
  shutdownGracePeriodMs,
  shutdownWatchTerminationGracePeriodMs: readOptionalNonNegativeInteger(
    process.env.KUBERNETES_SHUTDOWN_WATCH_TERMINATION_GRACE_PERIOD_MS,
    "KUBERNETES_SHUTDOWN_WATCH_TERMINATION_GRACE_PERIOD_MS",
  ),
  shutdownSendRetryAfter: readBoolean(
    process.env.KUBERNETES_SHUTDOWN_SEND_RETRY_AFTER,
    "KUBERNETES_SHUTDOWN_SEND_RETRY_AFTER",
    false,
  ),
  store: createStore(configuredEventTtlSeconds),
});

const rootCaPublisher = new RootCaPublisher(server.controllerStore, server.registry, rootCaBundle);

const shutdownAbort = new AbortController();
const leaderElectionEnabled = readBoolean(process.env.KUBERNETES_LEADER_ELECTION, "KUBERNETES_LEADER_ELECTION", true);
const storageVersionMigratorEnabled = readBoolean(
  process.env.KUBERNETES_STORAGE_VERSION_MIGRATOR, "KUBERNETES_STORAGE_VERSION_MIGRATOR", true,
);
const csiControllerEndpoints = readCsiControllerEndpoints(process.env.KUBERNETES_CSI_CONTROLLER_ENDPOINTS);
const snapshotCommonControllerEnabled = readBoolean(
  process.env.KUBERNETES_SNAPSHOT_COMMON_CONTROLLER, "KUBERNETES_SNAPSHOT_COMMON_CONTROLLER", true,
);
const certificateAuthorities = readCertificateAuthorities(process.env);
const cloudProviderSocket = process.env.KUBERNETES_CLOUD_PROVIDER_SOCKET?.trim();
const cloudClusterName = process.env.KUBERNETES_CLOUD_CLUSTER_NAME?.trim() || "kubernetes";
const nodeCidrAllocation = readBoolean(process.env.KUBERNETES_NODE_CIDR_ALLOCATION, "KUBERNETES_NODE_CIDR_ALLOCATION", false);
const nodeCidrClusterCidrs = readList(process.env.KUBERNETES_NODE_CIDR_CLUSTER_CIDRS);
const cloudClusterCidrs = readList(process.env.KUBERNETES_CLOUD_CLUSTER_CIDRS) ?? nodeCidrClusterCidrs;
const nodeCidrOptions = nodeCidrAllocation ? {
  clusterCidrs: nodeCidrClusterCidrs ?? [],
  serviceCidrs: readList(process.env.KUBERNETES_SERVICE_CLUSTER_IP_RANGES) ?? ["10.96.0.0/12"],
  ipv4Mask: readOptionalNonNegativeInteger(process.env.KUBERNETES_NODE_CIDR_IPV4_MASK, "KUBERNETES_NODE_CIDR_IPV4_MASK"),
  ipv6Mask: readOptionalNonNegativeInteger(process.env.KUBERNETES_NODE_CIDR_IPV6_MASK, "KUBERNETES_NODE_CIDR_IPV6_MASK"),
} : undefined;
const nodeCidrController = nodeCidrOptions === undefined ? undefined :
  new NodeCidrController(server.controllerStore, server.registry, nodeCidrOptions);
const leaderElectionNamespace = process.env.KUBERNETES_LEADER_ELECTION_NAMESPACE?.trim() || "kube-system";
const leaderElectionIdentity = process.env.KUBERNETES_LEADER_ELECTION_IDENTITY?.trim() ||
  `${hostname()}_${process.pid}_${randomUUID()}`;
const leaderElectionOptions = {
  namespace: leaderElectionNamespace,
  identity: leaderElectionIdentity,
  leaseDurationSeconds: readOptionalInteger(
    process.env.KUBERNETES_LEADER_ELECTION_LEASE_DURATION_SECONDS,
    "KUBERNETES_LEADER_ELECTION_LEASE_DURATION_SECONDS",
  ) ?? 15,
  renewDeadlineMs: (readOptionalInteger(
    process.env.KUBERNETES_LEADER_ELECTION_RENEW_DEADLINE_SECONDS,
    "KUBERNETES_LEADER_ELECTION_RENEW_DEADLINE_SECONDS",
  ) ?? 10) * 1_000,
  retryPeriodMs: (readOptionalInteger(
    process.env.KUBERNETES_LEADER_ELECTION_RETRY_PERIOD_SECONDS,
    "KUBERNETES_LEADER_ELECTION_RETRY_PERIOD_SECONDS",
  ) ?? 2) * 1_000,
};

const elections = new Map<string, LeaseLeaderElection>();
const configureElection = (name: string, override?: typeof schedulerConfiguration.leaderElection): void => {
  if (!(override?.enabled ?? leaderElectionEnabled)) return;
  const coordinated = featureGates.CoordinatedLeaderElection === true &&
    (name === "kube-scheduler" || name === "kube-controller-manager");
  elections.set(name, new LeaseLeaderElection(server.controllerStore, server.registry, {
    ...leaderElectionOptions,
    ...override,
    identity: coordinated ? coordinatedCandidateIdentity(leaderElectionIdentity, name) : leaderElectionIdentity,
    ...(coordinated ? { coordinated: { binaryVersion: "1.37.0", emulationVersion: emulationVersion + ".0" } } : {}),
    componentName: name,
    leaseName: override?.leaseName ?? name,
    namespace: override?.namespace ?? leaderElectionOptions.namespace,
  }));
};
configureElection("kube-scheduler", schedulerConfiguration.leaderElection);
configureElection("kube-controller-manager");
if (cloudProviderSocket) configureElection("cloud-controller-manager");

const podGarbageCollector = new PodGarbageCollector(server.controllerStore, server.registry,
  (resource, pod) => server.forceDeletePodFromController(resource, pod),
  { terminatedPodThreshold: terminatedPodGcThreshold });
const endpointSliceMirroring = new EndpointSliceMirroringController(server.controllerStore, server.registry,
  (resource, slice) => server.deleteObjectFromGarbageCollector(resource, slice, "Background", true));

const componentServers = [
  ["kube-scheduler", schedulerSecurePort],
  ["kube-controller-manager", controllerSecurePort],
].map(([name, port]) => new ComponentHealthServer({
  name: String(name), host: componentHost, port: Number(port), tls: componentTls,
  tlsReloadIntervalMs: componentTlsReloadIntervalMs,
  authorize: (request, path) => server.authorizeComponentRequest(request, path),
  election: () => elections.get(String(name)),
  additionalMetrics: name === "kube-controller-manager"
    ? () => podGarbageCollector.metrics() + endpointSliceMirroring.metrics() : undefined,
  shuttingDown: () => shutdownAbort.signal.aborted,
}));
try {
  for (const component of componentServers) await component.start();
} catch (error) {
  await Promise.allSettled(componentServers.map((component) => component.close()));
  await server.close();
  await server.store.close?.();
  throw error;
}

const runWithLeadership = (name: string, runAsLeader: (signal: AbortSignal) => Promise<void>): Promise<void> => {
  const election = elections.get(name);
  return election === undefined ? runAsLeader(shutdownAbort.signal) : election.run(shutdownAbort.signal, runAsLeader);
};

const coordinatedElectionTask = featureGates.CoordinatedLeaderElection === true
  ? new LeaseLeaderElection(server.controllerStore, server.registry, {
    ...leaderElectionOptions, namespace: "kube-system", leaseName: "leader-election-controller",
    componentName: "kube-apiserver",
  }).run(shutdownAbort.signal, (signal) => new CoordinatedLeaderElectionController(
    server.controllerStore, server.registry,
    (resource, candidate) => server.deleteObjectFromGarbageCollector(resource, candidate, "Background", true),
  ).run(signal)).catch((error: unknown) => {
    console.error("coordinated leader election controller stopped unexpectedly", error);
    process.exitCode = 1;
  })
  : Promise.resolve();

const schedulerTask = runWithLeadership("kube-scheduler", (signal) => {
  const scheduler = new DefaultScheduler(server.controllerStore, server.registry, {
    profiles: schedulerConfiguration.profiles,
    extenders: schedulerConfiguration.extenders,
    podInitialBackoffSeconds: schedulerConfiguration.podInitialBackoffSeconds,
    podMaxBackoffSeconds: schedulerConfiguration.podMaxBackoffSeconds,
    genericWorkload: genericWorkloadEnabled,
    compositePodGroup: compositePodGroupEnabled,
    podGroupPreemptionPolicy: featureGates.PodGroupPreemptionPolicy === true,
    resizePreemption: featureGates.InPlacePodVerticalScalingSchedulerPreemption === true,
    podLevelResources: featureGates.PodLevelResources === true,
    podLevelResize: featureGates.InPlacePodLevelResourcesVerticalScaling === true,
    topologyAwareWorkloadScheduling,
    volumeLimitScaling: featureGates.VolumeLimitScaling === true,
    onPreempt: (preemptor, nodeName, victims) => server.preemptPods(preemptor, nodeName, victims),
    onPreemptWorkload: (preemptor, victims, nodeName) => server.preemptWorkloadPods(preemptor, victims, nodeName),
    onPreemptResize: (preemptor, nodeName, victims) => server.preemptResizePods(preemptor, nodeName, victims),
  });
  return scheduler.run(signal);
}).catch((error: unknown) => {
  console.error("scheduler stopped unexpectedly", error);
  process.exitCode = 1;
});

const cloudControllerTask = cloudProviderSocket ? runWithLeadership("cloud-controller-manager", async (signal) => {
  const adapter = new UnixCloudProvider(cloudProviderSocket);
  while (!signal.aborted) {
    try {
      const provider = await adapter.connect(signal);
      await new CloudController(server.controllerStore, server.registry, provider, {
        clusterName: cloudClusterName,
        clusterCidrs: cloudClusterCidrs,
        finalize: (resource, object) => server.updateObjectFromGarbageCollector(resource, object),
        deleteNode: (resource, object) => server.deleteObjectFromGarbageCollector(resource, object, "Background"),
      }).run(signal);
    } catch (error) {
      if (signal.aborted) return;
      console.error("cloud controller connection failed", error);
      await waitForAbort(signal, 5_000);
    }
  }
}).catch((error: unknown) => {
  console.error("cloud controller stopped unexpectedly", error);
  process.exitCode = 1;
}) : Promise.resolve();

const controllerManagerTask = runWithLeadership("kube-controller-manager", async (signal) => {
  const controllers: Array<{ name: string; run: () => Promise<void> }> = [
    { name: "Certificate controller", run: () => new CertificateController(server.controllerStore, server.registry, {
      signers: certificateAuthorities,
    }).run(signal) },
    { name: "Node lifecycle controller", run: () => new NodeLifecycleController(server.controllerStore, server.registry).run(signal) },
    { name: "Pod garbage collector", run: () => podGarbageCollector.run(signal) },
    { name: "ServiceCIDR controller", run: () => new ServiceCIDRController(server.controllerStore, server.registry,
      (resource, object) => server.updateObjectFromGarbageCollector(resource, object)).run(signal) },
    { name: "Taint eviction controller", run: () => new TaintEvictionController(server.controllerStore, server.registry, {
      evict: (pod, node) => server.evictPodForTaint(pod, node),
      evictReadsCurrentObjects: true,
      evictionConcurrency: 16,
    }).run(signal) },
    ...(nodeCidrController === undefined ? [] : [{ name: "Node CIDR controller", run: () => nodeCidrController.run(signal) }]),
    ...(genericWorkloadEnabled ? [{ name: "workload protection controller",
      run: () => new WorkloadProtectionController(server.controllerStore, server.registry,
        (resource, object) => server.updateObjectFromGarbageCollector(resource, object)).run(signal),
    }] : []),
    ...(storageVersionMigratorEnabled ? [{
      name: "storage version migration controller",
      run: () => new StorageVersionMigrationController(server.controllerStore, server.registry,
        (resource, object) => server.rewriteObjectForStorageMigration(resource, object),
        (resource, options) => server.storageMigrationPage(resource, options)).run(signal),
    }] : []),
    { name: "cluster role aggregation controller", run: () => new ClusterRoleAggregationController(server.controllerStore, server.registry).run(signal) },
    { name: "service account controller", run: () => new ServiceAccountController(server.controllerStore, server.registry).run(signal) },
    ...(rootCaBundle === undefined ? [] : [{ name: "root CA publisher", run: () => rootCaPublisher.run(signal) }]),
    ...(server.serviceAccountTokens === undefined ? [] : [{
      name: "service account token controller",
      run: () => new ServiceAccountTokenController(server.controllerStore, server.registry, server.serviceAccountTokens!,
        rootCaBundle, (resource, secret) => server.deleteObjectFromGarbageCollector(resource, secret, "Background")).run(signal),
    }]),
    ...(server.serviceAccountTokens === undefined ? [] : [{
      name: "legacy token cleaner",
      run: () => new LegacyTokenCleaner(server.controllerStore, server.registry,
        (resource, secret) => server.deleteObjectFromGarbageCollector(resource, secret, "Background", true)).run(signal),
    }]),
    { name: "persistent volume controller", run: () => new PersistentVolumeController(server.controllerStore, server.registry).run(signal) },
    { name: "FlexVolume controller", run: () => new FlexVolumeController(server.controllerStore, server.registry).run(signal) },
    { name: "volume protection controller", run: () => new VolumeProtectionController(server.controllerStore, server.registry,
      (resource, object) => server.updateObjectFromGarbageCollector(resource, object)).run(signal) },
    { name: "ephemeral volume controller", run: () => new EphemeralVolumeController(server.controllerStore, server.registry).run(signal) },
    ...(snapshotCommonControllerEnabled ? [{
      name: "snapshot common controller",
      run: () => new SnapshotCommonController(server.controllerStore, server.registry,
        (resource, object) => server.updateObjectFromGarbageCollector(resource, object),
        csiVolumeGroupSnapshotEnabled).run(signal),
    }] : []),
    { name: "ResourceClaim controller", run: () => new ResourceClaimController(server.controllerStore, server.registry).run(signal) },
    {
      name: "CSI controller manager",
      run: () => new CsiControllerManager(server.controllerStore, server.registry, {
        endpoints: csiControllerEndpoints,
        volumeGroupSnapshots: csiVolumeGroupSnapshotEnabled,
      }).run(signal),
    },
    {
      name: "service endpoint controller",
      run: () => new ServiceEndpointController(server.controllerStore, server.registry, { concurrentServiceEndpointSyncs }).run(signal),
    },
    { name: "EndpointSlice mirroring controller", run: () => endpointSliceMirroring.run(signal) },
    { name: "cluster DNS endpoint controller", run: () => new ClusterDnsEndpointController(server.controllerStore, server.registry).run(signal) },
    { name: "replica controller", run: () => new ReplicaController(server.controllerStore, server.registry, {
      deletePod: (resource, pod) => server.deleteObjectFromGarbageCollector(resource, pod, "Background"),
      podDeletionCost: featureGates.PodDeletionCost === true,
    }).run(signal) },
    { name: "deployment controller", run: () => new DeploymentController(server.controllerStore, server.registry).run(signal) },
    { name: "daemon set controller", run: () => new DaemonSetController(server.controllerStore, server.registry, {
      deletePod: (resource, pod) => server.deleteObjectFromGarbageCollector(resource, pod, "Background"),
    }).run(signal) },
    { name: "stateful set controller", run: () => new StatefulSetController(server.controllerStore, server.registry, {
      deletePod: (resource, pod) => server.deleteObjectFromGarbageCollector(resource, pod, "Background"),
    }).run(signal) },
    { name: "Job controller", run: () => new JobController(server.controllerStore, server.registry, {
      deletePod: (resource, pod) => server.deleteObjectFromGarbageCollector(resource, pod, "Background"),
    }).run(signal) },
    { name: "CronJob controller", run: () => new CronJobController(server.controllerStore, server.registry).run(signal) },
    {
      name: "garbage collector controller",
      run: () => new GarbageCollectorController(
        server.controllerStore,
        server.registry,
        (resource, object) => server.updateObjectFromGarbageCollector(resource, object),
        (resource, object, policy) => server.deleteObjectFromGarbageCollector(resource, object, policy),
      ).run(signal),
    },
    {
      name: "namespace controller",
      run: () => new NamespaceController(
        server.controllerStore,
        server.registry,
        (resource, object, policy) => server.deleteObjectFromGarbageCollector(resource, object, policy),
        (namespace) => server.finalizeNamespaceFromController(namespace),
        { resourceClient: server.namespaceResourceClient },
      ).run(signal),
    },
    { name: "ResourceQuota controller", run: () => server.resourceQuotaController.run(signal) },
    { name: "validating admission policy status controller", run: () => new ValidatingPolicyStatusController(server.controllerStore, server.registry).run(signal) },
    { name: "PodDisruptionBudget controller", run: () => new DisruptionBudgetController(server.controllerStore, server.registry).run(signal) },
    {
      name: "APIService availability controller",
      run: () => new ApiServiceAvailabilityController(
        server.controllerStore,
        server.registry,
        (apiService) => server.checkApiService(apiService),
      ).run(signal),
    },
    {
      name: "HorizontalPodAutoscaler controller",
      run: () => new HorizontalPodAutoscalerController(server.controllerStore, server.registry, {
        podLevelResources: featureGates.PodLevelResources === true,
        scaleToZero: featureGates.HPAScaleToZero === true,
        configurableTolerance: featureGates.HPAConfigurableTolerance === true,
        onPodMetrics: (pods) => server.podMetricsFor(pods),
        onMetricApiRequest: (group, path) => server.fetchAutoscalingMetric(group, path),
        scaleResourceClient: server.scaleResourceClient,
      }).run(signal),
    },
  ];
  await Promise.all(controllers.map(async (controller) => {
    try {
      await controller.run();
    } catch (error) {
      if (signal.aborted) return;
      console.error(controller.name + " stopped unexpectedly", error);
      process.exitCode = 1;
    }
  }));
}).catch((error: unknown) => {
  console.error("controller manager stopped unexpectedly", error);
  process.exitCode = 1;
});

console.log("Kubernetes TypeScript API server listening on " + server.host + ":" + server.port);
if (server.serviceAccountTokens === undefined) {
  console.warn("ServiceAccount token issuance is disabled. Set KUBERNETES_SERVICE_ACCOUNT_SIGNING_KEY_FILE and " +
    "KUBERNETES_SERVICE_ACCOUNT_ISSUER to run Pods with default token mounts.");
}

let shuttingDown = false;
const shutdown = (): void => {
  if (shuttingDown) return;
  shuttingDown = true;
  shutdownAbort.abort();
  let storeClose: Promise<void> | undefined;
  const closeStore = (): Promise<void> => storeClose ??= Promise.resolve().then(() => server.store.close?.());
  let forceExit: ReturnType<typeof setTimeout> | undefined;
  const shutdownDeadline = setTimeout(() => {
    process.exitCode = 1;
    console.error("Shutdown exceeded its grace period. Closing storage.");
    void closeStore().catch((error: unknown) => console.error("Storage shutdown failed", error));
    forceExit = setTimeout(() => {
      console.error("Shutdown cleanup did not finish.");
      process.exit(1);
    }, 5_000);
  }, Math.min(2_147_483_647, shutdownDelayMs + shutdownGracePeriodMs + 5_000));
  void (async () => {
    try {
      await Promise.all([
        server.close(),
        ...componentServers.map((component) => component.close()),
        schedulerTask,
        controllerManagerTask,
        cloudControllerTask,
        coordinatedElectionTask,
      ]);
    } finally {
      try { await closeStore(); }
      finally {
        clearTimeout(shutdownDeadline);
        if (forceExit !== undefined) clearTimeout(forceExit);
      }
    }
  })().catch((error: unknown) => {
    console.error("Kubernetes TypeScript cluster shutdown failed", error);
    process.exitCode = 1;
  });
};

process.once("SIGINT", shutdown);
process.once("SIGTERM", shutdown);
