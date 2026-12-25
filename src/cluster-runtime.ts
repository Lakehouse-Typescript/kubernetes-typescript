import { readFileSync } from "node:fs";
import { parseFeatureGates, resolveFeatureGates } from "./config/feature-gates.js";
import { parseEmulationVersion } from "./config/effective-version.js";
import { randomUUID } from "node:crypto";
import { hostname } from "node:os";
import { startApiServer, type KubeApiServerOptions } from "./server/kube-api-server.js";
import { ComponentHealthServer } from "./server/component-health-server.js";
import { DefaultScheduler } from "./scheduler/default-scheduler.js";
import { readSchedulerConfiguration } from "./scheduler/scheduler-config.js";
import { LeaseLeaderElection } from "./cluster/lease-leader-election.js";
import { coordinatedCandidateIdentity, CoordinatedLeaderElectionController } from "./cluster/coordinated-leader-election.js";
import {
  ComponentLeadership, fenceBackingStore, fenceControllerStore, fenceWrite, permanentLeadership,
} from "./cluster/leader-fence.js";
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
import type { ObjectStore } from "./storage/object-store.js";
import { eventTtlSeconds as validateEventTtlSeconds } from "./storage/event-ttl.js";
import { AesGcmStorageTransformer, type StorageEncryptionKey } from "./storage/storage-encryption.js";
import { EncryptionConfigurationTransformer } from "./storage/encryption-configuration.js";
import type { StorageValueTransformer } from "./storage/storage-encryption.js";
import type { TokenWebhookReviewVersion } from "./auth/token-webhook.js";


export interface ClusterOptions {
  apiServer?: KubeApiServerOptions;
  environment?: NodeJS.ProcessEnv;
  componentServers?: boolean;
}

/** A running embedded cluster. Its owner closes the cluster and its component servers together. */
export type ClusterHandle = Awaited<ReturnType<typeof startCluster>>;

export function createCluster(options: ClusterOptions = {}): Promise<ClusterHandle> {
  return startCluster(options);
}

export function startCommandLineCluster(environment: NodeJS.ProcessEnv) {
  return startCluster({ environment, cli: true });
}

async function startCluster(options: ClusterOptions & { cli?: boolean }) {
  const environment = options.environment ?? {};
  let failed = false;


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
    const activeKeyFile = environment.KUBERNETES_STORAGE_ENCRYPTION_KEY_FILE?.trim();
    const previousKeyFiles = readList(environment.KUBERNETES_STORAGE_ENCRYPTION_KEY_FILES) ?? [];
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
    const encryptionConfigurationFile = environment.KUBERNETES_ENCRYPTION_PROVIDER_CONFIG_FILE?.trim();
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

  function createStore(eventTtlSeconds: number): ObjectStore {
    const backend = environment.KUBERNETES_STORAGE_BACKEND ?? (options.cli ? "etcd" : "memory");
    const transformer = createStorageTransformer();
    if (backend === "memory") {
      if (transformer !== undefined) throw new Error("storage encryption is configured for the etcd backend");
      return new MemoryObjectStore(10_000, eventTtlSeconds);
    }
    if (backend !== "etcd") {
      throw new Error("KUBERNETES_STORAGE_BACKEND must be etcd or memory");
    }
    const endpoints = (environment.ETCD_ENDPOINTS ?? "http://127.0.0.1:2379")
      .split(",")
      .map((endpoint) => endpoint.trim())
      .filter((endpoint) => endpoint !== "");
    return fenceBackingStore(new EtcdV3ObjectStore({
      endpoints,
      eventTtlSeconds,
      requestTimeoutMs: readOptionalInteger(environment.ETCD_REQUEST_TIMEOUT_MS, "ETCD_REQUEST_TIMEOUT_MS"),
      compactionIntervalMs: readOptionalNonNegativeInteger(environment.ETCD_COMPACTION_INTERVAL_MS, "ETCD_COMPACTION_INTERVAL_MS"),
      prefix: environment.KUBERNETES_STORAGE_PREFIX,
      authorization: environment.ETCD_AUTH_TOKEN,
      tls: {
        caFile: environment.ETCD_CA_FILE || undefined,
        certificateFile: environment.ETCD_CERT_FILE || undefined,
        keyFile: environment.ETCD_KEY_FILE || undefined,
        reloadIntervalMs: readOptionalInteger(environment.ETCD_TLS_RELOAD_INTERVAL_MS, "ETCD_TLS_RELOAD_INTERVAL_MS"),
      },
      ...(transformer === undefined ? {} : { transformer }),
    }));
  }

  const emulationVersion = parseEmulationVersion(environment.KUBERNETES_EMULATION_VERSION);
  const concurrentServiceEndpointSyncs = readOptionalInteger(
    environment.KUBERNETES_CONCURRENT_SERVICE_ENDPOINT_SYNCS, "KUBERNETES_CONCURRENT_SERVICE_ENDPOINT_SYNCS",
  ) ?? 5;
  if (concurrentServiceEndpointSyncs > 50) {
    throw new Error("KUBERNETES_CONCURRENT_SERVICE_ENDPOINT_SYNCS must be between 1 and 50");
  }
  const configuredEventTtlSeconds = validateEventTtlSeconds(readOptionalNonNegativeInteger(
    environment.KUBERNETES_API_EVENT_TTL_SECONDS, "KUBERNETES_API_EVENT_TTL_SECONDS",
  ));
  const shutdownDelayMs = readOptionalNonNegativeInteger(
    environment.KUBERNETES_SHUTDOWN_DELAY_MS, "KUBERNETES_SHUTDOWN_DELAY_MS",
  ) ?? 0;
  const shutdownGracePeriodMs = readOptionalNonNegativeInteger(
    environment.KUBERNETES_SHUTDOWN_GRACE_PERIOD_MS, "KUBERNETES_SHUTDOWN_GRACE_PERIOD_MS",
  ) ?? 30_000;
  const terminatedPodGcThreshold = readOptionalNonNegativeInteger(
    environment.KUBERNETES_TERMINATED_POD_GC_THRESHOLD, "KUBERNETES_TERMINATED_POD_GC_THRESHOLD",
  ) ?? 12_500;
  const gateOverrides = parseFeatureGates(environment.KUBERNETES_FEATURE_GATES);
  for (const [gate, variable] of Object.entries({
    GenericWorkload: "KUBERNETES_GENERIC_WORKLOAD",
    CompositePodGroup: "KUBERNETES_COMPOSITE_POD_GROUP",
    TopologyAwareWorkloadScheduling: "KUBERNETES_TOPOLOGY_AWARE_WORKLOAD_SCHEDULING",
    TaintTolerationComparisonOperators: "KUBERNETES_TAINT_TOLERATION_COMPARISON_OPERATORS",
  })) {
    const value = environment[variable];
    if (value === undefined || value.trim() === "") continue;
    const enabled = readBoolean(value, variable, false);
    if (gateOverrides[gate] !== undefined && gateOverrides[gate] !== enabled) {
      throw new Error(`${variable} conflicts with KUBERNETES_FEATURE_GATES for ${gate}`);
    }
    gateOverrides[gate] = enabled;
  }
  const featureGates = resolveFeatureGates(gateOverrides, environment.KUBERNETES_FEATURE_GATE_VERSION || emulationVersion);
  const genericWorkloadEnabled = featureGates.GenericWorkload === true;
  const compositePodGroupEnabled = featureGates.CompositePodGroup === true;
  const topologyAwareWorkloadScheduling = featureGates.TopologyAwareWorkloadScheduling === true;
  const taintTolerationComparisonOperators = featureGates.TaintTolerationComparisonOperators === true;
  const csiVolumeGroupSnapshotEnabled = featureGates.CSIVolumeGroupSnapshot === true;
  const schedulerConfiguration = readSchedulerConfiguration(environment.KUBERNETES_SCHEDULER_CONFIG_FILE, {
    nodeDeclaredFeatures: featureGates.NodeDeclaredFeatures === true,
    storageCapacityScoring: featureGates.StorageCapacityScoring === true,
    resizePreemption: featureGates.InPlacePodVerticalScalingSchedulerPreemption === true,
    genericWorkload: genericWorkloadEnabled,
    topologyAwareWorkloadScheduling,
  });

  const rootCaFile = environment.KUBERNETES_ROOT_CA_FILE;
  const rootCaBundle = rootCaFile ? validateRootCaBundle(readFileSync(rootCaFile, "utf8")) : undefined;
  const componentCertificate = environment.KUBERNETES_COMPONENT_TLS_CERT_FILE || undefined;
  const componentKey = environment.KUBERNETES_COMPONENT_TLS_KEY_FILE || undefined;
  if ((componentCertificate === undefined) !== (componentKey === undefined)) {
    throw new Error("KUBERNETES_COMPONENT_TLS_CERT_FILE and KUBERNETES_COMPONENT_TLS_KEY_FILE must be set together");
  }
  const componentTlsCertificate = componentCertificate ?? (environment.KUBERNETES_TLS_CERT_FILE || undefined);
  const componentTlsKey = componentKey ?? (environment.KUBERNETES_TLS_KEY_FILE || undefined);
  const componentTls = componentTlsCertificate === undefined || componentTlsKey === undefined ? undefined : {
    certificate: componentTlsCertificate,
    key: componentTlsKey,
    clientCa: environment.KUBERNETES_CLIENT_CA_FILE || undefined,
    requestHeaderCa: environment.KUBERNETES_REQUESTHEADER_CLIENT_CA_FILE || undefined,
  };
  const componentHost = environment.KUBERNETES_COMPONENT_BIND?.trim() || "127.0.0.1";
  const schedulerSecurePort = componentPort(environment.KUBERNETES_SCHEDULER_SECURE_PORT, "KUBERNETES_SCHEDULER_SECURE_PORT", 10259);
  const controllerSecurePort = componentPort(
    environment.KUBERNETES_CONTROLLER_MANAGER_SECURE_PORT, "KUBERNETES_CONTROLLER_MANAGER_SECURE_PORT", 10257,
  );
  const componentTlsReloadIntervalMs = readOptionalInteger(
    environment.KUBERNETES_TLS_RELOAD_INTERVAL_MS, "KUBERNETES_TLS_RELOAD_INTERVAL_MS",
  );
  const server = await startApiServer({
    clusterTrustBundle: featureGates.ClusterTrustBundle === true,
    clusterTrustBundleProjection: featureGates.ClusterTrustBundleProjection === true,
    podCertificateRequest: featureGates.PodCertificateRequest === true,
    coordinatedLeaderElection: featureGates.CoordinatedLeaderElection === true,
    runtimeConfig: environment.KUBERNETES_RUNTIME_CONFIG,
    emulationVersion,
    runtimeConfigEmulationForwardCompatible: readBoolean(environment.KUBERNETES_RUNTIME_CONFIG_EMULATION_FORWARD_COMPATIBLE,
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
    embeddedServiceAccountController: false,
    corsAllowedOrigins: readList(environment.KUBERNETES_API_CORS_ALLOWED_ORIGINS),
    advertiseAddress: environment.KUBERNETES_API_ADVERTISE_ADDRESS || undefined,
    advertisePort: readOptionalInteger(environment.KUBERNETES_API_ADVERTISE_PORT, "KUBERNETES_API_ADVERTISE_PORT"),
    bearerToken: environment.KUBERNETES_API_TOKEN,
    tokenAuthFile: environment.KUBERNETES_TOKEN_AUTH_FILE || undefined,
    tokenWebhookConfigFile: environment.KUBERNETES_AUTHENTICATION_TOKEN_WEBHOOK_CONFIG_FILE || undefined,
    authenticationConfigFile: environment.KUBERNETES_AUTHENTICATION_CONFIG_FILE || undefined,
    egressSelectorConfigFile: environment.KUBERNETES_EGRESS_SELECTOR_CONFIG_FILE || undefined,
    tokenWebhookCacheTtlMs: readOptionalNonNegativeInteger(
      environment.KUBERNETES_AUTHENTICATION_TOKEN_WEBHOOK_CACHE_TTL_MS,
      "KUBERNETES_AUTHENTICATION_TOKEN_WEBHOOK_CACHE_TTL_MS",
    ),
    tokenWebhookTimeoutMs: readOptionalInteger(
      environment.KUBERNETES_AUTHENTICATION_TOKEN_WEBHOOK_TIMEOUT_MS,
      "KUBERNETES_AUTHENTICATION_TOKEN_WEBHOOK_TIMEOUT_MS",
    ),
    tokenWebhookVersion: readTokenWebhookVersion(environment.KUBERNETES_AUTHENTICATION_TOKEN_WEBHOOK_VERSION),
    serviceClusterIPRanges: readList(environment.KUBERNETES_SERVICE_CLUSTER_IP_RANGES),
    serviceNodePortRange: environment.KUBERNETES_SERVICE_NODE_PORT_RANGE?.trim() || undefined,
    nodeStreamScheme: readNodeStreamScheme(environment.KUBERNETES_API_NODE_SCHEME),
    nodeStreamPort: readOptionalInteger(environment.KUBERNETES_API_NODE_PORT, "KUBERNETES_API_NODE_PORT"),
    nodeStreamPreferredAddressTypes: readList(environment.KUBERNETES_API_NODE_PREFERRED_ADDRESS_TYPES),
    nodeStreamBearerToken: environment.KUBERNETES_API_NODE_BEARER_TOKEN || undefined,
    nodeStreamTlsCaFile: environment.KUBERNETES_API_NODE_TLS_CA_FILE || undefined,
    clientCaFile: environment.KUBERNETES_CLIENT_CA_FILE || undefined,
    requestHeaderClientCaFile: environment.KUBERNETES_REQUESTHEADER_CLIENT_CA_FILE || undefined,
    requestHeaderAllowedNames: readList(environment.KUBERNETES_REQUESTHEADER_ALLOWED_NAMES),
    requestHeaderUsernameHeaders: readList(environment.KUBERNETES_REQUESTHEADER_USERNAME_HEADERS),
    requestHeaderUidHeaders: readList(environment.KUBERNETES_REQUESTHEADER_UID_HEADERS),
    requestHeaderGroupHeaders: readList(environment.KUBERNETES_REQUESTHEADER_GROUP_HEADERS),
    requestHeaderExtraHeaderPrefixes: readList(environment.KUBERNETES_REQUESTHEADER_EXTRA_HEADER_PREFIXES),
    aggregationProxyClientCertFile: environment.KUBERNETES_AGGREGATION_PROXY_CLIENT_CERT_FILE || undefined,
    aggregationProxyClientKeyFile: environment.KUBERNETES_AGGREGATION_PROXY_CLIENT_KEY_FILE || undefined,
    tlsCertificateFile: environment.KUBERNETES_TLS_CERT_FILE,
    tlsKeyFile: environment.KUBERNETES_TLS_KEY_FILE,
    tlsReloadIntervalMs: readOptionalInteger(environment.KUBERNETES_TLS_RELOAD_INTERVAL_MS, "KUBERNETES_TLS_RELOAD_INTERVAL_MS"),
    serviceAccountSigningKeyFile: environment.KUBERNETES_SERVICE_ACCOUNT_SIGNING_KEY_FILE || undefined,
    serviceAccountKeyFiles: readList(environment.KUBERNETES_SERVICE_ACCOUNT_KEY_FILES),
    serviceAccountIssuer: environment.KUBERNETES_SERVICE_ACCOUNT_ISSUER || undefined,
    apiAudiences: readList(environment.KUBERNETES_API_AUDIENCES),
    serviceAccountJwksUri: environment.KUBERNETES_SERVICE_ACCOUNT_JWKS_URI || undefined,
    serviceAccountMaxTokenExpirationSeconds: readOptionalInteger(
      environment.KUBERNETES_SERVICE_ACCOUNT_MAX_TOKEN_EXPIRATION_SECONDS,
      "KUBERNETES_SERVICE_ACCOUNT_MAX_TOKEN_EXPIRATION_SECONDS",
    ),
    auditPolicyFile: environment.KUBERNETES_AUDIT_POLICY_FILE || undefined,
    podSecurityConfigFile: environment.KUBERNETES_POD_SECURITY_CONFIG_FILE || undefined,
    auditLogPath: environment.KUBERNETES_AUDIT_LOG_PATH || undefined,
    auditLogMaxSizeBytes: readOptionalInteger(
      environment.KUBERNETES_AUDIT_LOG_MAX_SIZE_BYTES,
      "KUBERNETES_AUDIT_LOG_MAX_SIZE_BYTES",
    ),
    auditLogMaxBackups: readOptionalNonNegativeInteger(
      environment.KUBERNETES_AUDIT_LOG_MAX_BACKUPS,
      "KUBERNETES_AUDIT_LOG_MAX_BACKUPS",
    ),
    auditWebhookConfigFile: environment.KUBERNETES_AUDIT_WEBHOOK_CONFIG_FILE || undefined,
    auditWebhookTimeoutMs: readOptionalInteger(
      environment.KUBERNETES_AUDIT_WEBHOOK_TIMEOUT_MS,
      "KUBERNETES_AUDIT_WEBHOOK_TIMEOUT_MS",
    ),
    auditWebhookBatchSize: readOptionalInteger(
      environment.KUBERNETES_AUDIT_WEBHOOK_BATCH_SIZE,
      "KUBERNETES_AUDIT_WEBHOOK_BATCH_SIZE",
    ),
    auditWebhookBufferSize: readOptionalInteger(
      environment.KUBERNETES_AUDIT_WEBHOOK_BUFFER_SIZE,
      "KUBERNETES_AUDIT_WEBHOOK_BUFFER_SIZE",
    ),
    auditWebhookMaxWaitMs: readOptionalInteger(
      environment.KUBERNETES_AUDIT_WEBHOOK_MAX_WAIT_MS,
      "KUBERNETES_AUDIT_WEBHOOK_MAX_WAIT_MS",
    ),
    auditWebhookInitialBackoffMs: readOptionalInteger(
      environment.KUBERNETES_AUDIT_WEBHOOK_INITIAL_BACKOFF_MS,
      "KUBERNETES_AUDIT_WEBHOOK_INITIAL_BACKOFF_MS",
    ),
    apiPriorityAndFairnessMaxRequestsInFlight: readOptionalNonNegativeInteger(
      environment.KUBERNETES_APF_MAX_REQUESTS_INFLIGHT,
      "KUBERNETES_APF_MAX_REQUESTS_INFLIGHT",
    ),
    apiPriorityAndFairnessMaxMutatingRequestsInFlight: readOptionalNonNegativeInteger(
      environment.KUBERNETES_APF_MAX_MUTATING_REQUESTS_INFLIGHT,
      "KUBERNETES_APF_MAX_MUTATING_REQUESTS_INFLIGHT",
    ),
    apiPriorityAndFairnessQueueWaitMs: readOptionalInteger(
      environment.KUBERNETES_APF_QUEUE_WAIT_MS,
      "KUBERNETES_APF_QUEUE_WAIT_MS",
    ),
    shutdownDelayMs,
    shutdownGracePeriodMs,
    shutdownWatchTerminationGracePeriodMs: readOptionalNonNegativeInteger(
      environment.KUBERNETES_SHUTDOWN_WATCH_TERMINATION_GRACE_PERIOD_MS,
      "KUBERNETES_SHUTDOWN_WATCH_TERMINATION_GRACE_PERIOD_MS",
    ),
    shutdownSendRetryAfter: readBoolean(
      environment.KUBERNETES_SHUTDOWN_SEND_RETRY_AFTER,
      "KUBERNETES_SHUTDOWN_SEND_RETRY_AFTER",
      false,
    ),
    ...(options.apiServer ?? {}),
    host: options.apiServer?.host ?? environment.KUBERNETES_API_BIND ?? "127.0.0.1",
    port: options.apiServer?.port ?? (options.cli ? readPort(environment.KUBERNETES_API_PORT) : 0),
    store: options.apiServer?.store ?? createStore(configuredEventTtlSeconds),
  });

  /** What a component that needs leader election writes with. Each write fails once this instance may no longer lead. */
  function leaderAccess(component: string) {
    const leadership = new ComponentLeadership(component);
    const fence = <Arguments extends unknown[], Result>(write: (...values: Arguments) => Promise<Result>) => fenceWrite(leadership, write);
    return {
      leadership, fence,
      store: fenceControllerStore(server.controllerStore, leadership),
      updateObject: fence(server.updateObjectFromGarbageCollector.bind(server)),
      deleteObject: fence(server.deleteObjectFromGarbageCollector.bind(server)),
    };
  }

  const manager = leaderAccess("kube-controller-manager");
  const rootCaPublisher = new RootCaPublisher(manager.store, server.registry, rootCaBundle);

  const shutdownAbort = new AbortController();
  const leaderElectionEnabled = readBoolean(environment.KUBERNETES_LEADER_ELECTION, "KUBERNETES_LEADER_ELECTION", options.cli === true);
  const storageVersionMigratorEnabled = readBoolean(
    environment.KUBERNETES_STORAGE_VERSION_MIGRATOR, "KUBERNETES_STORAGE_VERSION_MIGRATOR", true,
  );
  const csiControllerEndpoints = readCsiControllerEndpoints(environment.KUBERNETES_CSI_CONTROLLER_ENDPOINTS);
  const snapshotCommonControllerEnabled = readBoolean(
    environment.KUBERNETES_SNAPSHOT_COMMON_CONTROLLER, "KUBERNETES_SNAPSHOT_COMMON_CONTROLLER", true,
  );
  const certificateAuthorities = readCertificateAuthorities(environment);
  const cloudProviderSocket = environment.KUBERNETES_CLOUD_PROVIDER_SOCKET?.trim();
  const cloudClusterName = environment.KUBERNETES_CLOUD_CLUSTER_NAME?.trim() || "kubernetes";
  const nodeCidrAllocation = readBoolean(environment.KUBERNETES_NODE_CIDR_ALLOCATION, "KUBERNETES_NODE_CIDR_ALLOCATION", false);
  const nodeCidrClusterCidrs = readList(environment.KUBERNETES_NODE_CIDR_CLUSTER_CIDRS);
  const cloudClusterCidrs = readList(environment.KUBERNETES_CLOUD_CLUSTER_CIDRS) ?? nodeCidrClusterCidrs;
  const nodeCidrOptions = nodeCidrAllocation ? {
    clusterCidrs: nodeCidrClusterCidrs ?? [],
    serviceCidrs: readList(environment.KUBERNETES_SERVICE_CLUSTER_IP_RANGES) ?? ["10.96.0.0/12"],
    ipv4Mask: readOptionalNonNegativeInteger(environment.KUBERNETES_NODE_CIDR_IPV4_MASK, "KUBERNETES_NODE_CIDR_IPV4_MASK"),
    ipv6Mask: readOptionalNonNegativeInteger(environment.KUBERNETES_NODE_CIDR_IPV6_MASK, "KUBERNETES_NODE_CIDR_IPV6_MASK"),
  } : undefined;
  const nodeCidrController = nodeCidrOptions === undefined ? undefined :
    new NodeCidrController(manager.store, server.registry, nodeCidrOptions);
  const leaderElectionNamespace = environment.KUBERNETES_LEADER_ELECTION_NAMESPACE?.trim() || "kube-system";
  const leaderElectionIdentity = environment.KUBERNETES_LEADER_ELECTION_IDENTITY?.trim() ||
    `${hostname()}_${process.pid}_${randomUUID()}`;
  const leaderElectionOptions = {
    namespace: leaderElectionNamespace,
    identity: leaderElectionIdentity,
    leaseDurationSeconds: readOptionalInteger(
      environment.KUBERNETES_LEADER_ELECTION_LEASE_DURATION_SECONDS,
      "KUBERNETES_LEADER_ELECTION_LEASE_DURATION_SECONDS",
    ) ?? 15,
    renewDeadlineMs: (readOptionalInteger(
      environment.KUBERNETES_LEADER_ELECTION_RENEW_DEADLINE_SECONDS,
      "KUBERNETES_LEADER_ELECTION_RENEW_DEADLINE_SECONDS",
    ) ?? 10) * 1_000,
    retryPeriodMs: (readOptionalInteger(
      environment.KUBERNETES_LEADER_ELECTION_RETRY_PERIOD_SECONDS,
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

  const podGarbageCollector = new PodGarbageCollector(manager.store, server.registry,
    manager.fence(server.forceDeletePodFromController.bind(server)),
    { terminatedPodThreshold: terminatedPodGcThreshold });
  const endpointSliceMirroring = new EndpointSliceMirroringController(manager.store, server.registry,
    (resource, slice) => manager.deleteObject(resource, slice, "Background", true));

  const componentServers = (options.componentServers ?? options.cli ?? false) ? [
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
  })) : [];
  try {
    for (const component of componentServers) await component.start();
  } catch (error) {
    await Promise.allSettled(componentServers.map((component) => component.close()));
    await server.close();
    await server.store.close?.();
    throw error;
  }

  const runWithLeadership = (
    name: string, leadership: ComponentLeadership, runAsLeader: (signal: AbortSignal) => Promise<void>,
    election = elections.get(name),
  ): Promise<void> => {
    if (election === undefined) {
      leadership.begin(permanentLeadership);
      return runAsLeader(shutdownAbort.signal);
    }
    return election.run(shutdownAbort.signal, (signal, term) => {
      leadership.begin(term);
      return runAsLeader(signal);
    });
  };

  const coordinator = leaderAccess("leader-election-controller");
  const coordinatedElectionTask = featureGates.CoordinatedLeaderElection === true
    ? runWithLeadership("leader-election-controller", coordinator.leadership, (signal) => new CoordinatedLeaderElectionController(
      coordinator.store, server.registry,
      (resource, candidate) => coordinator.deleteObject(resource, candidate, "Background", true),
    ).run(signal), new LeaseLeaderElection(server.controllerStore, server.registry, {
      ...leaderElectionOptions, namespace: "kube-system", leaseName: "leader-election-controller",
      componentName: "kube-apiserver",
    })).catch((error: unknown) => {
      console.error("coordinated leader election controller stopped unexpectedly", error);
      failed = true;
    })
    : Promise.resolve();

  const schedulerAccess = leaderAccess("kube-scheduler");
  const schedulerTask = runWithLeadership("kube-scheduler", schedulerAccess.leadership, (signal) => {
    const scheduler = new DefaultScheduler(fenceControllerStore(server.schedulerStore, schedulerAccess.leadership), server.registry, {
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
      onPreempt: schedulerAccess.fence(server.preemptPods.bind(server)),
      onPreemptWorkload: schedulerAccess.fence(server.preemptWorkloadPods.bind(server)),
      onPreemptResize: schedulerAccess.fence(server.preemptResizePods.bind(server)),
    });
    return scheduler.run(signal);
  }).catch((error: unknown) => {
    console.error("scheduler stopped unexpectedly", error);
    failed = true;
  });

  const cloud = leaderAccess("cloud-controller-manager");
  const cloudControllerTask = cloudProviderSocket ? runWithLeadership("cloud-controller-manager", cloud.leadership, async (signal) => {
    const adapter = new UnixCloudProvider(cloudProviderSocket);
    while (!signal.aborted) {
      try {
        const provider = await adapter.connect(signal);
        await new CloudController(cloud.store, server.registry, provider, {
          clusterName: cloudClusterName,
          clusterCidrs: cloudClusterCidrs,
          finalize: cloud.updateObject,
          deleteNode: (resource, object) => cloud.deleteObject(resource, object, "Background"),
        }).run(signal);
      } catch (error) {
        if (signal.aborted) return;
        console.error("cloud controller connection failed", error);
        await waitForAbort(signal, 5_000);
      }
    }
  }).catch((error: unknown) => {
    console.error("cloud controller stopped unexpectedly", error);
    failed = true;
  }) : Promise.resolve();

  const controllerManagerTask = runWithLeadership("kube-controller-manager", manager.leadership, async (signal) => {
    const controllers: Array<{ name: string; run: () => Promise<void> }> = [
      { name: "Certificate controller", run: () => new CertificateController(manager.store, server.registry, {
        signers: certificateAuthorities,
      }).run(signal) },
      { name: "Node lifecycle controller", run: () => new NodeLifecycleController(manager.store, server.registry).run(signal) },
      { name: "Pod garbage collector", run: () => podGarbageCollector.run(signal) },
      { name: "ServiceCIDR controller", run: () => new ServiceCIDRController(manager.store, server.registry,
        manager.updateObject).run(signal) },
      { name: "Taint eviction controller", run: () => new TaintEvictionController(manager.store, server.registry, {
        evict: manager.fence(server.evictPodForTaint.bind(server)),
        evictReadsCurrentObjects: true,
        evictionConcurrency: 16,
      }).run(signal) },
      ...(nodeCidrController === undefined ? [] : [{ name: "Node CIDR controller", run: () => nodeCidrController.run(signal) }]),
      ...(genericWorkloadEnabled ? [{ name: "workload protection controller",
        run: () => new WorkloadProtectionController(manager.store, server.registry,
          manager.updateObject).run(signal),
      }] : []),
      ...(storageVersionMigratorEnabled ? [{
        name: "storage version migration controller",
        run: () => new StorageVersionMigrationController(manager.store, server.registry,
          manager.fence(server.rewriteObjectForStorageMigration.bind(server)),
          (resource, options) => server.storageMigrationPage(resource, options)).run(signal),
      }] : []),
      { name: "cluster role aggregation controller", run: () => new ClusterRoleAggregationController(manager.store, server.registry).run(signal) },
      { name: "service account controller", run: () => new ServiceAccountController(manager.store, server.registry).run(signal) },
      ...(rootCaBundle === undefined ? [] : [{ name: "root CA publisher", run: () => rootCaPublisher.run(signal) }]),
      ...(server.serviceAccountTokens === undefined ? [] : [{
        name: "service account token controller",
        run: () => new ServiceAccountTokenController(manager.store, server.registry, server.serviceAccountTokens!,
          rootCaBundle, (resource, secret) => manager.deleteObject(resource, secret, "Background")).run(signal),
      }]),
      ...(server.serviceAccountTokens === undefined ? [] : [{
        name: "legacy token cleaner",
        run: () => new LegacyTokenCleaner(manager.store, server.registry,
          (resource, secret) => manager.deleteObject(resource, secret, "Background", true)).run(signal),
      }]),
      { name: "persistent volume controller", run: () => new PersistentVolumeController(manager.store, server.registry).run(signal) },
      { name: "FlexVolume controller", run: () => new FlexVolumeController(manager.store, server.registry).run(signal) },
      { name: "volume protection controller", run: () => new VolumeProtectionController(manager.store, server.registry,
        manager.updateObject).run(signal) },
      { name: "ephemeral volume controller", run: () => new EphemeralVolumeController(manager.store, server.registry).run(signal) },
      ...(snapshotCommonControllerEnabled ? [{
        name: "snapshot common controller",
        run: () => new SnapshotCommonController(manager.store, server.registry,
          manager.updateObject,
          csiVolumeGroupSnapshotEnabled).run(signal),
      }] : []),
      { name: "ResourceClaim controller", run: () => new ResourceClaimController(manager.store, server.registry).run(signal) },
      {
        name: "CSI controller manager",
        run: () => new CsiControllerManager(manager.store, server.registry, {
          endpoints: csiControllerEndpoints,
          volumeGroupSnapshots: csiVolumeGroupSnapshotEnabled,
        }).run(signal),
      },
      {
        name: "service endpoint controller",
        run: () => new ServiceEndpointController(manager.store, server.registry, { concurrentServiceEndpointSyncs }).run(signal),
      },
      { name: "EndpointSlice mirroring controller", run: () => endpointSliceMirroring.run(signal) },
      { name: "cluster DNS endpoint controller", run: () => new ClusterDnsEndpointController(manager.store, server.registry).run(signal) },
      { name: "replica controller", run: () => new ReplicaController(manager.store, server.registry, {
        deletePod: (resource, pod) => manager.deleteObject(resource, pod, "Background"),
        podDeletionCost: featureGates.PodDeletionCost === true,
      }).run(signal) },
      { name: "deployment controller", run: () => new DeploymentController(manager.store, server.registry).run(signal) },
      { name: "daemon set controller", run: () => new DaemonSetController(manager.store, server.registry, {
        deletePod: (resource, pod) => manager.deleteObject(resource, pod, "Background"),
      }).run(signal) },
      { name: "stateful set controller", run: () => new StatefulSetController(manager.store, server.registry, {
        deletePod: (resource, pod) => manager.deleteObject(resource, pod, "Background"),
      }).run(signal) },
      { name: "Job controller", run: () => new JobController(manager.store, server.registry, {
        deletePod: (resource, pod) => manager.deleteObject(resource, pod, "Background"),
      }).run(signal) },
      { name: "CronJob controller", run: () => new CronJobController(manager.store, server.registry).run(signal) },
      {
        name: "garbage collector controller",
        run: () => new GarbageCollectorController(
          manager.store,
          server.registry,
          manager.updateObject,
          manager.deleteObject,
        ).run(signal),
      },
      {
        name: "namespace controller",
        run: () => new NamespaceController(
          manager.store,
          server.registry,
          manager.deleteObject,
          manager.fence(server.finalizeNamespaceFromController.bind(server)),
          { resourceClient: server.namespaceResourceClient },
        ).run(signal),
      },
      { name: "ResourceQuota controller", run: () => manager.fence(server.resourceQuotaController.run.bind(server.resourceQuotaController))(signal) },
      { name: "validating admission policy status controller", run: () => new ValidatingPolicyStatusController(manager.store, server.registry).run(signal) },
      { name: "PodDisruptionBudget controller", run: () => new DisruptionBudgetController(manager.store, server.registry).run(signal) },
      {
        name: "APIService availability controller",
        run: () => new ApiServiceAvailabilityController(
          manager.store,
          server.registry,
          (apiService) => server.checkApiService(apiService),
        ).run(signal),
      },
      {
        name: "HorizontalPodAutoscaler controller",
        run: () => new HorizontalPodAutoscalerController(manager.store, server.registry, {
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
        failed = true;
      }
    }));
  }).catch((error: unknown) => {
    console.error("controller manager stopped unexpectedly", error);
    failed = true;
  });

  let closing: Promise<void> | undefined;
  return {
    server,
    shutdownTimeoutMs: Math.min(2_147_483_647, shutdownDelayMs + shutdownGracePeriodMs + 5_000),
    close(): Promise<void> {
      return closing ??= (async () => {
        shutdownAbort.abort();
        try {
          const results = await Promise.allSettled([
            server.close(),
            ...componentServers.map((component) => component.close()),
            schedulerTask,
            controllerManagerTask,
            cloudControllerTask,
            coordinatedElectionTask,
          ]);
          const rejected = results.find((result) => result.status === "rejected");
          if (rejected?.status === "rejected") throw rejected.reason;
          if (failed) throw new Error("A cluster component stopped unexpectedly");
        } finally {
          await server.store.close?.();
        }
      })();
    },
  };
}
