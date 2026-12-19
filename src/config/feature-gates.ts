export type FeatureStage = "Alpha" | "Beta" | "GA" | "Deprecated";

export interface FeatureSpec {
  version: number;
  stage: FeatureStage;
  default: boolean;
  locked?: boolean;
}

export interface FeatureDefinition {
  specs: readonly FeatureSpec[];
  requires?: readonly string[];
}

// Lifecycle values from Kubernetes v1.37.0, pkg/features/kube_features.go.
export const kubernetesFeatures: Record<string, FeatureDefinition> = {
  MemoryQoS: { specs: [
    { version: 22, stage: "Alpha", default: false }, { version: 37, stage: "Beta", default: true },
  ] },
  ClusterTrustBundle: { specs: [
    { version: 27, stage: "Alpha", default: false }, { version: 33, stage: "Beta", default: false },
    { version: 37, stage: "GA", default: true },
  ] },
  ClusterTrustBundleProjection: { specs: [
    { version: 29, stage: "Alpha", default: false }, { version: 33, stage: "Beta", default: false },
    { version: 37, stage: "GA", default: true },
  ], requires: ["ClusterTrustBundle"] },
  PodCertificateRequest: { specs: [
    { version: 34, stage: "Alpha", default: false }, { version: 35, stage: "Beta", default: false },
    { version: 37, stage: "GA", default: true },
  ] },
  CoordinatedLeaderElection: { specs: [
    { version: 31, stage: "Alpha", default: false }, { version: 33, stage: "Beta", default: false },
  ] },
  NodeSwap: { specs: [{ version: 34, stage: "GA", default: true, locked: true }] },
  PreferSameTrafficDistribution: { specs: [{ version: 35, stage: "GA", default: true, locked: true }] },
  DynamicResourceAllocation: { specs: [{ version: 35, stage: "GA", default: true, locked: true }] },
  ResourceHealthStatus: { specs: [
    { version: 31, stage: "Alpha", default: false }, { version: 36, stage: "Beta", default: true },
  ], requires: ["DynamicResourceAllocation"] },
  ResourceHealthStatusMessage: { specs: [{ version: 36, stage: "Beta", default: true }], requires: ["ResourceHealthStatus"] },
  KubeletPodResourcesListUseActivePods: { specs: [{ version: 34, stage: "Deprecated", default: true }] },
  KubeletPodResourcesGet: { specs: [
    { version: 34, stage: "Beta", default: true }, { version: 36, stage: "GA", default: true, locked: true },
  ] },
  KubeletPodResourcesDynamicResources: { specs: [
    { version: 34, stage: "Beta", default: true }, { version: 36, stage: "GA", default: true, locked: true },
  ] },
  CPUManagerPolicyAlphaOptions: { specs: [{ version: 23, stage: "Alpha", default: false }] },
  CPUManagerPolicyBetaOptions: { specs: [{ version: 23, stage: "Beta", default: true }] },
  DisableCPUQuotaWithExclusiveCPUs: { specs: [
    { version: 33, stage: "Beta", default: true }, { version: 36, stage: "Deprecated", default: true },
    { version: 37, stage: "Deprecated", default: true, locked: true },
  ] },
  PodLevelResourceManagers: { specs: [
    { version: 36, stage: "Alpha", default: false }, { version: 37, stage: "Beta", default: false },
  ], requires: ["PodLevelResources"] },
  SizeBasedListCostEstimate: { specs: [{ version: 34, stage: "Beta", default: true }] },
  StrictIPCIDRValidation: { specs: [
    { version: 33, stage: "Alpha", default: false }, { version: 36, stage: "Beta", default: true },
  ] },
  VolumeLimitScaling: { specs: [
    { version: 35, stage: "Alpha", default: false }, { version: 37, stage: "Beta", default: true },
  ] },
  StorageCapacityScoring: { specs: [
    { version: 35, stage: "Alpha", default: false }, { version: 37, stage: "Beta", default: true },
  ] },
  GracefulNodeShutdown: { specs: [{ version: 35, stage: "Beta", default: true }] },
  GracefulNodeShutdownBasedOnPodPriority: { specs: [{ version: 35, stage: "Beta", default: true }] },
  HugepageAwareEviction: { specs: [{ version: 37, stage: "Beta", default: true }] },
  HostnameOverride: { specs: [
    { version: 34, stage: "Alpha", default: false }, { version: 35, stage: "Beta", default: true },
    { version: 37, stage: "GA", default: true, locked: true },
  ] },
  AtomicWriteVolumeUserFields: { specs: [{ version: 37, stage: "Alpha", default: false }] },
  VolumeBindMountOptions: { specs: [{ version: 37, stage: "Alpha", default: false }] },
  EmptyDirVolumeMode: { specs: [{ version: 37, stage: "Alpha", default: false }] },
  EnvFiles: { specs: [
    { version: 34, stage: "Alpha", default: false }, { version: 35, stage: "Beta", default: true },
  ] },
  UserNamespacesSupport: { specs: [
    { version: 33, stage: "Beta", default: true }, { version: 36, stage: "GA", default: true, locked: true },
  ] },
  UserNamespacesHostNetworkSupport: { specs: [{ version: 35, stage: "Alpha", default: false }],
    requires: ["UserNamespacesSupport", "NodeDeclaredFeatures"] },
  ProcMountType: { specs: [
    { version: 33, stage: "Beta", default: true }, { version: 36, stage: "GA", default: true, locked: true },
  ], requires: ["UserNamespacesSupport"] },
  ImageVolume: { specs: [
    { version: 35, stage: "Beta", default: true }, { version: 36, stage: "GA", default: true, locked: true },
  ] },
  ImageVolumeWithDigest: { specs: [{ version: 35, stage: "Alpha", default: false }], requires: ["ImageVolume"] },
  RuntimeClassInImageCriApi: { specs: [{ version: 29, stage: "Alpha", default: false }] },
  ImageMaximumGCAge: { specs: [{ version: 35, stage: "GA", default: true, locked: true }] },
  KubeletEnsureSecretPulledImages: { specs: [
    { version: 33, stage: "Alpha", default: false }, { version: 35, stage: "Beta", default: true },
  ] },
  H2CContainerProbe: { specs: [{ version: 37, stage: "Alpha", default: false }], requires: ["NodeDeclaredFeatures"] },
  ContainerStopSignals: { specs: [{ version: 33, stage: "Alpha", default: false }] },
  GRPCContainerProbeTLS: { specs: [{ version: 37, stage: "Alpha", default: false }] },
  NodeDeclaredFeatures: { specs: [
    { version: 35, stage: "Alpha", default: false }, { version: 36, stage: "Beta", default: true },
    { version: 37, stage: "GA", default: true, locked: true },
  ] },
  InPlacePodVerticalScaling: { specs: [
    { version: 35, stage: "GA", default: true, locked: true },
  ] },
  InPlacePodVerticalScalingSchedulerPreemption: { specs: [{ version: 37, stage: "Alpha", default: false }] },
  InPlacePodLevelResourcesVerticalScaling: { specs: [
    { version: 35, stage: "Alpha", default: false }, { version: 36, stage: "Beta", default: true },
  ], requires: ["InPlacePodVerticalScaling", "PodLevelResources", "NodeDeclaredFeatures"] },
  PodLevelResources: { specs: [
    { version: 32, stage: "Alpha", default: false }, { version: 34, stage: "Beta", default: true },
  ] },
  PodDeletionCost: { specs: [
    { version: 21, stage: "Alpha", default: false }, { version: 22, stage: "Beta", default: true },
  ] },
  PodLevelResourcesFixDefaulting: { specs: [{ version: 37, stage: "Beta", default: true }], requires: ["PodLevelResources"] },
  PodLevelResourcesFixKubeletQOSClass: { specs: [{ version: 37, stage: "Beta", default: true }], requires: ["PodLevelResources"] },
  HPAScaleToZero: { specs: [
    { version: 35, stage: "Alpha", default: false }, { version: 37, stage: "Beta", default: true },
  ] },
  HPAGeneration: { specs: [{ version: 37, stage: "Beta", default: true }] },
  HPAConfigurableTolerance: { specs: [
    { version: 35, stage: "Beta", default: true }, { version: 37, stage: "GA", default: true, locked: true },
  ] },
  GenericWorkload: { specs: [
    { version: 35, stage: "Alpha", default: false },
    { version: 37, stage: "Beta", default: false },
  ] },
  PodGroupPreemptionPolicy: { specs: [{ version: 37, stage: "Alpha", default: false }], requires: ["GenericWorkload"] },
  CompositePodGroup: { specs: [{ version: 37, stage: "Alpha", default: false }],
    requires: ["GenericWorkload", "TopologyAwareWorkloadScheduling"] },
  TopologyAwareWorkloadScheduling: { specs: [{ version: 36, stage: "Alpha", default: false }], requires: ["GenericWorkload"] },
  TaintTolerationComparisonOperators: { specs: [{ version: 35, stage: "Alpha", default: false }] },
  ServiceAccountNodeAudienceRestriction: { specs: [{ version: 33, stage: "Beta", default: true }] },
  CSIVolumeGroupSnapshot: { specs: [{ version: 35, stage: "Beta", default: false }] },
  StatefulSetRecreateStrategy: { specs: [{ version: 37, stage: "Alpha", default: false }] },
  MaxUnavailableStatefulSet: { specs: [
    { version: 24, stage: "Alpha", default: false }, { version: 35, stage: "Beta", default: false },
    { version: 37, stage: "Beta", default: true },
  ] },
};

export function parseFeatureGates(value: string | undefined): Record<string, boolean> {
  const result: Record<string, boolean> = Object.create(null) as Record<string, boolean>;
  if (!value?.trim()) return result;
  for (const entry of value.split(",")) {
    const match = /^\s*([A-Za-z][A-Za-z0-9]*)\s*=\s*(1|t|T|TRUE|true|True|0|f|F|FALSE|false|False)\s*$/.exec(entry);
    if (!match) throw new Error(`invalid feature gate entry: ${entry}`);
    result[match[1]!] = /^(1|t|T|TRUE|true|True)$/.test(match[2]!);
  }
  return result;
}

export function resolveFeatureGates(
  overrides: Record<string, boolean> = {}, version = "1.37",
  definitions: Record<string, FeatureDefinition> = kubernetesFeatures,
): Readonly<Record<string, boolean>> {
  const match = /^1\.(\d+)$/.exec(version);
  const minor = match ? Number(match[1]) : NaN;
  if (!Number.isSafeInteger(minor) || minor < 35 || minor > 37) {
    throw new Error("feature gate version must be 1.35, 1.36, or 1.37");
  }
  const specs = new Map<string, FeatureSpec | undefined>();
  for (const [name, definition] of Object.entries(definitions)) {
    specs.set(name, definition.specs.filter((spec) => spec.version <= minor).at(-1));
  }
  for (const [name, value] of Object.entries(overrides)) {
    if (name === "AllAlpha" || name === "AllBeta") continue;
    if (!specs.has(name)) throw new Error(`unrecognized feature gate: ${name}`);
    const spec = specs.get(name);
    if (!spec) throw new Error(`${name} is unavailable at feature gate version ${version}`);
    if (spec.locked && value !== spec.default) throw new Error(`${name} is locked to ${spec.default}`);
  }
  const resolved: Record<string, boolean> = Object.create(null) as Record<string, boolean>;
  for (const [name, spec] of specs) {
    const global = spec?.stage === "Alpha" ? overrides.AllAlpha : spec?.stage === "Beta" ? overrides.AllBeta : undefined;
    resolved[name] = overrides[name] ?? (spec?.locked ? spec.default : global ?? spec?.default ?? false);
  }
  let changed = true;
  while (changed) {
    changed = false;
    for (const [name, definition] of Object.entries(definitions)) {
      if (!resolved[name]) continue;
      const missing = definition.requires?.filter((dependency) => !resolved[dependency]) ?? [];
      if (missing.length === 0) continue;
      if (overrides[name] === true) throw new Error(`${name} requires ${missing.join(", ")}`);
      resolved[name] = false;
      changed = true;
    }
  }
  return Object.freeze(resolved);
}
