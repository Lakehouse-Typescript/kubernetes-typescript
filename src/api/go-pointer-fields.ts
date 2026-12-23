function withoutPointers(...names: string[]): Record<string, string> {
  return Object.fromEntries(names.map((name) => [name, ""]));
}

// Fields that the Go API types hold by pointer, for every definition reachable from the built-in core, apps, batch,
// policy, networking and autoscaling resources outside their status. All other fields are held by value, so upstream
// cannot tell a missing one from its zero value. Derived by reflection over k8s.io/api v0.37.0.
const pointerFields: Readonly<Record<string, Readonly<Record<string, string>>>> = {
  "io.k8s.api.apps.v1": {
    DaemonSetSpec: "revisionHistoryLimit selector",
    DaemonSetUpdateStrategy: "rollingUpdate",
    DeploymentSpec: "progressDeadlineSeconds replicas revisionHistoryLimit selector",
    DeploymentStrategy: "rollingUpdate",
    ReplicaSetSpec: "replicas selector",
    RollingUpdateDaemonSet: "maxSurge maxUnavailable",
    RollingUpdateDeployment: "maxSurge maxUnavailable",
    RollingUpdateStatefulSetStrategy: "maxUnavailable partition",
    StatefulSetSpec: "ordinals persistentVolumeClaimRetentionPolicy replicas revisionHistoryLimit selector",
    StatefulSetUpdateStrategy: "rollingUpdate",
    ...withoutPointers(
      "StatefulSetOrdinals", "StatefulSetPersistentVolumeClaimRetentionPolicy",
    ),
  },
  "io.k8s.api.autoscaling.v1": {
    HorizontalPodAutoscalerSpec: "minReplicas targetCPUUtilizationPercentage",
    ...withoutPointers(
      "CrossVersionObjectReference", "ScaleSpec",
    ),
  },
  "io.k8s.api.autoscaling.v2": {
    HPAScalingRules: "selectPolicy stabilizationWindowSeconds tolerance",
    HorizontalPodAutoscalerBehavior: "scaleDown scaleUp",
    HorizontalPodAutoscalerSpec: "behavior minReplicas",
    MetricIdentifier: "selector",
    MetricSpec: "containerResource external object pods resource",
    MetricTarget: "averageUtilization averageValue value",
    ...withoutPointers(
      "ContainerResourceMetricSource", "CrossVersionObjectReference", "ExternalMetricSource", "HPAScalingPolicy",
      "ObjectMetricSource", "PodsMetricSource", "ResourceMetricSource",
    ),
  },
  "io.k8s.api.batch.v1": {
    CronJobSpec: "failedJobsHistoryLimit startingDeadlineSeconds successfulJobsHistoryLimit suspend timeZone",
    JobSchedulingConfiguration: "disruptionMode schedulingConstraints schedulingPolicy",
    JobSpec: "activeDeadlineSeconds backoffLimit backoffLimitPerIndex completionMode completions managedBy manualSelector " +
      "maxFailedIndexes parallelism podFailurePolicy podReplacementPolicy scheduling selector successPolicy suspend " +
      "ttlSecondsAfterFinished",
    PodFailurePolicyOnExitCodesRequirement: "containerName",
    PodFailurePolicyRule: "onExitCodes",
    SuccessPolicyRule: "succeededCount succeededIndexes",
    ...withoutPointers(
      "JobTemplateSpec", "PodFailurePolicy", "PodFailurePolicyOnPodConditionsPattern", "SuccessPolicy",
    ),
  },
  "io.k8s.api.core.v1": {
    Affinity: "nodeAffinity podAffinity podAntiAffinity",
    AppArmorProfile: "localhostProfile",
    AzureDiskVolumeSource: "cachingMode fsType kind readOnly",
    AzureFilePersistentVolumeSource: "secretNamespace",
    CSIPersistentVolumeSource: "controllerExpandSecretRef controllerPublishSecretRef nodeExpandSecretRef nodePublishSecretRef " +
      "nodeStageSecretRef",
    CSIVolumeSource: "fsType nodePublishSecretRef readOnly",
    CephFSPersistentVolumeSource: "secretRef",
    CephFSVolumeSource: "secretRef",
    CinderPersistentVolumeSource: "secretRef",
    CinderVolumeSource: "secretRef",
    ClientIPConfig: "timeoutSeconds",
    ClusterTrustBundleProjection: "labelSelector name optional signerName user",
    ConfigMapEnvSource: "optional",
    ConfigMapKeySelector: "optional",
    ConfigMapProjection: "optional",
    ConfigMapVolumeSource: "defaultMode defaultUser optional",
    Container: "lifecycle livenessProbe readinessProbe restartPolicy securityContext startupProbe",
    ContainerRestartRule: "exitCodes",
    DownwardAPIVolumeFile: "fieldRef mode resourceFieldRef user",
    DownwardAPIVolumeSource: "defaultMode defaultUser",
    EmptyDirVolumeSource: "mode sizeLimit",
    EndpointAddress: "nodeName targetRef",
    EndpointPort: "appProtocol",
    EnvFromSource: "configMapRef secretRef",
    EnvVar: "valueFrom",
    EnvVarSource: "configMapKeyRef fieldRef fileKeyRef resourceFieldRef secretKeyRef",
    EphemeralContainer: "lifecycle livenessProbe readinessProbe restartPolicy securityContext startupProbe",
    EphemeralVolumeSource: "volumeClaimTemplate",
    EvictionResponder: "priority",
    FCVolumeSource: "lun",
    FileKeySelector: "optional",
    FlexPersistentVolumeSource: "secretRef",
    FlexVolumeSource: "secretRef",
    GRPCAction: "mode service",
    GlusterfsPersistentVolumeSource: "endpointsNamespace",
    HTTPGetAction: "protocol",
    HostPathVolumeSource: "type",
    ISCSIPersistentVolumeSource: "initiatorName secretRef",
    ISCSIVolumeSource: "initiatorName secretRef",
    KeyToPath: "mode user",
    Lifecycle: "postStart preStop stopSignal",
    LifecycleHandler: "exec httpGet sleep tcpSocket",
    LocalVolumeSource: "fsType",
    NodeAffinity: "requiredDuringSchedulingIgnoredDuringExecution",
    NodeConfigSource: "configMap",
    NodeSpec: "configSource podPreemptionPolicy",
    PersistentVolumeClaimSpec: "dataSource dataSourceRef selector storageClassName volumeAttributesClassName volumeMode",
    PersistentVolumeClaimStatus: "currentVolumeAttributesClassName healthStatus modifyVolumeStatus",
    PersistentVolumeSpec: "awsElasticBlockStore azureDisk azureFile cephfs cinder claimRef csi fc flexVolume flocker gcePersistentDisk " +
      "glusterfs hostPath iscsi local nfs nodeAffinity photonPersistentDisk portworxVolume quobyte rbd scaleIO " +
      "storageos volumeAttributesClassName volumeMode vsphereVolume",
    PodAffinityTerm: "labelSelector namespaceSelector",
    PodCertificateProjection: "maxExpirationSeconds user",
    PodDNSConfigOption: "value",
    PodResourceClaim: "resourceClaimName resourceClaimTemplateName",
    PodSchedulingGroup: "podGroupName",
    PodSecurityContext: "appArmorProfile fsGroup fsGroupChangePolicy runAsGroup runAsNonRoot runAsUser seLinuxChangePolicy " +
      "seLinuxOptions seccompProfile supplementalGroupsPolicy windowsOptions",
    PodSpec: "activeDeadlineSeconds affinity automountServiceAccountToken dnsConfig enableServiceLinks hostUsers " +
      "hostnameOverride os preemptionPolicy priority resources runtimeClassName schedulingGroup securityContext " +
      "setHostnameAsFQDN shareProcessNamespace terminationGracePeriodSeconds",
    Probe: "exec grpc httpGet tcpSocket terminationGracePeriodSeconds",
    ProjectedVolumeSource: "defaultMode defaultUser",
    RBDPersistentVolumeSource: "secretRef",
    RBDVolumeSource: "secretRef",
    ReplicationControllerSpec: "replicas template",
    ResourceQuotaSpec: "scopeSelector",
    ScaleIOPersistentVolumeSource: "secretRef",
    ScaleIOVolumeSource: "secretRef",
    SeccompProfile: "localhostProfile",
    SecretEnvSource: "optional",
    SecretKeySelector: "optional",
    SecretProjection: "optional",
    SecretVolumeSource: "defaultMode defaultUser optional",
    SecurityContext: "allowPrivilegeEscalation appArmorProfile capabilities privileged procMount readOnlyRootFilesystem runAsGroup " +
      "runAsNonRoot runAsUser seLinuxOptions seccompProfile windowsOptions",
    ServiceAccountTokenProjection: "expirationSeconds user",
    ServicePort: "appProtocol",
    ServiceSpec: "allocateLoadBalancerNodePorts internalTrafficPolicy ipFamilyPolicy loadBalancerClass sessionAffinityConfig " +
      "trafficDistribution",
    SessionAffinityConfig: "clientIP",
    StorageOSPersistentVolumeSource: "secretRef",
    StorageOSVolumeSource: "secretRef",
    Taint: "timeAdded",
    Toleration: "tolerationSeconds",
    TopologySpreadConstraint: "labelSelector minDomains nodeAffinityPolicy nodeTaintsPolicy",
    TypedLocalObjectReference: "apiGroup",
    TypedObjectReference: "apiGroup namespace",
    Volume: "awsElasticBlockStore azureDisk azureFile cephfs cinder configMap csi downwardAPI emptyDir ephemeral fc " +
      "flexVolume flocker gcePersistentDisk gitRepo glusterfs hostPath image iscsi nfs persistentVolumeClaim " +
      "photonPersistentDisk portworxVolume projected quobyte rbd scaleIO secret storageos vsphereVolume",
    VolumeMount: "mountPropagation recursiveReadOnly",
    VolumeNodeAffinity: "required",
    VolumeProjection: "clusterTrustBundle configMap downwardAPI podCertificate secret serviceAccountToken",
    WindowsSecurityContextOptions: "gmsaCredentialSpec gmsaCredentialSpecName hostProcess runAsUserName",
    ...withoutPointers(
      "AWSElasticBlockStoreVolumeSource", "AzureFileVolumeSource", "Capabilities", "ComponentCondition",
      "ConfigMapNodeConfigSource", "ContainerPort", "ContainerResizePolicy", "ContainerRestartRuleOnExitCodes",
      "DownwardAPIProjection", "EndpointSubset", "EventSeries", "EventSource", "ExecAction", "FlockerVolumeSource",
      "GCEPersistentDiskVolumeSource", "GitRepoVolumeSource", "GlusterfsVolumeSource", "HTTPHeader", "HostAlias",
      "ImageVolumeSource", "LimitRangeItem", "LimitRangeSpec", "LocalObjectReference", "ModifyVolumeStatus",
      "NFSVolumeSource", "NamespaceSpec", "NodePodPreemptionPolicy", "NodeSelector", "NodeSelectorRequirement",
      "NodeSelectorTerm", "ObjectFieldSelector", "ObjectReference", "PersistentVolumeClaim",
      "PersistentVolumeClaimCondition", "PersistentVolumeClaimTemplate", "PersistentVolumeClaimVolumeSource",
      "PhotonPersistentDiskVolumeSource", "PodAffinity", "PodAntiAffinity", "PodDNSConfig", "PodOS", "PodReadinessGate",
      "PodSchedulingGate", "PodTemplateSpec", "PortworxVolumeSource", "PreferredSchedulingTerm", "QuobyteVolumeSource",
      "ResourceClaim", "ResourceFieldSelector", "ResourceRequirements", "SELinuxOptions", "ScopeSelector",
      "ScopedResourceSelectorRequirement", "SecretReference", "SleepAction", "Sysctl", "TCPSocketAction",
      "VolumeDevice", "VolumeHealthCondition", "VolumeHealthStatus", "VolumeResourceRequirements",
      "VsphereVirtualDiskVolumeSource", "WeightedPodAffinityTerm",
    ),
  },
  "io.k8s.api.networking.v1": {
    HTTPIngressPath: "pathType",
    IPAddressSpec: "parentRef",
    IngressBackend: "resource service",
    IngressClassParametersReference: "apiGroup namespace scope",
    IngressClassSpec: "parameters",
    IngressRule: "http",
    IngressSpec: "defaultBackend ingressClassName",
    NetworkPolicyPeer: "ipBlock namespaceSelector podSelector",
    NetworkPolicyPort: "endPort port protocol",
    ...withoutPointers(
      "HTTPIngressRuleValue", "IPBlock", "IngressServiceBackend", "IngressTLS", "NetworkPolicyEgressRule",
      "NetworkPolicyIngressRule", "NetworkPolicySpec", "ParentReference", "ServiceBackendPort", "ServiceCIDRSpec",
    ),
  },
  "io.k8s.api.policy.v1": {
    PodDisruptionBudgetSpec: "maxUnavailable minAvailable selector unhealthyPodEvictionPolicy",
  },
  "io.k8s.api.scheduling.v1alpha3": {
    WorkloadPodGroupDisruptionMode: "all single",
    WorkloadPodGroupGangSchedulingPolicy: "minCount",
    WorkloadPodGroupResourceClaim: "resourceClaimName resourceClaimTemplateName",
    WorkloadPodGroupSchedulingPolicy: "basic gang",
    ...withoutPointers(
      "TopologyConstraint", "WorkloadPodGroupSchedulingConstraints",
    ),
  },
  "io.k8s.apimachinery.pkg.apis.meta.v1": {
    DeleteOptions: "gracePeriodSeconds ignoreStoreReadErrorWithClusterBreakingPotential orphanDependents preconditions propagationPolicy",
    ManagedFieldsEntry: "fieldsV1 time",
    ObjectMeta: "deletionGracePeriodSeconds deletionTimestamp",
    OwnerReference: "blockOwnerDeletion controller",
    Preconditions: "resourceVersion uid",
    ...withoutPointers(
      "LabelSelector", "LabelSelectorRequirement",
    ),
  },
};

const parsed = new Map<string, ReadonlySet<string> | undefined>();

/** Pointer fields of an OpenAPI definition, or undefined when the Go type behind it is not known. */
export function goPointerFields(definition: string): ReadonlySet<string> | undefined {
  if (parsed.has(definition)) return parsed.get(definition);
  const separator = definition.lastIndexOf(".");
  const fields = pointerFields[definition.slice(0, separator)]?.[definition.slice(separator + 1)];
  const result = fields === undefined ? undefined : new Set(fields.split(" "));
  parsed.set(definition, result);
  return result;
}
