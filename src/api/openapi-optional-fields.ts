// The published schemas mark every Go field without omitempty as required, but upstream decodes a missing one to
// its zero value and leaves it to validation. These are the fields whose zero value upstream accepts. Null marks a
// pointer, which stays unset.
const conditionStatus = { status: "" };
const apiFields: Readonly<Record<string, Readonly<Record<string, unknown>>>> = {
  "apps.v1.DaemonSetStatus": { currentNumberScheduled: 0, desiredNumberScheduled: 0, numberMisscheduled: 0, numberReady: 0 },
  "apps.v1.ReplicaSetStatus": { replicas: 0 },
  "apps.v1.StatefulSetStatus": { replicas: 0 },
  "autoscaling.v1.HorizontalPodAutoscalerStatus": { currentReplicas: 0, desiredReplicas: 0 },
  "autoscaling.v2.HorizontalPodAutoscalerCondition": conditionStatus,
  "autoscaling.v2.HorizontalPodAutoscalerStatus": { desiredReplicas: 0 },
  "batch.v1.JobCondition": conditionStatus,
  "core.v1.AttachedVolume": { devicePath: "" },
  "core.v1.ContainerStateTerminated": { exitCode: 0 },
  "core.v1.ContainerStatus": { image: "", imageID: "", ready: false, restartCount: 0 },
  "core.v1.DaemonEndpoint": { Port: 0 },
  "core.v1.HTTPHeader": { value: "" },
  "core.v1.ISCSIPersistentVolumeSource": { lun: 0 },
  "core.v1.ISCSIVolumeSource": { lun: 0 },
  "core.v1.LimitRangeSpec": { limits: [] },
  "core.v1.NamespaceCondition": conditionStatus,
  "core.v1.NodeCondition": conditionStatus,
  "core.v1.NodeSystemInfo": {
    architecture: "", bootID: "", containerRuntimeVersion: "", kernelVersion: "", kubeProxyVersion: "", kubeletVersion: "",
    machineID: "", operatingSystem: "", osImage: "", systemUUID: "",
  },
  "core.v1.PersistentVolumeClaimCondition": conditionStatus,
  "core.v1.PodCondition": conditionStatus,
  "core.v1.PreferredSchedulingTerm": { preference: {} },
  "core.v1.ReplicationControllerCondition": conditionStatus,
  "core.v1.ReplicationControllerStatus": { replicas: 0 },
  "core.v1.ScaleIOPersistentVolumeSource": { secretRef: null },
  "core.v1.ScaleIOVolumeSource": { secretRef: null },
  "core.v1.SleepAction": { seconds: 0 },
  "core.v1.Sysctl": { value: "" },
  "resource.v1.ResourcePool": { generation: 0 },
  "resource.v1beta1.ResourcePool": { generation: 0 },
  "resource.v1beta2.ResourcePool": { generation: 0 },
  "storage.v1.CSINodeSpec": { drivers: [] },
  "storage.v1.TokenRequest": { audience: "" },
  "storage.v1.VolumeAttachmentStatus": { attached: false },
};
const otherFields: Readonly<Record<string, Readonly<Record<string, unknown>>>> = {
  "io.k8s.apiextensions-apiserver.pkg.apis.apiextensions.v1.CustomResourceDefinitionVersion": { served: false, storage: false },
  "io.k8s.apimachinery.pkg.apis.meta.v1.GroupResource": { group: "" },
};
const apiPrefix = "io.k8s.api.";

/** Zero values of the fields a schema requires but upstream accepts when missing. */
export function optionalRequiredFields(definition: string | undefined): Readonly<Record<string, unknown>> | undefined {
  if (definition === undefined) return undefined;
  if (definition.startsWith(apiPrefix)) {
    const name = definition.slice(apiPrefix.length);
    return Object.hasOwn(apiFields, name) ? apiFields[name] : undefined;
  }
  return Object.hasOwn(otherFields, definition) ? otherFields[definition] : undefined;
}
