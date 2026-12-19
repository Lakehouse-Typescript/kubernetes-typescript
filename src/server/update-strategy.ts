import type { ResourceDefinition } from "../api/resources.js";

// Kubernetes v1.37 registry strategies that allow updates without a resource version.
const unconditionalKinds: Record<string, ReadonlySet<string>> = Object.fromEntries(Object.entries({
  "": ["ConfigMap", "Endpoints", "Event", "LimitRange", "Namespace", "Node", "PersistentVolume",
    "PersistentVolumeClaim", "Pod", "PodTemplate", "ReplicationController", "ResourceQuota", "Secret", "Service", "ServiceAccount"],
  "apps": ["ControllerRevision", "DaemonSet", "Deployment", "ReplicaSet", "StatefulSet"],
  "autoscaling": ["HorizontalPodAutoscaler"],
  "batch": ["CronJob", "Job"],
  "certificates.k8s.io": ["CertificateSigningRequest"],
  "discovery.k8s.io": ["EndpointSlice"],
  "events.k8s.io": ["Event"],
  "flowcontrol.apiserver.k8s.io": ["FlowSchema", "PriorityLevelConfiguration"],
  "networking.k8s.io": ["Ingress", "IngressClass", "IPAddress", "NetworkPolicy", "ServiceCIDR"],
  "rbac.authorization.k8s.io": ["ClusterRole", "ClusterRoleBinding", "Role", "RoleBinding"],
  "resource.k8s.io": ["DeviceClass", "ResourceClaim", "ResourceClaimTemplate", "ResourceSlice"],
  "scheduling.k8s.io": ["PriorityClass"],
  "storage.k8s.io": ["StorageClass", "VolumeAttributesClass"],
}).map(([group, kinds]) => [group, new Set(kinds)]));

export function allowsUnconditionalUpdate(resource: ResourceDefinition): boolean {
  return resource.customResourceDefinition === undefined && unconditionalKinds[resource.group]?.has(resource.kind) === true;
}
