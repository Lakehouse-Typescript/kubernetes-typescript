import type { ResourceDefinition } from "../api/resources.js";

// Kubernetes v1.37 registry strategies that allow updates without a resource version.
const unconditionalKinds = kindSets({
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
});

// Kubernetes v1.37 registry strategies that create a missing object when it is replaced.
const createOnUpdateKinds = kindSets({
  "": ["Endpoints", "Event", "LimitRange", "Service"],
  "coordination.k8s.io": ["Lease", "LeaseCandidate"],
  "events.k8s.io": ["Event"],
  "node.k8s.io": ["RuntimeClass"],
  "rbac.authorization.k8s.io": ["ClusterRole", "ClusterRoleBinding", "Role", "RoleBinding"],
});

function kindSets(kinds: Record<string, string[]>): Record<string, ReadonlySet<string>> {
  return Object.fromEntries(Object.entries(kinds).map(([group, names]) => [group, new Set(names)]));
}

function includes(kinds: Record<string, ReadonlySet<string>>, resource: ResourceDefinition): boolean {
  return resource.customResourceDefinition === undefined && kinds[resource.group]?.has(resource.kind) === true;
}

export function allowsUnconditionalUpdate(resource: ResourceDefinition): boolean {
  return includes(unconditionalKinds, resource);
}

export function allowsCreateOnUpdate(resource: ResourceDefinition): boolean {
  return includes(createOnUpdateKinds, resource);
}
