import type { ResourceDefinition } from "./resources.js";
import type { ObjectMeta } from "./types.js";
import { clonePlainObject } from "../util/clone.js";

function statusAcceptsMetadata(resource: ResourceDefinition): boolean {
  return resource.customResourceDefinition === undefined && (
    (resource.group === "" && ["Namespace", "Node", "Pod", "Service", "PersistentVolume", "PersistentVolumeClaim",
      "ResourceQuota", "ReplicationController"].includes(resource.kind)) ||
    (resource.group === "apps" && ["Deployment", "ReplicaSet", "StatefulSet", "DaemonSet"].includes(resource.kind)) ||
    (resource.group === "batch" && ["Job", "CronJob"].includes(resource.kind)) ||
    (resource.group === "autoscaling" && resource.kind === "HorizontalPodAutoscaler") ||
    (resource.group === "policy" && resource.kind === "PodDisruptionBudget") ||
    (resource.group === "networking.k8s.io" && resource.kind === "Ingress") ||
    (resource.group === "certificates.k8s.io" && resource.kind === "CertificateSigningRequest")
  );
}

function statusResetsMetadataField(resource: ResourceDefinition, field: string): boolean {
  return !statusAcceptsMetadata(resource) ||
    (resource.group === "" && resource.kind === "Pod" && field === "ownerReferences") ||
    (resource.group === "apps" && resource.kind === "Deployment" && field === "labels");
}

export function statusUpdateMetadata(resource: ResourceDefinition, requested: ObjectMeta, current: ObjectMeta): ObjectMeta {
  if (!statusAcceptsMetadata(resource)) return clonePlainObject(current);
  const metadata = resource.group === "certificates.k8s.io"
    ? { ...clonePlainObject(current), ...clonePlainObject(requested) }
    : clonePlainObject(requested);
  for (const field of ["ownerReferences", "labels"] as const) {
    if (!statusResetsMetadataField(resource, field)) continue;
    if (current[field] === undefined) delete metadata[field];
    else metadata[field] = clonePlainObject(current[field]) as never;
  }
  return metadata;
}

export function filterStatusApplyMetadata(resource: ResourceDefinition, metadata: Record<string, unknown>): void {
  for (const key of Object.keys(metadata)) {
    if (key !== "name" && key !== "namespace" && statusResetsMetadataField(resource, key)) delete metadata[key];
  }
}

export function isResetField(resource: ResourceDefinition, subresource: string | undefined, path: string[]): boolean {
  if (subresource === undefined) return resource.subresources?.includes("status") === true && path[0] === "status";
  if (subresource === "status") {
    if (path[0] === "spec") return true;
    if (path[0] === "metadata" && path[1] !== undefined && statusResetsMetadataField(resource, path[1])) return true;
    return resource.group === "certificates.k8s.io" && resource.kind === "CertificateSigningRequest" &&
      path[0] === "status" && path[1] === "conditions";
  }
  if (subresource === "approval" && resource.group === "certificates.k8s.io" && resource.kind === "CertificateSigningRequest") {
    return path[0] === "spec" || (path[0] === "status" && path[1] === "certificate");
  }
  return false;
}
