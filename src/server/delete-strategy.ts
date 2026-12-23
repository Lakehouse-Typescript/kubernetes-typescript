import { ApiError } from "../api/errors.js";
import type { ResourceDefinition } from "../api/resources.js";

const deletedObjectResources = new Set([
  "/namespaces", "/persistentvolumeclaims", "/persistentvolumes", "/pods", "/podtemplates", "/resourcequotas",
  "/serviceaccounts", "/services",
  "resource.k8s.io/deviceclasses", "resource.k8s.io/resourceclaims", "resource.k8s.io/resourceclaimtemplates",
  "resource.k8s.io/resourcepoolstatusrequests", "resource.k8s.io/resourceslices",
  "storage.k8s.io/csidrivers", "storage.k8s.io/csinodes", "storage.k8s.io/storageclasses",
  "storage.k8s.io/volumeattachments", "storage.k8s.io/volumeattributesclasses",
]);
const protectedNamespaces = new Set(["default", "kube-system", "kube-public"]);

export const jobOrphanWarning = "child pods are preserved by default when jobs are deleted; " +
  "set propagationPolicy=Background to remove them or set propagationPolicy=Orphan to suppress this warning";

/** Reports whether a completed delete answers with the object. Other resources answer with a Status. */
export function returnsDeletedObject(resource: ResourceDefinition): boolean {
  if (resource.customResourceDefinition !== undefined) return false;
  const key = resource.group + "/" + resource.plural;
  return deletedObjectResources.has(key) || key === "resource.k8s.io/devicetaintrules" && resource.version !== "v1";
}

/** Jobs and ReplicationControllers keep their Pods unless the client chooses a propagation policy. */
export function orphansDependentsByDefault(resource: ResourceDefinition): boolean {
  return isJob(resource) || resource.group === "" && resource.plural === "replicationcontrollers";
}

export function isJob(resource: ResourceDefinition): boolean {
  return resource.group === "batch" && resource.plural === "jobs";
}

export function rejectProtectedNamespaceDeletion(resource: ResourceDefinition, name: string): void {
  if (resource.group === "" && resource.plural === "namespaces" && protectedNamespaces.has(name)) {
    throw new ApiError("Forbidden", "this namespace may not be deleted", { name, kind: resource.kind });
  }
}
