import { createHash } from "node:crypto";
import type { ResourceDefinition } from "./resources.js";

// Built-in resources that upstream stores in another version than one they are served in.
const storageVersions: Readonly<Record<string, string>> = {
  "admissionregistration.k8s.io/mutatingadmissionpolicies": "admissionregistration.k8s.io/v1",
  "admissionregistration.k8s.io/mutatingadmissionpolicybindings": "admissionregistration.k8s.io/v1",
  "apiextensions.k8s.io/customresourcedefinitions": "apiextensions.k8s.io/v1beta1",
  "autoscaling/horizontalpodautoscalers": "autoscaling/v2",
  "certificates.k8s.io/clustertrustbundles": "certificates.k8s.io/v1beta1",
  "certificates.k8s.io/podcertificaterequests": "certificates.k8s.io/v1beta1",
  "coordination.k8s.io/leasecandidates": "coordination.k8s.io/v1beta1",
  "events.k8s.io/events": "/v1",
  "resource.k8s.io/deviceclasses": "resource.k8s.io/v1",
  "resource.k8s.io/devicetaintrules": "resource.k8s.io/v1beta2",
  "resource.k8s.io/resourceclaims": "resource.k8s.io/v1",
  "resource.k8s.io/resourceclaimtemplates": "resource.k8s.io/v1",
  "resource.k8s.io/resourceslices": "resource.k8s.io/v1",
  "scheduling.k8s.io/podgroups": "scheduling.k8s.io/v1beta1",
  "scheduling.k8s.io/workloads": "scheduling.k8s.io/v1beta1",
  "storagemigration.k8s.io/storageversionmigrations": "storagemigration.k8s.io/v1beta1",
};

/** The opaque value in discovery that changes with a resource's storage version. Virtual resources have none. */
export function storageVersionHash(resource: ResourceDefinition): string | undefined {
  if (!resource.verbs.includes("watch")) return undefined;
  const storage = resource.customResourceDefinition === undefined
    ? storageVersions[resource.group + "/" + resource.plural] ?? resource.group + "/" + resource.version
    : resource.group + "/" + (resource.storageVersion ?? resource.version);
  return createHash("sha256").update(storage + "/" + resource.kind).digest().subarray(0, 8).toString("base64");
}
