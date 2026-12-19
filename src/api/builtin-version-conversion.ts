import type { ResourceDefinition } from "./resources.js";
import type { KubernetesObject } from "./types.js";
import { hpaToV1, hpaToV2 } from "./hpa-version-conversion.js";
import { convertDraVersion } from "./dra-version-conversion.js";
import { eventToCore, eventToEventsV1, isEventsV1 } from "./event-version-conversion.js";

export function builtinStorageVersion(resource: ResourceDefinition): string | undefined {
  if (resource.customResourceDefinition !== undefined) return undefined;
  if (isEventsV1(resource)) return "v1";
  if (resource.group === "resource.k8s.io" &&
    ["resourceclaims", "resourceclaimtemplates", "resourceslices", "deviceclasses", "devicetaintrules"].includes(resource.plural) &&
    ["v1", "v1beta1", "v1beta2"].includes(resource.version)) return "v1";
  if (resource.group === "admissionregistration.k8s.io" &&
    ["mutatingadmissionpolicies", "mutatingadmissionpolicybindings"].includes(resource.plural) &&
    ["v1", "v1beta1", "v1alpha1"].includes(resource.version)) return "v1";
  if (resource.group === "coordination.k8s.io" && resource.plural === "leasecandidates" &&
    ["v1beta1", "v1alpha2"].includes(resource.version)) return "v1beta1";
  if (resource.group === "scheduling.k8s.io" && ["podgroups", "workloads"].includes(resource.plural) &&
    ["v1beta1", "v1alpha3"].includes(resource.version)) return "v1beta1";
  if (resource.group === "autoscaling" && resource.plural === "horizontalpodautoscalers" &&
    (resource.version === "v1" || resource.version === "v2")) return "v2";
  if (resource.version !== "v1" && resource.version !== "v1beta1") return undefined;
  if (resource.group === "storagemigration.k8s.io" && resource.plural === "storageversionmigrations") return "v1";
  if (resource.group === "certificates.k8s.io" && resource.plural === "clustertrustbundles") return "v1";
  return undefined;
}

export function convertBuiltinVersion(object: KubernetesObject, resource: ResourceDefinition, version: string): KubernetesObject {
  if (isEventsV1(resource)) return eventToEventsV1(object);
  if (resource.group === "resource.k8s.io") return convertDraVersion(object, version);
  if (resource.group === "autoscaling" && resource.plural === "horizontalpodautoscalers") {
    if (object.apiVersion === "autoscaling/v1" && version === "v2") return hpaToV2(object);
    if (object.apiVersion === "autoscaling/v2" && version === "v1") return hpaToV1(object);
  }
  return { ...structuredClone(object), apiVersion: resource.group === "" ? version : resource.group + "/" + version, kind: resource.kind };
}

export function convertBuiltinToStorage(object: KubernetesObject, resource: ResourceDefinition, version: string): KubernetesObject {
  return isEventsV1(resource) ? eventToCore(object) : convertBuiltinVersion(object, resource, version);
}
