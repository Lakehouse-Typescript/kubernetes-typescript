import type { ResourceDefinition } from "./resources.js";
import type { KubernetesObject } from "./types.js";

export function initializeApiServiceStatus(resource: ResourceDefinition, object: KubernetesObject): void {
  if (resource.group !== "apiregistration.k8s.io" || resource.kind !== "APIService") return;
  object.status = object.spec?.service == null ? { conditions: [{
    type: "Available", status: "True", lastTransitionTime: new Date().toISOString(),
    reason: "Local", message: "Local APIServices are always available",
  }] } : {};
}
