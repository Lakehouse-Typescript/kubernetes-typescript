import { records } from "../api/json.js";
import type { ResourceDefinition } from "../api/resources.js";
import type { KubernetesObject } from "../api/types.js";

export const nodeNotReady = "node.kubernetes.io/not-ready";
export const nodeUnreachable = "node.kubernetes.io/unreachable";

export function addDefaultTolerations(resource: ResourceDefinition, pod: KubernetesObject): void {
  if (resource.group !== "" || resource.plural !== "pods") return;
  const spec = pod.spec ?? {};
  const tolerations = records(spec.tolerations);
  for (const key of [nodeNotReady, nodeUnreachable]) {
    if (tolerations.some((item) => (item.key === key || item.key === undefined || item.key === "") &&
      (item.effect === undefined || item.effect === "" || item.effect === "NoExecute"))) continue;
    tolerations.push({ key, operator: "Exists", effect: "NoExecute", tolerationSeconds: 300 });
  }
  pod.spec = { ...spec, tolerations };
}

