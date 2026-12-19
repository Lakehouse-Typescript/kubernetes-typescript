import { record } from "../api/json.js";
import type { KubernetesObject } from "../api/types.js";

export function workloadGroupKey(object: KubernetesObject): string | undefined {
  const name = object.metadata.name;
  return typeof name === "string" && name !== "" ? (object.metadata.namespace ?? "default") + "/" + name : undefined;
}

export function podGroupKey(pod: KubernetesObject): string | undefined {
  const name = record(record(pod.spec)?.schedulingGroup)?.podGroupName;
  return typeof name === "string" && name !== "" ? (pod.metadata.namespace ?? "default") + "/" + name : undefined;
}

export function parentCompositeKey(object: KubernetesObject): string | undefined {
  const name = record(object.spec)?.parentCompositePodGroupName;
  return typeof name === "string" && name !== "" ? (object.metadata.namespace ?? "default") + "/" + name : undefined;
}

export function workloadDisruptionUnit(
  group: KubernetesObject, composites: Map<string, KubernetesObject>,
): { root: KubernetesObject; all?: KubernetesObject } | undefined {
  let root = group;
  let all = record(record(group.spec)?.disruptionMode)?.all === undefined ? undefined : group;
  const seen = new Set<string>();
  for (let depth = 0; depth < 5; depth++) {
    const parent = parentCompositeKey(root);
    if (parent === undefined) return { root, all };
    if (seen.has(parent)) return undefined;
    seen.add(parent);
    const next = composites.get(parent);
    if (next === undefined) return undefined;
    root = next;
    if (record(record(root.spec)?.disruptionMode)?.all !== undefined) all = root;
  }
  return undefined;
}
