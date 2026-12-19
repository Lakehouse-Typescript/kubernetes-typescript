import { record } from "../api/json.js";
import type { KubernetesObject } from "../api/types.js";

export function podResizeDeferred(pod: KubernetesObject): boolean {
  const conditions = record(pod.status)?.conditions;
  if (!Array.isArray(conditions)) return false;
  const pending = conditions.map(record).find((condition) => condition?.type === "PodResizePending");
  return pending?.reason === "Deferred";
}

export function nodeDisablesResizePreemption(node: KubernetesObject): boolean {
  const owners = record(record(node.spec)?.podPreemptionPolicy)?.disableResizePreemption;
  return Array.isArray(owners) && owners.length > 0;
}
