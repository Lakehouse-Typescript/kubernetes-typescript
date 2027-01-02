import { matchesFields, matchesLabels, parseFieldSelector, parseLabelSelector } from "../api/selectors.js";
import type { KubernetesObject } from "../api/types.js";
import type { StoreChange } from "../storage/object-store.js";

export function selected(
  object: KubernetesObject,
  labels: ReturnType<typeof parseLabelSelector>,
  fields: ReturnType<typeof parseFieldSelector>,
): boolean {
  return matchesLabels(object, labels) && matchesFields(object, fields);
}

export function watchEventFor(
  change: StoreChange,
  labels: ReturnType<typeof parseLabelSelector>,
  fields: ReturnType<typeof parseFieldSelector>,
): { type: string; object: KubernetesObject } | undefined {
  const afterMatches = change.type !== "DELETED" && selected(change.object, labels, fields);
  const before = change.previous;
  const beforeMatches = before !== undefined && selected(before, labels, fields);
  if (change.type === "ADDED") {
    return afterMatches ? { type: "ADDED", object: change.object } : undefined;
  }
  if (change.type === "MODIFIED") {
    if (afterMatches) return { type: before === undefined || beforeMatches ? "MODIFIED" : "ADDED", object: change.object };
    if (beforeMatches && before !== undefined) {
      const deleted = structuredClone(before);
      deleted.metadata.resourceVersion = change.revision;
      return { type: "DELETED", object: deleted };
    }
    return undefined;
  }
  if (beforeMatches) return { type: "DELETED", object: change.object };
  return undefined;
}
