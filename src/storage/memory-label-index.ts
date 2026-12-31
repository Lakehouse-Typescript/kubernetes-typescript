import { getLabel } from "../api/label-selector-validation.js";
import type { parseLabelSelector } from "../api/selectors.js";
import type { KubernetesObject } from "../api/types.js";
import { encodedListKey, listPageStart, type StoreListPageOptions } from "./object-store.js";

type Labels = ReturnType<typeof parseLabelSelector>;
type Cursor = StoreListPageOptions["after"];
type Visit = (object: KubernetesObject, key: string) => boolean;

interface LabelIndex {
  namespace?: string;
  label: string;
  // Undefined until a second query. Null means too many distinct values to index.
  values?: Map<string, string[]> | null;
  writes: number;
}

export interface LabelIndexedCollection {
  objects: Map<string, KubernetesObject>;
  labelIndexes?: LabelIndex[];
}

const maxLabelIndexes = 4;
export const maxLabelValues = 4096;
const minLabelIndexKeys = 128;

function groupLabelKeys(
  objects: ReadonlyMap<string, KubernetesObject>, keys: readonly string[], label: string,
): Map<string, string[]> | null {
  const groups = new Map<string, string[]>();
  for (const key of keys) {
    const value = getLabel(objects.get(key)!.metadata.labels, label);
    if (value === undefined) { continue; }
    const group = groups.get(value);
    if (group !== undefined) { group.push(key); }
    else if (groups.size === maxLabelValues) { return null; }
    else { groups.set(value, [key]); }
  }
  return groups;
}

interface Head {
  keys: string[];
  position: number;
  object: KubernetesObject;
  order: string;
}

function orderOf({ metadata }: KubernetesObject): string {
  return encodedListKey(metadata.namespace ?? "", metadata.name ?? "");
}

// Each object has one value for this label and the parser deduplicates values.
// Seek each disjoint group past the cursor and keep just its next object in a min-heap.
function visitGroups(
  objects: ReadonlyMap<string, KubernetesObject>, groups: string[][], after: Cursor, visit: Visit,
): boolean {
  const heap: Head[] = [];
  for (const keys of groups) {
    const position = listPageStart(keys, objects, after);
    if (position === keys.length) { continue; }
    const object = objects.get(keys[position]!)!;
    heap.push({ keys, position, object, order: orderOf(object) });
  }
  heap.sort((a, b) => {
    if (a.order === b.order) { return 0; }
    return a.order < b.order ? -1 : 1;
  });
  while (heap.length > 0) {
    let head = heap[0]!;
    if (!visit(head.object, head.keys[head.position]!)) { return false; }
    if (++head.position < head.keys.length) {
      head.object = objects.get(head.keys[head.position]!)!;
      head.order = orderOf(head.object);
    } else {
      head = heap.pop()!;
      if (heap.length === 0) { break; }
    }
    // Only the root advanced or was replaced. Move it down to restore heap order.
    let index = 0;
    while (index * 2 + 1 < heap.length) {
      let child = index * 2 + 1;
      if (child + 1 < heap.length && heap[child + 1]!.order < heap[child]!.order) { child++; }
      if (head.order <= heap[child]!.order) { break; }
      heap[index] = heap[child]!;
      index = child;
    }
    heap[index] = head;
  }
  return true;
}

// A conjunction can use any positive term as a candidate set. Always recheck
// the complete selector in the caller, including repeated terms on one label.
function candidates(
  collection: LabelIndexedCollection, keys: readonly string[], namespace: string | undefined, labels: Labels, after: Cursor,
) {
  let groups: string[][] | undefined;
  let size = keys.length;
  let pending: string | undefined;
  let built = false;
  for (const term of labels) {
    if (term.operator !== "equals" && term.operator !== "in") { continue; }
    const index = collection.labelIndexes?.find(entry => entry.namespace === namespace && entry.label === term.key);
    if (index === undefined) {
      pending ??= term.key;
      continue;
    }
    if (index.values === undefined && after === undefined && !built) {
      index.values = groupLabelKeys(collection.objects, keys, index.label);
      built = true;
    }
    if (!index.values) { continue; }
    index.writes = 0;
    const matches: string[][] = [];
    let count = 0;
    for (const value of term.values) {
      const group = index.values.get(value);
      if (group === undefined) { continue; }
      matches.push(group);
      count += group.length;
      if (count >= size) { break; }
    }
    // For dense unions, scanning in order is cheaper than merging many heads.
    if (count >= size || (matches.length > 1 && count * 4 > keys.length)) { continue; }
    groups = matches;
    size = count;
    if (size === 0) { break; }
  }
  return { groups, pending };
}

export function visitListKeys(
  collection: LabelIndexedCollection, keys: readonly string[], namespace: string | undefined,
  labels: Labels | undefined, after: Cursor, visit: Visit,
): boolean {
  const { objects } = collection;
  const plan = labels !== undefined && keys.length >= minLabelIndexKeys
    ? candidates(collection, keys, namespace, labels, after) : undefined;
  const groups = plan?.groups;
  if (groups?.length === 0) { return true; }
  if (groups && groups.length > 1) { return visitGroups(objects, groups, after, visit); }
  const selected = groups?.[0] ?? keys;
  let position = listPageStart(selected, objects, after);
  let complete = true;
  while (position < selected.length) {
    const key = selected[position++]!;
    if (!visit(objects.get(key)!, key)) {
      complete = false;
      break;
    }
  }
  // Learn at most one new label after an expensive first page. Avoid evicting
  // another term of the same query when it has more labels than the cache holds.
  if (plan?.pending !== undefined && after === undefined && selected.length >= minLabelIndexKeys && position * 2 >= selected.length) {
    const indexes = collection.labelIndexes ??= [];
    if (indexes.length === maxLabelIndexes) {
      const victim = indexes.findIndex(index => index.namespace !== namespace || !labels!.some(term => term.key === index.label));
      if (victim < 0) { return complete; }
      indexes.splice(victim, 1);
    }
    indexes.push({ namespace, label: plan.pending, writes: 0 });
  }
  return complete;
}
