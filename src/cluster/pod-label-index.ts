import { record } from "../api/json.js";
import type { KubernetesObject } from "../api/types.js";

type SelectorEntry = [string, string];

interface LabelIndex {
  namespace: string;
  key: string;
  values: Map<string, Set<KubernetesObject>>;
  size: number;
}

interface PodLabelIndexOptions {
  minimumPods?: number;
  maxIndexes?: number;
  maxPostings?: number;
}

function selectorEntries(selector: unknown): SelectorEntry[] | undefined {
  const configured = record(selector);
  if (configured === undefined) return undefined;
  const entries = Object.entries(configured);
  if (entries.some(([, value]) => typeof value !== "string")) return undefined;
  return entries as SelectorEntry[];
}

function labelValue(pod: KubernetesObject, key: string): string | undefined {
  const labels = record(pod.metadata.labels);
  if (labels === undefined || !Object.hasOwn(labels, key)) return undefined;
  const value = labels[key];
  return typeof value === "string" ? value : undefined;
}

function matchesEntries(pod: KubernetesObject, entries: readonly SelectorEntry[]): boolean {
  const labels = record(pod.metadata.labels);
  return entries.every(([key, value]) => labels !== undefined && Object.hasOwn(labels, key) && labels[key] === value);
}

export function podMatchesSelector(selector: unknown, pod: KubernetesObject): boolean {
  const entries = selectorEntries(selector);
  return entries !== undefined && matchesEntries(pod, entries);
}

// Label postings reference the current Pod versions in the owning watch index.
// Indexes are built on demand and evicted when their memory budget is reached.
export class PodLabelIndex {
  private readonly namespaces = new Map<string, Map<string, LabelIndex>>();
  private readonly recent = new Map<LabelIndex, true>();
  private readonly skipped = new Map<string, true>();
  private postings = 0;
  private readonly minimumPods: number;
  private readonly maxIndexes: number;
  private readonly maxPostings: number;

  constructor(
    private readonly podsForNamespace: (namespace: string) => Iterable<KubernetesObject>,
    private readonly podCount: (namespace: string) => number,
    options: PodLabelIndexOptions = {},
  ) {
    this.minimumPods = options.minimumPods ?? 32;
    this.maxIndexes = options.maxIndexes ?? 512;
    this.maxPostings = options.maxPostings ?? 250_000;
  }

  matching(namespace: string, selector: unknown): KubernetesObject[] {
    const entries = selectorEntries(selector);
    if (entries === undefined) return [];
    let smallest: ReadonlySet<KubernetesObject> | undefined;
    for (const [key, value] of entries) {
      const index = this.index(namespace, key);
      if (index === undefined) continue;
      const candidates = index.values.get(value);
      if (candidates === undefined) return [];
      if (smallest === undefined || candidates.size < smallest.size) smallest = candidates;
      if (smallest.size === 1) break;
    }
    const matches: KubernetesObject[] = [];
    for (const pod of smallest ?? this.podsForNamespace(namespace)) {
      if (matchesEntries(pod, entries)) matches.push(pod);
    }
    return matches;
  }

  // Build several requested indexes in one pass when a snapshot has many selector keys.
  prime(namespace: string, keys: Iterable<string>): void {
    if (this.recent.size !== 0 || this.skipped.size !== 0 || this.maxIndexes < 1 || this.maxPostings < 1 ||
      this.podCount(namespace) < this.minimumPods) return;
    const indexes = new Map<string, LabelIndex>();
    for (const key of keys) {
      if (indexes.size >= this.maxIndexes) break;
      if (!indexes.has(key)) indexes.set(key, { namespace, key, values: new Map(), size: 0 });
    }
    if (indexes.size === 0) return;
    let postings = 0;
    for (const pod of this.podsForNamespace(namespace)) {
      const labels = record(pod.metadata.labels);
      if (labels === undefined) continue;
      for (const key of Object.getOwnPropertyNames(labels)) {
        const index = indexes.get(key), value = labels[key];
        if (index === undefined || typeof value !== "string") continue;
        if (postings === this.maxPostings) return;
        let bucket = index.values.get(value);
        if (bucket === undefined) { bucket = new Set(); index.values.set(value, bucket); }
        bucket.add(pod);
        index.size++;
        postings++;
      }
    }
    this.namespaces.set(namespace, indexes);
    for (const index of indexes.values()) this.recent.set(index, true);
    this.postings = postings;
  }

  update(previous: KubernetesObject | undefined, current: KubernetesObject | undefined): void {
    const before = previous?.metadata.namespace;
    const after = current?.metadata.namespace;
    if (before === after) {
      if (before !== undefined) this.updateNamespace(before, previous, current);
    } else {
      if (before !== undefined) this.updateNamespace(before, previous, undefined);
      if (after !== undefined) this.updateNamespace(after, undefined, current);
    }
  }

  clear(): void {
    this.namespaces.clear();
    this.recent.clear();
    this.skipped.clear();
    this.postings = 0;
  }

  private index(namespace: string, key: string): LabelIndex | undefined {
    const cached = this.namespaces.get(namespace)?.get(key);
    if (cached !== undefined) {
      this.recent.delete(cached);
      this.recent.set(cached, true);
      return cached;
    }
    if (this.maxIndexes < 1 || this.maxPostings < 1 || this.podCount(namespace) < this.minimumPods) return undefined;
    const id = JSON.stringify([namespace, key]);
    if (this.skipped.has(id)) return undefined;
    const index: LabelIndex = { namespace, key, values: new Map(), size: 0 };
    for (const pod of this.podsForNamespace(namespace)) {
      const value = labelValue(pod, key);
      if (value === undefined) continue;
      if (index.size === this.maxPostings) {
        if (this.skipped.size >= this.maxIndexes) this.skipped.delete(this.skipped.keys().next().value!);
        this.skipped.set(id, true);
        return undefined;
      }
      let bucket = index.values.get(value);
      if (bucket === undefined) { bucket = new Set(); index.values.set(value, bucket); }
      bucket.add(pod);
      index.size++;
    }
    while (this.recent.size >= this.maxIndexes || this.postings + index.size > this.maxPostings) {
      this.remove(this.recent.keys().next().value!);
    }
    let keys = this.namespaces.get(namespace);
    if (keys === undefined) { keys = new Map(); this.namespaces.set(namespace, keys); }
    keys.set(key, index);
    this.recent.set(index, true);
    this.postings += index.size;
    return index;
  }

  private remove(index: LabelIndex): void {
    const keys = this.namespaces.get(index.namespace);
    keys?.delete(index.key);
    if (keys?.size === 0) this.namespaces.delete(index.namespace);
    this.recent.delete(index);
    this.postings -= index.size;
  }

  private updateNamespace(namespace: string, previous: KubernetesObject | undefined, current: KubernetesObject | undefined): void {
    const keys = this.namespaces.get(namespace);
    if (keys === undefined) return;
    for (const [key, index] of keys) {
      const before = previous === undefined ? undefined : labelValue(previous, key);
      const after = current === undefined ? undefined : labelValue(current, key);
      if (before !== undefined && previous !== undefined) {
        const bucket = index.values.get(before);
        if (bucket?.delete(previous)) { index.size--; this.postings--; }
        if (bucket?.size === 0) index.values.delete(before);
      }
      if (after !== undefined && current !== undefined) {
        if (this.postings >= this.maxPostings) {
          this.remove(index);
          continue;
        }
        let bucket = index.values.get(after);
        if (bucket === undefined) { bucket = new Set(); index.values.set(after, bucket); }
        if (!bucket.has(current)) { bucket.add(current); index.size++; this.postings++; }
      }
    }
  }
}
