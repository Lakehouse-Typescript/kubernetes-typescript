import { record } from "../api/json.js";
import type { KubernetesObject } from "../api/types.js";
import { podMatchesSelector } from "./pod-label-index.js";

export function serviceEndpointSelector(service: KubernetesObject): Record<string, unknown> | undefined {
  const spec = record(service.spec);
  const selector = record(spec?.selector);
  return selector !== undefined && Object.keys(selector).length > 0 && spec?.type !== "ExternalName" ? selector : undefined;
}

interface Selection {
  namespace: string;
  service: string;
  shape: string;
  keys: string[];
  values: string;
}

interface SelectorGroup {
  keys: string[];
  values: Map<string, Set<string>>;
}

interface NamespaceSelectors {
  groups: Map<string, SelectorGroup>;
  size: number;
}

function selection(service: KubernetesObject | undefined): Selection | undefined {
  if (service === undefined) return undefined;
  const { namespace, name } = service.metadata;
  const selector = serviceEndpointSelector(service);
  if (typeof namespace !== "string" || typeof name !== "string" || selector === undefined) return undefined;
  const keys = Object.keys(selector).sort();
  const values = keys.map((key) => selector[key]);
  if (values.some((value) => typeof value !== "string")) return undefined;
  return { namespace, service: `${namespace}/${name}`, shape: JSON.stringify(keys), keys, values: JSON.stringify(values) };
}

function add(index: NamespaceSelectors, item: Selection): void {
  let group = index.groups.get(item.shape);
  if (group === undefined) { group = { keys: item.keys, values: new Map() }; index.groups.set(item.shape, group); }
  let services = group.values.get(item.values);
  if (services === undefined) { services = new Set(); group.values.set(item.values, services); }
  if (!services.has(item.service)) { services.add(item.service); index.size++; }
}

function remove(index: NamespaceSelectors, item: Selection): void {
  const group = index.groups.get(item.shape), services = group?.values.get(item.values);
  if (services?.delete(item.service)) index.size--;
  if (services?.size === 0) group?.values.delete(item.values);
  if (group?.values.size === 0) index.groups.delete(item.shape);
}

// Group Services by selector keys so a Pod change can look up matching values directly.
export class ServiceSelectorIndex {
  private readonly namespaces = new Map<string, NamespaceSelectors>();
  private readonly skipped = new Set<string>();
  private postings = 0;

  constructor(
    private readonly servicesForNamespace: (namespace: string) => Iterable<KubernetesObject>,
    private readonly serviceCount: (namespace: string) => number,
  ) {}

  matching(pod: KubernetesObject): string[] {
    const namespace = pod.metadata.namespace, labels = record(pod.metadata.labels);
    if (typeof namespace !== "string" || labels === undefined) return [];
    const index = this.index(namespace);
    const matches: string[] = [];
    if (index === undefined) {
      for (const service of this.servicesForNamespace(namespace)) {
        const selector = serviceEndpointSelector(service), name = service.metadata.name;
        if (name !== undefined && selector !== undefined && podMatchesSelector(selector, pod)) matches.push(`${namespace}/${name}`);
      }
      return matches;
    }
    for (const group of index.groups.values()) {
      const values: string[] = [];
      for (const key of group.keys) {
        const value = Object.hasOwn(labels, key) ? labels[key] : undefined;
        if (typeof value !== "string") break;
        values.push(value);
      }
      if (values.length !== group.keys.length) continue;
      for (const service of group.values.get(JSON.stringify(values)) ?? []) matches.push(service);
    }
    return matches;
  }

  update(previous: KubernetesObject | undefined, current: KubernetesObject | undefined): void {
    const before = selection(previous), after = selection(current);
    if (before?.namespace === after?.namespace && before?.service === after?.service &&
        before?.shape === after?.shape && before?.values === after?.values) return;
    for (const namespace of new Set([before?.namespace, after?.namespace])) {
      if (namespace !== undefined) this.skipped.delete(namespace);
    }
    if (before !== undefined) {
      const index = this.namespaces.get(before.namespace);
      if (index !== undefined) { const size = index.size; remove(index, before); this.postings += index.size - size; }
    }
    if (after !== undefined) {
      const index = this.namespaces.get(after.namespace);
      if (index !== undefined) {
        const size = index.size;
        add(index, after);
        this.postings += index.size - size;
        if (index.groups.size > 64 || this.postings > 100_000) this.evict(after.namespace);
      }
    }
  }

  clear(): void { this.namespaces.clear(); this.skipped.clear(); this.postings = 0; }

  private index(namespace: string): NamespaceSelectors | undefined {
    const cached = this.namespaces.get(namespace);
    if (cached !== undefined) {
      this.namespaces.delete(namespace);
      this.namespaces.set(namespace, cached);
      return cached;
    }
    if (this.skipped.has(namespace) || this.serviceCount(namespace) < 32) return undefined;
    const index: NamespaceSelectors = { groups: new Map(), size: 0 };
    for (const service of this.servicesForNamespace(namespace)) {
      const item = selection(service);
      if (item !== undefined) add(index, item);
      if (index.groups.size > 64 || index.size > 100_000) {
        if (this.skipped.size >= 128) this.skipped.delete(this.skipped.values().next().value!);
        this.skipped.add(namespace);
        return undefined;
      }
    }
    while (this.namespaces.size >= 128 || this.postings + index.size > 100_000) {
      this.evict(this.namespaces.keys().next().value!);
    }
    this.namespaces.set(namespace, index);
    this.postings += index.size;
    return index;
  }

  private evict(namespace: string): void {
    const index = this.namespaces.get(namespace);
    if (index === undefined) return;
    this.postings -= index.size;
    this.namespaces.delete(namespace);
  }
}
