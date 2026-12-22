import { matchesLabels, type parseLabelSelector } from "../api/selectors.js";
import type { KubernetesObject } from "../api/types.js";

export interface AutoscalerSelector {
  namespace: string;
  name: string;
  selector: ReturnType<typeof parseLabelSelector>;
}

interface Anchor {
  key: string;
  values: string[];
}

interface Entry {
  value: AutoscalerSelector;
  anchor?: Anchor;
}

interface NamespaceIndex {
  anchors: Map<string, Map<string, Set<string>>>;
  fallback: Set<string>;
  size: number;
}

function selectorAnchor(selector: AutoscalerSelector["selector"]): Anchor | undefined {
  const requirement = selector.find((item) => item.operator === "equals" && item.values.length === 1) ??
    selector.find((item) => item.operator === "in" && item.values.length > 0 && item.values.length <= 8);
  return requirement === undefined ? undefined : { key: requirement.key, values: requirement.values };
}

// Positive requirements narrow the candidates. The complete selector decides each match.
export class AutoscalerSelectorIndex {
  private readonly entries = new Map<string, Entry>();
  private readonly namespaces = new Map<string, NamespaceIndex>();

  keys(): IterableIterator<string> { return this.entries.keys(); }

  get(key: string): AutoscalerSelector | undefined { return this.entries.get(key)?.value; }

  has(key: string): boolean { return this.entries.has(key); }

  anchorKeys(namespace: string): Iterable<string> { return this.namespaces.get(namespace)?.anchors.keys() ?? []; }

  delete(key: string): boolean {
    const entry = this.entries.get(key);
    if (entry === undefined) return false;
    this.remove(key, entry);
    return this.entries.delete(key);
  }

  set(key: string, value: AutoscalerSelector): void {
    const previous = this.entries.get(key);
    const anchor = selectorAnchor(value.selector);
    if (previous !== undefined && previous.value.namespace === value.namespace &&
      previous.anchor?.key === anchor?.key &&
      (previous.anchor?.values.length ?? 0) === (anchor?.values.length ?? 0) &&
      (previous.anchor?.values.every((item, index) => item === anchor?.values[index]) ?? true)) {
      previous.value = value;
      previous.anchor = anchor;
      return;
    }
    if (previous !== undefined) this.remove(key, previous);
    const entry = { value, anchor };
    this.entries.set(key, entry);
    let namespace = this.namespaces.get(value.namespace);
    if (namespace === undefined) {
      namespace = { anchors: new Map(), fallback: new Set(), size: 0 };
      this.namespaces.set(value.namespace, namespace);
    }
    namespace.size++;
    if (anchor === undefined) {
      namespace.fallback.add(key);
      return;
    }
    let values = namespace.anchors.get(anchor.key);
    if (values === undefined) { values = new Map(); namespace.anchors.set(anchor.key, values); }
    for (const value of anchor.values) {
      let keys = values.get(value);
      if (keys === undefined) { keys = new Set(); values.set(value, keys); }
      keys.add(key);
    }
  }

  selecting(namespace: string, pods: readonly KubernetesObject[]): string[] {
    const index = this.namespaces.get(namespace);
    if (index === undefined) return [];
    const found = new Set<string>();
    const check = (key: string, pod: KubernetesObject): void => {
      if (found.has(key)) return;
      const entry = this.entries.get(key);
      if (entry !== undefined && matchesLabels(pod, entry.value.selector)) found.add(key);
    };
    const ordinaryPrototype = index.anchors.size > 16 && Object.getOwnPropertyNames(Object.prototype).every((key) => {
      const descriptor = Object.getOwnPropertyDescriptor(Object.prototype, key)!;
      return typeof descriptor.value !== "string" && (descriptor.get === undefined || key === "__proto__");
    });
    for (const pod of pods) {
      for (const key of index.fallback) check(key, pod);
      const labels = pod.metadata.labels;
      const prototype = labels === null || typeof labels !== "object" ? undefined : Object.getPrototypeOf(labels) as unknown;
      if (labels !== null && typeof labels === "object" && index.anchors.size > 16 &&
        (prototype === null || (prototype === Object.prototype && ordinaryPrototype))) {
        for (const label of Object.getOwnPropertyNames(labels)) {
          const value = labels[label], values = index.anchors.get(label);
          if (typeof value !== "string" || values === undefined) continue;
          for (const key of values.get(value) ?? []) check(key, pod);
        }
      } else {
        for (const [label, values] of index.anchors) {
          const value = labels?.[label];
          if (typeof value !== "string") continue;
          for (const key of values.get(value) ?? []) check(key, pod);
        }
      }
    }
    return Array.from(found, (key) => this.entries.get(key)!.value.name).sort();
  }

  private remove(key: string, entry: Entry): void {
    const namespace = this.namespaces.get(entry.value.namespace);
    if (namespace === undefined) return;
    namespace.size--;
    if (entry.anchor === undefined) {
      namespace.fallback.delete(key);
    } else {
      const values = namespace.anchors.get(entry.anchor.key);
      for (const value of entry.anchor.values) {
        const keys = values?.get(value);
        keys?.delete(key);
        if (keys?.size === 0) values?.delete(value);
      }
      if (values?.size === 0) namespace.anchors.delete(entry.anchor.key);
    }
    if (namespace.size === 0) this.namespaces.delete(entry.value.namespace);
  }
}
