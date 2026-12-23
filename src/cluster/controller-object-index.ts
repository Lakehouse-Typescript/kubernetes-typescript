import { record } from "../api/json.js";
import type { KubernetesObject, OwnerReference } from "../api/types.js";

export function controllerReference(object: KubernetesObject): OwnerReference | undefined {
  const references = object.metadata.ownerReferences;
  if (!Array.isArray(references)) return undefined;
  return references.find((reference) => record(reference)?.controller === true) as OwnerReference | undefined;
}

// Kinds repeat across API groups, so a kind alone does not identify an owner.
export function isOwnerKind(reference: OwnerReference | undefined, apiGroup: string, kind: string): reference is OwnerReference {
  if (reference?.kind !== kind || typeof reference.apiVersion !== "string") return false;
  const slash = reference.apiVersion.indexOf("/");
  return (slash < 0 ? "" : reference.apiVersion.slice(0, slash)) === apiGroup;
}

interface ControllerObjectIndexOptions {
  owner?: { apiGroup: string; kind: string };
  includeOrphans?: boolean;
}

export class ControllerObjectIndex {
  private readonly owners = new Map<string, Set<KubernetesObject>>();
  private readonly orphans = new Map<string, Set<KubernetesObject>>();
  private readonly order = new WeakMap<KubernetesObject, number>();
  private nextOrder = 0;

  constructor(readonly objects: KubernetesObject[], private readonly options: ControllerObjectIndexOptions = {}) {
    for (const object of objects) this.index(object, this.nextOrder++);
  }

  candidates(namespace: string, uid: string): KubernetesObject[] {
    return this.inOrder([
      ...this.owners.get(namespace + "\0" + uid) ?? [],
      ...this.orphans.get(namespace) ?? [],
    ]);
  }

  owned(namespace: string, uid: string): KubernetesObject[] {
    return this.inOrder([...this.owners.get(namespace + "\0" + uid) ?? []]);
  }

  add(object: KubernetesObject): void {
    this.objects.push(object);
    this.index(object, this.nextOrder++);
  }

  replace(previous: KubernetesObject, next: KubernetesObject): void {
    const position = this.order.get(previous);
    const index = position !== undefined && this.objects[position] === previous ? position : this.objects.indexOf(previous);
    if (index >= 0) this.replaceAt(index, next);
  }

  replaceAt(index: number, next?: KubernetesObject): void {
    const previous = this.objects[index];
    if (previous === undefined) return;
    this.bucket(previous)?.delete(previous);
    if (next === undefined) this.objects.splice(index, 1);
    else {
      this.objects[index] = next;
      this.index(next, this.order.get(previous) ?? this.nextOrder++);
    }
  }

  private inOrder(objects: KubernetesObject[]): KubernetesObject[] {
    return objects.sort((left, right) => (this.order.get(left) ?? 0) - (this.order.get(right) ?? 0));
  }

  private index(object: KubernetesObject, order: number): void {
    const bucket = this.bucket(object, true);
    if (bucket === undefined && (this.options.owner !== undefined || this.options.includeOrphans === false)) return;
    this.order.set(object, order);
    bucket?.add(object);
  }

  private bucket(object: KubernetesObject, create = false): Set<KubernetesObject> | undefined {
    const namespace = object.metadata.namespace;
    if (typeof namespace !== "string") return undefined;
    const reference = controllerReference(object);
    if (reference === undefined && this.options.includeOrphans === false) return undefined;
    const owner = this.options.owner;
    if (reference !== undefined && owner !== undefined && !isOwnerKind(reference, owner.apiGroup, owner.kind)) return undefined;
    const uid = reference?.uid;
    if (reference !== undefined && typeof uid !== "string") return undefined;
    const buckets = reference === undefined ? this.orphans : this.owners;
    const key = reference === undefined ? namespace : namespace + "\0" + uid;
    let bucket = buckets.get(key);
    if (bucket === undefined && create) {
      bucket = new Set();
      buckets.set(key, bucket);
    }
    return bucket;
  }
}
