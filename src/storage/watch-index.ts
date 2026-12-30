import { podNodeNameFor, watchMatchesPodNode, type StoreChange, type WatchOptions } from "./object-store.js";

type WatchScope = Pick<WatchOptions, "namespace" | "exactName" | "podNodeName">;

interface NamespaceWatches<T> {
  all?: Set<T>;
  names?: Map<string, Set<T>>;
  nodes?: Map<string, Set<T>>;
}

// Replays scan history for one subscriber, so apply the same restrictions without the live index.
export function matchesWatchScope(watch: WatchScope, change: StoreChange): boolean {
  const { namespace, name } = change.object.metadata;
  return (watch.namespace === undefined || watch.namespace === namespace) &&
    (watch.exactName === undefined || watch.exactName === name) && watchMatchesPodNode(change, watch.podNodeName);
}

function addToGroup<T>(groups: Map<string, Set<T>>, key: string, watch: T): void {
  const group = groups.get(key);
  if (group === undefined) {
    groups.set(key, new Set([watch]));
  } else {
    group.add(watch);
  }
}

function removeFromGroup<T>(groups: Map<string, Set<T>>, key: string, watch: T): void {
  const group = groups.get(key);
  if (group?.delete(watch) && group.size === 0) {
    groups.delete(key);
  }
}

// One index per storage resource. A watch belongs to one bucket, even when it selects both a name and a node.
export class WatchIndex<T extends WatchScope> {
  private readonly scopes = new Map<string | undefined, NamespaceWatches<T>>();

  get empty(): boolean { return this.scopes.size === 0; }

  add(watch: T): void {
    const { namespace, exactName, podNodeName } = watch;
    let scope = this.scopes.get(namespace);
    if (scope === undefined) {
      scope = {};
      this.scopes.set(namespace, scope);
    }
    if (exactName !== undefined) {
      addToGroup(scope.names ??= new Map(), exactName, watch);
    } else if (podNodeName !== undefined) {
      addToGroup(scope.nodes ??= new Map(), podNodeName, watch);
    } else {
      (scope.all ??= new Set()).add(watch);
    }
  }

  delete(watch: T): void {
    const { namespace, exactName, podNodeName } = watch;
    const scope = this.scopes.get(namespace)!;
    if (exactName !== undefined) {
      removeFromGroup(scope.names!, exactName, watch);
    } else if (podNodeName !== undefined) {
      removeFromGroup(scope.nodes!, podNodeName, watch);
    } else {
      scope.all!.delete(watch);
    }
    if (!scope.all?.size && !scope.names?.size && !scope.nodes?.size) {
      this.scopes.delete(namespace);
    }
  }

  forEachMatching(change: StoreChange, visit: (watch: T) => void): void {
    const namespace = change.object.metadata.namespace;
    const all = this.scopes.get(undefined);
    if (all !== undefined) {
      this.visitScope(all, change, visit);
    }
    if (namespace !== undefined) {
      const scoped = this.scopes.get(namespace);
      if (scoped !== undefined) {
        this.visitScope(scoped, change, visit);
      }
    }
  }

  private visitScope(scope: NamespaceWatches<T>, change: StoreChange, visit: (watch: T) => void): void {
    scope.all?.forEach(visit);
    const name = change.object.metadata.name;
    const named = name === undefined ? undefined : scope.names?.get(name);
    if (named !== undefined) {
      for (const watch of named) {
        if (watchMatchesPodNode(change, watch.podNodeName)) {
          visit(watch);
        }
      }
    }
    if (!scope.nodes?.size) {
      return;
    }
    const node = podNodeNameFor(change.object);
    scope.nodes.get(node)?.forEach(visit);
    if (change.previous !== undefined) {
      const previous = podNodeNameFor(change.previous);
      if (previous !== node) {
        scope.nodes.get(previous)?.forEach(visit);
      }
    }
  }
}
