import { isDeepStrictEqual } from "node:util";
import { records } from "../api/json.js";
import type { ResourceDefinition, ResourceRegistry } from "../api/resources.js";
import type { KubernetesObject } from "../api/types.js";
import type { ObjectStore, StoreListProjection } from "../storage/object-store.js";
import { runWatchLoop, waitForAbort } from "../storage/watch-loop.js";
import { toleratesTaint } from "../api/taint-toleration.js";
import { NamespacedReconcileQueue } from "./namespaced-reconcile-queue.js";
import { RetryBackoff } from "./retry-backoff.js";

const nodeFields: StoreListProjection = { metadataFields: ["name", "uid"], specFields: ["taints"] };
const podFields: StoreListProjection = {
  metadataFields: ["name", "namespace", "uid", "resourceVersion", "deletionTimestamp"], specFields: ["nodeName", "tolerations"],
};

function noExecuteTolerance(pod: KubernetesObject, node: KubernetesObject, comparisonOperators: boolean): { seconds: number; tolerated: boolean } {
  const taints = records(node.spec?.taints).filter((taint) => taint.effect === "NoExecute");
  if (taints.length === 0) return { seconds: Infinity, tolerated: true };
  const tolerations = records(pod.spec?.tolerations);
  let seconds = Infinity;
  for (const taint of taints) {
    const match = tolerations.find((item) => toleratesTaint(item, taint, comparisonOperators));
    if (!match) return { seconds: 0, tolerated: false };
    if (typeof match.tolerationSeconds === "number") seconds = Math.min(seconds, Math.max(0, match.tolerationSeconds));
  }
  return { seconds, tolerated: true };
}

export function noExecuteTolerationSeconds(pod: KubernetesObject, node: KubernetesObject, comparisonOperators = false): number {
  return noExecuteTolerance(pod, node, comparisonOperators).seconds;
}

function hasNoExecuteTaint(node: KubernetesObject): boolean {
  return records(node.spec?.taints).some((taint) => taint.effect === "NoExecute");
}

interface TaintStart { node: string; deadline: number }
export interface TaintEvictionOptions {
  evict: (pod: KubernetesObject, node: KubernetesObject) => Promise<boolean | void>;
  // The callback reads and validates current objects before eviction.
  evictReadsCurrentObjects?: boolean;
  evictionConcurrency?: number;
  now?: () => number;
  onError?: (error: unknown) => void;
}

function podKey(pod: KubernetesObject): string {
  return pod.metadata.uid ?? (pod.metadata.namespace ?? "") + "/" + (pod.metadata.name ?? "");
}

export class TaintEvictionController {
  private readonly starts = new Map<string, TaintStart>();
  // Pod changes matter only on these Nodes. The set is replaced before each Pod list.
  private taintedNodes = new Set<string>();
  private readonly backoff: RetryBackoff;
  private timer: ReturnType<typeof setTimeout> | undefined;
  private readonly now: () => number;
  private readonly onError: (error: unknown) => void;
  private readonly evictionConcurrency: number;

  constructor(private readonly store: ObjectStore, private readonly registry: ResourceRegistry,
    private readonly options: TaintEvictionOptions) {
    this.now = options.now ?? Date.now;
    this.backoff = new RetryBackoff(250, 30_000, this.now);
    this.onError = options.onError ?? ((error) => console.error("Taint eviction reconciliation failed", error));
    this.evictionConcurrency = options.evictionConcurrency ?? 1;
    if (!Number.isSafeInteger(this.evictionConcurrency) || this.evictionConcurrency < 1) {
      throw new RangeError("Eviction concurrency must be a positive integer");
    }
  }

  async run(signal: AbortSignal): Promise<void> {
    const nodes = this.registry.getByPlural("nodes"), pods = this.registry.getByPlural("pods");
    if (!nodes || !pods) throw new Error("Taint eviction requires the Node and Pod APIs");
    const queue = new NamespacedReconcileQueue(signal, async () => {
      const next = await this.reconcile();
      if (this.timer !== undefined) clearTimeout(this.timer);
      this.timer = undefined;
      if (next !== undefined && !signal.aborted) {
        this.timer = setTimeout(() => { void queue.request(); }, Math.min(2_147_483_647, Math.max(1, next - this.now())));
      }
    }, this.onError);
    const watchOptions = {
      onInitial: () => { void queue.request(); },
      onReconnect: () => { void queue.request(); },
      onError: this.onError,
    };
    try {
      await Promise.all([
        runWatchLoop(this.store, { resource: nodes, includeInitialState: false }, signal, {
          ...watchOptions,
          onChange: (change) => {
            const before = records(change.previous?.spec?.taints), after = records(change.object.spec?.taints);
            if (change.type === "DELETED" || (before.some((t) => t.effect === "NoExecute") && !after.some((t) => t.effect === "NoExecute"))) {
              for (const [key, start] of this.starts) if (start.node === change.object.metadata.name) this.starts.delete(key);
            }
            if (change.type !== "MODIFIED" || !isDeepStrictEqual(before, after)) void queue.request();
          },
        }),
        runWatchLoop(this.store, { resource: pods, includeInitialState: false }, signal, {
          ...watchOptions,
          onChange: (change) => {
            const nodeName = change.object.spec?.nodeName;
            if (change.type === "DELETED") {
              this.starts.delete(podKey(change.object));
              return;
            }
            if (typeof nodeName !== "string" || !this.taintedNodes.has(nodeName)) return;
            if (change.type !== "MODIFIED" || change.previous?.spec?.nodeName !== change.object.spec?.nodeName ||
              !isDeepStrictEqual(change.previous?.spec?.tolerations, change.object.spec?.tolerations) ||
              change.previous?.metadata.deletionTimestamp !== change.object.metadata.deletionTimestamp) void queue.request();
          },
        }),
        (async () => { while (!signal.aborted) { await waitForAbort(signal, 30_000); if (!signal.aborted) void queue.request(); } })(),
      ]);
    } finally {
      if (this.timer !== undefined) clearTimeout(this.timer);
      await queue.settled();
    }
  }

  async reconcile(): Promise<number | undefined> {
    const nodes = this.registry.getByPlural("nodes"), pods = this.registry.getByPlural("pods");
    if (!nodes || !pods) throw new Error("Taint eviction requires the Node and Pod APIs");
    const byName = new Map((await this.store.list(nodes, undefined, nodeFields)).items.filter(hasNoExecuteTaint)
      .map((node) => [node.metadata.name ?? "", node]));
    this.taintedNodes = new Set(byName.keys());
    if (byName.size === 0) {
      this.starts.clear();
      return undefined;
    }
    const live = new Set<string>();
    const due: Array<[KubernetesObject, KubernetesObject]> = [];
    let next = Infinity;
    for (const pod of (await this.store.list(pods, undefined, podFields)).items) {
      const name = pod.spec?.nodeName;
      const key = podKey(pod);
      const node = typeof name === "string" ? byName.get(name) : undefined;
      if (!node || pod.metadata.deletionTimestamp) {
        this.starts.delete(key);
        continue;
      }
      live.add(key);
      const tolerance = noExecuteTolerance(pod, node, this.registry.taintTolerationComparisonOperators);
      if (!Number.isFinite(tolerance.seconds)) {
        this.starts.delete(key);
        continue;
      }
      let start = this.starts.get(key);
      if (!start || start.node !== name || !tolerance.tolerated) {
        start = { node: name as string, deadline: this.now() + tolerance.seconds * 1000 };
        this.starts.set(key, start);
      }
      const deadline = Math.max(start.deadline, this.now() + this.backoff.remaining(key));
      if (deadline <= this.now()) {
        due.push([pod, node]);
      } else next = Math.min(next, deadline);
    }
    let index = 0;
    let failure: { error: unknown } | undefined;
    const worker = async (): Promise<void> => {
      for (let item = due[index++]; item !== undefined; item = due[index++]) {
        const key = podKey(item[0]);
        try {
          if (!await this.evictCurrent(pods, nodes, item[0], item[1])) next = Math.min(next, this.now() + 250);
          this.backoff.forget(key);
        } catch (error) {
          // A Pod that cannot be evicted waits for its own retry and does not hold up the others.
          failure ??= { error };
          next = Math.min(next, this.now() + this.backoff.next(key));
        }
      }
    };
    await Promise.all(Array.from({ length: Math.min(this.evictionConcurrency, due.length) }, worker));
    if (failure !== undefined) this.onError(failure.error);
    for (const key of this.starts.keys()) if (!live.has(key)) this.starts.delete(key);
    return Number.isFinite(next) ? next : undefined;
  }

  private async evictCurrent(
    pods: ResourceDefinition, nodes: ResourceDefinition, pod: KubernetesObject, node: KubernetesObject,
  ): Promise<boolean> {
    const namespace = pod.metadata.namespace, podName = pod.metadata.name, nodeName = node.metadata.name;
    if (namespace === undefined || podName === undefined || nodeName === undefined) return false;
    if (this.options.evictReadsCurrentObjects) return await this.options.evict(pod, node) !== false;
    const [currentPod, currentNode] = await Promise.all([
      this.store.get(pods, namespace, podName), this.store.get(nodes, undefined, nodeName),
    ]);
    if (currentPod === undefined || currentNode === undefined || currentPod.metadata.uid !== pod.metadata.uid ||
      currentPod.metadata.resourceVersion !== pod.metadata.resourceVersion || currentNode.metadata.uid !== node.metadata.uid ||
      !isDeepStrictEqual(currentNode.spec?.taints, node.spec?.taints)) return false;
    return await this.options.evict(currentPod, currentNode) !== false;
  }
}
