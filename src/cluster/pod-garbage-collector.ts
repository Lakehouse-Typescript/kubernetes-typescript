import { ApiError } from "../api/errors.js";
import { records } from "../api/json.js";
import type { ResourceDefinition, ResourceRegistry } from "../api/resources.js";
import type { KubernetesObject } from "../api/types.js";
import type { ObjectStore } from "../storage/object-store.js";
import { waitForAbort } from "../storage/watch-loop.js";

type Reason = "terminated" | "out-of-service" | "orphaned" | "unscheduled";
type DeletePod = (resource: ResourceDefinition, pod: KubernetesObject) => Promise<void>;

export interface PodGarbageCollectorOptions {
  terminatedPodThreshold?: number;
  onError?: (error: unknown) => void;
}

function nodeName(pod: KubernetesObject): string {
  return typeof pod.spec?.nodeName === "string" ? pod.spec.nodeName : "";
}

function terminated(pod: KubernetesObject): boolean {
  const phase = pod.status?.phase;
  return phase !== "Pending" && phase !== "Running" && phase !== "Unknown";
}

function evicted(pod: KubernetesObject): boolean {
  return pod.status?.phase === "Failed" && pod.status.reason === "Evicted";
}

function creationTime(pod: KubernetesObject): number {
  const value = pod.metadata.creationTimestamp;
  const parsed = value === undefined ? NaN : Date.parse(value);
  return Number.isFinite(parsed) ? parsed : Number.NEGATIVE_INFINITY;
}

function deletionOrder(left: KubernetesObject, right: KubernetesObject): number {
  if (evicted(left) !== evicted(right)) return evicted(left) ? -1 : 1;
  const a = creationTime(left), b = creationTime(right);
  if (a !== b) return a < b ? -1 : 1;
  return (left.metadata.name ?? "").localeCompare(right.metadata.name ?? "");
}

function outOfService(node: KubernetesObject): boolean {
  const ready = records(node.status?.conditions).find((condition) => condition.type === "Ready");
  return ready?.status !== "True" &&
    records(node.spec?.taints).some((taint) => taint.key === "node.kubernetes.io/out-of-service");
}

function expectedConflict(error: unknown): boolean {
  return error instanceof ApiError && (error.reason === "Conflict" || error.reason === "NotFound");
}

function metricLabel(value: string): string {
  return value.replaceAll("\\", "\\\\").replaceAll("\n", "\\n").replaceAll('"', '\\"');
}

export class PodGarbageCollector {
  private readonly missingSince = new Map<string, number>();
  private readonly deletions = new Map<string, number>();
  private readonly errors = new Map<string, number>();
  private readonly threshold: number;
  private readonly onError: (error: unknown) => void;

  constructor(private readonly store: ObjectStore, private readonly registry: ResourceRegistry,
    private readonly deletePod: DeletePod, options: PodGarbageCollectorOptions = {}) {
    this.threshold = options.terminatedPodThreshold ?? 12_500;
    if (!Number.isSafeInteger(this.threshold) || this.threshold < 0) {
      throw new Error("terminated Pod GC threshold must be a nonnegative integer");
    }
    this.onError = options.onError ?? ((error) => console.error("Pod garbage collection failed", error));
  }

  metrics(): string {
    const lines = [
      "# HELP pod_gc_collector_force_delete_pods_total Number of Pods selected for forced deletion.",
      "# TYPE pod_gc_collector_force_delete_pods_total counter",
      "# HELP pod_gc_collector_force_delete_pod_errors_total Errors while force deleting Pods.",
      "# TYPE pod_gc_collector_force_delete_pod_errors_total counter",
    ];
    for (const [metric, values] of [
      ["pod_gc_collector_force_delete_pods_total", this.deletions],
      ["pod_gc_collector_force_delete_pod_errors_total", this.errors],
    ] as const) {
      for (const [key, count] of [...values].sort(([a], [b]) => a.localeCompare(b))) {
        const [namespace = "", reason = ""] = key.split("\0");
        lines.push(metric + '{namespace="' + metricLabel(namespace) + '",reason="' + metricLabel(reason) + '"} ' + count);
      }
    }
    return lines.join("\n") + "\n";
  }

  async run(signal: AbortSignal): Promise<void> {
    this.missingSince.clear();
    while (!signal.aborted) {
      try { await this.reconcile(signal); }
      catch (error) { this.onError(error); }
      await waitForAbort(signal, 20_000);
    }
  }

  private async reconcile(signal: AbortSignal): Promise<void> {
    const pods = this.registry.getByPlural("pods");
    const nodes = this.registry.getByPlural("nodes");
    if (pods === undefined || nodes === undefined) throw new Error("Pod GC requires the Pod and Node APIs");
    const [podList, nodeList] = await Promise.all([this.store.list(pods), this.store.list(nodes)]);
    const byNode = new Map(nodeList.items.flatMap((node) =>
      typeof node.metadata.name === "string" ? [[node.metadata.name, node] as const] : []));
    const now = Date.now();
    const missing = new Set(podList.items.map(nodeName).filter((name) => name !== "" && !byNode.has(name)));
    for (const name of this.missingSince.keys()) if (!missing.has(name)) this.missingSince.delete(name);
    const confirmedMissing = new Set<string>();
    for (const name of missing) {
      if (signal.aborted) return;
      const since = this.missingSince.get(name);
      if (since === undefined) {
        this.missingSince.set(name, now);
      } else if (now - since >= 40_000) {
        try {
          if (await this.store.get(nodes, undefined, name) === undefined) confirmedMissing.add(name);
          else this.missingSince.delete(name);
        } catch (error) {
          this.onError(error);
        }
      }
    }

    const selected = new Map<string, { pod: KubernetesObject; reason: Reason }>();
    const select = (pod: KubernetesObject, reason: Reason): void => {
      const name = pod.metadata.name, namespace = pod.metadata.namespace;
      if (name === undefined || namespace === undefined) return;
      const key = namespace + "\0" + name;
      if (!selected.has(key)) selected.set(key, { pod, reason });
    };
    if (this.threshold > 0) {
      const finished = podList.items.filter(terminated);
      const excess = finished.length - this.threshold;
      if (excess > 0) for (const pod of finished.sort(deletionOrder).slice(0, excess)) select(pod, "terminated");
    }
    for (const pod of podList.items) {
      const node = byNode.get(nodeName(pod));
      if (pod.metadata.deletionTimestamp !== undefined && node !== undefined && outOfService(node)) {
        select(pod, "out-of-service");
      }
    }
    for (const pod of podList.items) if (confirmedMissing.has(nodeName(pod))) select(pod, "orphaned");
    for (const pod of podList.items) {
      if (pod.metadata.deletionTimestamp !== undefined && nodeName(pod) === "") select(pod, "unscheduled");
    }

    const work = [...selected.values()];
    let index = 0;
    const worker = async (): Promise<void> => {
      while (!signal.aborted) {
        const item = work[index++];
        if (item === undefined) return;
        const { pod, reason } = item;
        const namespace = pod.metadata.namespace ?? "";
        const key = namespace + "\0" + reason;
        this.deletions.set(key, (this.deletions.get(key) ?? 0) + 1);
        try {
          await this.markFailedAndDelete(pods, pod, reason);
        } catch (error) {
          this.errors.set(key, (this.errors.get(key) ?? 0) + 1);
          if (!expectedConflict(error)) this.onError(error);
        }
      }
    };
    await Promise.all(Array.from({ length: Math.min(16, work.length) }, worker));
  }

  private async markFailedAndDelete(resource: ResourceDefinition, pod: KubernetesObject, reason: Reason): Promise<void> {
    const name = pod.metadata.name, namespace = pod.metadata.namespace;
    if (name === undefined || namespace === undefined) return;
    const current = await this.store.get(resource, namespace, name);
    if (current === undefined || current.metadata.uid !== pod.metadata.uid ||
      current.metadata.resourceVersion !== pod.metadata.resourceVersion) return;
    let target = current;
    if (current.status?.phase !== "Succeeded" && current.status?.phase !== "Failed") {
      const status: Record<string, unknown> = { ...current.status, phase: "Failed" };
      if (current.metadata.generation !== undefined) status.observedGeneration = current.metadata.generation;
      if (reason === "orphaned") {
        const conditions = records(status.conditions);
        const position = conditions.findIndex((condition) => condition.type === "DisruptionTarget");
        const previous = conditions[position];
        const condition = {
          type: "DisruptionTarget", status: "True", reason: "DeletionByPodGC", message: "PodGC: node no longer exists",
          lastTransitionTime: previous?.status === "True" && typeof previous.lastTransitionTime === "string"
            ? previous.lastTransitionTime : new Date().toISOString(),
          ...(current.metadata.generation === undefined ? {} : { observedGeneration: current.metadata.generation }),
        };
        if (position < 0) conditions.push(condition);
        else conditions[position] = condition;
        status.conditions = conditions;
      }
      target = await this.store.update(resource, { ...current, status }, current.metadata.resourceVersion, { subresource: "status" });
    }
    await this.deletePod(resource, target);
  }
}
