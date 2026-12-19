import { compositePodGroupProtectionFinalizer, podGroupProtectionFinalizer } from "../api/finalizers.js";
import type { ResourceDefinition, ResourceRegistry } from "../api/resources.js";
import type { KubernetesObject } from "../api/types.js";
import type { ObjectStore } from "../storage/object-store.js";
import { runWatchLoop } from "../storage/watch-loop.js";
import { NamespacedReconcileQueue } from "./namespaced-reconcile-queue.js";
import { parentCompositeKey, podGroupKey, workloadGroupKey } from "./workload-hierarchy.js";

export class WorkloadProtectionController {
  constructor(
    private readonly store: ObjectStore,
    private readonly registry: ResourceRegistry,
    private readonly update: (resource: ResourceDefinition, object: KubernetesObject) => Promise<void>,
  ) {}

  async run(signal: AbortSignal): Promise<void> {
    const pods = this.registry.getByPlural("pods", "", "v1");
    const groups = this.registry.getByPlural("podgroups", "scheduling.k8s.io", "v1beta1");
    const composites = this.registry.getByPlural("compositepodgroups", "scheduling.k8s.io", "v1alpha3");
    if (pods === undefined || groups === undefined) return;
    const resources = composites === undefined ? [pods, groups] : [pods, groups, composites];
    const onError = (error: unknown): void => console.error("workload protection reconciliation failed", error);
    const queue = new NamespacedReconcileQueue(signal, (namespace) => this.reconcile(pods, groups, composites, namespace), onError);
    await Promise.all(resources.map((resource) => runWatchLoop(this.store, { resource, includeInitialState: true }, signal, {
      onInitial: (changes) => queue.requestInitial(changes),
      onChange: (change) => queue.requestChange(change),
      onReconnect: () => { void queue.request(); },
      onError,
    })));
  }

  private async reconcile(
    pods: ResourceDefinition, groups: ResourceDefinition, composites: ResourceDefinition | undefined, namespace?: string,
  ): Promise<void> {
    const [podList, groupList, compositeList] = await Promise.all([
      this.store.list(pods, namespace), this.store.list(groups, namespace),
      composites === undefined ? Promise.resolve({ items: [] }) : this.store.list(composites, namespace),
    ]);
    const activeGroups = new Set(podList.items.filter((pod) => !["Succeeded", "Failed"].includes(String(pod.status?.phase)))
      .map(podGroupKey).filter((key): key is string => key !== undefined));
    const parents = new Set([...groupList.items, ...compositeList.items].map(parentCompositeKey)
      .filter((key): key is string => key !== undefined));
    const remove = async (resource: ResourceDefinition, object: KubernetesObject, finalizer: string): Promise<void> => {
      if (object.metadata.deletionTimestamp === undefined || !object.metadata.finalizers?.includes(finalizer)) return;
      const updated = structuredClone(object);
      const remaining = (updated.metadata.finalizers ?? []).filter((item) => item !== finalizer);
      if (remaining.length === 0) delete updated.metadata.finalizers;
      else updated.metadata.finalizers = remaining;
      await this.update(resource, updated);
    };
    for (const group of groupList.items) {
      if (!activeGroups.has(workloadGroupKey(group) ?? "")) await remove(groups, group, podGroupProtectionFinalizer);
    }
    if (composites !== undefined) {
      for (const group of compositeList.items) {
        if (!parents.has(workloadGroupKey(group) ?? "")) await remove(composites, group, compositePodGroupProtectionFinalizer);
      }
    }
  }
}
