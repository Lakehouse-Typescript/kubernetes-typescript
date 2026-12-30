import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import test from "node:test";
import { ResourceRegistry, type ResourceDefinition } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { StatefulSetController } from "../../../src/cluster/stateful-set-controller.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

function fixture() {
  const registry = new ResourceRegistry(undefined, { maxUnavailableStatefulSet: true });
  const store = new class extends MemoryObjectStore {
    override create(resource: ResourceDefinition, object: KubernetesObject) {
      return super.create(resource, { ...object, metadata: { ...object.metadata, uid: object.metadata.uid ?? randomUUID() } });
    }
  }();
  const resources = { statefulSets: registry.getByPlural("statefulsets", "apps", "v1")!, pods: registry.getByPlural("pods")!,
    claims: registry.getByPlural("persistentvolumeclaims")!, revisions: registry.getByPlural("controllerrevisions", "apps", "v1")! };
  const errors: unknown[] = [];
  const controller = new StatefulSetController(store, registry, { onError: (error) => errors.push(error) }) as unknown as {
    reconcileStatefulSet(set: KubernetesObject, pods: KubernetesObject[], claims: KubernetesObject[], revisions: KubernetesObject[],
      resourceSet: typeof resources): Promise<void>;
  };
  const getSet = async () => (await store.get(resources.statefulSets, "default", "web"))!;
  const listPods = async () => (await store.list(resources.pods, "default")).items;
  const reconcile = async () => {
    const [set, pods, claims, revisions] = await Promise.all([getSet(), listPods(),
      store.list(resources.claims, "default"), store.list(resources.revisions, "default")]);
    await controller.reconcileStatefulSet(set, pods, claims.items, revisions.items, resources);
  };
  const readyAll = async () => {
    for (const pod of await listPods()) {
      await store.update(resources.pods, { ...pod, status: { phase: "Running", conditions: [
        { type: "Ready", status: "True", lastTransitionTime: "2020-01-01T00:00:00Z" },
      ] } }, pod.metadata.resourceVersion);
    }
  };
  return { store, resources, errors, getSet, listPods, reconcile, readyAll };
}

for (const [replicas, maxUnavailable, expected] of [[10, "25%", 2], [3, "50%", 1], [3, "10%", 1]] as const) {
  test(`StatefulSet maxUnavailable ${maxUnavailable} of ${replicas} replicas rounds down to ${expected}`, async () => {
    const f = fixture();
    try {
      await f.store.create(f.resources.statefulSets, { apiVersion: "apps/v1", kind: "StatefulSet",
        metadata: { name: "web", namespace: "default", uid: "set-uid", generation: 1 },
        spec: { replicas, podManagementPolicy: "Parallel", serviceName: "web", selector: { matchLabels: { app: "web" } },
          updateStrategy: { type: "RollingUpdate", rollingUpdate: { partition: 0, maxUnavailable } },
          template: { metadata: { labels: { app: "web" } }, spec: { containers: [{ name: "app", image: "example:v1" }] } } } });
      await f.reconcile();
      assert.equal((await f.listPods()).length, replicas);
      await f.readyAll();
      await f.reconcile();
      const set = await f.getSet();
      const spec = structuredClone(set.spec!);
      (spec.template as { spec: { containers: Array<{ image: string }> } }).spec.containers[0]!.image = "example:v2";
      await f.store.update(f.resources.statefulSets, { ...set, spec, metadata: { ...set.metadata, generation: 2 } },
        set.metadata.resourceVersion);
      await f.reconcile();
      // Upstream getStatefulSetMaxUnavailable uses GetScaledValueFromIntOrPercent(..., replicaCount, false), clamped to >= 1.
      assert.equal((await f.listPods()).length, replicas - expected);
      assert.deepEqual(f.errors, []);
    } finally { await f.store.close(); }
  });
}
