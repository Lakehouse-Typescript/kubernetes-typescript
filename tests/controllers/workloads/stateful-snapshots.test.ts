import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry, type ResourceDefinition } from "../../../src/api/resources.js";
import { StatefulSetController } from "../../../src/cluster/stateful-set-controller.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";
import type { StoreListOptions, StoreListProjection } from "../../../src/storage/object-store.js";

class CountingStore extends MemoryObjectStore {
  lists: Record<string, number> = {};
  gets: Record<string, number> = {};
  override async list(resource: ResourceDefinition, namespace?: string, projection?: StoreListProjection, options?: StoreListOptions) {
    this.lists[resource.plural] = (this.lists[resource.plural] ?? 0) + 1;
    return super.list(resource, namespace, projection, options);
  }
  override async get(resource: ResourceDefinition, namespace: string | undefined, name: string) {
    this.gets[resource.plural] = (this.gets[resource.plural] ?? 0) + 1;
    return super.get(resource, namespace, name);
  }
}

function fixture() {
  const registry = new ResourceRegistry(), store = new CountingStore(0), errors: unknown[] = [];
  const resources = { statefulSets: registry.getByPlural("statefulsets", "apps", "v1")!, pods: registry.getByPlural("pods")!,
    claims: registry.getByPlural("persistentvolumeclaims")!, revisions: registry.getByPlural("controllerrevisions", "apps", "v1")! };
  const controller = new StatefulSetController(store, registry, { onError: (error) => errors.push(error) }) as unknown as {
    reconcile(signal: AbortSignal, resources: Record<"statefulSets" | "pods" | "claims" | "revisions", ResourceDefinition>, namespace?: string): Promise<void>;
  };
  async function addSet(name: string, app = name) {
    return store.create(resources.statefulSets, { apiVersion: "apps/v1", kind: "StatefulSet",
      metadata: { namespace: "ns", name, uid: `${name}-uid`, generation: 1 },
      spec: { replicas: 1, podManagementPolicy: "Parallel", serviceName: name, selector: { matchLabels: { app } },
        template: { metadata: { labels: { app } }, spec: { containers: [{ name: "app", image: "example:v1" }] } },
        volumeClaimTemplates: [{ metadata: { name: "data" }, spec: { accessModes: ["ReadWriteOnce"] } }] } });
  }
  const reconcile = () => controller.reconcile(new AbortController().signal, resources, "ns");
  return { store, resources, errors, addSet, reconcile };
}

test("StatefulSets share stable snapshots and refresh after resource writes", async () => {
  const f = fixture();
  try {
    for (const name of ["a", "b", "c", "d"]) await f.addSet(name);
    await f.reconcile();
    assert.deepEqual(f.errors, []);
    for (const name of ["a", "b", "c", "d"]) {
      assert.equal((await f.store.get(f.resources.statefulSets, "ns", name))?.status?.replicas, 1);
    }
    const pods = (await f.store.list(f.resources.pods, "ns")).items;
    for (const pod of pods) {
      await f.store.update(f.resources.pods, { ...pod, status: { phase: "Running", conditions: [{ type: "Ready", status: "True" }] } },
        pod.metadata.resourceVersion);
    }
    f.store.lists = {};
    f.store.gets = {};
    await f.reconcile();
    assert.deepEqual(f.errors, []);
    assert.deepEqual(f.store.lists, { statefulsets: 1, pods: 1, persistentvolumeclaims: 1, controllerrevisions: 1 });
    assert.equal(f.store.gets.persistentvolumeclaims ?? 0, 0);
    for (const name of ["a", "b", "c", "d"]) {
      assert.equal((await f.store.get(f.resources.statefulSets, "ns", name))?.status?.readyReplicas, 1);
    }
    const set = (await f.store.get(f.resources.statefulSets, "ns", "a"))!;
    const spec = structuredClone(set.spec!);
    (spec.template as { spec: { containers: Array<{ image: string }> } }).spec.containers[0]!.image = "example:v2";
    await f.store.update(f.resources.statefulSets, { ...set, spec, metadata: { ...set.metadata, generation: 2 } }, set.metadata.resourceVersion);
    f.store.lists = {};
    await f.reconcile();
    assert.deepEqual(f.errors, []);
    const rolling = (await f.store.get(f.resources.statefulSets, "ns", "a"))!;
    assert.equal(rolling.status?.replicas, 0);
    assert.notEqual(rolling.status?.updateRevision, rolling.status?.currentRevision);
  } finally { await f.store.close(); }
});

test("StatefulSets recheck orphan revision ownership during adoption", async () => {
  const f = fixture();
  try {
    for (const name of ["a", "b", "c", "d"]) await f.addSet(name, "shared");
    await f.store.create(f.resources.revisions, { apiVersion: "apps/v1", kind: "ControllerRevision", metadata: {
      namespace: "ns", name: "orphan", uid: "orphan-uid", labels: { app: "shared" },
    }, revision: 1, data: {} });
    await f.reconcile();
    assert.deepEqual(f.errors, []);
    const orphan = (await f.store.get(f.resources.revisions, "ns", "orphan"))!;
    assert.equal(orphan.metadata.ownerReferences?.find((owner) => owner.controller)?.uid, "a-uid");
  } finally { await f.store.close(); }
});
