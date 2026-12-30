import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import test from "node:test";
import { ResourceRegistry, type ResourceDefinition } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { DaemonSetController } from "../../../src/cluster/daemon-set-controller.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

type Resources = Record<"daemonSets" | "pods" | "nodes" | "revisions", ResourceDefinition>;

function fixture() {
  const registry = new ResourceRegistry();
  const store = new class extends MemoryObjectStore {
    override create(resource: ResourceDefinition, object: KubernetesObject) {
      return super.create(resource, { ...object, metadata: { ...object.metadata, uid: object.metadata.uid ?? randomUUID() } });
    }
  }();
  const resources: Resources = { daemonSets: registry.getByPlural("daemonsets", "apps", "v1")!, pods: registry.getByPlural("pods")!,
    nodes: registry.getByPlural("nodes")!, revisions: registry.getByPlural("controllerrevisions", "apps", "v1")! };
  const errors: unknown[] = [];
  const controller = new DaemonSetController(store, registry, { onError: (error) => errors.push(error) }) as unknown as {
    reconcileDaemonSet(set: KubernetesObject, pods: KubernetesObject[], nodes: KubernetesObject[], revisions: KubernetesObject[],
      resources: Resources): Promise<void>;
  };
  const getSet = async () => (await store.get(resources.daemonSets, "default", "agent"))!;
  const listPods = async () => (await store.list(resources.pods, "default")).items;
  const revisions = async () => (await store.list(resources.revisions, "default")).items
    .map((revision) => [revision.revision, revision.metadata.labels?.["controller-revision-hash"]] as const)
    .sort((left, right) => Number(left[0]) - Number(right[0]));
  const reconcile = async () => controller.reconcileDaemonSet(await getSet(), await listPods(),
    (await store.list(resources.nodes)).items, (await store.list(resources.revisions)).items, resources);
  const create = async (revisionHistoryLimit: number, nodes: string[]) => {
    for (const name of nodes) await store.create(resources.nodes, { apiVersion: "v1", kind: "Node", metadata: { name } });
    await store.create(resources.daemonSets, { apiVersion: "apps/v1", kind: "DaemonSet",
      metadata: { name: "agent", namespace: "default", uid: "set-uid", generation: 1 },
      spec: { selector: { matchLabels: { app: "agent" } }, revisionHistoryLimit, updateStrategy: { type: "OnDelete" },
        template: { metadata: { labels: { app: "agent" } }, spec: { containers: [{ name: "agent", image: "agent:v1" }] } } } });
  };
  const setImage = async (image: string) => {
    const set = await getSet();
    const spec = structuredClone(set.spec!);
    (spec.template as { spec: { containers: Array<{ image: string }> } }).spec.containers[0]!.image = image;
    await store.update(resources.daemonSets, { ...set, spec, metadata: { ...set.metadata, generation: Number(set.metadata.generation) + 1 } },
      set.metadata.resourceVersion);
  };
  return { store, errors, listPods, revisions, reconcile, create, setImage };
}

test("DaemonSet history cleanup keeps a revision that live Pods still run", async () => {
  const f = fixture();
  try {
    await f.create(0, ["a"]);
    await f.reconcile();
    const [pod] = await f.listPods();
    const liveHash = pod!.metadata.labels?.["controller-revision-hash"];
    assert.ok(liveHash);
    await f.setImage("agent:v2");
    await f.reconcile();
    await f.reconcile();
    // OnDelete keeps the v1 Pod; upstream cleanupHistory skips revisions whose hash is in liveHashes.
    assert.deepEqual((await f.listPods()).map((item) => item.metadata.labels?.["controller-revision-hash"]), [liveHash]);
    const kept = await f.revisions();
    assert.equal(kept.length, 2);
    assert.equal(kept[0]![1], liveHash);
    assert.deepEqual(f.errors, []);
  } finally { await f.store.close(); }
});

test("DaemonSet history cleanup deletes the oldest unused revisions first", async () => {
  const f = fixture();
  try {
    await f.create(1, []);
    await f.reconcile();
    for (const image of ["agent:v2", "agent:v3"]) {
      await f.setImage(image);
      await f.reconcile();
    }
    await f.reconcile();
    assert.deepEqual((await f.revisions()).map(([revision]) => revision), [2, 3]);
    assert.deepEqual(f.errors, []);
  } finally { await f.store.close(); }
});
