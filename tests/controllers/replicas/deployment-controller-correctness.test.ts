import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry, type ResourceDefinition } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { DeploymentController } from "../../../src/cluster/deployment-controller.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

type Condition = { type: string; status: string; reason?: string; lastUpdateTime?: string; lastTransitionTime?: string };

function fixture() {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore(), errors: unknown[] = [];
  const deployments = registry.getByPlural("deployments", "apps", "v1")!;
  const replicaSets = registry.getByPlural("replicasets", "apps", "v1")!;
  const pods = registry.getByPlural("pods")!;
  const controller = new DeploymentController(store, registry, { onError: (error) => errors.push(error) }) as unknown as {
    reconcile(resources: { deployments: ResourceDefinition; replicaSets: ResourceDefinition; pods: ResourceDefinition }, namespace: string): Promise<void>;
  };
  const sync = async () => { await controller.reconcile({ deployments, replicaSets, pods }, "ns"); assert.deepEqual(errors, []); };
  const selector = { matchLabels: { app: "web" } };
  const template = (image: string) => ({ metadata: { labels: { app: "web" } }, spec: { containers: [{ name: "web", image }] } });
  const get = async () => (await store.get(deployments, "ns", "web"))!;
  const sets = async () => (await store.list(replicaSets, "ns")).items;
  const setStatus = async (replicaSet: KubernetesObject, status: Record<string, number>) => {
    const current = (await store.get(replicaSets, "ns", replicaSet.metadata.name!))!;
    await store.update(replicaSets, { ...current, status: { observedGeneration: current.metadata.generation, ...status } });
  };
  const progressing = async () => ((await get()).status?.conditions as Condition[]).find((item) => item.type === "Progressing");
  const ageConditions = async () => {
    const deployment = await get();
    const status = structuredClone(deployment.status!);
    for (const condition of status.conditions as Condition[]) {
      condition.lastUpdateTime = "2020-01-01T00:00:00Z";
      condition.lastTransitionTime = "2020-01-01T00:00:00Z";
    }
    await store.update(deployments, { ...deployment, status });
  };
  const create = (spec: Record<string, unknown>) => store.create(deployments, { apiVersion: "apps/v1", kind: "Deployment",
    metadata: { name: "web", namespace: "ns", uid: "deployment", generation: 1 }, spec: { selector, template: template("v1"), ...spec } });
  // Rolls out a Deployment whose only ReplicaSet becomes fully available, then makes its conditions old.
  const completeRollout = async (replicas: number) => {
    await create({ replicas });
    await sync();
    const [only] = await sets();
    await setStatus(only!, { replicas, readyReplicas: replicas, availableReplicas: replicas });
    await sync();
    assert.equal((await progressing())?.reason, "NewReplicaSetAvailable");
    await ageConditions();
    return only!;
  };
  return { store, replicaSets, sync, selector, template, get, sets, setStatus, progressing, ageConditions, create, completeRollout };
}

test("complete Deployment keeps NewReplicaSetAvailable when a Pod later becomes unavailable", async () => {
  const f = fixture();
  try {
    const replicaSet = await f.completeRollout(3);
    // Upstream syncRolloutStatus skips progress estimation for a complete rollout (Replicas == UpdatedReplicas
    // with reason NewReplicaSetAvailable), so neither losing nor regaining availability touches Progressing.
    for (const available of [1, 2]) {
      await f.setStatus(replicaSet, { replicas: 3, readyReplicas: available, availableReplicas: available });
      await f.sync();
      const condition = await f.progressing();
      assert.equal(condition?.status, "True");
      assert.equal(condition?.reason, "NewReplicaSetAvailable");
      assert.equal(condition?.lastUpdateTime, "2020-01-01T00:00:00Z");
      assert.equal((await f.get()).status?.availableReplicas, available);
    }
  } finally { await f.store.close(); }
});

test("adopting an extra old ReplicaSet after a finished rollout does not time the Deployment out", async () => {
  const f = fixture();
  try {
    await f.completeRollout(3);
    await f.store.create(f.replicaSets, { apiVersion: "apps/v1", kind: "ReplicaSet",
      metadata: { name: "legacy", namespace: "ns", uid: "legacy", labels: { app: "web" } },
      spec: { replicas: 1, selector: f.selector, template: f.template("v0") }, status: { replicas: 1 } });
    await f.sync();
    const legacy = (await f.sets()).find((item) => item.metadata.name === "legacy");
    assert.equal(legacy?.metadata.ownerReferences?.[0]?.uid, "deployment");
    assert.equal((await f.get()).status?.replicas, 4);
    assert.equal((await f.get()).status?.updatedReplicas, 3);
    const condition = await f.progressing();
    assert.equal(condition?.status, "True");
    assert.equal(condition?.reason, "NewReplicaSetAvailable");
  } finally { await f.store.close(); }
});

test("Deployment counts a Ready increase as progress before minReadySeconds elapses", async () => {
  const f = fixture();
  try {
    await f.create({ replicas: 2, minReadySeconds: 3600 });
    await f.sync();
    const [replicaSet] = await f.sets();
    await f.setStatus(replicaSet!, { replicas: 2 });
    await f.sync();
    assert.equal((await f.progressing())?.reason, "ReplicaSetUpdated");
    await f.ageConditions();
    await f.setStatus(replicaSet!, { replicas: 2, readyReplicas: 1 });
    await f.sync();
    // Upstream DeploymentProgressing treats newStatus.ReadyReplicas > oldStatus.ReadyReplicas as progress.
    const condition = await f.progressing();
    assert.equal(condition?.status, "True");
    assert.equal(condition?.reason, "ReplicaSetUpdated");
    assert.notEqual(condition?.lastUpdateTime, "2020-01-01T00:00:00Z");
    assert.equal((await f.get()).status?.readyReplicas, 1);
  } finally { await f.store.close(); }
});

test("Deployment unavailableReplicas counts surged ReplicaSet replicas", async () => {
  const f = fixture();
  try {
    await f.store.create(f.replicaSets, { apiVersion: "apps/v1", kind: "ReplicaSet",
      metadata: { name: "old", namespace: "ns", uid: "old", labels: { app: "web" },
        ownerReferences: [{ apiVersion: "apps/v1", kind: "Deployment", name: "web", uid: "deployment", controller: true }],
        annotations: { "deployment.kubernetes.io/revision": "1" } },
      spec: { replicas: 4, selector: f.selector, template: f.template("v0") },
      status: { replicas: 4, readyReplicas: 4, availableReplicas: 4 } });
    await f.create({ replicas: 4, strategy: { type: "RollingUpdate", rollingUpdate: { maxSurge: 1, maxUnavailable: 0 } } });
    await f.sync();
    const surged = (await f.sets()).find((item) => item.metadata.name !== "old")!;
    assert.equal(surged.spec?.replicas, 1);
    await f.setStatus(surged, { replicas: 1 });
    await f.sync();
    assert.deepEqual((await f.sets()).map((item) => [item.metadata.name === "old", item.spec?.replicas]).sort(),
      [[false, 1], [true, 4]]);
    // Upstream calculateStatus: GetReplicaCountForReplicaSets (sum of spec.replicas, 5) minus availableReplicas (4).
    const status = (await f.get()).status!;
    assert.equal(status.availableReplicas, 4);
    assert.equal(status.unavailableReplicas, 1);
  } finally { await f.store.close(); }
});

test("Recreate scales every old ReplicaSet down in one sync", async () => {
  const f = fixture();
  try {
    await f.create({ replicas: 2, strategy: { type: "Recreate" } });
    for (const [name, image] of [["web-old1", "v0"], ["web-old2", "v-1"]] as const) {
      await f.store.create(f.replicaSets, { apiVersion: "apps/v1", kind: "ReplicaSet", metadata: { name, namespace: "ns", uid: name,
        labels: { app: "web" }, annotations: { "deployment.kubernetes.io/revision": name === "web-old1" ? "2" : "1" },
        ownerReferences: [{ apiVersion: "apps/v1", kind: "Deployment", name: "web", uid: "deployment", controller: true }] },
      spec: { replicas: 2, selector: f.selector, template: f.template(image) } });
    }
    await f.sync();
    const old = (await f.sets()).filter((item) => item.metadata.name!.startsWith("web-old"));
    assert.deepEqual(old.map((item) => item.spec?.replicas), [0, 0]);
  } finally { await f.store.close(); }
});

test("Deployment Progressing messages name the new ReplicaSet like upstream", async () => {
  const f = fixture();
  try {
    await f.create({ replicas: 1 });
    await f.sync();
    const [replicaSet] = await f.sets();
    const name = replicaSet!.metadata.name!;
    assert.equal(((await f.progressing()) as Condition & { message?: string }).message, `ReplicaSet "${name}" is progressing.`);
    await f.setStatus(replicaSet!, { replicas: 1, readyReplicas: 1, availableReplicas: 1 });
    await f.sync();
    assert.equal(((await f.progressing()) as Condition & { message?: string }).message, `ReplicaSet "${name}" has successfully progressed.`);
  } finally { await f.store.close(); }
});
