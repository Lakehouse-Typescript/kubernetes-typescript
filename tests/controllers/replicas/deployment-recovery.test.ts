import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry, type ResourceDefinition } from "../../../src/api/resources.js";
import type { KubernetesObject, OwnerReference } from "../../../src/api/types.js";
import { DeploymentController } from "../../../src/cluster/deployment-controller.js";
import { controllerPodTemplateHash } from "../../../src/cluster/workload-hash.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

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
  const owner: OwnerReference = { apiVersion: "apps/v1", kind: "Deployment", name: "web", uid: "deployment", controller: true };
  const deployment = (spec: object = {}, status?: Record<string, unknown>): KubernetesObject => ({ apiVersion: "apps/v1", kind: "Deployment",
    metadata: { name: "web", namespace: "ns", uid: "deployment", generation: 1 },
    spec: { replicas: 1, selector, template: template("new"), ...spec }, ...(status ? { status } : {}) });
  const set = (name: string, image: string, labels = { app: "web" }, references: OwnerReference[] = [owner]): KubernetesObject => ({
    apiVersion: "apps/v1", kind: "ReplicaSet", metadata: { name, namespace: "ns", uid: name, labels, ownerReferences: references },
    spec: { replicas: 1, selector, template: template(image) }, status: { replicas: 1, availableReplicas: 0 },
  });
  const reconcile = () => controller.reconcile({ deployments, replicaSets, pods }, "ns");
  return { store, deployments, replicaSets, pods, sync, reconcile, errors, selector, template, owner, deployment, set };
}

test("Deployment records a hash collision and creates a distinct ReplicaSet", async () => {
  const f = fixture();
  try {
    await f.store.create(f.deployments, f.deployment());
    const hash = controllerPodTemplateHash(f.template("new"));
    await f.store.create(f.replicaSets, f.set("web-" + hash, "other", { app: "other" }, []));
    await f.sync();
    const deployment = await f.store.get(f.deployments, "ns", "web");
    assert.equal(deployment?.status?.collisionCount, 1);
    const created = await f.store.get(f.replicaSets, "ns", "web-" + controllerPodTemplateHash(f.template("new"), 1));
    assert.equal(created?.metadata.ownerReferences?.[0]?.uid, "deployment");
    assert.equal((await f.store.get(f.replicaSets, "ns", "web-" + hash))?.metadata.ownerReferences?.length, 0);
  } finally { await f.store.close(); }
});

test("Deployment adopts matching ReplicaSets and releases sets outside its selector", async () => {
  const f = fixture();
  try {
    await f.store.create(f.deployments, f.deployment({ paused: true }));
    await f.store.create(f.replicaSets, f.set("adopt", "new", { app: "web" }, []));
    await f.store.create(f.replicaSets, f.set("release", "old", { app: "other" }));
    const foreign = { ...f.owner, name: "other", uid: "other" };
    await f.store.create(f.replicaSets, f.set("foreign", "old", { app: "web" }, [foreign]));
    await f.sync();
    assert.equal((await f.store.get(f.replicaSets, "ns", "adopt"))?.metadata.ownerReferences?.[0]?.uid, "deployment");
    assert.equal((await f.store.get(f.replicaSets, "ns", "release"))?.metadata.ownerReferences, undefined);
    assert.equal((await f.store.get(f.replicaSets, "ns", "foreign"))?.metadata.ownerReferences?.[0]?.uid, "other");
  } finally { await f.store.close(); }
});

test("Deployment ownership follows selector expressions for each label operator", async () => {
  const f = fixture();
  const selector = { matchLabels: { app: "web" }, matchExpressions: [
    { key: "tier", operator: "In", values: ["frontend"] },
    { key: "environment", operator: "NotIn", values: ["test"] },
    { key: "app", operator: "Exists" }, { key: "disabled", operator: "DoesNotExist" },
  ] };
  const template = { ...f.template("new"), metadata: { labels: { app: "web", tier: "frontend" } } };
  const add = (name: string, labels: Record<string, string>, owned: boolean) => {
    const set = f.set(name, "old", { app: "web" }, owned ? [f.owner] : []);
    set.metadata.labels = labels;
    return f.store.create(f.replicaSets, set);
  };
  try {
    await f.store.create(f.deployments, f.deployment({ paused: true, selector, template }));
    await add("matching", { app: "web", tier: "frontend" }, false);
    await add("wrong-tier", { app: "web", tier: "backend" }, true);
    await add("excluded", { app: "web", tier: "frontend", environment: "test" }, true);
    await add("disabled", { app: "web", tier: "frontend", disabled: "yes" }, true);
    await f.sync();
    assert.equal((await f.store.get(f.replicaSets, "ns", "matching"))?.metadata.ownerReferences?.[0]?.uid, "deployment");
    for (const name of ["wrong-tier", "excluded", "disabled"]) {
      assert.equal((await f.store.get(f.replicaSets, "ns", name))?.metadata.ownerReferences, undefined, name);
    }
  } finally { await f.store.close(); }
});

test("Deployment reconciliation reports malformed selectors and replica counts", async () => {
  const f = fixture();
  const validSelector = { matchLabels: { app: "web" } };
  const entries: Array<{ name: string; spec: Record<string, unknown>; message: RegExp }> = [
    { name: "incomplete", spec: {}, message: /incomplete spec/ },
    { name: "non-object-labels", spec: { selector: { matchLabels: "invalid" } }, message: /matchLabels must be an object/ },
    { name: "non-string-label", spec: { selector: { matchLabels: { app: 7 } } }, message: /matchLabels.app must be a string/ },
    { name: "malformed-expressions", spec: { selector: { matchLabels: {}, matchExpressions: "invalid" } },
      message: /matchExpressions must be an array/ },
    { name: "empty-selector", spec: { selector: { matchLabels: {} } }, message: /selector must not be empty/ },
    { name: "mismatched-selector", spec: { selector: { matchLabels: { app: "other" } } },
      message: /selector does not match its pod template/ },
    { name: "unknown-operator", spec: { selector: { matchLabels: {}, matchExpressions: [
      { key: "app", operator: "GreaterThan", values: ["web"] },
    ] } }, message: /unsupported Deployment selector operator GreaterThan/ },
    { name: "missing-operator", spec: { selector: { matchLabels: {}, matchExpressions: [{ key: "app" }] } },
      message: /unsupported Deployment selector operator/ },
    { name: "negative-replicas", spec: { selector: validSelector, replicas: -1 },
      message: /replicas must be a non-negative integer/ },
    { name: "fractional-replicas", spec: { selector: validSelector, replicas: 1.5 },
      message: /replicas must be a non-negative integer/ },
  ];
  try {
    const base = f.deployment();
    for (const entry of entries) {
      await f.store.create(f.deployments, {
        ...base,
        metadata: { ...base.metadata, name: entry.name, uid: `${entry.name}-uid` },
        spec: Object.keys(entry.spec).length === 0 ? entry.spec : { ...base.spec, ...entry.spec },
      });
    }
    await f.reconcile();
    assert.equal(f.errors.length, entries.length);
    for (const entry of entries) {
      assert.ok(f.errors.some((error) => error instanceof Error && entry.message.test(error.message)),
        `${entry.name}: ${f.errors.map(String).join(" | ")}`);
    }
  } finally { await f.store.close(); }
});

test("Deployment fills default replicas and ignores invalid optional timing limits", async () => {
  const f = fixture();
  try {
    await f.store.create(f.deployments, f.deployment({
      replicas: undefined,
      minReadySeconds: -1,
      progressDeadlineSeconds: 1.5,
      revisionHistoryLimit: -1,
    }));
    await f.sync();

    const [replicaSet] = (await f.store.list(f.replicaSets, "ns")).items;
    assert.equal(replicaSet?.spec?.replicas, 1);
    assert.equal(f.errors.length, 0);
  } finally { await f.store.close(); }
});

test("Deployment reports a stalled rollout and recovers after availability improves", async () => {
  const f = fixture();
  try {
    await f.store.create(f.deployments, f.deployment({ progressDeadlineSeconds: 1 }, {
      observedGeneration: 1, replicas: 1, updatedReplicas: 1, availableReplicas: 0,
      conditions: [{ type: "Progressing", status: "True", reason: "ReplicaSetUpdated", lastUpdateTime: "2020-01-01T00:00:00Z" }],
    }));
    await f.store.create(f.replicaSets, f.set("new", "new"));
    await f.sync();
    const condition = async () => ((await f.store.get(f.deployments, "ns", "web"))?.status?.conditions as
      Array<{ type: string; status: string; reason: string }>).find((item) => item.type === "Progressing");
    assert.equal((await condition())?.reason, "ProgressDeadlineExceeded");
    assert.equal((await condition())?.status, "False");
    const set = (await f.store.get(f.replicaSets, "ns", "new"))!;
    await f.store.update(f.replicaSets, { ...set, status: { replicas: 1, readyReplicas: 1, availableReplicas: 1 } }, set.metadata.resourceVersion);
    await f.sync();
    assert.equal((await condition())?.reason, "NewReplicaSetAvailable");
    assert.equal((await condition())?.status, "True");
  } finally { await f.store.close(); }
});

test("paused Deployment scaling orders equally sized ReplicaSets by creation time", async () => {
  const f = fixture();
  const older = f.set("older", "new");
  older.metadata.creationTimestamp = "2024-01-01T00:00:00Z";
  older.metadata.annotations = {
    "deployment.kubernetes.io/revision": "1",
    "deployment.kubernetes.io/max-replicas": "2",
  };
  const newer = f.set("newer", "new");
  newer.metadata.creationTimestamp = "2024-01-02T00:00:00Z";
  newer.metadata.annotations = {
    "deployment.kubernetes.io/revision": "2",
    "deployment.kubernetes.io/max-replicas": "4",
  };

  try {
    await f.store.create(f.deployments, f.deployment({ paused: true, replicas: 3 }, { replicas: 3 }));
    await f.store.create(f.replicaSets, older);
    await f.store.create(f.replicaSets, newer);
    await f.sync();

    const olderAfter = await f.store.get(f.replicaSets, "ns", "older");
    const newerAfter = await f.store.get(f.replicaSets, "ns", "newer");
    assert.equal(olderAfter?.spec?.replicas, 2);
    assert.equal(newerAfter?.spec?.replicas, 2);
    assert.equal(Number(olderAfter?.spec?.replicas) + Number(newerAfter?.spec?.replicas), 4);
  } finally { await f.store.close(); }
});
