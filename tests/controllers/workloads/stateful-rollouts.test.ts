import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import test from "node:test";
import { ResourceRegistry, type ResourceDefinition } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { StatefulSetController } from "../../../src/cluster/stateful-set-controller.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

function fixture(recreate = false, maxUnavailable = true) {
  const registry = new ResourceRegistry(undefined, { statefulSetRecreateStrategy: recreate, maxUnavailableStatefulSet: maxUnavailable });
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
  const getSet = async () => {
    const set = await store.get(resources.statefulSets, "default", "web");
    assert.ok(set);
    return set;
  };
  const reconcile = async () => {
    const [set, pods, claims, revisions] = await Promise.all([getSet(), store.list(resources.pods, "default"),
      store.list(resources.claims, "default"), store.list(resources.revisions, "default")]);
    await controller.reconcileStatefulSet(set, pods.items, claims.items, revisions.items, resources);
  };
  const ready = async (ordinal: number) => {
    const pod = await store.get(resources.pods, "default", `web-${ordinal}`);
    assert.ok(pod);
    return store.update(resources.pods, { ...pod, status: { phase: "Running", conditions: [
      { type: "Ready", status: "True", lastTransitionTime: "2020-01-01T00:00:00Z" },
    ] } }, pod.metadata.resourceVersion);
  };
  return { store, resources, errors, getSet, reconcile, ready };
}

function setSpec(policy: string, strategy: string): Record<string, unknown> {
  return { replicas: 3, ordinals: { start: 2 }, podManagementPolicy: policy, serviceName: "web",
    selector: { matchLabels: { app: "web" } }, updateStrategy: { type: strategy,
      ...(strategy === "RollingUpdate" ? { rollingUpdate: { partition: 1, maxUnavailable: 2 } } : {}) },
    template: { metadata: { labels: { app: "web" } }, spec: { containers: [{ name: "app", image: "example:v1" }] } },
    volumeClaimTemplates: [{ metadata: { name: "data" }, spec: { accessModes: ["ReadWriteOnce"] } }],
    persistentVolumeClaimRetentionPolicy: { whenScaled: "Delete", whenDeleted: "Retain" } };
}

test("ordered StatefulSet rollouts respect ordinal starts, readiness and partitions", async () => {
  const { store, resources, errors, getSet, reconcile, ready } = fixture();
  await store.create(resources.statefulSets, { apiVersion: "apps/v1", kind: "StatefulSet",
    metadata: { name: "web", namespace: "default", uid: "set-uid", generation: 1 }, spec: setSpec("OrderedReady", "RollingUpdate") });
  await reconcile();
  assert.deepEqual((await store.list(resources.pods)).items.map((pod) => pod.metadata.name), ["web-2"]);
  assert.deepEqual((await store.list(resources.claims)).items.map((claim) => claim.metadata.name), ["data-web-2"]);
  await reconcile();
  assert.equal((await store.list(resources.pods)).items.length, 1);
  await ready(2); await reconcile(); await ready(3); await reconcile(); await ready(4); await reconcile();
  const original = await store.get(resources.pods, "default", "web-2");
  assert.ok(original);
  const set = await getSet();
  assert.equal(set.status?.readyReplicas, 3);
  const spec = structuredClone(set.spec!);
  const template = spec.template as { spec: { containers: Array<{ image: string }> } };
  template.spec.containers[0]!.image = "example:v2";
  await store.update(resources.statefulSets, { ...set, spec, metadata: { ...set.metadata, generation: 2 } }, set.metadata.resourceVersion);
  await reconcile();
  assert.equal(await store.get(resources.pods, "default", "web-4"), undefined);
  assert.equal(await store.get(resources.pods, "default", "web-3"), undefined);
  await reconcile(); await ready(3); await reconcile(); await ready(4); await reconcile();
  const retained = await store.get(resources.pods, "default", "web-2");
  assert.equal(retained?.metadata.uid, original.metadata.uid);
  const updated = await store.get(resources.pods, "default", "web-3");
  assert.equal((updated?.spec?.containers as Array<{ image: string }>)[0]?.image, "example:v2");
  assert.equal((await getSet()).status?.updatedReplicas, 2);
  assert.deepEqual(errors, []);
});

test("parallel Recreate removes old Pods before creating the new revision", async () => {
  const { store, resources, getSet, reconcile, ready } = fixture(true);
  await store.create(resources.statefulSets, { apiVersion: "apps/v1", kind: "StatefulSet",
    metadata: { name: "web", namespace: "default", uid: "set-uid" }, spec: setSpec("Parallel", "Recreate") });
  await reconcile();
  for (const ordinal of [2, 3, 4]) await ready(ordinal);
  await reconcile();
  const set = await getSet(), spec = structuredClone(set.spec!);
  (spec.template as { spec: { containers: Array<{ image: string }> } }).spec.containers[0]!.image = "example:v2";
  await store.update(resources.statefulSets, { ...set, spec }, set.metadata.resourceVersion);
  await reconcile();
  assert.equal((await store.list(resources.pods)).items.length, 0);
  assert.equal(((await getSet()).status?.conditions as Array<{ reason: string }>)[0]?.reason, "RecreateInProgress");
  await reconcile();
  assert.equal((await store.list(resources.pods)).items.length, 3);
  for (const ordinal of [2, 3, 4]) await ready(ordinal);
  await reconcile();
  const status = (await getSet()).status;
  assert.equal(status?.readyReplicas, 3);
  assert.equal((status?.conditions as Array<{ reason: string }>)[0]?.reason, "RecreateCompleted");
});

test("Recreate strategy reports a disabled feature once per StatefulSet", async () => {
  const { store, resources, errors, reconcile } = fixture();
  await store.create(resources.statefulSets, { apiVersion: "apps/v1", kind: "StatefulSet",
    metadata: { name: "web", namespace: "default", uid: "set-uid" }, spec: setSpec("OrderedReady", "Recreate") });
  await reconcile(); await reconcile();
  assert.equal(errors.length, 1);
  assert.match(String(errors[0]), /StatefulSetRecreateStrategy/);
  assert.equal((await store.list(resources.pods)).items.length, 0);
});

test("StatefulSet repairs Pod identity labels and replaces terminal Pods", async () => {
  const { store, resources, errors, reconcile, ready } = fixture();
  try {
    await store.create(resources.statefulSets, { apiVersion: "apps/v1", kind: "StatefulSet",
      metadata: { name: "web", namespace: "default", uid: "set-uid" }, spec: setSpec("Parallel", "RollingUpdate") });
    await reconcile();
    for (const ordinal of [2, 3, 4]) await ready(ordinal);
    const original = (await store.get(resources.pods, "default", "web-2"))!;
    const labels = { ...original.metadata.labels, "statefulset.kubernetes.io/pod-name": "wrong",
      "apps.kubernetes.io/pod-index": "99", "example.com/team": "platform" };
    await store.update(resources.pods, { ...original, metadata: { ...original.metadata, labels } }, original.metadata.resourceVersion);
    await reconcile();
    const repaired = (await store.get(resources.pods, "default", "web-2"))!;
    assert.equal(repaired.metadata.uid, original.metadata.uid);
    assert.equal(repaired.metadata.labels?.["statefulset.kubernetes.io/pod-name"], "web-2");
    assert.equal(repaired.metadata.labels?.["apps.kubernetes.io/pod-index"], "2");
    assert.equal(repaired.metadata.labels?.["example.com/team"], "platform");
    await store.update(resources.pods, { ...repaired, status: { phase: "Failed" } }, repaired.metadata.resourceVersion);
    await reconcile();
    assert.equal(await store.get(resources.pods, "default", "web-2"), undefined);
    await reconcile();
    assert.notEqual((await store.get(resources.pods, "default", "web-2"))?.metadata.uid, original.metadata.uid);
    assert.deepEqual(errors, []);
  } finally { await store.close(); }
});

test("StatefulSet restores a changed Pod index without replacing the Pod", async () => {
  const { store, resources, errors, reconcile, ready } = fixture();
  try {
    const spec = setSpec("Parallel", "RollingUpdate");
    spec.replicas = 1;
    await store.create(resources.statefulSets, { apiVersion: "apps/v1", kind: "StatefulSet",
      metadata: { name: "web", namespace: "default", uid: "set-uid" }, spec });
    await reconcile();
    const original = await ready(2);
    await store.update(resources.pods, { ...original, metadata: { ...original.metadata, labels: {
      ...original.metadata.labels, "apps.kubernetes.io/pod-index": "99", "example.com/team": "platform",
    } } }, original.metadata.resourceVersion);
    await reconcile();
    const repaired = (await store.get(resources.pods, "default", "web-2"))!;
    assert.equal(repaired.metadata.uid, original.metadata.uid);
    assert.equal(repaired.metadata.labels?.["apps.kubernetes.io/pod-index"], "2");
    assert.equal(repaired.metadata.labels?.["example.com/team"], "platform");
    assert.deepEqual(errors, []);
  } finally { await store.close(); }
});

test("StatefulSet promotes an earlier revision on rollback", async () => {
  const { store, resources, errors, getSet, reconcile, ready } = fixture();
  try {
    await store.create(resources.statefulSets, { apiVersion: "apps/v1", kind: "StatefulSet",
      metadata: { name: "web", namespace: "default", uid: "set-uid" }, spec: setSpec("Parallel", "RollingUpdate") });
    await reconcile();
    for (const ordinal of [2, 3, 4]) await ready(ordinal);
    await reconcile();
    const original = await getSet();
    const first = (await store.list(resources.revisions)).items[0]!;
    const spec = structuredClone(original.spec!);
    (spec.template as { spec: { containers: Array<{ image: string }> } }).spec.containers[0]!.image = "example:v2";
    await store.update(resources.statefulSets, { ...original, spec });
    await reconcile();
    assert.equal((await store.list(resources.revisions)).items.length, 2);
    const current = await getSet();
    await store.update(resources.statefulSets, { ...current, spec: original.spec! });
    await reconcile();
    const promoted = await store.get(resources.revisions, "default", first.metadata.name!);
    assert.equal(promoted?.revision, 3);
    assert.deepEqual(errors, []);
  } finally { await store.close(); }
});

test("StatefulSet finalization preserves claim ownership and removes its legacy finalizer", async () => {
  const { store, resources, errors, getSet, reconcile } = fixture();
  try {
    const spec = setSpec("Parallel", "RollingUpdate");
    spec.replicas = 1;
    spec.persistentVolumeClaimRetentionPolicy = { whenScaled: "Retain", whenDeleted: "Delete" };
    await store.create(resources.statefulSets, { apiVersion: "apps/v1", kind: "StatefulSet", metadata: {
      name: "web", namespace: "default", uid: "set-uid", finalizers: ["example.com/hold"],
    }, spec });
    await reconcile();
    const set = await getSet();
    await store.update(resources.statefulSets, { ...set, metadata: { ...set.metadata, deletionTimestamp: new Date().toISOString(),
      finalizers: ["example.com/hold", "apps.kubernetes.io/statefulset-pvc-retention"] } });
    await reconcile();
    assert.deepEqual((await getSet()).metadata.finalizers, ["example.com/hold"]);
    assert.equal((await store.get(resources.claims, "default", "data-web-2"))?.metadata.ownerReferences?.[0]?.uid, "set-uid");
    assert.deepEqual(errors, []);
  } finally { await store.close(); }
});

test("StatefulSet rolls one available Pod at a time when the maxUnavailable feature is disabled", async () => {
  const { store, resources, getSet, reconcile, ready } = fixture(false, false);
  try {
    const spec = setSpec("Parallel", "RollingUpdate");
    spec.updateStrategy = { type: "RollingUpdate", rollingUpdate: { partition: 0 } };
    await store.create(resources.statefulSets, { apiVersion: "apps/v1", kind: "StatefulSet",
      metadata: { name: "web", namespace: "default", uid: "set-uid" }, spec });
    await reconcile();
    for (const ordinal of [2, 3, 4]) await ready(ordinal);
    await reconcile();
    const set = await getSet(), updated = structuredClone(set.spec!);
    (updated.template as { spec: { containers: Array<{ image: string }> } }).spec.containers[0]!.image = "example:v2";
    await store.update(resources.statefulSets, { ...set, spec: updated });
    await reconcile();
    assert.equal(await store.get(resources.pods, "default", "web-4"), undefined);
    assert.ok(await store.get(resources.pods, "default", "web-3"));
    await reconcile();
    assert.ok(await store.get(resources.pods, "default", "web-4"));
    assert.ok(await store.get(resources.pods, "default", "web-3"));
    await ready(4); await reconcile();
    assert.equal(await store.get(resources.pods, "default", "web-3"), undefined);
  } finally { await store.close(); }
});

test("StatefulSet selectors evaluate all supported match expressions", async () => {
  const { store, resources, errors, reconcile } = fixture();
  try {
    const spec = setSpec("Parallel", "OnDelete");
    spec.selector = { matchLabels: { app: "web" }, matchExpressions: [
      { key: "tier", operator: "In", values: ["backend"] },
      { key: "zone", operator: "NotIn", values: ["west"] },
      { key: "app", operator: "Exists" },
      { key: "missing", operator: "DoesNotExist" },
    ] };
    (spec.template as { metadata: { labels: Record<string, string> } }).metadata.labels = {
      app: "web", tier: "backend", zone: "east",
    };
    await store.create(resources.statefulSets, { apiVersion: "apps/v1", kind: "StatefulSet",
      metadata: { name: "web", namespace: "default", uid: "set-uid" }, spec });
    await reconcile();
    assert.ok((await store.list(resources.pods, "default")).items.length > 0);
    assert.deepEqual(errors, []);
  } finally { await store.close(); }
});

test("StatefulSet adopts an orphan ControllerRevision matching its selector", async () => {
  const { store, resources, reconcile } = fixture();
  try {
    await store.create(resources.revisions, { apiVersion: "apps/v1", kind: "ControllerRevision",
      metadata: { name: "orphan", namespace: "default", labels: { app: "web" } }, data: { template: { image: "old" } }, revision: 1 });
    await store.create(resources.statefulSets, { apiVersion: "apps/v1", kind: "StatefulSet",
      metadata: { name: "web", namespace: "default", uid: "set-uid" }, spec: setSpec("Parallel", "OnDelete") });
    await reconcile();
    const adopted = await store.get(resources.revisions, "default", "orphan");
    assert.ok(adopted?.metadata.ownerReferences?.some((reference) => reference.uid === "set-uid" && reference.controller === true));
  } finally { await store.close(); }
});
