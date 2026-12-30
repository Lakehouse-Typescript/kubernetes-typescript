import assert from "node:assert/strict";
import test from "node:test";
import { ApiError, namespaceTerminating } from "../../../src/api/errors.js";
import { ResourceRegistry, type ResourceDefinition } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { DaemonSetController } from "../../../src/cluster/daemon-set-controller.js";
import { controllerPodTemplateHash } from "../../../src/cluster/workload-hash.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

type Resources = Record<"daemonSets" | "pods" | "nodes" | "revisions", ResourceDefinition>;

function fixture() {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const resources: Resources = { daemonSets: registry.getByPlural("daemonsets", "apps", "v1")!, pods: registry.getByPlural("pods")!,
    nodes: registry.getByPlural("nodes")!, revisions: registry.getByPlural("controllerrevisions", "apps", "v1")! };
  const errors: unknown[] = [];
  const controller = new DaemonSetController(store, registry, { onError: (error) => errors.push(error) }) as unknown as {
    reconcile(resources: Resources, namespace?: string): Promise<void>;
    reconcileDaemonSet(set: KubernetesObject, pods: KubernetesObject[], nodes: KubernetesObject[], revisions: KubernetesObject[],
      resources: Resources): Promise<void>;
  };
  const getSet = async () => { const set = await store.get(resources.daemonSets, "default", "agent"); assert.ok(set); return set; };
  const listPods = async () => (await store.list(resources.pods, "default")).items;
  const reconcile = async () => controller.reconcileDaemonSet(await getSet(), await listPods(),
    (await store.list(resources.nodes)).items, (await store.list(resources.revisions)).items, resources);
  const ready = async () => {
    for (const pod of await listPods()) await store.update(resources.pods, { ...pod, status: { phase: "Running",
      conditions: [{ type: "Ready", status: "True", lastTransitionTime: "2020-01-01T00:00:00Z" }] } }, pod.metadata.resourceVersion);
  };
  const addNode = (name: string, pool: string, taints: unknown[] = []) => store.create(resources.nodes, {
    apiVersion: "v1", kind: "Node", metadata: { name, labels: { pool, zone: "east" } }, spec: { taints },
  });
  const addSet = (strategy = "RollingUpdate") => store.create(resources.daemonSets, {
    apiVersion: "apps/v1", kind: "DaemonSet", metadata: { name: "agent", namespace: "default", uid: "set-uid", generation: 1 },
    spec: { selector: { matchLabels: { app: "agent" } }, updateStrategy: { type: strategy, rollingUpdate: { maxUnavailable: 1 } },
      template: { metadata: { labels: { app: "agent" } }, spec: { nodeSelector: { pool: "workers" },
        affinity: { nodeAffinity: { requiredDuringSchedulingIgnoredDuringExecution: { nodeSelectorTerms: [{
          matchExpressions: [{ key: "zone", operator: "In", values: ["east"] }],
        }] } } }, containers: [{ name: "agent", image: "agent:v1" }] } } },
  });
  return { store, resources, controller, errors, getSet, listPods, reconcile, ready, addNode, addSet };
}

test("DaemonSet places Pods on eligible nodes and rolls out one available Pod at a time", async () => {
  const f = fixture();
  try {
    await f.addNode("a", "workers"); await f.addNode("b", "workers"); await f.addNode("control", "control");
    await f.addNode("tainted", "workers", [{ key: "dedicated", effect: "NoSchedule" }]);
    await f.addSet(); await f.reconcile();
    assert.deepEqual((await f.listPods()).map((pod) => pod.spec?.nodeName).sort(), ["a", "b"]);
    assert.ok((await f.listPods()).every((pod) => Array.isArray(pod.spec?.tolerations)));
    await f.ready(); await f.reconcile();
    assert.equal((await f.getSet()).status?.numberAvailable, 2);
    const set = await f.getSet(), spec = structuredClone(set.spec!);
    (spec.template as { spec: { containers: Array<{ image: string }> } }).spec.containers[0]!.image = "agent:v2";
    await f.store.update(f.resources.daemonSets, { ...set, spec, metadata: { ...set.metadata, generation: 2 } }, set.metadata.resourceVersion);
    await f.reconcile();
    assert.equal((await f.listPods()).length, 1);
    for (let i = 0; i < 4; i++) { await f.reconcile(); await f.ready(); }
    await f.reconcile();
    const updated = await f.listPods();
    assert.equal(updated.length, 2);
    assert.ok(updated.every((pod) => (pod.spec?.containers as Array<{ image: string }>)[0]?.image === "agent:v2"));
    assert.equal((await f.getSet()).status?.updatedNumberScheduled, 2);
    assert.deepEqual(f.errors, []);
  } finally { await f.store.close(); }
});

test("DaemonSet replaces old and duplicate revisions after a surged Pod is ready", async () => {
  const f = fixture();
  try {
    await f.addNode("a", "workers");
    await f.addSet();
    await f.reconcile();
    const original = await f.getSet();
    const spec = structuredClone(original.spec!);
    (spec.template as { spec: { containers: Array<{ image: string }> } }).spec.containers[0]!.image = "agent:v2";
    spec.updateStrategy = { type: "RollingUpdate", rollingUpdate: { maxUnavailable: 0, maxSurge: 1 } };
    await f.store.update(f.resources.daemonSets, { ...original, spec, metadata: { ...original.metadata, generation: 2 } },
      original.metadata.resourceVersion);
    await f.reconcile();
    const surged = await f.listPods();
    assert.equal(surged.length, 2);
    const current = surged.find((pod) => (pod.spec?.containers as Array<{ image: string }>)[0]?.image === "agent:v2");
    assert.ok(current);
    const duplicate = structuredClone(current);
    duplicate.metadata.name = "duplicate-updated";
    duplicate.metadata.uid = "duplicate-updated-uid";
    await f.store.create(f.resources.pods, duplicate);
    await f.ready();
    await f.reconcile();
    const remaining = await f.listPods();
    assert.equal(remaining.length, 1);
    assert.equal((remaining[0]?.spec?.containers as Array<{ image: string }>)[0]?.image, "agent:v2");
  } finally { await f.store.close(); }
});

test("DaemonSet surge creation stops when a namespace begins terminating", async () => {
  const f = fixture();
  try {
    await f.addNode("a", "workers");
    await f.addSet();
    await f.reconcile();
    const original = await f.getSet();
    const spec = structuredClone(original.spec!);
    (spec.template as { spec: { containers: Array<{ image: string }> } }).spec.containers[0]!.image = "agent:v2";
    spec.updateStrategy = { type: "RollingUpdate", rollingUpdate: { maxUnavailable: 0, maxSurge: 1 } };
    await f.store.update(f.resources.daemonSets, { ...original, spec, metadata: { ...original.metadata, generation: 2 } },
      original.metadata.resourceVersion);
    const create = f.store.create.bind(f.store);
    f.store.create = async (resource, object) => {
      if (resource.kind === "Pod") throw namespaceTerminating("default");
      return create(resource, object);
    };
    await f.reconcile();
    assert.equal((await f.listPods()).length, 1);
    assert.deepEqual(f.errors, []);
  } finally { await f.store.close(); }
});

test("DaemonSet retains existing Pods for NoSchedule and removes them for NoExecute", async () => {
  const f = fixture();
  try {
    const node = await f.addNode("a", "workers");
    await f.addSet("OnDelete"); await f.reconcile(); await f.ready();
    const scheduled = await f.listPods();
    await f.store.update(f.resources.nodes, { ...node, spec: { taints: [{ key: "dedicated", effect: "NoSchedule" }] } }, node.metadata.resourceVersion);
    await f.reconcile();
    assert.equal((await f.listPods())[0]?.metadata.uid, scheduled[0]?.metadata.uid);
    const current = (await f.store.get(f.resources.nodes, undefined, "a"))!;
    await f.store.update(f.resources.nodes, { ...current, spec: { taints: [{ key: "dedicated", effect: "NoExecute" }] } }, current.metadata.resourceVersion);
    await f.reconcile();
    assert.equal((await f.listPods()).length, 0);
    assert.deepEqual(f.errors, []);
  } finally { await f.store.close(); }
});

test("DaemonSet adopts matching dependents and promotes an earlier revision on rollback", async () => {
  const f = fixture();
  try {
    await f.addNode("a", "workers");
    await f.addSet();
    await f.reconcile();
    await f.ready();
    const original = await f.getSet();
    const pod = (await f.listPods())[0]!;
    const revision = (await f.store.list(f.resources.revisions)).items[0]!;
    await f.store.update(f.resources.pods, { ...pod, metadata: { ...pod.metadata, ownerReferences: [] } });
    await f.store.update(f.resources.revisions, { ...revision, metadata: { ...revision.metadata, ownerReferences: [] } });
    await f.reconcile();
    assert.equal((await f.listPods())[0]?.metadata.ownerReferences?.[0]?.uid, "set-uid");
    assert.equal((await f.store.get(f.resources.revisions, "default", revision.metadata.name!))?.metadata.ownerReferences?.[0]?.uid, "set-uid");

    const spec = structuredClone(original.spec!);
    (spec.template as { spec: { containers: Array<{ image: string }> } }).spec.containers[0]!.image = "agent:v2";
    const current = await f.getSet();
    await f.store.update(f.resources.daemonSets, { ...current, spec, metadata: { ...current.metadata, generation: 2 } });
    await f.reconcile();
    assert.equal((await f.store.list(f.resources.revisions)).items.length, 2);
    const changed = await f.getSet();
    await f.store.update(f.resources.daemonSets, { ...changed, spec: original.spec!, metadata: { ...changed.metadata, generation: 3 } });
    await f.reconcile();
    const promoted = await f.store.get(f.resources.revisions, "default", revision.metadata.name!);
    assert.equal(promoted?.revision, 3);
    assert.equal((await f.getSet()).status?.observedGeneration, 3);
    assert.deepEqual(f.errors, []);
  } finally { await f.store.close(); }
});

test("DaemonSet indexes preserve adoption order and exclude other owners", async () => {
  const f = fixture();
  try {
    await f.addNode("worker", "workers", [{ key: "dedicated", effect: "NoSchedule" }]);
    for (const name of ["d", "c", "b", "a"]) {
      await f.store.create(f.resources.daemonSets, { apiVersion: "apps/v1", kind: "DaemonSet",
        metadata: { namespace: "default", name, uid: `${name}-uid` }, spec: { selector: { matchLabels: { app: "shared" } },
          template: { metadata: { labels: { app: "shared" } }, spec: { containers: [{ name: "app", image: "example" }] } } } });
    }
    await f.store.create(f.resources.pods, { apiVersion: "v1", kind: "Pod", metadata: {
      namespace: "default", name: "orphan", uid: "orphan", labels: { app: "shared" },
    }, spec: { nodeName: "worker" } });
    await f.store.create(f.resources.pods, { apiVersion: "v1", kind: "Pod", metadata: {
      namespace: "default", name: "other", uid: "other", labels: { app: "shared" },
      ownerReferences: [{ apiVersion: "batch/v1", kind: "Job", name: "job", uid: "job", controller: true }],
    }, spec: { nodeName: "worker" } });
    await f.store.create(f.resources.revisions, { apiVersion: "apps/v1", kind: "ControllerRevision", metadata: {
      namespace: "default", name: "orphan-revision", uid: "revision", labels: { app: "shared" },
    }, data: {}, revision: 1 });
    await f.controller.reconcile(f.resources, "default");
    assert.deepEqual(f.errors, []);
    assert.equal((await f.store.get(f.resources.pods, "default", "orphan"))?.metadata.ownerReferences?.[0]?.uid, "a-uid");
    assert.equal((await f.store.get(f.resources.pods, "default", "other"))?.metadata.ownerReferences?.[0]?.uid, "job");
    assert.equal((await f.store.get(f.resources.revisions, "default", "orphan-revision"))?.metadata.ownerReferences?.[0]?.uid, "a-uid");
  } finally { await f.store.close(); }
});

test("DaemonSet selectors evaluate all supported match expressions", async () => {
  const f = fixture();
  try {
    await f.addNode("a", "workers");
    const set = await f.addSet();
    const spec = structuredClone(set.spec!);
    const template = spec.template as { metadata: { labels: Record<string, string> } };
    template.metadata.labels = { app: "agent", tier: "worker", zone: "east" };
    spec.selector = { matchLabels: { app: "agent" }, matchExpressions: [
      { key: "tier", operator: "In", values: ["worker"] },
      { key: "zone", operator: "NotIn", values: ["west"] },
      { key: "app", operator: "Exists" },
      { key: "missing", operator: "DoesNotExist" },
    ] };
    await f.store.update(f.resources.daemonSets, { ...set, spec }, set.metadata.resourceVersion);
    await f.reconcile();
    assert.equal((await f.listPods()).length, 1);
    assert.deepEqual(f.errors, []);
  } finally { await f.store.close(); }
});

test("DaemonSet releases a Pod when its labels stop matching the controller", async () => {
  const f = fixture();
  try {
    await f.addSet("OnDelete");
    await f.store.create(f.resources.pods, { apiVersion: "v1", kind: "Pod", metadata: {
      name: "stale", namespace: "default", uid: "stale-uid", labels: { app: "other" }, ownerReferences: [
        { apiVersion: "apps/v1", kind: "DaemonSet", name: "agent", uid: "set-uid", controller: true },
        { apiVersion: "v1", kind: "ConfigMap", name: "keep", uid: "keep-uid" },
      ],
    }, spec: { containers: [{ name: "agent", image: "agent:v1" }] } });
    await f.reconcile();
    const released = await f.store.get(f.resources.pods, "default", "stale");
    assert.deepEqual(released?.metadata.ownerReferences, [
      { apiVersion: "v1", kind: "ConfigMap", name: "keep", uid: "keep-uid" },
    ]);
  } finally { await f.store.close(); }
});

test("DaemonSet removes the newest duplicate Pod on a node", async () => {
  const f = fixture();
  try {
    await f.addNode("a", "workers");
    await f.addSet("OnDelete");
    await f.reconcile();
    const original = (await f.listPods())[0];
    assert.ok(original);
    const oldest = structuredClone(original);
    delete oldest.metadata.creationTimestamp;
    await f.store.update(f.resources.pods, oldest, original.metadata.resourceVersion);
    const duplicate = structuredClone(oldest);
    duplicate.metadata.name = "duplicate";
    duplicate.metadata.uid = "duplicate-uid";
    delete duplicate.metadata.creationTimestamp;
    await f.store.create(f.resources.pods, duplicate);
    await f.reconcile();
    assert.ok(await f.store.get(f.resources.pods, "default", original.metadata.name!));
    assert.equal(await f.store.get(f.resources.pods, "default", "duplicate"), undefined);
  } finally { await f.store.close(); }
});

test("DaemonSet availability scheduling reads Ready transition times", async () => {
  const f = fixture();
  const access = new DaemonSetController(f.store, new ResourceRegistry()) as unknown as {
    availabilityTimers: Map<string, ReturnType<typeof setTimeout>>;
    scheduleAvailabilityReconcile(context: { namespace: string; uid: string; minReadySeconds: number }, pods: KubernetesObject[]): void;
  };
  try {
    access.scheduleAvailabilityReconcile({ namespace: "default", uid: "set-uid", minReadySeconds: 60 }, [{
      apiVersion: "v1", kind: "Pod", metadata: { name: "ready", namespace: "default" },
      status: { conditions: [{ type: "Ready", status: "True", lastTransitionTime: new Date(Date.now() - 1_000).toISOString() }] },
    }]);
    assert.equal(access.availabilityTimers.size, 1);
  } finally {
    for (const timer of access.availabilityTimers.values()) clearTimeout(timer);
    await f.store.close();
  }
});

test("DaemonSet preserves a conflicting revision and allocates another hash", async () => {
  const f = fixture();
  try {
    await f.addNode("a", "workers");
    const set = await f.addSet();
    const hash = controllerPodTemplateHash(set.spec?.template as Record<string, unknown>, undefined);
    const name = "agent-" + hash;
    await f.store.create(f.resources.revisions, { apiVersion: "apps/v1", kind: "ControllerRevision",
      metadata: { name, namespace: "default", labels: { app: "other" } }, data: { different: true }, revision: 1 });
    await f.reconcile();
    assert.deepEqual((await f.store.get(f.resources.revisions, "default", name))?.data, { different: true });
    assert.equal((await f.getSet()).status?.collisionCount, 1);
    assert.equal((await f.store.list(f.resources.revisions)).items.length, 2);
    assert.equal((await f.listPods()).length, 1);
    assert.deepEqual(f.errors, []);
  } finally { await f.store.close(); }
});

test("DaemonSet resolves concurrent revision creation and adopts matching revisions", async (context) => {
  for (const outcome of ["owned", "orphan", "conflict"] as const) {
    const f = fixture(), create = f.store.create.bind(f.store);
    let raced = false;
    context.mock.method(f.store, "create", async (resource: ResourceDefinition, object: KubernetesObject) => {
      if (resource.kind !== "ControllerRevision" || raced) return create(resource, object);
      raced = true;
      const concurrent = structuredClone(object);
      if (outcome === "orphan") concurrent.metadata.ownerReferences = [];
      if (outcome === "conflict") concurrent.data = { different: true };
      await create(resource, concurrent);
      throw new ApiError("AlreadyExists", "revision already exists");
    });
    try {
      await f.addNode("a", "workers"); await f.addSet(); await f.reconcile();
      const revisions = (await f.store.list(f.resources.revisions)).items;
      assert.equal(raced, true);
      assert.equal(revisions.length, outcome === "conflict" ? 2 : 1);
      assert.equal((await f.getSet()).status?.collisionCount ?? 0, outcome === "conflict" ? 1 : 0);
      assert.ok(revisions.some((revision) => revision.metadata.ownerReferences?.some((owner) => owner.uid === "set-uid")));
      assert.equal((await f.listPods()).length, 1);
      assert.deepEqual(f.errors, []);
    } finally { await f.store.close(); context.mock.reset(); }
  }
});
