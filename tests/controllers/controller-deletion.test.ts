import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { KubeApiServer } from "../../src/server/kube-api-server.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

function setup(resizePreemption = false) {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const server = new KubeApiServer({ store, resizePreemption, shutdownGracePeriodMs: 0 });
  const pods = registry.getByPlural("pods")!, nodes = registry.getByPlural("nodes")!;
  const namespaces = registry.getByPlural("namespaces")!, configMaps = registry.getByPlural("configmaps")!;
  return { store, server, pods, nodes, namespaces, configMaps };
}

function pod(name: string, spec: Record<string, unknown> = {}): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "default", uid: name, finalizers: ["example.com/hold"] },
    spec: { nodeName: "worker", terminationGracePeriodSeconds: 0, containers: [{ name: "app", image: "example/app" }], ...spec } };
}

test("controller deletion respects object identity, finalizers and namespace ownership", async () => {
  const { store, server, pods, namespaces, configMaps } = setup();
  try {
    const current = await store.create(pods, pod("held"));
    await server.forceDeletePodFromController(configMaps, current);
    await server.forceDeletePodFromController(pods, { ...current, metadata: { ...current.metadata, uid: "stale" } });
    await server.forceDeletePodFromController(pods, { ...current, metadata: { ...current.metadata, resourceVersion: "0" } });
    assert.equal((await store.get(pods, "default", "held"))?.metadata.deletionTimestamp, undefined);
    await server.forceDeletePodFromController(pods, current);
    const deleting = await store.get(pods, "default", "held");
    assert.ok(deleting?.metadata.deletionTimestamp);
    assert.equal(deleting.metadata.deletionGracePeriodSeconds, 0);
    assert.deepEqual(deleting.metadata.finalizers, ["example.com/hold"]);

    const namespace = await store.create(namespaces, { apiVersion: "v1", kind: "Namespace",
      metadata: { name: "retiring", uid: "ns-uid", deletionTimestamp: new Date().toISOString() },
      spec: { finalizers: ["kubernetes", "example.com/hold"] } });
    await server.finalizeNamespaceFromController({ ...namespace, metadata: { ...namespace.metadata, uid: "old" } });
    assert.deepEqual((await store.get(namespaces, undefined, "retiring"))?.spec?.finalizers, ["kubernetes", "example.com/hold"]);
    await server.finalizeNamespaceFromController(namespace);
    const heldNamespace = await store.get(namespaces, undefined, "retiring");
    assert.deepEqual(heldNamespace?.spec?.finalizers, ["example.com/hold"]);
    await server.finalizeNamespaceFromController(heldNamespace!);
    assert.ok(await store.get(namespaces, undefined, "retiring"));

    const emptyNamespace = await store.create(namespaces, { apiVersion: "v1", kind: "Namespace",
      metadata: { name: "empty", uid: "empty-uid", deletionTimestamp: new Date().toISOString() }, spec: { finalizers: ["kubernetes"] } });
    await server.finalizeNamespaceFromController(emptyNamespace);
    assert.equal(await store.get(namespaces, undefined, "empty"), undefined);
  } finally { await server.close(); }
});

test("garbage collection honors ownership and resource version preconditions", async () => {
  const { store, server, configMaps } = setup();
  try {
    const object = await store.create(configMaps, { apiVersion: "v1", kind: "ConfigMap", metadata: {
      name: "config", namespace: "default", uid: "config-uid", ownerReferences: [{ apiVersion: "v1", kind: "Pod", name: "owner", uid: "owner-uid" }],
    }, data: { key: "value" } });
    await server.deleteObjectFromGarbageCollector(configMaps, { ...object, metadata: { ...object.metadata, uid: "old" } }, "Foreground");
    await server.deleteObjectFromGarbageCollector(configMaps, { ...object, metadata: { ...object.metadata, resourceVersion: "0" } }, "Foreground", true);
    await server.deleteObjectFromGarbageCollector(configMaps, { ...object, metadata: { ...object.metadata, ownerReferences: [] } }, "Foreground");
    assert.equal((await store.get(configMaps, "default", "config"))?.metadata.deletionTimestamp, undefined);
    await server.deleteObjectFromGarbageCollector(configMaps, object, "Foreground", true);
    const deleting = await store.get(configMaps, "default", "config");
    assert.ok(deleting?.metadata.deletionTimestamp);
    assert.deepEqual(deleting.metadata.finalizers, ["foregroundDeletion"]);
    const released = structuredClone(deleting);
    released.metadata.finalizers = [];
    const updated = await store.update(configMaps, released, deleting.metadata.resourceVersion);
    await server.deleteObjectFromGarbageCollector(configMaps, updated, "Background");
    assert.equal(await store.get(configMaps, "default", "config"), undefined);
  } finally { await server.close(); }
});

test("taint eviction and deferred resize use current node and Pod state", async () => {
  const { store, server, pods, nodes } = setup(true);
  try {
    let node = await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "worker", uid: "node-uid" },
      spec: { taints: [{ key: "maintenance", effect: "NoExecute" }], podPreemptionPolicy: { disableResizePreemption: ["operator"] } } });
    const victim = await store.create(pods, pod("victim", { priority: 10 }));
    const preemptor = await store.create(pods, { ...pod("resizing", { priority: 100 }),
      status: { conditions: [{ type: "PodResizePending", status: "True", reason: "Deferred" }] } });
    await server.preemptResizePods(preemptor, "worker", [victim]);
    assert.equal((await store.get(pods, "default", "victim"))?.metadata.deletionTimestamp, undefined);
    node = await store.update(nodes, { ...node, spec: { taints: node.spec?.taints } }, node.metadata.resourceVersion);
    await server.preemptResizePods(preemptor, "other-node", [victim]);
    await server.preemptResizePods(preemptor, "worker", [victim]);
    const preempted = await store.get(pods, "default", "victim");
    assert.ok(preempted?.metadata.deletionTimestamp);
    assert.ok(Array.isArray(preempted.status?.conditions));
    assert.equal(preempted.status.conditions[0]?.reason, "PreemptionByScheduler");
    assert.match(String(preempted.status.conditions[0]?.message), /resizing/);

    const tainted = await store.create(pods, pod("tainted"));
    assert.equal(await server.evictPodForTaint(tainted, { ...node, spec: { taints: [] } }), false);
    assert.equal(await server.evictPodForTaint(tainted, node), true);
    const evicted = await store.get(pods, "default", "tainted");
    assert.ok(evicted?.metadata.deletionTimestamp);
    assert.ok(Array.isArray(evicted.status?.conditions));
    assert.equal(evicted.status.conditions[0]?.reason, "DeletionByTaintManager");
    assert.equal(await server.evictPodForTaint(tainted, node), false);
  } finally { await server.close(); }
});
