import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject, OwnerReference } from "../../../src/api/types.js";
import { ReplicaController } from "../../../src/cluster/replica-controller.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

const registry = new ResourceRegistry();
const sets = registry.getByPlural("replicasets", "apps", "v1")!;
const pods = registry.getByPlural("pods", "", "v1")!;
const owner: OwnerReference = { apiVersion: "apps/v1", kind: "ReplicaSet", name: "web", uid: "web", controller: true };

function replicaSet(replicas: number, minReadySeconds = 0): KubernetesObject {
  return { apiVersion: "apps/v1", kind: "ReplicaSet", metadata: { name: "web", namespace: "ns", uid: "web" },
    spec: { replicas, minReadySeconds, selector: { matchLabels: { app: "web" } }, template: {
      metadata: { labels: { app: "web" } }, spec: { containers: [{ name: "web", image: "web" }] },
    } } };
}

function pod(name: string, app: string, references: OwnerReference[] = []): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "ns", uid: name, labels: { app },
    ...(references.length ? { ownerReferences: references } : {}) }, spec: { containers: [{ name: "web", image: "web" }] },
  status: { phase: "Running" } };
}

async function reconcile(controller: ReplicaController): Promise<void> {
  await (controller as unknown as { reconcile(namespace: string): Promise<void> }).reconcile("ns");
}

test("ReplicaSets adopt matching Pods, release mismatches and respect finalizers on scale-down", async () => {
  const store = new MemoryObjectStore();
  const controller = new ReplicaController(store, registry);
  try {
    await store.create(sets, replicaSet(1));
    await store.create(pods, pod("adopt", "web"));
    await store.create(pods, pod("release", "other", [owner]));
    const terminating = pod("terminating", "other", [owner]);
    terminating.metadata.deletionTimestamp = new Date().toISOString();
    await store.create(pods, terminating);
    const completed = pod("completed", "web");
    completed.status = { phase: "Succeeded" };
    await store.create(pods, completed);
    const foreign = { ...owner, name: "other", uid: "other" };
    await store.create(pods, pod("foreign", "web", [foreign]));

    await reconcile(controller);
    const adopted = (await store.get(pods, "ns", "adopt"))!;
    assert.equal(adopted.metadata.ownerReferences?.[0]?.uid, "web");
    assert.equal((await store.get(pods, "ns", "release"))?.metadata.ownerReferences, undefined);
    assert.equal((await store.get(pods, "ns", "terminating"))?.metadata.ownerReferences?.[0]?.uid, "web");
    assert.equal((await store.get(pods, "ns", "completed"))?.metadata.ownerReferences, undefined);
    assert.equal((await store.get(pods, "ns", "foreign"))?.metadata.ownerReferences?.[0]?.uid, "other");

    adopted.metadata.finalizers = ["example.com/cleanup"];
    await store.update(pods, adopted, adopted.metadata.resourceVersion);
    const set = (await store.get(sets, "ns", "web"))!;
    set.spec!.replicas = 0;
    await store.update(sets, set, set.metadata.resourceVersion);
    await reconcile(controller);
    assert.ok((await store.get(pods, "ns", "adopt"))?.metadata.deletionTimestamp);
    assert.equal((await store.get(sets, "ns", "web"))?.status?.terminatingReplicas, 2);
  } finally {
    await store.close();
  }
});

test("ReplicaSet scale-down uses the deletion handler and retains a terminating Pod", async () => {
  const store = new MemoryObjectStore();
  const deleted: string[] = [];
  const controller = new ReplicaController(store, registry, { deletePod: async (resource, item) => {
    deleted.push(item.metadata.name!);
    const updated = structuredClone(item);
    updated.metadata.deletionTimestamp = new Date().toISOString();
    await store.update(resource, updated, item.metadata.resourceVersion);
  } });
  try {
    await store.create(sets, replicaSet(0));
    await store.create(pods, pod("web-1", "web", [owner]));
    await reconcile(controller);
    assert.deepEqual(deleted, ["web-1"]);
    assert.ok((await store.get(pods, "ns", "web-1"))?.metadata.deletionTimestamp);
    assert.equal((await store.get(sets, "ns", "web"))?.status?.replicas, 0);
  } finally {
    await store.close();
  }
});

test("ReplicaSet availability updates when the minimum ready interval elapses", { timeout: 8_000 }, async () => {
  const store = new MemoryObjectStore();
  const stop = new AbortController();
  await store.create(sets, replicaSet(1, 1));
  const ready = pod("ready", "web", [owner]);
  ready.status = { phase: "Running", conditions: [{ type: "Ready", status: "True", lastTransitionTime: new Date().toISOString() }] };
  await store.create(pods, ready);
  const running = new ReplicaController(store, registry).run(stop.signal);
  try {
    const deadline = Date.now() + 5_000;
    while ((await store.get(sets, "ns", "web"))?.status?.availableReplicas !== 1) {
      if (Date.now() > deadline) assert.fail("The ready Pod did not become available");
      await new Promise<void>((resolve) => setTimeout(resolve, 20));
    }
    assert.equal((await store.get(sets, "ns", "web"))?.status?.readyReplicas, 1);
  } finally {
    stop.abort();
    await running;
    await store.close();
  }
});

test("ReplicaSet Pods use generateName with a five-character suffix like the API server", async () => {
  const store = new MemoryObjectStore();
  const controller = new ReplicaController(store, registry);
  try {
    const long = "a".repeat(70);
    await store.create(sets, replicaSet(2));
    await store.create(sets, { ...replicaSet(1), metadata: { name: long, namespace: "ns", uid: long },
      spec: { ...replicaSet(1).spec as Record<string, unknown>, selector: { matchLabels: { app: "long" } },
        template: { metadata: { labels: { app: "long" } }, spec: { containers: [{ name: "web", image: "web" }] } } } });
    await reconcile(controller);
    const created = (await store.list(pods, "ns")).items;
    const web = created.filter((item) => item.metadata.generateName === "web-");
    assert.equal(web.length, 2);
    for (const item of web) assert.match(item.metadata.name!, /^web-[bcdfghjklmnpqrstvwxz2456789]{5}$/);
    const truncated = created.find((item) => item.metadata.generateName === long + "-");
    assert.match(truncated?.metadata.name ?? "", new RegExp(`^${"a".repeat(58)}[bcdfghjklmnpqrstvwxz2456789]{5}$`));
  } finally {
    await store.close();
  }
});
