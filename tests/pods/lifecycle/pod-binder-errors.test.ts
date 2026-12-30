import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { ResourceRegistry } from "../../../src/api/resources.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";
import { PodBinder } from "../../../src/cluster/pod-binder.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import type { ObjectStore } from "../../../src/storage/object-store.js";

test("Pod binding reports missing APIs, Pods, and Pod specs", async () => {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const binder = new PodBinder(store, registry);
  try {
    await assert.rejects(new PodBinder(store, new ResourceRegistry([])).bind("ns", "pod", "node"),
      /Pod and Node APIs are required/);
    await assert.rejects(binder.bind("ns", "missing", "node"), (error: unknown) =>
      error instanceof ApiError && error.reason === "NotFound");

    const pods = registry.getByPlural("pods")!, nodes = registry.getByPlural("nodes")!;
    await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "node" } });
    await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { namespace: "ns", name: "pod" } });
    await assert.rejects(binder.bind("ns", "pod", "node"), (error: unknown) =>
      error instanceof ApiError && error.reason === "Invalid");
  } finally {
    await store.close();
  }
});

test("Pod binding copies nested fields and leaves dry runs untouched", async () => {
  const registry = new ResourceRegistry();
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "pod", namespace: "ns", resourceVersion: "1" },
    spec: { containers: [{ name: "app", env: [{ name: "A", value: "original" }] }] },
    status: { nominatedNodeName: "node", conditions: [{ type: "Ready", details: { value: "original" } },
      { type: "PodScheduled", status: "False" }, null] } };
  const node: KubernetesObject = { apiVersion: "v1", kind: "Node", metadata: { name: "node", uid: "node-uid" } };
  const updates: KubernetesObject[] = [];
  const store = {
    async get(resource: { plural: string }) { return resource.plural === "pods" ? pod : node; },
    async update(_resource: unknown, updated: KubernetesObject) { updates.push(updated); return updated; },
  } as unknown as ObjectStore;
  const binder = new PodBinder(store, registry);
  await binder.bind("ns", "pod", "node", { dryRun: true });
  assert.equal(updates.length, 0);
  await binder.bind("ns", "pod", "node");
  const updated = updates[0]!;
  assert.equal(updated.spec?.nodeName, "node");
  assert.equal(updated.status?.nominatedNodeName, undefined);
  const conditions = updated.status?.conditions as Array<Record<string, unknown> | null>;
  assert.deepEqual(conditions.map((condition) => condition?.type), ["Ready", "PodScheduled", undefined]);
  assert.equal(conditions[1]?.status, "True");
  (conditions[0]?.details as Record<string, unknown>).value = "changed";
  const containers = updated.spec?.containers as Array<{ env: Array<{ value: string }> }>;
  containers[0]!.env[0]!.value = "changed";
  assert.equal((pod.spec?.containers as typeof containers)[0]?.env[0]?.value, "original");
  assert.equal(((pod.status?.conditions as Array<{ details?: { value: string } }>)[0]?.details)?.value, "original");
  assert.equal(pod.status?.nominatedNodeName, "node");
});

test("a binding goes to the Pod that it was made for and to no other", async () => {
  const registry = new ResourceRegistry(), store: ObjectStore = new MemoryObjectStore(), binder = new PodBinder(store, registry);
  const pods = registry.getByPlural("pods")!, nodes = registry.getByPlural("nodes")!;
  const conflict = (message: RegExp) => (error: unknown): boolean => error instanceof ApiError && error.reason === "Conflict" && message.test(error.message);
  try {
    await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "node", labels: {
      "topology.kubernetes.io/zone": "a", "topology.kubernetes.io/region": "eu", "kubernetes.io/hostname": "node" } } });
    const create = (name: string, uid: string, spec: object = {}): Promise<KubernetesObject> => store.create(pods, {
      apiVersion: "v1", kind: "Pod", metadata: { namespace: "ns", name, uid, labels: { app: "web", "topology.kubernetes.io/zone": "wrong" } },
      spec: { containers: [], ...spec } });
    await create("web", "second"); await create("gated", "gated", { schedulingGates: [{ name: "example.com/wait" }] });
    await assert.rejects(binder.bind("ns", "web", "node", { uid: "first" }), conflict(/UID in precondition: first, UID in object meta: second/));
    await assert.rejects(binder.bind("ns", "web", "node", { resourceVersion: "0" }), conflict(/ResourceVersion in precondition: 0/));
    await assert.rejects(binder.bind("ns", "gated", "node"), conflict(/schedulingGates/));

    // The status of the Pod changes between the read and the write.
    const update = store.update.bind(store);
    let interruptions = 2;
    store.update = async (resource, object, version, options) => {
      if (options?.subresource === "binding" && interruptions-- > 0) {
        const live = (await store.get(pods, "ns", "web"))!;
        await update(pods, { ...live, status: { message: "changed " + interruptions } }, live.metadata.resourceVersion, { subresource: "status" });
      }
      return update(resource, object, version, options);
    };
    await binder.bind("ns", "web", "node", { uid: "second", annotations: { note: "yes" }, labels: { team: "blue" } });
    const bound = (await store.get(pods, "ns", "web"))!;
    assert.equal(bound.spec?.nodeName, "node");
    assert.equal(bound.status?.message, "changed 0");
    assert.deepEqual(bound.metadata.labels, { app: "web", team: "blue", "topology.kubernetes.io/zone": "a", "topology.kubernetes.io/region": "eu" });
    assert.deepEqual(bound.metadata.annotations, { note: "yes" });
  } finally {
    await store.close?.();
  }
});
