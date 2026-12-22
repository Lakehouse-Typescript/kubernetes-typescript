import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../src/api/errors.js";
import { ResourceRegistry } from "../src/api/resources.js";
import { MemoryObjectStore } from "../src/storage/memory-object-store.js";
import { PodBinder } from "../src/cluster/pod-binder.js";
import type { KubernetesObject } from "../src/api/types.js";
import type { ObjectStore } from "../src/storage/object-store.js";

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
  await binder.bind("ns", "pod", "node", true);
  assert.equal(updates.length, 0);
  const binding = await binder.bind("ns", "pod", "node");
  assert.equal((binding.target as Record<string, unknown>).uid, "node-uid");
  const updated = updates[0]!;
  assert.equal(updated.spec?.nodeName, "node");
  assert.equal(updated.status?.nominatedNodeName, undefined);
  const conditions = updated.status?.conditions as Array<Record<string, unknown> | null>;
  assert.deepEqual(conditions.map((condition) => condition?.type), ["Ready", undefined, "PodScheduled"]);
  assert.equal(conditions[2]?.status, "True");
  (conditions[0]?.details as Record<string, unknown>).value = "changed";
  const containers = updated.spec?.containers as Array<{ env: Array<{ value: string }> }>;
  containers[0]!.env[0]!.value = "changed";
  assert.equal((pod.spec?.containers as typeof containers)[0]?.env[0]?.value, "original");
  assert.equal(((pod.status?.conditions as Array<{ details?: { value: string } }>)[0]?.details)?.value, "original");
  assert.equal(pod.status?.nominatedNodeName, "node");
});
