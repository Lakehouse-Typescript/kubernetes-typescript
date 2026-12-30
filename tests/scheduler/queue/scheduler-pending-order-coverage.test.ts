import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { DefaultScheduler } from "../../../src/scheduler/default-scheduler.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

test("pending pod ordering falls back for an invalid creation timestamp", async () => {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const nodes = registry.getByPlural("nodes")!;
  const pods = registry.getByPlural("pods")!;
  const scheduler = new DefaultScheduler(store, registry);
  const reconcile = () => (scheduler as unknown as { reconcile(): Promise<void> }).reconcile();
  const pendingPod = (name: string, creationTimestamp: string): KubernetesObject => ({
    apiVersion: "v1",
    kind: "Pod",
    metadata: { name, namespace: "ns", uid: name, creationTimestamp },
    spec: { priority: 10, containers: [{ name: "app", resources: { requests: { cpu: "1" } } }] },
  });

  try {
    await store.create(nodes, {
      apiVersion: "v1",
      kind: "Node",
      metadata: { name: "node" },
      status: { allocatable: { cpu: "1", pods: "10" }, conditions: [{ type: "Ready", status: "True" }] },
    });
    await store.create(pods, pendingPod("a-valid", "2030-01-01T00:00:00Z"));
    await store.create(pods, pendingPod("z-invalid", "not-a-timestamp"));

    await reconcile();

    assert.equal((await store.get(pods, "ns", "z-invalid"))?.spec?.nodeName, "node");
    assert.equal((await store.get(pods, "ns", "a-valid"))?.spec?.nodeName, undefined);
  } finally {
    await store.close();
  }
});

test("pending pod ordering breaks equal timestamps by namespace", async () => {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const nodes = registry.getByPlural("nodes")!;
  const pods = registry.getByPlural("pods")!;
  const scheduler = new DefaultScheduler(store, registry);
  const reconcile = () => (scheduler as unknown as { reconcile(): Promise<void> }).reconcile();
  const pendingPod = (namespace: string): KubernetesObject => ({
    apiVersion: "v1",
    kind: "Pod",
    metadata: { name: "sample", namespace, uid: namespace, creationTimestamp: "2025-01-01T00:00:00Z" },
    spec: { priority: 10, containers: [{ name: "app", resources: { requests: { cpu: "1" } } }] },
  });

  try {
    await store.create(nodes, {
      apiVersion: "v1",
      kind: "Node",
      metadata: { name: "node" },
      status: { allocatable: { cpu: "1", pods: "10" }, conditions: [{ type: "Ready", status: "True" }] },
    });
    await store.create(pods, pendingPod("z-namespace"));
    await store.create(pods, pendingPod("a-namespace"));

    await reconcile();

    assert.equal((await store.get(pods, "a-namespace", "sample"))?.spec?.nodeName, "node");
    assert.equal((await store.get(pods, "z-namespace", "sample"))?.spec?.nodeName, undefined);
  } finally {
    await store.close();
  }
});
