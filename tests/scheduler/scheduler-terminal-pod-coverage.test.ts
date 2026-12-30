import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../src/api/resources.js";
import { DefaultScheduler } from "../../src/scheduler/default-scheduler.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

test("scheduler ignores terminal assigned Pods when scheduling pending work", async () => {
  const registry = new ResourceRegistry();
  const pods = registry.getByPlural("pods")!;
  const nodes = registry.getByPlural("nodes")!;
  const store = new MemoryObjectStore();
  const scheduler = new DefaultScheduler(store, registry);
  const internal = scheduler as unknown as { reconcile(): Promise<void>; volumeBindings: { close(): void } };
  await store.create(nodes, {
    apiVersion: "v1", kind: "Node", metadata: { name: "node-1" },
    status: { allocatable: { cpu: "2", memory: "4Gi", pods: "10" }, conditions: [{ type: "Ready", status: "True" }] },
  });
  await store.create(pods, {
    apiVersion: "v1", kind: "Pod", metadata: { name: "finished", namespace: "default" },
    spec: { nodeName: "node-1", containers: [{ name: "job", image: "example" }] },
    status: { phase: "Succeeded" },
  });
  await store.create(pods, {
    apiVersion: "v1", kind: "Pod", metadata: { name: "pending", namespace: "default" },
    spec: { containers: [{ name: "web", image: "example" }] },
  });

  try {
    await internal.reconcile();
    assert.equal((await store.get(pods, "default", "pending"))?.spec?.nodeName, "node-1");
  } finally {
    internal.volumeBindings.close();
    await store.close();
  }
});
