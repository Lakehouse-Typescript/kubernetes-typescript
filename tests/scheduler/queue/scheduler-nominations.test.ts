import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { DefaultScheduler } from "../../../src/scheduler/default-scheduler.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

test("scheduler clears stale nominations and waits for terminating preemption victims", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const nodes = registry.getByPlural("nodes")!, pods = registry.getByPlural("pods")!;
  let preemptions = 0;
  const scheduler = new DefaultScheduler(store, registry, { async onPreempt() { preemptions += 1; } });
  const reconcile = () => (scheduler as unknown as { reconcile(): Promise<void> }).reconcile();
  const pending = (name: string, cpu: string): KubernetesObject => ({ apiVersion: "v1", kind: "Pod",
    metadata: { name, namespace: "ns", uid: name },
    spec: { priority: 100, containers: [{ name: "app", resources: { requests: { cpu } } }] },
    status: { nominatedNodeName: "node" } });
  try {
    await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "node" },
      status: { allocatable: { cpu: "1", memory: "8Gi", pods: "100" }, conditions: [{ type: "Ready", status: "True" }] } });
    await store.create(pods, pending("stale", "2"));
    await reconcile();
    assert.equal((await store.get(pods, "ns", "stale"))?.status?.nominatedNodeName, undefined);
    await store.delete(pods, "ns", "stale");

    await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "victim", namespace: "ns", uid: "victim",
      deletionTimestamp: "2026-01-01T00:00:00Z" }, spec: { nodeName: "node", priority: 1,
      containers: [{ name: "app", resources: { requests: { cpu: "1" } } }] }, status: { phase: "Running",
      conditions: [{ type: "DisruptionTarget", status: "True", reason: "PreemptionByScheduler" }] } });
    await store.create(pods, pending("waiting", "1"));
    await reconcile();
    assert.equal((await store.get(pods, "ns", "waiting"))?.status?.nominatedNodeName, "node");
    assert.equal(preemptions, 0);
  } finally { await store.close(); }
});
