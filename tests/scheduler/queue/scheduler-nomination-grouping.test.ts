import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { DefaultScheduler } from "../../../src/scheduler/default-scheduler.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

test("scheduling considers only active nominations for the candidate node and priority", async (t) => {
  const cases: Array<{ name: string; priority: number; node: string; assigned?: string; phase?: string; deleting?: boolean; blocks: boolean }> = [
    { name: "higher priority", priority: 101, node: "node-a", blocks: true },
    { name: "equal priority", priority: 100, node: "node-a", blocks: true },
    { name: "lower priority", priority: 99, node: "node-a", blocks: false },
    { name: "another node", priority: 101, node: "node-b", blocks: false },
    { name: "already assigned", priority: 101, node: "node-a", assigned: "node-b", blocks: false },
    { name: "terminal", priority: 101, node: "node-a", phase: "Succeeded", blocks: false },
    { name: "deleting", priority: 101, node: "node-a", deleting: true, blocks: false },
  ];
  for (const example of cases) await t.test(example.name, async () => {
    const registry = new ResourceRegistry(), store = new MemoryObjectStore();
    const nodes = registry.getByPlural("nodes")!, pods = registry.getByPlural("pods")!;
    const scheduler = new DefaultScheduler(store, registry);
    const reconcile = () => (scheduler as unknown as { reconcile(): Promise<void> }).reconcile();
    const pod = (name: string, priority: number, cpu: string): KubernetesObject => ({
      apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "default", uid: name },
      spec: { priority, containers: [{ name: "app", resources: { requests: { cpu } } }] },
    });
    try {
      await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "node-a" },
        status: { allocatable: { cpu: "2", memory: "8Gi", pods: "100" }, conditions: [{ type: "Ready", status: "True" }] } });
      const nominee = pod("nominee", example.priority, "2");
      nominee.spec = { ...nominee.spec, schedulerName: "other", ...(example.assigned === undefined ? {} : { nodeName: example.assigned }) };
      nominee.status = { nominatedNodeName: example.node, ...(example.phase === undefined ? {} : { phase: example.phase }) };
      if (example.deleting) nominee.metadata.deletionTimestamp = "2026-01-01T00:00:00Z";
      await store.create(pods, nominee);
      const incoming = pod("incoming", 100, "1");
      incoming.status = { nominatedNodeName: "node-a" };
      await store.create(pods, incoming);
      await reconcile();
      assert.equal((await store.get(pods, "default", "incoming"))?.spec?.nodeName, example.blocks ? undefined : "node-a");
    } finally { await store.close(); }
  });
});
