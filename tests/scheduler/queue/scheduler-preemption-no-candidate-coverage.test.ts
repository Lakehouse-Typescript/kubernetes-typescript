import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { DefaultScheduler } from "../../../src/scheduler/default-scheduler.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

test("scheduler skips preemption when no eligible node or victim can make the Pod fit", async () => {
  const scenarios = [
    { name: "cluster has no nodes", createNode: false, createVictim: false, nodeCpu: "1", requestCpu: "1" },
    { name: "node has no lower-priority victim", createNode: true, createVictim: false, nodeCpu: "1", requestCpu: "2" },
    { name: "removing the victim still leaves an oversized request", createNode: true, createVictim: true,
      nodeCpu: "1", requestCpu: "2" },
  ];

  for (const scenario of scenarios) {
    const registry = new ResourceRegistry();
    const store = new MemoryObjectStore();
    const nodes = registry.getByPlural("nodes", "", "v1");
    const pods = registry.getByPlural("pods", "", "v1");
    assert.ok(nodes && pods);
    const preemptions: string[] = [];
    const scheduler = new DefaultScheduler(store, registry, {
      onPreempt: async (_preemptor, nodeName) => { preemptions.push(nodeName); },
    }) as unknown as { reconcile(): Promise<void>; volumeBindings: { close(): void } };

    try {
      if (scenario.createNode) await store.create(nodes, {
        apiVersion: "v1", kind: "Node", metadata: { name: "worker" },
        status: { allocatable: { cpu: scenario.nodeCpu, memory: "1Gi", pods: "10" },
          conditions: [{ type: "Ready", status: "True" }] },
      });
      if (scenario.createVictim) await store.create(pods, {
        apiVersion: "v1", kind: "Pod", metadata: { name: "victim", namespace: "default", uid: "victim" },
        spec: { nodeName: "worker", priority: 1, containers: [{ name: "app", resources: { requests: { cpu: "1" } } }] },
        status: { phase: "Running" },
      });
      const incoming: KubernetesObject = {
        apiVersion: "v1", kind: "Pod", metadata: { name: "incoming", namespace: "default", uid: "incoming" },
        spec: { priority: 10, containers: [{ name: "app", resources: { requests: { cpu: scenario.requestCpu } } }] },
      };
      await store.create(pods, incoming);

      await scheduler.reconcile();

      assert.deepEqual(preemptions, [], scenario.name);
      assert.equal((await store.get(pods, "default", "incoming"))?.spec?.nodeName, undefined, scenario.name);
    } finally {
      scheduler.volumeBindings.close();
      await store.close();
    }
  }
});
