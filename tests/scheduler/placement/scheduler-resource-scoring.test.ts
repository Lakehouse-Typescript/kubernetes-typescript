import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import { DefaultScheduler } from "../../../src/scheduler/default-scheduler.js";
import { parseSchedulerConfiguration } from "../../../src/scheduler/scheduler-config.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

test("resource scoring strategies rank CPU, memory, storage and extended resources", async () => {
  const cases = [
    { type: "MostAllocated", resources: [{ name: "cpu" }], expected: "a" },
    { type: "LeastAllocated", resources: [{ name: "cpu" }], expected: "b" },
    { type: "MostAllocated", resources: [{ name: "memory" }], expected: "b" },
    { type: "MostAllocated", resources: [{ name: "ephemeral-storage" }], expected: "a" },
    { type: "MostAllocated", resources: [{ name: "example.com/gpu" }], expected: "b" },
    { type: "MostAllocated", resources: [{ name: "example.com/unused" }, { name: "cpu" }], expected: "a" },
    { type: "MostAllocated", resources: [{ name: "cpu", weight: 3 }, { name: "memory", weight: 1 }], expected: "a" },
    { type: "RequestedToCapacityRatio", resources: [{ name: "cpu" }], expected: "b", shape: [
      { utilization: 0, score: 0 }, { utilization: 50, score: 10 }, { utilization: 100, score: 0 },
    ] },
    { type: "RequestedToCapacityRatio", resources: [{ name: "cpu" }], expected: "b", shape: [
      { utilization: 25, score: 0 }, { utilization: 50, score: 10 }, { utilization: 75, score: 0 },
    ] },
  ];
  for (const strategy of cases) {
    const registry = new ResourceRegistry(), store = new MemoryObjectStore();
    const nodes = registry.getByPlural("nodes")!, pods = registry.getByPlural("pods")!;
    const profiles = parseSchedulerConfiguration(JSON.stringify({ apiVersion: "kubescheduler.config.k8s.io/v1",
      kind: "KubeSchedulerConfiguration", profiles: [{ schedulerName: "default-scheduler",
        plugins: { score: { disabled: [{ name: "*" }], enabled: [{ name: "NodeResourcesFit" }] } },
        pluginConfig: [{ name: "NodeResourcesFit", args: { scoringStrategy: { type: strategy.type, resources: strategy.resources,
          ...(strategy.shape === undefined ? {} : { requestedToCapacityRatio: { shape: strategy.shape } }) } } }],
      }] }));
    const scheduler = new DefaultScheduler(store, registry, { profiles }) as unknown as {
      reconcile(): Promise<void>; volumeBindings: { close(): void };
    };
    try {
      for (const name of ["a", "b"]) {
        await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name }, status: {
          allocatable: { cpu: "4", memory: "8Gi", "ephemeral-storage": "100Gi", "example.com/gpu": "4", pods: "100" },
          conditions: [{ type: "Ready", status: "True" }],
        } });
      }
      for (const [name, requests] of [
        ["a", { cpu: "3", memory: "2Gi", "ephemeral-storage": "80Gi", "example.com/gpu": "1" }],
        ["b", { cpu: "1", memory: "6Gi", "ephemeral-storage": "20Gi", "example.com/gpu": "3" }],
      ] as const) {
        await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "used-" + name, namespace: "ns" },
          spec: { nodeName: name, containers: [{ name: "app", resources: { requests } }] } });
      }
      await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "pending", namespace: "ns" },
        spec: { containers: [{ name: "app", resources: { requests: {
          cpu: "500m", memory: "1Gi", "ephemeral-storage": "10Gi", "example.com/gpu": "1",
        } } }] } });
      await scheduler.reconcile();
      assert.equal((await store.get(pods, "ns", "pending"))?.spec?.nodeName, strategy.expected, JSON.stringify(strategy));
    } finally {
      scheduler.volumeBindings.close();
      await store.close();
    }
  }
});
