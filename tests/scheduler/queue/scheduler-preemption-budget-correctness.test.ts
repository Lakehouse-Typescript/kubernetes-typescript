import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import { DefaultScheduler } from "../../../src/scheduler/default-scheduler.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

test("a victim that violates one budget does not consume the budgets after it", async () => {
  // Upstream 1.37 FilterVictimsWithPDBViolation returns at the first exhausted PDB. On node a, "x"
  // violates "a-exclusive" and leaves the disruption in "b-shared" to "y". Both nodes then cost one
  // violation, and node a wins because its most important victim has the lower priority.
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const nodes = registry.getByPlural("nodes")!, pods = registry.getByPlural("pods")!;
  const budgets = registry.getByPlural("poddisruptionbudgets", "policy", "v1")!;
  const calls: Array<{ node: string; victims: string[] }> = [];
  const scheduler = new DefaultScheduler(store, registry, { async onPreempt(_pod, node, victims) {
    calls.push({ node, victims: victims.map((victim) => String(victim.metadata.name)).sort() });
  } });
  try {
    for (const name of ["a", "b"]) await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name },
      status: { allocatable: { cpu: "4", pods: "100" }, conditions: [{ type: "Ready", status: "True" }] } });
    for (const [name, node, cpu, priority, labels] of [
      ["x", "a", "2", 1, { app: "x", tier: "shared" }],
      ["y", "a", "2", 0, { tier: "shared" }],
      ["w", "b", "4", 5, { app: "w" }],
    ] as const) {
      await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "ns",
        ...(name === "y" ? {} : { uid: name }), labels },
        spec: { nodeName: node, priority, containers: [{ name: "app", resources: { requests: { cpu } } }] },
        status: { phase: "Running", startTime: "2025-01-01T00:00:00Z" } });
    }
    for (const [name, matchLabels, disruptionsAllowed] of [
      ["a-exclusive", { app: "x" }, 0], ["b-shared", { tier: "shared" }, 1], ["c-single", { app: "w" }, 0],
    ] as const) {
      await store.create(budgets, { apiVersion: "policy/v1", kind: "PodDisruptionBudget",
        metadata: { name, namespace: "ns" }, spec: { selector: { matchLabels } }, status: { disruptionsAllowed } });
    }
    await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "incoming", namespace: "ns", uid: "incoming" },
      spec: { priority: 100, containers: [{ name: "app", resources: { requests: { cpu: "4" } } }] } });
    await (scheduler as unknown as { reconcile(): Promise<void> }).reconcile();
    assert.deepEqual(calls, [{ node: "a", victims: ["x", "y"] }]);
  } finally {
    (scheduler as unknown as { volumeBindings: { close(): void } }).volumeBindings.close();
    await store.close();
  }
});
