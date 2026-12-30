import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { DefaultScheduler } from "../../../src/scheduler/default-scheduler.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

interface Victim {
  name: string;
  node: string;
  cpu: string;
  priority: number;
  start: string;
}

test("preemption ranks nodes by budget violations, priority, victim count and start time", async () => {
  const scenarios: Array<{
    victims: Victim[];
    protected?: string;
    selector?: Record<string, unknown>;
    disruptionsAllowed?: unknown;
    disruptedVictim?: string;
    budgetNamespace?: string;
    malformedBudget?: boolean;
    selected: string;
  }> = [
    { victims: [
      { name: "protected", node: "a", cpu: "4", priority: 1, start: "2025-01-01T00:00:00Z" },
      { name: "free", node: "b", cpu: "4", priority: 10, start: "2025-01-01T00:00:00Z" },
    ], protected: "protected", selected: "b" },
    { victims: [
      { name: "higher", node: "a", cpu: "4", priority: 10, start: "2025-01-01T00:00:00Z" },
      { name: "lower", node: "b", cpu: "4", priority: 5, start: "2025-01-01T00:00:00Z" },
    ], selected: "b" },
    { victims: [
      { name: "first", node: "a", cpu: "2", priority: 10, start: "2025-01-01T00:00:00Z" },
      { name: "second", node: "a", cpu: "2", priority: 10, start: "2025-01-01T00:00:00Z" },
      { name: "single", node: "b", cpu: "4", priority: 10, start: "2025-01-01T00:00:00Z" },
    ], selected: "b" },
    { victims: [
      { name: "older", node: "a", cpu: "4", priority: 10, start: "2025-01-01T00:00:00Z" },
      { name: "newer", node: "b", cpu: "4", priority: 10, start: "2025-02-01T00:00:00Z" },
    ], selected: "b" },
    { victims: [
      { name: "invalid-start", node: "a", cpu: "4", priority: 10, start: "not-a-timestamp" },
      { name: "past-start", node: "b", cpu: "4", priority: 10, start: "1970-01-02T00:00:00Z" },
    ], selected: "a" },
    { victims: [
      { name: "protected", node: "a", cpu: "4", priority: 10, start: "2025-01-01T00:00:00Z" },
      { name: "already-disrupted", node: "b", cpu: "4", priority: 10, start: "2025-01-01T00:00:00Z" },
    ], selector: { matchExpressions: [{ key: "app", operator: "In", values: ["protected", "already-disrupted"] }] },
    disruptedVictim: "already-disrupted", selected: "b" },
    { victims: [
      { name: "first", node: "a", cpu: "2", priority: 10, start: "2025-01-01T00:00:00Z" },
      { name: "second", node: "a", cpu: "2", priority: 10, start: "2025-01-01T00:00:00Z" },
      { name: "single", node: "b", cpu: "4", priority: 10, start: "2025-01-01T00:00:00Z" },
    ], selector: { matchExpressions: [{ key: "app", operator: "In", values: ["first", "second", "single"] }] },
    disruptionsAllowed: 1, selected: "b" },
    { victims: [
      { name: "protected", node: "a", cpu: "4", priority: 1, start: "2025-01-01T00:00:00Z" },
      { name: "free", node: "b", cpu: "4", priority: 10, start: "2025-01-01T00:00:00Z" },
    ], protected: "protected", budgetNamespace: "elsewhere", selected: "a" },
    { victims: [
      { name: "protected", node: "a", cpu: "4", priority: 1, start: "2025-01-01T00:00:00Z" },
      { name: "free", node: "b", cpu: "4", priority: 10, start: "2025-01-01T00:00:00Z" },
    ], protected: "protected", disruptionsAllowed: "malformed", selected: "b" },
    { victims: [
      { name: "protected", node: "a", cpu: "4", priority: 1, start: "2025-01-01T00:00:00Z" },
      { name: "free", node: "b", cpu: "4", priority: 10, start: "2025-01-01T00:00:00Z" },
    ], malformedBudget: true, selected: "a" },
  ];
  for (const scenario of scenarios) {
    const registry = new ResourceRegistry(), store = new MemoryObjectStore();
    const nodes = registry.getByPlural("nodes")!, pods = registry.getByPlural("pods")!;
    const budgets = registry.getByPlural("poddisruptionbudgets", "policy", "v1")!;
    const calls: Array<{ node: string; victims: string[] }> = [];
    const scheduler = new DefaultScheduler(store, registry, { async onPreempt(_pod, node, victims) {
      calls.push({ node, victims: victims.map((victim) => String(victim.metadata.name)) });
    } });
    try {
      for (const name of ["a", "b"]) await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name },
        status: { allocatable: { cpu: "4", pods: "100" }, conditions: [{ type: "Ready", status: "True" }] } });
      for (const victim of scenario.victims) {
        const object: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: victim.name, namespace: "ns",
          uid: victim.name, labels: { app: victim.name } }, spec: { nodeName: victim.node, priority: victim.priority,
          containers: [{ name: "app", resources: { requests: { cpu: victim.cpu } } }] },
          status: { phase: "Running", startTime: victim.start } };
        await store.create(pods, object);
      }
      if (scenario.protected !== undefined || scenario.selector !== undefined || scenario.malformedBudget) await store.create(budgets, {
        apiVersion: "policy/v1",
        kind: "PodDisruptionBudget",
        metadata: { name: "protect", namespace: scenario.budgetNamespace ?? "ns" },
        ...(scenario.malformedBudget ? {} : {
          spec: { selector: scenario.selector ?? { matchLabels: { app: scenario.protected } } },
        }),
        status: { disruptionsAllowed: scenario.disruptionsAllowed ?? 0, ...(scenario.disruptedVictim === undefined ? {} : {
          disruptedPods: { [scenario.disruptedVictim]: "2025-01-01T00:00:00Z" },
        }) },
      });
      await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "incoming", namespace: "ns", uid: "incoming" },
        spec: { priority: 100, containers: [{ name: "app", resources: { requests: { cpu: "3" } } }] } });
      await (scheduler as unknown as { reconcile(): Promise<void> }).reconcile();
      assert.equal(calls.length, 1);
      assert.equal(calls[0]?.node, scenario.selected);
      assert.equal(calls[0]?.victims.length, 1);
    } finally { await store.close(); }
  }
});
