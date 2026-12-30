import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { DefaultScheduler } from "../../../src/scheduler/default-scheduler.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

function pod(name: string, priority: number, cpu: string): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "ns", uid: name }, spec: {
    nodeName: "node", priority, containers: [{ name: "app", resources: { requests: { cpu } } }],
  }, status: { phase: "Running" } };
}

test("deferred resize preempts only eligible Pods on its own node", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const calls: Array<{ pod: string | undefined; node: string; victims: Array<string | undefined> }> = [];
  const scheduler = new DefaultScheduler(store, registry, { resizePreemption: true,
    async onPreemptResize(preemptor, node, victims) { calls.push({ pod: preemptor.metadata.name, node, victims: victims.map((v) => v.metadata.name) }); },
  });
  const internal = scheduler as unknown as { scheduleDeferredResize(pod: KubernetesObject, snapshot: unknown, budgets: KubernetesObject[], attempt: number): Promise<void> };
  const node: KubernetesObject = { apiVersion: "v1", kind: "Node", metadata: { name: "node" },
    status: { allocatable: { cpu: "4", memory: "8Gi", pods: "100" } } };
  const incoming = pod("large", 100, "3");
  incoming.status = { phase: "Running", conditions: [{ type: "PodResizePending", status: "True", reason: "Deferred" }],
    containerStatuses: [{ name: "app", allocatedResources: { cpu: "1" }, resources: { requests: { cpu: "1" } } }] };
  const victim = pod("small", 10, "2"), protectedPod = pod("protected", 200, "1");
  const snapshot = { pods: [incoming, victim, protectedPod], nodes: [node], namespaces: [], usage: new Map(), hostPorts: new Map(),
    storage: {}, dynamic: {}, selectors: {}, groups: new Map(), composites: new Map() };
  try {
    await internal.scheduleDeferredResize(incoming, snapshot, [], 0);
    assert.deepEqual(calls, [{ pod: "large", node: "node", victims: ["small"] }]);
    const never = structuredClone(incoming);
    never.spec!.preemptionPolicy = "Never";
    await internal.scheduleDeferredResize(never, snapshot, [], 0);
    const disabled = structuredClone(node);
    disabled.spec = { podPreemptionPolicy: { disableResizePreemption: ["example.com/controller"] } };
    await internal.scheduleDeferredResize(incoming, { ...snapshot, nodes: [disabled] }, [], 0);
    await internal.scheduleDeferredResize(incoming, { ...snapshot, nodes: [] }, [], 0);
    const terminating = structuredClone(victim);
    terminating.metadata.deletionTimestamp = "2026-01-01T00:00:00Z";
    terminating.status = { ...terminating.status, conditions: [{ type: "DisruptionTarget", status: "True", reason: "PreemptionByScheduler" }] };
    await internal.scheduleDeferredResize(incoming, { ...snapshot, pods: [incoming, victim, protectedPod, terminating] }, [], 0);
    await internal.scheduleDeferredResize(incoming, { ...snapshot, pods: [incoming] }, [], 0);
    assert.equal(calls.length, 1);
  } finally { await store.close(); }
});

test("resize preemption respects extender decisions", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const victims: string[][] = [];
  const scheduler = new DefaultScheduler(store, registry, { resizePreemption: true,
    async onPreemptResize(_pod, _node, selected) { victims.push(selected.map((entry) => String(entry.metadata.name))); },
  });
  let allow = false, requests = 0;
  Object.assign(scheduler, { extenders: { configured: true, async preempt(_pod: KubernetesObject, byNode: Map<string, { victims: KubernetesObject[] }>) {
    requests++;
    return allow ? byNode : new Map();
  } } });
  const internal = scheduler as unknown as { scheduleDeferredResize(pod: KubernetesObject, snapshot: unknown, budgets: KubernetesObject[], attempt: number): Promise<void> };
  const node: KubernetesObject = { apiVersion: "v1", kind: "Node", metadata: { name: "node" }, status: { allocatable: { cpu: "4", pods: "100" } } };
  const incoming = pod("large", 100, "3"), victim = pod("small", 10, "2");
  const snapshot = { pods: [incoming, victim], nodes: [node], namespaces: [], usage: new Map(), hostPorts: new Map(),
    storage: {}, dynamic: {}, selectors: {}, groups: new Map(), composites: new Map() };
  try {
    await internal.scheduleDeferredResize(incoming, snapshot, [], 0);
    assert.deepEqual(victims, []);
    allow = true;
    await internal.scheduleDeferredResize(incoming, snapshot, [], 0);
    assert.equal(requests, 2);
    assert.deepEqual(victims, [["small"]]);
  } finally { await store.close(); }
});

test("scheduler reconciliation includes deferred resize Pods on their assigned node", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const nodes = registry.getByPlural("nodes")!, pods = registry.getByPlural("pods")!;
  const preempted: string[][] = [];
  const scheduler = new DefaultScheduler(store, registry, { resizePreemption: true,
    async onPreemptResize(_pod, nodeName, victims) { assert.equal(nodeName, "node"); preempted.push(victims.map((v) => String(v.metadata.name))); },
  });
  const incoming = pod("large", 100, "3");
  incoming.status = { phase: "Running", conditions: [{ type: "PodResizePending", status: "True", reason: "Deferred" }],
    containerStatuses: [{ name: "app", allocatedResources: { cpu: "1" }, resources: { requests: { cpu: "1" } } }] };
  const reconcile = () => (scheduler as unknown as { reconcile(): Promise<void> }).reconcile();
  try {
    await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "node" },
      status: { allocatable: { cpu: "4", memory: "8Gi", pods: "100" } } });
    await store.create(pods, pod("small", 10, "2"));
    await store.create(pods, incoming);
    await reconcile();
    assert.deepEqual(preempted, [["small"]]);
  } finally { await store.close(); }
});
