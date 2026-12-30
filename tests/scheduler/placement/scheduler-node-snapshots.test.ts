import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { DefaultScheduler } from "../../../src/scheduler/default-scheduler.js";
import type { ResourceVector } from "../../../src/scheduler/quantities.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

interface NodeSnapshots {
  nodeCapacityFor(node: KubernetesObject): ResourceVector;
  requestsForScoring(pod: KubernetesObject): ResourceVector;
  nodesInZoneOrderFor(nodes: KubernetesObject[]): KubernetesObject[];
}

function node(name: string, zone: string, cpu: string): KubernetesObject {
  return { apiVersion: "v1", kind: "Node", metadata: { name, labels: { "topology.kubernetes.io/zone": zone } },
    status: { allocatable: { cpu, memory: "1Gi" } } };
}

test("node capacity and zone order follow each scheduling snapshot", async () => {
  const store = new MemoryObjectStore();
  const scheduler = new DefaultScheduler(store, new ResourceRegistry()) as unknown as NodeSnapshots;
  try {
    const a = node("a", "east", "2"), b = node("b", "east", "3"), c = node("c", "west", "4");
    const capacity = scheduler.nodeCapacityFor(a);
    assert.equal(capacity.get("cpu"), 2000n);
    assert.equal(capacity.get("memory"), 1_073_741_824n);
    assert.equal(scheduler.nodeCapacityFor(a), capacity);
    assert.equal(scheduler.nodeCapacityFor(node("a", "east", "5")).get("cpu"), 5000n);
    assert.deepEqual(scheduler.nodeCapacityFor({ apiVersion: "v1", kind: "Node", metadata: { name: "no-status" } }), new Map());
    assert.equal(scheduler.nodeCapacityFor({ apiVersion: "v1", kind: "Node", metadata: { name: "capacity-only" },
      status: { capacity: { cpu: "2" } } }).get("cpu"), 2000n);
    assert.deepEqual(scheduler.requestsForScoring({ apiVersion: "v1", kind: "Pod", metadata: { name: "no-spec" } }), new Map());
    assert.deepEqual(scheduler.requestsForScoring({ apiVersion: "v1", kind: "Pod", metadata: { name: "malformed-container" },
      spec: { containers: [null] } }), new Map());

    const nodes = [a, b, c];
    const order = scheduler.nodesInZoneOrderFor(nodes);
    assert.deepEqual(order.map((item) => item.metadata.name), ["a", "c", "b"]);
    assert.equal(scheduler.nodesInZoneOrderFor(nodes), order);
    assert.deepEqual(scheduler.nodesInZoneOrderFor([a, node("b", "west", "3"), c])
      .map((item) => item.metadata.name), ["a", "b", "c"]);
  } finally { await store.close(); }
});
