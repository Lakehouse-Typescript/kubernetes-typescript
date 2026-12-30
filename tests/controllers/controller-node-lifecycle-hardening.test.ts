import assert from "node:assert/strict";
import test from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { ResourceRegistry, type ResourceDefinition } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { NodeLifecycleController } from "../../src/cluster/node-lifecycle-controller.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

const registry = new ResourceRegistry();
const nodes = registry.getByPlural("nodes")!;

class SlowStore extends MemoryObjectStore {
  broken: string | undefined;
  latencyMs = 0;

  override async update(resource: ResourceDefinition, object: KubernetesObject, version?: string): Promise<KubernetesObject> {
    if (this.latencyMs > 0) await delay(this.latencyMs);
    if (object.metadata.name === this.broken) throw new Error("object is too large");
    return super.update(resource, object, version);
  }
}

async function silentNodes(store: SlowStore, count: number): Promise<void> {
  for (let index = 0; index < count; index += 1) {
    await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: `node-${index}`, uid: `uid-${index}` }, spec: {},
      status: { conditions: [{ type: "Ready", status: "True", lastHeartbeatTime: "2026-01-01T00:00:00Z" }] } });
  }
}

function readiness(node: KubernetesObject): unknown {
  return (node.status?.conditions as Array<{ type: string; status: string }>).find((condition) => condition.type === "Ready")?.status;
}

test("a Node that cannot be written does not hide the failure of the others", async () => {
  const store = new SlowStore();
  let now = 1_000_000;
  try {
    await silentNodes(store, 4);
    const controller = new NodeLifecycleController(store, registry, { now: () => now });
    await controller.reconcile();
    now += 60_000;
    store.broken = "node-0";
    await assert.rejects(controller.reconcile(), /object is too large/);
    assert.deepEqual((await store.list(nodes)).items.map(readiness), ["True", "Unknown", "Unknown", "Unknown"]);
  } finally { await store.close(); }
});

test("an outage of many Nodes is recorded with parallel writes", async () => {
  const store = new SlowStore();
  let now = 1_000_000;
  try {
    await silentNodes(store, 96);
    const controller = new NodeLifecycleController(store, registry, { now: () => now });
    await controller.reconcile();
    now += 60_000;
    store.latencyMs = 10;
    const started = performance.now();
    await controller.reconcile();
    // One status and one taint write per Node take about 2 s in sequence.
    assert.ok(performance.now() - started < 1_000);
    assert.ok((await store.list(nodes)).items.every((node) => readiness(node) === "Unknown"));
  } finally { await store.close(); }
});
