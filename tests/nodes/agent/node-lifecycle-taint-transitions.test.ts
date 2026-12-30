import assert from "node:assert/strict";
import test from "node:test";
import { records } from "../../../src/api/json.js";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { nodeNotReady, nodeUnreachable } from "../../../src/cluster/default-tolerations.js";
import { NodeLifecycleController } from "../../../src/cluster/node-lifecycle-controller.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

const registry = new ResourceRegistry(), nodes = registry.getByPlural("nodes")!;
const unschedulable = "node.kubernetes.io/unschedulable";
const start = Date.parse("2026-01-01T00:00:00.000Z");

function fixture() {
  const store = new MemoryObjectStore(), clock = { now: start };
  const controller = new NodeLifecycleController(store, registry, { now: () => clock.now });
  const add = (name: string, ready: string, labels: Record<string, string>, spec: Record<string, unknown> = {}) =>
    store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name, uid: name, labels }, spec,
      status: { conditions: [{ type: "Ready", status: ready, lastHeartbeatTime: "2026-01-01T00:00:00Z" }] } });
  const get = async (name: string) => (await store.get(nodes, undefined, name))!;
  const change = async (name: string, update: (node: KubernetesObject) => Partial<KubernetesObject>) => {
    const node = await get(name);
    await store.update(nodes, { ...node, ...update(node) }, node.metadata.resourceVersion);
  };
  const setReady = (name: string, ready: string) => change(name, () => ({
    status: { conditions: [{ type: "Ready", status: ready, lastHeartbeatTime: "2026-01-01T00:00:00Z" }] },
  }));
  const taints = async (name: string, effect: string) => records((await get(name)).spec?.taints)
    .filter((taint) => taint.effect === effect);
  const executeKeys = async (name: string) => (await taints(name, "NoExecute")).map((taint) => taint.key);
  return { store, clock, controller, add, change, setReady, taints, executeKeys };
}
const zone = (name: string) => ({ "topology.kubernetes.io/zone": name });

test("a Node changes between not-ready and unreachable taints without waiting for the zone rate limit", async () => {
  const f = fixture();
  try {
    for (const [name, ready] of [["a", "False"], ["b", "False"], ["c", "True"]] as const) await f.add(name, ready, zone("one"));
    await f.controller.reconcile();
    assert.deepEqual(await f.executeKeys("a"), [nodeNotReady]);
    assert.deepEqual(await f.executeKeys("b"), []);

    f.clock.now += 1_000;
    await f.setReady("a", "Unknown");
    await f.controller.reconcile();
    assert.deepEqual(await f.taints("a", "NoExecute"),
      [{ key: nodeUnreachable, effect: "NoExecute", timeAdded: new Date(f.clock.now).toISOString() }]);
    assert.deepEqual(await f.executeKeys("b"), []);

    // The change of taint leaves the zone's next eviction to the waiting Node.
    f.clock.now += 9_000;
    await f.setReady("a", "False");
    await f.controller.reconcile();
    assert.deepEqual(await f.executeKeys("a"), [nodeNotReady]);
    assert.deepEqual(await f.executeKeys("b"), [nodeNotReady]);
  } finally { await f.store.close(); }
});

test("a Node changes its eviction taint while evictions in its zone are paused", async () => {
  const f = fixture();
  try {
    for (const name of ["a", "b", "c", "d", "e"]) await f.add(name, name === "a" ? "False" : "True", zone("one"));
    await f.controller.reconcile();
    assert.deepEqual(await f.executeKeys("a"), [nodeNotReady]);
    await f.setReady("a", "Unknown");
    await f.setReady("b", "False");
    await f.setReady("c", "False");
    f.clock.now += 1_000;
    await f.controller.reconcile();
    assert.deepEqual(await f.executeKeys("a"), [nodeUnreachable]);
    assert.deepEqual(await f.executeKeys("b"), []);
    assert.deepEqual(await f.executeKeys("c"), []);
  } finally { await f.store.close(); }
});

test("scheduling taints record when they were added and keep that time", async () => {
  const f = fixture();
  try {
    await f.add("cordoned", "True", zone("one"), { unschedulable: true });
    await f.add("existing", "True", zone("one"), { unschedulable: true, taints: [{ key: unschedulable, effect: "NoSchedule" }] });
    await f.controller.reconcile();
    const added = [{ key: unschedulable, effect: "NoSchedule", timeAdded: new Date(start).toISOString() }];
    assert.deepEqual(await f.taints("cordoned", "NoSchedule"), added);
    f.clock.now += 5_000;
    await f.controller.reconcile();
    assert.deepEqual(await f.taints("cordoned", "NoSchedule"), added);
    assert.deepEqual(await f.taints("existing", "NoSchedule"), [{ key: unschedulable, effect: "NoSchedule" }]);
  } finally { await f.store.close(); }
});

test("zone disruption honours the beta failure-domain labels before the topology labels", async (context) => {
  for (const topology of [{}, zone("shared")]) await context.test(Object.keys(topology).length === 0 ? "beta only" : "both", async () => {
    const f = fixture();
    try {
      const beta = (name: string) => ({ ...topology, "failure-domain.beta.kubernetes.io/region": "r",
        "failure-domain.beta.kubernetes.io/zone": name });
      for (const [name, ready] of [["a1", "False"], ["a2", "False"], ["b1", "False"], ["b2", "False"], ["b3", "True"]] as const) {
        await f.add(name, ready, beta(name[0]!));
      }
      await f.controller.reconcile();
      assert.deepEqual(await f.executeKeys("a1"), [nodeNotReady]);
      assert.deepEqual(await f.executeKeys("a2"), []);
      assert.deepEqual(await f.executeKeys("b1"), [nodeNotReady]);
      assert.deepEqual(await f.executeKeys("b2"), []);
    } finally { await f.store.close(); }
  });
});
