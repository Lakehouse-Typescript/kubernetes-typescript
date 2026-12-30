import assert from "node:assert/strict";
import test from "node:test";
import type { CpuInfo } from "../../src/node/cpu-topology.js";
import { numaMasks, TopologyAffinityError, TopologyManager, type TopologyPolicy, type TopologyScope } from "../../src/node/topology-manager.js";

function manager(policy: TopologyPolicy, scope: TopologyScope = "container", closest = false): TopologyManager {
  const distances = new Map([[0, new Map([[0, 10], [1, 40], [2, 20]])],
    [1, new Map([[0, 40], [1, 10], [2, 30]])], [2, new Map([[0, 20], [1, 30], [2, 10]])]]);
  return Reflect.construct(TopologyManager, [policy, scope, [0, 1, 2], distances, closest, 8]) as TopologyManager;
}

test("topology policies merge compatible hints and reject restricted conflicts", () => {
  const hints = [[{ nodes: [0], preferred: true }, { nodes: [1], preferred: true }], [{ nodes: [1], preferred: true }]];
  assert.deepEqual(manager("restricted").merge(hints), [1]);
  assert.deepEqual(manager("single-numa-node").merge(hints), [1]);
  const conflict = [[{ nodes: [0], preferred: true }], [{ nodes: [1], preferred: true }]];
  assert.throws(() => manager("restricted", "pod").merge(conflict), TopologyAffinityError);
  assert.throws(() => manager("single-numa-node").merge([[{ nodes: [0, 1], preferred: true }]]), TopologyAffinityError);
  assert.deepEqual(manager("best-effort").merge(conflict), [0, 1, 2]);
  assert.equal(manager("none").merge(hints), undefined);
});

test("closest NUMA policy uses distance to break equally sized hints", () => {
  const hints = [[{ nodes: [0, 1], preferred: true }, { nodes: [0, 2], preferred: true }]];
  assert.deepEqual(manager("best-effort", "container", true).merge(hints), [0, 2]);
  assert.deepEqual(manager("best-effort").merge(hints), [0, 1]);
  const masks: number[][] = [];
  numaMasks([0, 1], (mask) => masks.push(mask));
  assert.deepEqual(masks, [[0], [1], [0, 1]]);
});

test("topology merge keeps later preferred choices across many disjoint hints", () => {
  const hints = Array.from({ length: 12 }, () => [2, 1, 0].map(node => ({ nodes: [node], preferred: true })));
  hints[0]![2]!.preferred = false;
  for (const policy of ["best-effort", "restricted", "single-numa-node"] as const) {
    assert.deepEqual(manager(policy).merge(hints), [1]);
  }
  assert.deepEqual(manager("best-effort").merge([...hints, [{ nodes: [0], preferred: true }]]), [0]);
});

test("best-effort topology merge prefers the narrowest conflicting unpreferred hint", () => {
  const policy = manager("best-effort");
  assert.deepEqual(policy.merge([
    [{ nodes: [0, 1, 2], preferred: false }, { nodes: [0, 1], preferred: false }],
    [{ preferred: false }],
  ]), [0, 1]);
  assert.deepEqual(policy.merge([
    [{ nodes: [0, 1], preferred: false }],
    [{ nodes: [0], preferred: false }, { nodes: [0, 1], preferred: false }],
  ]), [0, 1]);
});

test("CPU hints account for available and reusable CPUs", () => {
  const cpus = new Map<number, CpuInfo>(Array.from({ length: 6 }, (_, id) => [id,
    { id, socket: Math.floor(id / 2), numa: Math.floor(id / 2), core: String(id), cache: String(Math.floor(id / 2)) }]));
  const policy = manager("restricted");
  const hints = policy.cpuHints(cpus, new Set([0, 2, 4, 5]), new Set([1]), 2, false)!;
  assert.ok(hints.some((hint) => hint.preferred && String(hint.nodes) === "0"));
  assert.ok(hints.filter((hint) => hint.nodes?.includes(0)).length > 0);
  const constrained = policy.cpuHints(cpus, new Set([0, 2]), new Set(), 2, false)!;
  assert.ok(constrained.every((hint) => !hint.preferred));
  assert.equal(policy.cpuHints(cpus, new Set(), new Set(), 0, false), undefined);
});

test("topology manager validates policy options", async () => {
  assert.equal((await TopologyManager.create({})).policy, "none");
  await assert.rejects(TopologyManager.create({ policyOptions: { unknown: "true" } }), /Unknown/);
  await assert.rejects(TopologyManager.create({ policyOptions: { "prefer-closest-numa-nodes": "yes" } }), /boolean/);
  await assert.rejects(TopologyManager.create({ policyOptions: { "max-allowable-numa-nodes": "7" } }), /at least 8/);
});

test("topology manager loads system NUMA distances when closest-node preference is enabled", {
  skip: process.platform !== "linux",
}, async () => {
  const policy = await TopologyManager.create({ policy: "best-effort",
    policyOptions: { "prefer-closest-numa-nodes": "true" } });
  assert.ok(policy.nodeIds.length > 0);
  assert.deepEqual(policy.merge([[{ preferred: true }]]), policy.nodeIds);
});
