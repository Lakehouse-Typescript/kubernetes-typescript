import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import { DefaultScheduler } from "../../../src/scheduler/default-scheduler.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

function fixture() {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const nodes = registry.getByPlural("nodes")!, pods = registry.getByPlural("pods")!;
  const scheduler = new DefaultScheduler(store, registry) as unknown as {
    reconcile(): Promise<void>;
    volumeBindings: { close(): void };
  };
  const createNode = async (name: string, labels: Record<string, string>, taints: unknown = []) => store.create(nodes, {
    apiVersion: "v1", kind: "Node", metadata: { name, labels }, spec: { taints },
    status: { allocatable: { cpu: "8", memory: "16Gi", pods: "50" }, conditions: [{ type: "Ready", status: "True" }] },
  });
  const createPod = async (name: string, spec: Record<string, unknown>) => store.create(pods, {
    apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "ns" },
    spec: { containers: [{ name: "app", image: "example/app" }], ...spec },
  });
  const assignedNode = async (name: string): Promise<unknown> => (await store.get(pods, "ns", name))?.spec?.nodeName;
  const close = async () => { scheduler.volumeBindings.close(); await store.close(); };
  return { store, scheduler, createNode, createPod, assignedNode, close };
}

function requiredAffinity(matchExpressions: unknown[] = [], matchFields: unknown[] = []) {
  return { nodeAffinity: { requiredDuringSchedulingIgnoredDuringExecution: { nodeSelectorTerms: [
    { matchExpressions, matchFields },
  ] } } };
}

test("node affinity handles set, existence, numeric, and metadata-name selectors", async () => {
  const f = fixture();
  try {
    await f.createNode("east", { pool: "red", tier: "gold", rank: "8" });
    await f.createNode("west", { pool: "blue", rank: "4" });
    const cases: Array<[string, Record<string, unknown>, string | undefined]> = [
      ["not-in", requiredAffinity([{ key: "pool", operator: "NotIn", values: ["blue"] }]), "east"],
      ["exists", requiredAffinity([{ key: "tier", operator: "Exists" }]), "east"],
      ["does-not-exist", requiredAffinity([{ key: "tier", operator: "DoesNotExist" }]), "west"],
      ["greater-than", requiredAffinity([{ key: "rank", operator: "Gt", values: ["6"] }]), "east"],
      ["less-than", requiredAffinity([{ key: "rank", operator: "Lt", values: ["6"] }]), "west"],
      ["field-in", requiredAffinity([], [{ key: "metadata.name", operator: "In", values: ["west"] }]), "west"],
      ["field-not-in", requiredAffinity([], [{ key: "metadata.name", operator: "NotIn", values: ["east"] }]), "west"],
      ["bad-number-arity", requiredAffinity([{ key: "rank", operator: "Gt", values: ["1", "2"] }]), undefined],
      ["missing-rank", requiredAffinity([{ key: "absent", operator: "Lt", values: ["6"] }]), undefined],
      ["unknown-operator", requiredAffinity([{ key: "tier", operator: "Approx", values: ["gold"] }]), undefined],
      ["malformed-expression", requiredAffinity([null]), undefined],
      ["malformed-required-terms", { nodeAffinity: { requiredDuringSchedulingIgnoredDuringExecution: {
        nodeSelectorTerms: "invalid",
      } } }, undefined],
      ["empty-terms", { nodeAffinity: { requiredDuringSchedulingIgnoredDuringExecution: { nodeSelectorTerms: [] } } }, undefined],
      ["empty-term", { nodeAffinity: { requiredDuringSchedulingIgnoredDuringExecution: { nodeSelectorTerms: [{}] } } }, undefined],
      ["malformed-term", { nodeAffinity: { requiredDuringSchedulingIgnoredDuringExecution: { nodeSelectorTerms: [null] } } }, undefined],
    ];
    for (const [name, nodeAffinity] of cases) {
      await f.createPod(name, { affinity: nodeAffinity });
    }
    await f.scheduler.reconcile();
    for (const [name, , expected] of cases) assert.equal(await f.assignedNode(name), expected, name);
  } finally { await f.close(); }
});

test("numeric node affinity accepts signed int64 boundaries and rejects overflow", async () => {
  const f = fixture();
  try {
    const nodes = [
      ["minimum", "-9223372036854775808"],
      ["maximum", "9223372036854775807"],
      ["below-minimum", "-9223372036854775809"],
      ["above-maximum", "9223372036854775808"],
      ["signed", "+10"],
      ["fractional", "1.5"],
    ] as const;
    for (const [name, rank] of nodes) await f.createNode(name, { rank, pool: name });

    const cases: Array<[string, string, string, string, string | undefined]> = [
      ["minimum-boundary", "minimum", "Lt", "-9223372036854775807", "minimum"],
      ["maximum-boundary", "maximum", "Gt", "9223372036854775806", "maximum"],
      ["below-range", "below-minimum", "Gt", "-9223372036854775808", undefined],
      ["above-range", "above-maximum", "Gt", "0", undefined],
      ["overflow-query", "maximum", "Lt", "9223372036854775808", undefined],
      ["signed-value", "signed", "Gt", "+9", "signed"],
      ["fractional-value", "fractional", "Gt", "1", undefined],
    ];
    for (const [name, node, operator, value] of cases) {
      await f.createPod(name, {
        nodeSelector: { pool: node },
        affinity: requiredAffinity([{ key: "rank", operator, values: [value] }]),
      });
    }

    await f.scheduler.reconcile();

    for (const [name, , , , expected] of cases) {
      assert.equal(await f.assignedNode(name), expected, name);
    }
  } finally { await f.close(); }
});

test("preferred affinity skips invalid entries and taints honor effects and matching tolerations", async () => {
  const f = fixture();
  try {
    await f.createNode("preferred", { tier: "gold", pool: "preferred" }, [
      null, { key: "ignored", effect: "Other" }, { key: "soft", effect: "PreferNoSchedule" },
    ]);
    await f.createNode("fallback", { tier: "silver", pool: "fallback" });
    await f.createNode("dedicated", { pool: "dedicated" }, [
      { key: "dedicated", value: "yes", effect: "NoSchedule" },
      { key: "maintenance", effect: "NoExecute" },
    ]);
    await f.createNode("malformed-taints", { pool: "malformed" }, "invalid");
    await f.createPod("preferred-affinity", { affinity: { nodeAffinity: {
      preferredDuringSchedulingIgnoredDuringExecution: [
        null,
        { weight: 0, preference: { matchExpressions: [{ key: "tier", operator: "Exists" }] } },
        { weight: 10, preference: { matchExpressions: [{ key: "tier", operator: "Exists" }] } },
      ],
    } }, tolerations: [{ key: "soft", operator: "Exists", effect: "PreferNoSchedule" }] });
    await f.createPod("tolerated-taints", {
      nodeSelector: { pool: "dedicated" },
      tolerations: [
        { key: "dedicated", operator: "Equal", value: "yes", effect: "NoSchedule" },
        { key: "maintenance", operator: "Exists", effect: "NoExecute" },
      ],
    });
    await f.createPod("blocked-taints", { nodeSelector: { pool: "dedicated" } });
    await f.createPod("malformed-toleration", { nodeSelector: { pool: "dedicated" }, tolerations: [null] });
    await f.createPod("soft-taint", { nodeSelector: { pool: "preferred" } });
    await f.createPod("malformed-taints", { nodeSelector: { pool: "malformed" } });
    await f.createPod("unmatched-preferred-affinity", { affinity: { nodeAffinity: {
      preferredDuringSchedulingIgnoredDuringExecution: [{ weight: 10, preference: { matchExpressions: [
        { key: "pool", operator: "In", values: ["missing"] },
      ] } }],
    } } });
    await f.scheduler.reconcile();
    assert.equal(await f.assignedNode("preferred-affinity"), "preferred");
    assert.equal(await f.assignedNode("tolerated-taints"), "dedicated");
    assert.equal(await f.assignedNode("blocked-taints"), undefined);
    assert.equal(await f.assignedNode("malformed-toleration"), undefined);
    assert.equal(await f.assignedNode("soft-taint"), "preferred");
    assert.equal(await f.assignedNode("malformed-taints"), "malformed-taints");
    assert.ok(await f.assignedNode("unmatched-preferred-affinity"));
  } finally { await f.close(); }
});
