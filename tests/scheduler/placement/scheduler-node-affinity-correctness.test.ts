import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import { DefaultScheduler } from "../../../src/scheduler/default-scheduler.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

function fixture() {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const nodes = registry.getByPlural("nodes")!, pods = registry.getByPlural("pods")!;
  const scheduler = new DefaultScheduler(store, registry) as unknown as {
    reconcile(): Promise<void>; volumeBindings: { close(): void };
  };
  const createNode = (name: string, labels: Record<string, string>) => store.create(nodes, {
    apiVersion: "v1", kind: "Node", metadata: { name, labels },
    status: { allocatable: { cpu: "8", memory: "16Gi", pods: "50" }, conditions: [{ type: "Ready", status: "True" }] },
  });
  const createPod = (name: string, key: string, operator: string, value: string) => store.create(pods, {
    apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "ns" },
    spec: { containers: [{ name: "app" }], affinity: { nodeAffinity: { requiredDuringSchedulingIgnoredDuringExecution: {
      nodeSelectorTerms: [{ matchExpressions: [{ key, operator, values: [value] }] }],
    } } } },
  });
  const assignedNode = async (name: string): Promise<unknown> => (await store.get(pods, "ns", name))?.spec?.nodeName;
  const close = async () => { scheduler.volumeBindings.close(); await store.close(); };
  return { scheduler, createNode, createPod, assignedNode, close };
}

test("node affinity Gt and Lt compare labels as base-10 int64 values like labels.Requirement", async () => {
  const f = fixture();
  try {
    // Each node carries a distinct key, so a pod can only ever land on the node named after its key.
    const labels: Record<string, string> = {
      big: "9223372036854775807", decimal: "7.5", exponent: "1e3", empty: "", overflow: "9223372036854775808",
      signed: "+8", negative: "-3", plain: "8",
    };
    for (const [key, value] of Object.entries(labels)) await f.createNode(key, { [key]: value });
    const cases: Array<[string, string, string, string, string | undefined]> = [
      // ParseInt is exact across int64, where float conversion collapses neighbouring values.
      ["big-gt", "big", "Gt", "9223372036854775806", "big"],
      // Label values that strconv.ParseInt(value, 10, 64) rejects never satisfy Gt/Lt.
      ["decimal-gt", "decimal", "Gt", "6", undefined],
      ["exponent-gt", "exponent", "Gt", "100", undefined],
      ["empty-lt", "empty", "Lt", "1", undefined],
      ["overflow-gt", "overflow", "Gt", "0", undefined],
      // A requirement value that is not an integer makes the term unparsable, so it matches nothing.
      ["fractional-value", "plain", "Gt", "6.5", undefined],
      ["signed-gt", "signed", "Gt", "7", "signed"],
      ["negative-lt", "negative", "Lt", "-2", "negative"],
      ["plain-lt", "plain", "Lt", "9", "plain"],
    ];
    for (const [name, key, operator, value] of cases) await f.createPod(name, key, operator, value);
    await f.scheduler.reconcile();
    for (const [name, , , , expected] of cases) assert.equal(await f.assignedNode(name), expected, name);
  } finally { await f.close(); }
});
