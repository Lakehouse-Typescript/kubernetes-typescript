import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import { DefaultScheduler } from "../../../src/scheduler/default-scheduler.js";
import { parseSchedulerConfiguration } from "../../../src/scheduler/scheduler-config.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

const cpuLeastAllocated = [{ name: "NodeResourcesFit", args: { scoringStrategy: {
  type: "LeastAllocated", resources: [{ name: "cpu", weight: 1 }],
} } }];

function fixture(scorePlugins: Array<{ name: string; weight?: number }>, pluginConfig: unknown[] = []) {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const nodes = registry.getByPlural("nodes")!, pods = registry.getByPlural("pods")!;
  const profiles = parseSchedulerConfiguration(JSON.stringify({
    apiVersion: "kubescheduler.config.k8s.io/v1", kind: "KubeSchedulerConfiguration",
    profiles: [{ schedulerName: "default-scheduler", plugins: {
      score: { disabled: [{ name: "*" }], enabled: scorePlugins },
    }, pluginConfig }],
  }));
  const scheduler = new DefaultScheduler(store, registry, { profiles }) as unknown as {
    reconcile(): Promise<void>; volumeBindings: { close(): void };
  };
  const node = (name: string, allocatable: Record<string, string>, labels: Record<string, string> = {}, taints: unknown[] = []) =>
    store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name, labels }, spec: { taints },
      status: { allocatable: { ...allocatable, pods: "10" }, conditions: [{ type: "Ready", status: "True" }] } });
  const pod = (name: string, requests: Record<string, string>, spec: Record<string, unknown> = {}) => store.create(pods, {
    apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "ns", uid: name },
    spec: { containers: [{ name: "app", resources: { requests } }], ...spec },
  });
  const get = async (name: string) => (await store.get(pods, "ns", name))?.spec?.nodeName;
  const close = async () => { scheduler.volumeBindings.close(); await store.close(); };
  return { scheduler, node, pod, get, close };
}

const preferExists = (...keys: string[]) => ({ nodeAffinity: { preferredDuringSchedulingIgnoredDuringExecution: keys.map((key) => ({
  weight: 1, preference: { matchExpressions: [{ key, operator: "Exists" }] },
})) } });

test("NodeAffinity normalization truncates like DefaultNormalizeScore", async () => {
  // partial: fit 90 + 2 * (100 * 2 / 3 = 66) = 222; full: fit 23 + 2 * 100 = 223.
  // Unrounded normalization (66.67) would instead rank partial first at 223.33.
  const f = fixture([{ name: "NodeResourcesFit" }, { name: "NodeAffinity", weight: 2 }], cpuLeastAllocated);
  try {
    await f.node("partial", { cpu: "1" }, { k1: "x", k2: "x" });
    await f.node("full", { cpu: "1" }, { k1: "x", k2: "x", k3: "x" });
    await f.pod("resident", { cpu: "670m" }, { nodeName: "full" });
    await f.pod("incoming", { cpu: "100m" }, { affinity: preferExists("k1", "k2", "k3") });
    await f.scheduler.reconcile();
    assert.equal(await f.get("incoming"), "full");
  } finally { await f.close(); }
});

test("TaintToleration normalization truncates before reversing like DefaultNormalizeScore", async () => {
  // two-taints: fit 23 + 2 * (100 - 200 / 3 = 34) = 91; three-taints: fit 90 + 2 * 0 = 90.
  // Unrounded normalization (33.33) would instead rank three-taints first.
  const f = fixture([{ name: "NodeResourcesFit" }, { name: "TaintToleration", weight: 2 }], cpuLeastAllocated);
  const soft = (count: number) => Array.from({ length: count }, (_, index) => ({ key: "soft-" + index, effect: "PreferNoSchedule" }));
  try {
    await f.node("two-taints", { cpu: "1" }, {}, soft(2));
    await f.node("three-taints", { cpu: "1" }, {}, soft(3));
    await f.pod("resident", { cpu: "670m" }, { nodeName: "two-taints" });
    await f.pod("incoming", { cpu: "100m" });
    await f.scheduler.reconcile();
    assert.equal(await f.get("incoming"), "two-taints");
  } finally { await f.close(); }
});

test("default LeastAllocated scoring averages resource scores with integer division", async () => {
  // idle: cpu 70, memory 87 -> (70 + 87) / 2 = 78, so 3 * 78 = 234.
  // preferred: cpu 45, memory 45 -> 45, so 3 * 45 + NodeAffinity 100 = 235.
  // A fractional average (78.5) would instead rank idle first at 235.5.
  const f = fixture([{ name: "NodeResourcesFit", weight: 3 }, { name: "NodeAffinity", weight: 1 }]);
  try {
    await f.node("idle", { cpu: "4", memory: "8Gi" });
    await f.node("preferred", { cpu: "4", memory: "8Gi" }, { preferred: "yes" });
    await f.pod("resident", { cpu: "1", memory: "3456Mi" }, { nodeName: "preferred" });
    await f.pod("incoming", { cpu: "1200m", memory: "1Gi" }, { affinity: preferExists("preferred") });
    await f.scheduler.reconcile();
    assert.equal(await f.get("incoming"), "preferred");
  } finally { await f.close(); }
});
