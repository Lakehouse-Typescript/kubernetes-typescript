import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { DefaultScheduler } from "../../../src/scheduler/default-scheduler.js";
import type { PodSnapshotCache } from "../../../src/scheduler/pod-snapshot-cache.js";
import type { ResourceVector } from "../../../src/scheduler/quantities.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

const registry = new ResourceRegistry();
const pods = registry.getByPlural("pods")!;

function pod(name: string, node: string | undefined, cpu: string, phase = "Running"): KubernetesObject {
  return {
    apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "default", uid: name },
    spec: { ...(node === undefined ? {} : { nodeName: node }),
      containers: [{ name: "app", resources: { requests: { cpu, memory: "1Mi", "example.com/gpu": "1", pods: "9" } } }] },
    status: { phase },
  };
}

function node(name: string): KubernetesObject {
  return { apiVersion: "v1", kind: "Node", metadata: { name } };
}

interface SchedulerInternals {
  podSnapshots: PodSnapshotCache;
  podUsageSnapshot: { usage: Map<string, ResourceVector> } | undefined;
  assignedUsageFor(pods: KubernetesObject[], nodes: KubernetesObject[]): Map<string, ResourceVector>;
  scoringUsageFor(pods: KubernetesObject[]): Map<string, ResourceVector>;
}

function internals(scheduler: DefaultScheduler): SchedulerInternals {
  return scheduler as unknown as SchedulerInternals;
}

function nonzero(usage: Map<string, ResourceVector>): Map<string, ResourceVector> {
  return new Map([...usage].map(([name, vector]) =>
    [name, new Map([...vector].filter(([, amount]) => amount !== 0n))] as const).filter(([, vector]) => vector.size > 0));
}

test("cached node totals follow Pod changes and remain independent of scheduling branches", async () => {
  const store = new MemoryObjectStore();
  const scheduler = internals(new DefaultScheduler(store, registry));
  const reference = internals(new DefaultScheduler(store, registry));
  try {
    await store.create(pods, pod("a", "node-a", "100m"));
    await store.create(pods, pod("b", "node-a", "200m"));
    await store.create(pods, pod("c", "node-b", "300m", "Succeeded"));
    await store.create(pods, pod("d", "missing", "400m"));
    await store.create(pods, pod("e", undefined, "500m"));
    let nodes = [node("node-a"), node("node-b")];
    const compare = async () => {
      const items = await scheduler.podSnapshots.list(pods);
      const usage = scheduler.assignedUsageFor(items, nodes);
      const scoring = scheduler.scoringUsageFor(items);
      assert.deepEqual(nonzero(usage), nonzero(reference.assignedUsageFor(items, nodes)));
      assert.deepEqual(nonzero(scoring), nonzero(reference.scoringUsageFor(items)));
      return { usage, scoring };
    };
    const first = await compare();
    const cachedUsage = scheduler.podUsageSnapshot?.usage;
    assert.equal(first.usage.get("node-a")?.get("cpu"), 300n);
    assert.equal(first.usage.get("node-a")?.get("pods"), 2n);
    first.usage.get("node-a")!.set("cpu", 999n);
    first.scoring.get("node-a")!.set("cpu", 999n);
    const second = await compare();
    assert.equal(scheduler.podUsageSnapshot?.usage, cachedUsage);
    assert.equal(second.usage.get("node-a")?.get("cpu"), 300n);
    assert.equal(second.scoring.get("node-a")?.get("cpu"), 300n);

    const a = await store.get(pods, "default", "a"), c = await store.get(pods, "default", "c");
    assert.ok(a && c);
    await store.update(pods, { ...a, spec: { ...a.spec, nodeName: "node-b" } });
    await store.update(pods, { ...c, status: { phase: "Running" } });
    await store.delete(pods, "default", "b");
    await store.create(pods, pod("f", "node-b", "50m"));
    nodes = [...nodes, node("missing")];
    const changed = await compare();
    assert.equal(scheduler.podUsageSnapshot?.usage, cachedUsage);
    assert.equal(changed.usage.get("node-b")?.get("cpu"), 450n);
    assert.equal(changed.usage.get("missing")?.get("cpu"), 400n);
    assert.equal(changed.usage.get("node-a")?.get("pods"), undefined);

    const uncached = await scheduler.podSnapshots.list(pods);
    scheduler.podSnapshots.clear();
    assert.deepEqual(nonzero(scheduler.assignedUsageFor(uncached, nodes)), nonzero(reference.assignedUsageFor(uncached, nodes)));
    assert.deepEqual(nonzero(scheduler.scoringUsageFor(uncached)), nonzero(reference.scoringUsageFor(uncached)));
    assert.equal(scheduler.podUsageSnapshot, undefined);
  } finally {
    scheduler.podSnapshots.clear();
    await store.close();
  }
});

test("large Pod changes rebuild node totals and preserve exact resource accounting", async () => {
  const store = new MemoryObjectStore();
  const scheduler = internals(new DefaultScheduler(store, registry));
  const reference = internals(new DefaultScheduler(store, registry));
  const nodes = [node("node-a"), node("node-b")];
  try {
    for (let index = 0; index < 70; index++) await store.create(pods, pod(`pod-${index}`, "node-a", "10m"));
    const first = await scheduler.podSnapshots.list(pods);
    scheduler.assignedUsageFor(first, nodes);
    const cachedUsage = scheduler.podUsageSnapshot?.usage;
    for (let index = 0; index < 69; index++) await store.delete(pods, "default", `pod-${index}`);
    const remaining = await scheduler.podSnapshots.list(pods);
    scheduler.assignedUsageFor(remaining, nodes);
    assert.notEqual(scheduler.podUsageSnapshot?.usage, cachedUsage);
    assert.deepEqual(nonzero(scheduler.assignedUsageFor(remaining, nodes)), nonzero(reference.assignedUsageFor(remaining, nodes)));
    assert.deepEqual(nonzero(scheduler.scoringUsageFor(remaining)), nonzero(reference.scoringUsageFor(remaining)));
    for (let index = 0; index < 69; index++) await store.create(pods, pod(`new-${index}`, "node-b", "20m"));
    const expanded = await scheduler.podSnapshots.list(pods);
    assert.deepEqual(nonzero(scheduler.assignedUsageFor(expanded, nodes)), nonzero(reference.assignedUsageFor(expanded, nodes)));
    assert.deepEqual(nonzero(scheduler.scoringUsageFor(expanded)), nonzero(reference.scoringUsageFor(expanded)));
  } finally {
    scheduler.podSnapshots.clear();
    await store.close();
  }
});

test("incremental node totals match a full calculation across mixed changes", async () => {
  const store = new MemoryObjectStore();
  const scheduler = internals(new DefaultScheduler(store, registry));
  const reference = internals(new DefaultScheduler(store, registry));
  const nodes = [node("node-a"), node("node-b")];
  let state = 73421;
  const random = (limit: number) => {
    state = (Math.imul(state, 1664525) + 1013904223) >>> 0;
    return state % limit;
  };
  try {
    for (let cycle = 0; cycle < 80; cycle++) {
      for (let change = 0; change < 3; change++) {
        const name = `pod-${random(20)}`;
        const existing = await store.get(pods, "default", name);
        if (existing !== undefined && random(5) === 0) {
          await store.delete(pods, "default", name);
          continue;
        }
        const next = pod(name, ["node-a", "node-b", "missing", undefined][random(4)],
          ["0", "25m", "100m", "2"][random(4)]!, ["Running", "Pending", "Succeeded", "Failed"][random(4)]!);
        next.spec = { ...next.spec, containers: [{ name: "app", resources: {
          requests: { cpu: ["0", "25m", "100m", "2"][random(4)], memory: ["0", "1Mi", "2Gi"][random(3)],
            [`example.com/device-${random(4)}`]: String(random(3)) },
        } }] };
        if (existing === undefined) await store.create(pods, next);
        else await store.update(pods, { ...existing, spec: next.spec, status: next.status });
      }
      const items = await scheduler.podSnapshots.list(pods);
      assert.deepEqual(nonzero(scheduler.assignedUsageFor(items, nodes)), nonzero(reference.assignedUsageFor(items, nodes)), `cycle ${cycle}`);
      assert.deepEqual(nonzero(scheduler.scoringUsageFor(items)), nonzero(reference.scoringUsageFor(items)), `cycle ${cycle}`);
    }
  } finally {
    scheduler.podSnapshots.clear();
    await store.close();
  }
});
