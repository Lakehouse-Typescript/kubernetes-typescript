import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { DefaultScheduler } from "../../src/scheduler/default-scheduler.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

function composite(name: string, count: number, parent?: string, priority = 0): KubernetesObject {
  return { apiVersion: "scheduling.k8s.io/v1alpha3", kind: "CompositePodGroup",
    metadata: { name, namespace: "default", uid: name }, spec: {
      workloadRef: { workloadName: "workload", templateName: name }, priority,
      schedulingPolicy: { gang: { minGroupCount: count } }, disruptionMode: { all: {} },
      ...(parent === undefined ? {} : { parentCompositePodGroupName: parent }),
    } };
}

function group(name: string, parent: string, count: number, priority = 0): KubernetesObject {
  return { apiVersion: "scheduling.k8s.io/v1beta1", kind: "PodGroup",
    metadata: { name, namespace: "default", uid: name }, spec: {
      parentCompositePodGroupName: parent, workloadRef: { workloadName: "workload", templateName: name },
      priority, schedulingPolicy: { gang: { minCount: count } }, disruptionMode: { all: {} },
    } };
}

function pod(name: string, groupName: string, priority = 0, nodeName?: string): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "default", uid: name }, spec: {
    schedulingGroup: { podGroupName: groupName }, priority, ...(nodeName === undefined ? {} : { nodeName }),
    containers: [{ name: "worker", image: "worker", resources: { requests: { cpu: "1" } } }],
  } };
}

function node(name: string): KubernetesObject {
  return { apiVersion: "v1", kind: "Node", metadata: { name },
    status: { allocatable: { cpu: "1", pods: "10" }, conditions: [{ type: "Ready", status: "True" }] } };
}

function setup() {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const nodes = registry.getByPlural("nodes")!, pods = registry.getByPlural("pods")!;
  const groups = registry.getByPlural("podgroups", "scheduling.k8s.io", "v1beta1")!;
  const composites = registry.getByPlural("compositepodgroups", "scheduling.k8s.io", "v1alpha3")!;
  return { registry, store, nodes, pods, groups, composites };
}

test("nested composite gangs wait for every required group before binding", async () => {
  const { registry, store, nodes, pods, groups, composites } = setup();
  const scheduler = new DefaultScheduler(store, registry, { genericWorkload: true, compositePodGroup: true });
  const reconcile = () => (scheduler as unknown as { reconcile(): Promise<void> }).reconcile();
  try {
    for (const name of ["n1", "n2", "n3"]) await store.create(nodes, node(name));
    const root = composite("root", 2);
    delete root.metadata.uid;
    await store.create(composites, root);
    await store.create(composites, composite("nested", 1, "root"));
    await store.create(groups, group("first", "nested", 2));
    await store.create(groups, group("second", "root", 2));
    for (const [name, groupName] of [["p1", "first"], ["p2", "first"], ["p3", "second"], ["p4", "second"]]) {
      await store.create(pods, pod(name!, groupName!));
    }
    await reconcile();
    assert.ok((await store.list(pods)).items.every((item) => item.spec?.nodeName === undefined));
    await store.create(nodes, node("n4"));
    await reconcile();
    const assigned = (await store.list(pods)).items.map((item) => item.spec?.nodeName);
    assert.deepEqual(assigned.sort(), ["n1", "n2", "n3", "n4"]);
    for (const name of ["first", "second"]) {
      assert.ok((await store.get(groups, "default", name))?.status?.conditions);
    }
  } finally { await store.close(); }
});

test("composite preemption selects an entire lower-priority disruption unit", async () => {
  const { registry, store, nodes, pods, groups, composites } = setup();
  const calls: Array<{ preemptor: string | undefined; victims: string[] }> = [];
  const scheduler = new DefaultScheduler(store, registry, { genericWorkload: true, compositePodGroup: true,
    async onPreemptWorkload(preemptor, victims) {
      calls.push({ preemptor: preemptor.metadata.name, victims: victims.map((victim) => String(victim.metadata.name)).sort() });
    },
  });
  try {
    for (const name of ["n1", "n2"]) await store.create(nodes, node(name));
    await store.create(composites, composite("low", 1, undefined, 10));
    await store.create(groups, group("low-leaf", "low", 2, 10));
    await store.create(pods, pod("low1", "low-leaf", 10, "n1"));
    await store.create(pods, pod("low2", "low-leaf", 10, "n2"));
    await store.create(composites, composite("high", 1, undefined, 100));
    await store.create(groups, group("high-leaf", "high", 2, 100));
    await store.create(pods, pod("high1", "high-leaf", 100));
    await store.create(pods, pod("high2", "high-leaf", 100));
    await (scheduler as unknown as { reconcile(): Promise<void> }).reconcile();
    assert.deepEqual(calls, [{ preemptor: "high", victims: ["low1", "low2"] }]);
    assert.equal((await store.get(pods, "default", "high1"))?.spec?.nodeName, undefined);
  } finally { await store.close(); }
});

test("composite preemption respects extender decisions and a pending Pod's preemption policy", async () => {
  const { registry, store, nodes, pods, groups, composites } = setup();
  const calls: string[][] = [];
  let partial = true, requests = 0;
  const scheduler = new DefaultScheduler(store, registry, { genericWorkload: true, compositePodGroup: true,
    async onPreemptWorkload(_preemptor, victims) { calls.push(victims.map((victim) => String(victim.metadata.name)).sort()); },
  });
  Object.assign(scheduler, { extenders: {
    configured: true,
    async filter(_pod: KubernetesObject, candidates: KubernetesObject[]) {
      return { nodes: candidates, unresolvable: new Set(), reasons: new Map() };
    },
    async prioritize() { return new Map(); },
    async preempt(_pod: KubernetesObject, victims: Map<string, { victims: KubernetesObject[] }>) {
      requests++;
      return partial ? new Map([...victims].slice(0, 1)) : victims;
    },
  } });
  const sync = () => (scheduler as unknown as { reconcile(): Promise<void> }).reconcile();
  try {
    for (const name of ["n1", "n2"]) await store.create(nodes, node(name));
    await store.create(composites, composite("low", 1, undefined, 10));
    await store.create(groups, group("low-leaf", "low", 2, 10));
    await store.create(pods, pod("low1", "low-leaf", 10, "n1"));
    await store.create(pods, pod("low2", "low-leaf", 10, "n2"));
    await store.create(composites, composite("high", 1, undefined, 100));
    await store.create(groups, group("high-leaf", "high", 2, 100));
    const high = await store.create(pods, pod("high1", "high-leaf", 100));
    await store.create(pods, pod("high2", "high-leaf", 100));
    await sync();
    assert.equal(requests, 1);
    assert.deepEqual(calls, []);
    partial = false;
    const never = structuredClone(high);
    never.spec!.preemptionPolicy = "Never";
    const saved = await store.update(pods, never, high.metadata.resourceVersion);
    await sync();
    assert.equal(requests, 1);
    delete saved.spec!.preemptionPolicy;
    await store.update(pods, saved, saved.metadata.resourceVersion);
    await sync();
    assert.equal(requests, 2);
    assert.deepEqual(calls, [["low1", "low2"]]);
  } finally { await store.close(); }
});

test("topology placement scoring compares feasible composite workload domains", async () => {
  const { registry, store, nodes, pods, groups, composites } = setup();
  const scheduler = new DefaultScheduler(store, registry, { genericWorkload: true, compositePodGroup: true,
    topologyAwareWorkloadScheduling: true });
  try {
    for (const [name, zone] of [["east", "east"], ["west", "west"]] as const) {
      await store.create(nodes, { ...node(name), metadata: { name, labels: { "topology.kubernetes.io/zone": zone } },
        status: { allocatable: { cpu: "2", pods: "10" }, conditions: [{ type: "Ready", status: "True" }] } });
    }
    const resident = pod("resident", "other-group", 0, "east");
    resident.spec!.containers = [{ name: "worker", image: "worker", resources: { requests: { cpu: "1" } } }];
    await store.create(pods, resident);
    const root = composite("root", 1);
    root.spec!.schedulingConstraints = { topology: [{ key: "topology.kubernetes.io/zone" }] };
    await store.create(composites, root);
    await store.create(groups, group("east-work", "root", 1));
    await store.create(groups, group("west-work", "root", 1));
    await store.create(pods, pod("east-pod", "east-work"));
    await store.create(pods, pod("west-pod", "west-work"));
    await (scheduler as unknown as { reconcile(): Promise<void> }).reconcile();
    const scheduled = (await store.list(pods)).items.filter((item) => item.metadata.name !== "resident" &&
      typeof item.spec?.nodeName === "string");
    assert.equal(scheduled.length, 2);
    assert.deepEqual(scheduled.map((item) => item.spec?.nodeName), ["west", "west"]);
  } finally { await store.close(); }
});

test("PodGroup scheduling rejects member priority and preemption policy conflicts", async () => {
  const { registry, store, nodes, pods, groups } = setup();
  const scheduler = new DefaultScheduler(store, registry, { genericWorkload: true, podGroupPreemptionPolicy: true });
  try {
    await store.create(nodes, node("n1"));
    await store.create(groups, group("priority-group", "root", 1, 10));
    await store.create(groups, { ...group("policy-group", "root", 1), spec: {
      ...group("policy-group", "root", 1).spec, preemptionPolicy: "Never",
    } });
    await store.create(pods, pod("priority-pod", "priority-group", 0));
    const policyPod = pod("policy-pod", "policy-group", 0);
    policyPod.spec!.preemptionPolicy = "PreemptLowerPriority";
    await store.create(pods, policyPod);
    await (scheduler as unknown as { reconcile(): Promise<void> }).reconcile();
    for (const name of ["priority-group", "policy-group"]) {
      const saved = await store.get(groups, "default", name);
      assert.ok((saved?.status?.conditions as Array<Record<string, unknown>> | undefined)?.some((condition) => condition.reason === "SchedulerError" && condition.status === "False"));
    }
    const savedPods = (await store.list(pods)).items;
    assert.ok(savedPods.every((item) => item.spec?.nodeName === undefined));
  } finally { await store.close(); }
});

test("composite scheduling leaves malformed and incomplete workload trees pending", async () => {
  const cases = [
    "orphan", "cycle", "deleting-parent", "deleting-group", "missing-workload", "missing-root-spec",
    "missing-child-gang", "missing-child-disruption", "missing-child-policy", "deep-chain",
    "mismatched-workload", "mismatched-priority", "mismatched-group-preemption", "mismatched-pod-preemption",
  ] as const;
  for (const scenario of cases) {
    const { registry, store, nodes, pods, groups, composites } = setup();
    const scheduler = new DefaultScheduler(store, registry, { genericWorkload: true, compositePodGroup: true,
      podGroupPreemptionPolicy: scenario.includes("preemption") });
    try {
      await store.create(nodes, node("node"));
      let parent = "root";
      if (scenario !== "orphan") {
        const root = composite("root", 1, scenario === "cycle" ? "root" : undefined);
        if (scenario === "deleting-parent") root.metadata.deletionTimestamp = "2026-12-22T00:00:00Z";
        if (scenario === "missing-workload") delete root.spec!.workloadRef;
        if (scenario === "missing-root-spec") root.spec = undefined;
        await store.create(composites, root);
        if (scenario === "deep-chain") {
          for (let depth = 1; depth <= 5; depth += 1) {
            const name = "nested-" + depth;
            await store.create(composites, composite(name, 1, parent));
            parent = name;
          }
        }
      } else {
        parent = "missing";
      }
      const leaf = group("leaf", parent, 1, scenario === "mismatched-priority" ? 1 : 0);
      if (scenario === "deleting-group") leaf.metadata.deletionTimestamp = "2026-12-22T00:00:00Z";
      if (scenario === "missing-child-gang") leaf.spec!.schedulingPolicy = { basic: { minMember: 1 } };
      if (scenario === "missing-child-disruption") delete leaf.spec!.disruptionMode;
      if (scenario === "missing-child-policy") {
        leaf.spec!.schedulingPolicy = { gang: { minCount: 1 }, basic: { minMember: 1 } };
      }
      if (scenario === "mismatched-workload") {
        leaf.spec!.workloadRef = { workloadName: "different-workload", templateName: "leaf" };
      }
      if (scenario === "mismatched-group-preemption") leaf.spec!.preemptionPolicy = "Never";
      await store.create(groups, leaf);
      const member = pod("member", "leaf");
      if (scenario === "mismatched-pod-preemption") member.spec!.preemptionPolicy = "Never";
      await store.create(pods, member);

      await (scheduler as unknown as { reconcile(): Promise<void> }).reconcile();

      assert.equal((await store.get(pods, "default", "member"))?.spec?.nodeName, undefined, scenario);
    } finally {
      (scheduler as unknown as { volumeBindings: { close(): void } }).volumeBindings.close();
      await store.close();
    }
  }
});
