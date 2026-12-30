import assert from "node:assert/strict";
import test from "node:test";
import { records } from "../../../src/api/json.js";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { DefaultScheduler } from "../../../src/scheduler/default-scheduler.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

function fixture() {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const nodes = registry.getByPlural("nodes")!, pods = registry.getByPlural("pods")!;
  const groups = registry.getByPlural("podgroups", "scheduling.k8s.io", "v1beta1")!;
  const composites = registry.getByPlural("compositepodgroups", "scheduling.k8s.io", "v1alpha3")!;
  const scheduler = new DefaultScheduler(store, registry, {
    genericWorkload: true, compositePodGroup: true, topologyAwareWorkloadScheduling: true,
  }) as unknown as { reconcile(): Promise<void>; volumeBindings: { close(): void } };
  const node = (name: string, zone?: string) => store.create(nodes, { apiVersion: "v1", kind: "Node",
    metadata: { name, labels: zone === undefined ? {} : { "example.com/zone": zone } },
    status: { allocatable: { cpu: "4", pods: "10" }, conditions: [{ type: "Ready", status: "True" }] } });
  const pod = (name: string, group: string, priority: number, nodeName?: string) => store.create(pods, {
    apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "ns", uid: name }, spec: {
      schedulingGroup: { podGroupName: group }, priority, ...(nodeName === undefined ? {} : { nodeName }),
      containers: [{ name: "app", image: "app", resources: { requests: { cpu: "1" } } }],
    },
  });
  const get = (name: string) => store.get(pods, "ns", name);
  const close = async () => { scheduler.volumeBindings.close(); await store.close(); };
  return { store, pods, groups, composites, scheduler, node, pod, get, close };
}

test("a PodGroup recovers after member priorities agree", async () => {
  const f = fixture();
  try {
    await f.node("worker", "a");
    await f.store.create(f.groups, { apiVersion: "scheduling.k8s.io/v1beta1", kind: "PodGroup",
      metadata: { name: "workers", namespace: "ns", uid: "workers" },
      spec: { priority: 10, schedulingPolicy: { gang: { minCount: 2 } } } });
    await f.pod("first", "workers", 10);
    const second = await f.pod("second", "workers", 20);
    await f.scheduler.reconcile();
    const condition = async () => records((await f.store.get(f.groups, "ns", "workers"))?.status?.conditions)
      .find((entry) => entry.type === "PodGroupInitiallyScheduled");
    assert.equal((await condition())?.reason, "SchedulerError");
    assert.equal((await f.get("first"))?.spec?.nodeName, undefined);
    const corrected: KubernetesObject = { ...second, spec: { ...second.spec, priority: 10 } };
    await f.store.update(f.pods, corrected, second.metadata.resourceVersion);
    await f.scheduler.reconcile();
    assert.equal((await f.get("first"))?.spec?.nodeName, "worker");
    assert.equal((await f.get("second"))?.spec?.nodeName, "worker");
    assert.equal((await condition())?.status, "True");
  } finally { await f.close(); }
});

test("a PodGroup waits for its minimum gang membership before binding", async () => {
  const f = fixture();
  try {
    await f.node("worker", "a");
    await f.store.create(f.groups, { apiVersion: "scheduling.k8s.io/v1beta1", kind: "PodGroup",
      metadata: { name: "workers", namespace: "ns", uid: "workers" },
      spec: { priority: 10, schedulingPolicy: { gang: { minCount: 2 } } } });
    await f.pod("first", "workers", 10);

    await f.scheduler.reconcile();
    assert.equal((await f.get("first"))?.spec?.nodeName, undefined);

    await f.pod("second", "workers", 10);
    await f.scheduler.reconcile();
    assert.equal((await f.get("first"))?.spec?.nodeName, "worker");
    assert.equal((await f.get("second"))?.spec?.nodeName, "worker");
  } finally { await f.close(); }
});

test("composite topology resumes after conflicting placements are removed", async () => {
  for (const conflictingNode of ["west", "unlabeled"]) {
    const f = fixture();
    try {
      await f.node("east", "east"); await f.node("west", "west"); await f.node("unlabeled");
      const ref = { workloadName: "workload", templateName: "workers" };
      await f.store.create(f.composites, { apiVersion: "scheduling.k8s.io/v1alpha3", kind: "CompositePodGroup",
        metadata: { name: "root", namespace: "ns", uid: "root" }, spec: { workloadRef: ref,
          schedulingPolicy: { gang: { minGroupCount: 1 } }, schedulingConstraints: { topology: [{ key: "example.com/zone" }] } } });
      await f.store.create(f.groups, { apiVersion: "scheduling.k8s.io/v1beta1", kind: "PodGroup",
        metadata: { name: "workers", namespace: "ns", uid: "workers" }, spec: { workloadRef: ref,
          parentCompositePodGroupName: "root", schedulingPolicy: { gang: { minCount: 1 } } } });
      await f.pod("placed", "workers", 0, "east");
      const conflict = await f.pod("conflict", "workers", 0, conflictingNode);
      await f.pod("pending", "workers", 0);
      await f.scheduler.reconcile();
      assert.equal((await f.get("pending"))?.spec?.nodeName, undefined);
      await f.store.delete(f.pods, "ns", "conflict", conflict.metadata.resourceVersion);
      await f.scheduler.reconcile();
      assert.equal((await f.get("pending"))?.spec?.nodeName, "east");
    } finally { await f.close(); }
  }
});
