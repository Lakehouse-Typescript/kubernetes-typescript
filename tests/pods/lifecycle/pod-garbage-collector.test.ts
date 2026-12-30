import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { PodGarbageCollector } from "../../../src/cluster/pod-garbage-collector.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

test("Pod GC handles terminated, orphaned, unscheduled and out-of-service Pods", async (context) => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const pods = registry.getByPlural("pods")!, nodes = registry.getByPlural("nodes")!;
  let now = Date.now();
  context.mock.method(Date, "now", () => now);
  const makeNode = (name: string, ready: boolean) => store.create(nodes, { apiVersion: "v1", kind: "Node",
    metadata: { name }, spec: { taints: [{ key: "node.kubernetes.io/out-of-service" }] },
    status: { conditions: [{ type: "Ready", status: ready ? "True" : "False" }] } });
  await makeNode("offline", false);
  await makeNode("ready", true);
  const add = (name: string, phase: string, nodeName?: string, deleting = false, reason?: string) => store.create(pods, {
    apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "test", uid: name, generation: 1,
      creationTimestamp: "2026-01-01T00:00:00Z", ...(deleting ? { deletionTimestamp: "2026-01-02T00:00:00Z" } : {}) },
    spec: { ...(nodeName ? { nodeName } : {}) }, status: { phase, ...(reason ? { reason } : {}) },
  });
  await add("evicted", "Failed", "ready", false, "Evicted");
  await add("finished-a", "Succeeded", "ready");
  await add("finished-b", "Failed", "ready");
  await add("orphan", "Running", "missing");
  await add("offline", "Running", "offline", true);
  await add("unscheduled", "Pending", undefined, true);
  await add("ready", "Running", "ready", true);
  const deleted: KubernetesObject[] = [], errors: unknown[] = [];
  const collector = new PodGarbageCollector(store, registry, async (resource, pod) => {
    deleted.push(pod);
    await store.delete(resource, pod.metadata.namespace, pod.metadata.name!, pod.metadata.resourceVersion);
  }, { terminatedPodThreshold: 2, onError: (error) => errors.push(error) });
  const reconcile = (collector as unknown as { reconcile(signal: AbortSignal): Promise<void> }).reconcile.bind(collector);
  try {
    await reconcile(new AbortController().signal);
    assert.deepEqual(deleted.map((pod) => pod.metadata.name).sort(), ["evicted", "offline", "unscheduled"]);
    assert.equal(deleted.find((pod) => pod.metadata.name === "offline")?.status?.phase, "Failed");
    now += 40_001;
    await reconcile(new AbortController().signal);
    const orphan = deleted.find((pod) => pod.metadata.name === "orphan");
    assert.equal(orphan?.status?.phase, "Failed");
    assert.deepEqual(orphan?.status?.conditions, [{ type: "DisruptionTarget", status: "True", reason: "DeletionByPodGC",
      message: "PodGC: node no longer exists", lastTransitionTime: (orphan?.status?.conditions as { lastTransitionTime: string }[])[0]?.lastTransitionTime,
      observedGeneration: 1 }]);
    assert.ok(await store.get(pods, "test", "ready"));
    assert.match(collector.metrics(), /reason="orphaned"\} 1/);
    assert.deepEqual(errors, []);
  } finally { await store.close(); }
});

test("Pod GC validates thresholds and records deletion errors", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  for (const threshold of [-1, 1.5, NaN]) {
    assert.throws(() => new PodGarbageCollector(store, registry, async () => {}, { terminatedPodThreshold: threshold }));
  }
  const pods = registry.getByPlural("pods")!;
  for (const name of ["conflict", "failure"]) await store.create(pods, { apiVersion: "v1", kind: "Pod",
    metadata: { name, namespace: "test", uid: name, deletionTimestamp: "2026-01-01T00:00:00Z" }, status: { phase: "Pending" } });
  const errors: unknown[] = [];
  const collector = new PodGarbageCollector(store, registry, async (_resource, pod) => {
    if (pod.metadata.name === "conflict") throw new ApiError("Conflict", "changed");
    throw new Error("storage unavailable");
  }, { terminatedPodThreshold: 0, onError: (error) => errors.push(error) });
  const reconcile = (collector as unknown as { reconcile(signal: AbortSignal): Promise<void> }).reconcile.bind(collector);
  try {
    await reconcile(new AbortController().signal);
    assert.equal(errors.length, 1);
    assert.match(collector.metrics(), /pod_gc_collector_force_delete_pod_errors_total\{namespace="test",reason="unscheduled"\} 2/);
  } finally { await store.close(); }
});

test("Pod GC projects selection snapshots and reads full Pods before deletion", async () => {
  class ObservedStore extends MemoryObjectStore {
    readonly snapshots: KubernetesObject[][] = [];
    override async list(...args: Parameters<MemoryObjectStore["list"]>) {
      const result = await super.list(...args);
      this.snapshots.push(result.items);
      return result;
    }
  }
  const registry = new ResourceRegistry(), store = new ObservedStore();
  const pods = registry.getByPlural("pods")!, nodes = registry.getByPlural("nodes")!;
  await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "offline", labels: { zone: "a" } },
    spec: { taints: [{ key: "node.kubernetes.io/out-of-service" }], podCIDR: "10.0.0.0/24" },
    status: { conditions: [{ type: "Ready", status: "False" }], addresses: [{ type: "InternalIP", address: "10.0.0.1" }] } });
  await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: {
    name: "pod", namespace: "ns", uid: "uid", labels: { app: "web" }, deletionTimestamp: "2026-01-01T00:00:00Z",
  }, spec: { nodeName: "offline", containers: [{ name: "web", image: "example" }] }, status: { phase: "Running", podIP: "10.1.0.1" } });
  let deleted: KubernetesObject | undefined;
  const collector = new PodGarbageCollector(store, registry, async (_resource, pod) => { deleted = pod; });
  const reconcile = (collector as unknown as { reconcile(signal: AbortSignal): Promise<void> }).reconcile.bind(collector);
  try {
    await reconcile(new AbortController().signal);
    const snapshots = store.snapshots.flat();
    const pod = snapshots.find((item) => item.kind === "Pod")!, node = snapshots.find((item) => item.kind === "Node")!;
    assert.deepEqual(pod.spec, { nodeName: "offline" });
    assert.deepEqual(pod.status, { phase: "Running" });
    assert.equal(pod.metadata.labels, undefined);
    assert.deepEqual(node.spec, { taints: [{ key: "node.kubernetes.io/out-of-service" }] });
    assert.equal(node.status?.addresses, undefined);
    assert.deepEqual(deleted?.spec?.containers, [{ name: "web", image: "example" }]);
    assert.equal(deleted?.status?.podIP, "10.1.0.1");
    assert.deepEqual(deleted?.metadata.labels, { app: "web" });
  } finally { await store.close(); }
});

test("Pod GC selects the same oldest Pods across ties and eviction priorities", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore(0);
  const pods = registry.getByPlural("pods")!;
  try {
    for (let index = 0; index < 400; index++) {
      const group = Math.floor(index / 4);
      await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: {
        name: `pod-${group}`, namespace: `ns-${index % 4}`, uid: `uid-${index}`,
        ...(group % 11 === 0 ? { creationTimestamp: "invalid" } : group % 13 === 0 ? {} : {
          creationTimestamp: new Date(1_700_000_000_000 + group % 19 * 1000).toISOString(),
        }),
      }, status: index % 7 === 0 ? { phase: "Failed", reason: "Evicted" } : { phase: "Succeeded" } });
    }
    const all = (await store.list(pods)).items;
    const time = (pod: KubernetesObject): number => {
      const parsed = Date.parse(pod.metadata.creationTimestamp ?? "");
      return Number.isFinite(parsed) ? parsed : Number.NEGATIVE_INFINITY;
    };
    const ordered = [...all].sort((left, right) => {
      const leftEvicted = left.status?.phase === "Failed" && left.status.reason === "Evicted";
      const rightEvicted = right.status?.phase === "Failed" && right.status.reason === "Evicted";
      if (leftEvicted !== rightEvicted) return leftEvicted ? -1 : 1;
      const a = time(left), b = time(right);
      if (a !== b) return a < b ? -1 : 1;
      return left.metadata.name!.localeCompare(right.metadata.name!);
    });
    for (const count of [1, 2, 17, 100, 101, 399]) {
      const selected: string[] = [];
      const collector = new PodGarbageCollector(store, registry, async (_resource, pod) => {
        selected.push(`${pod.metadata.namespace}/${pod.metadata.name}`);
      }, { terminatedPodThreshold: all.length - count });
      await (collector as unknown as { reconcile(signal: AbortSignal): Promise<void> }).reconcile(new AbortController().signal);
      assert.deepEqual(selected, ordered.slice(0, count).map((pod) => `${pod.metadata.namespace}/${pod.metadata.name}`));
    }
  } finally { await store.close(); }
});
