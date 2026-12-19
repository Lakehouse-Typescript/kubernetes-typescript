import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../src/api/errors.js";
import { ResourceRegistry } from "../src/api/resources.js";
import type { KubernetesObject } from "../src/api/types.js";
import { PodGarbageCollector } from "../src/cluster/pod-garbage-collector.js";
import { MemoryObjectStore } from "../src/storage/memory-object-store.js";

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
