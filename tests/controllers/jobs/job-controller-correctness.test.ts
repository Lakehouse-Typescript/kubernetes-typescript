import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry, type ResourceDefinition } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { JobController } from "../../../src/cluster/job-controller.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

function fixture() {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore(), errors: unknown[] = [];
  const jobs = registry.getByPlural("jobs", "batch", "v1")!, pods = registry.getByPlural("pods")!;
  const controller = new JobController(store, registry, { onError: (error) => errors.push(error) }) as unknown as {
    reconcile(jobs: ResourceDefinition, pods: ResourceDefinition, namespace?: string): Promise<void>;
  };
  const createJob = (spec: Record<string, unknown>) => store.create(jobs, { apiVersion: "batch/v1", kind: "Job",
    metadata: { name: "work", namespace: "ns", uid: "work-uid", generation: 1 },
    spec: { manualSelector: true, selector: { matchLabels: { app: "work" } }, ...spec,
      template: { metadata: { labels: { app: "work" } }, spec: { restartPolicy: "Never", containers: [{ name: "w", image: "x" }] } } } });
  const activePods = async () => (await store.list(pods, "ns")).items
    .filter((pod) => pod.metadata.deletionTimestamp === undefined && !["Succeeded", "Failed"].includes(String(pod.status?.phase)));
  const addPod = (name: string, index: string) => store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: {
    namespace: "ns", name, uid: name + "-uid", labels: { app: "work" },
    annotations: { "batch.kubernetes.io/job-completion-index": index },
    ownerReferences: [{ apiVersion: "batch/v1", kind: "Job", name: "work", uid: "work-uid", controller: true }],
    finalizers: ["batch.kubernetes.io/job-tracking"],
  }, spec: { containers: [{ name: "w", image: "x" }] }, status: { phase: "Running" } });
  return { store, jobs, pods, errors, createJob, activePods, addPod, reconcile: () => controller.reconcile(jobs, pods, "ns") };
}

test("a Job deletes active Pods beyond a lowered parallelism", async () => {
  const f = fixture();
  try {
    await f.createJob({ parallelism: 3, completions: 10 });
    await f.reconcile();
    assert.equal((await f.activePods()).length, 3);
    const job = (await f.store.get(f.jobs, "ns", "work"))!;
    await f.store.update(f.jobs, { ...job, metadata: { ...job.metadata, generation: 2 }, spec: { ...job.spec, parallelism: 1 } });
    await f.reconcile();
    assert.deepEqual(f.errors, []);
    assert.equal((await f.activePods()).length, 1);
    assert.equal((await f.store.get(f.jobs, "ns", "work"))?.status?.active, 1);
  } finally { await f.store.close(); }
});

test("an Indexed Job deletes duplicate and out-of-range indexes before creating Pods", async () => {
  const f = fixture();
  try {
    await f.createJob({ parallelism: 2, completions: 2, completionMode: "Indexed" });
    for (const [name, index] of [["zero-a", "0"], ["zero-b", "0"], ["seven", "7"], ["junk", "x"]] as const) await f.addPod(name, index);
    await f.reconcile();
    assert.deepEqual(f.errors, []);
    const remaining = await f.activePods();
    // One Pod keeps index 0, and deletions take precedence, so index 1 waits for the next sync.
    assert.equal(remaining.length, 1);
    assert.ok(["zero-a", "zero-b"].includes(remaining[0]!.metadata.name!));
    await f.reconcile();
    const indexes = (await f.activePods()).map((pod: KubernetesObject) => pod.metadata.annotations?.["batch.kubernetes.io/job-completion-index"]).sort();
    assert.deepEqual(indexes, ["0", "1"]);
  } finally { await f.store.close(); }
});
