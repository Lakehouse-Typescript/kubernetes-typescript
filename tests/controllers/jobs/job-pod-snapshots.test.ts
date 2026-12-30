import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry, type ResourceDefinition } from "../../../src/api/resources.js";
import { JobController } from "../../../src/cluster/job-controller.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";
import type { StoreListOptions, StoreListProjection } from "../../../src/storage/object-store.js";

class CountingStore extends MemoryObjectStore {
  podLists = 0;
  beforePodGet?: (namespace: string | undefined, name: string) => Promise<void>;
  override async list(resource: ResourceDefinition, namespace?: string, projection?: StoreListProjection, options?: StoreListOptions) {
    if (resource.plural === "pods") this.podLists++;
    return super.list(resource, namespace, projection, options);
  }
  override async get(resource: ResourceDefinition, namespace: string | undefined, name: string) {
    if (resource.plural === "pods") await this.beforePodGet?.(namespace, name);
    return super.get(resource, namespace, name);
  }
}

function fixture() {
  const registry = new ResourceRegistry(), store = new CountingStore(0), errors: unknown[] = [];
  const jobs = registry.getByPlural("jobs", "batch", "v1")!, pods = registry.getByPlural("pods")!;
  const controller = new JobController(store, registry, { onError: (error) => errors.push(error) }) as unknown as {
    reconcile(jobs: ResourceDefinition, pods: ResourceDefinition, namespace?: string): Promise<void>;
  };
  async function addJob(name: string, app: string, parallelism = 0, mode = "NonIndexed") {
    return store.create(jobs, { apiVersion: "batch/v1", kind: "Job", metadata: {
      namespace: "ns", name, uid: `${name}-uid`, generation: 1,
    }, spec: { manualSelector: true, selector: { matchLabels: { app } }, parallelism, completions: 1, completionMode: mode,
      template: { metadata: { labels: { app } }, spec: { restartPolicy: "Never", containers: [{ name: "work", image: "example" }] } } },
    status: { startTime: "2020-01-01T00:00:00Z" } });
  }
  async function addPod(name: string, app: string, owner?: string) {
    return store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: {
      namespace: "ns", name, uid: `${name}-uid`, labels: { app },
      ...(owner ? { ownerReferences: [{ apiVersion: "batch/v1", kind: "Job", name: owner, uid: `${owner}-uid`, controller: true }],
        finalizers: ["batch.kubernetes.io/job-tracking"] } : {}),
    }, status: { phase: "Running" } });
  }
  return { store, jobs, pods, errors, addJob, addPod, reconcile: () => controller.reconcile(jobs, pods, "ns") };
}

test("Jobs share a Pod snapshot and only one Job adopts an overlapping orphan", async () => {
  const f = fixture();
  try {
    // Only the adopting Job wants a Pod: upstream deletes active Pods beyond parallelism.
    for (const name of ["a", "b", "c", "d"]) await f.addJob(name, "shared", name === "a" ? 1 : 0);
    await f.addPod("orphan", "shared");
    await f.reconcile();
    assert.deepEqual(f.errors, []);
    assert.equal(f.store.podLists, 1);
    const orphan = (await f.store.get(f.pods, "ns", "orphan"))!;
    assert.equal(orphan.metadata.ownerReferences?.[0]?.uid, "a-uid");
    assert.deepEqual(orphan.metadata.finalizers, ["batch.kubernetes.io/job-tracking"]);
    for (const name of ["a", "b", "c", "d"]) {
      assert.equal((await f.store.get(f.jobs, "ns", name))?.status?.active, name === "a" ? 1 : 0);
    }
  } finally { await f.store.close(); }
});

test("Jobs release owned Pods that stop matching even with indexed candidates", async () => {
  const f = fixture();
  try {
    for (const name of ["a", "b", "c", "d"]) await f.addJob(name, name);
    await f.addPod("released", "other", "a");
    await f.reconcile();
    assert.deepEqual(f.errors, []);
    assert.equal(f.store.podLists, 1);
    const released = (await f.store.get(f.pods, "ns", "released"))!;
    assert.equal(released.metadata.ownerReferences, undefined);
    assert.equal(released.metadata.finalizers, undefined);
    assert.equal((await f.store.get(f.jobs, "ns", "a"))?.status?.active, 0);
  } finally { await f.store.close(); }
});

test("Jobs recheck an orphan's labels before adopting it", async () => {
  const f = fixture();
  try {
    for (const name of ["a", "b", "c", "d"]) await f.addJob(name, "shared");
    await f.addPod("orphan", "shared");
    let changed = false;
    f.store.beforePodGet = async (namespace, name) => {
      if (changed || name !== "orphan") return;
      changed = true;
      const pod = (await f.store.get(f.pods, namespace, name))!;
      await f.store.update(f.pods, { ...pod, metadata: { ...pod.metadata, labels: { app: "other" } } }, pod.metadata.resourceVersion);
    };
    await f.reconcile();
    assert.deepEqual(f.errors, []);
    assert.equal((await f.store.get(f.pods, "ns", "orphan"))?.metadata.ownerReferences, undefined);
    assert.equal((await f.store.get(f.jobs, "ns", "a"))?.status?.active, 0);
  } finally { await f.store.close(); }
});

test("Jobs apply full expression selectors to orphan candidates", async () => {
  const f = fixture();
  try {
    for (const name of ["a", "b", "c", "d"]) await f.addJob(name, name, name === "a" ? 1 : 0);
    const job = (await f.store.get(f.jobs, "ns", "a"))!;
    await f.store.update(f.jobs, { ...job, spec: { ...job.spec, selector: { matchLabels: { app: "a" },
      matchExpressions: [{ key: "tier", operator: "In", values: ["front"] }] } } }, job.metadata.resourceVersion);
    const matching = await f.addPod("matching", "a"), other = await f.addPod("other", "a");
    for (const [pod, tier] of [[matching, "front"], [other, "back"]] as const) {
      await f.store.update(f.pods, { ...pod, metadata: { ...pod.metadata, labels: { app: "a", tier } } }, pod.metadata.resourceVersion);
    }
    await f.reconcile();
    assert.deepEqual(f.errors, []);
    assert.equal((await f.store.get(f.pods, "ns", "matching"))?.metadata.ownerReferences?.[0]?.uid, "a-uid");
    assert.equal((await f.store.get(f.pods, "ns", "other"))?.metadata.ownerReferences, undefined);
  } finally { await f.store.close(); }
});

test("Jobs refresh their Pods after deleting active Pods at completion", async () => {
  const f = fixture();
  try {
    for (const name of ["a", "b", "c", "d"]) await f.addJob(name, name);
    const finished = await f.addPod("finished", "a", "a");
    await f.store.update(f.pods, { ...finished, status: { phase: "Succeeded" } }, finished.metadata.resourceVersion);
    await f.addPod("running", "a", "a");
    await f.reconcile();
    assert.deepEqual(f.errors, []);
    assert.equal(f.store.podLists, 2);
    assert.equal(await f.store.get(f.pods, "ns", "running"), undefined);
    const conditions = (await f.store.get(f.jobs, "ns", "a"))?.status?.conditions as Array<{ type: string; status: string }>;
    assert.ok(conditions.some((condition) => condition.type === "Complete" && condition.status === "True"));
  } finally { await f.store.close(); }
});

for (const mode of ["NonIndexed", "Indexed"]) {
  test(`${mode} Jobs include created Pods in the snapshot and reuse it on a stable pass`, async () => {
    const f = fixture();
    try {
      for (const name of ["a", "b", "c", "d"]) await f.addJob(name, name, 1, mode);
      await f.reconcile();
      assert.deepEqual(f.errors, []);
      assert.equal(f.store.podLists, 1);
      f.store.podLists = 0;
      await f.reconcile();
      assert.deepEqual(f.errors, []);
      assert.equal(f.store.podLists, 1);
      const pods = await f.store.list(f.pods, "ns");
      assert.equal(pods.items.length, 4);
      for (const name of ["a", "b", "c", "d"]) assert.equal((await f.store.get(f.jobs, "ns", name))?.status?.active, 1);
    } finally { await f.store.close(); }
  });
}
