import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry, type ResourceDefinition } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { JobController } from "../../../src/cluster/job-controller.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

const trackingFinalizer = "batch.kubernetes.io/job-tracking";
const cleanupFinalizer = "batch.kubernetes.io/job-controller-cleanup";

function setup(store = new MemoryObjectStore()) {
  const registry = new ResourceRegistry();
  const jobs = registry.getByPlural("jobs", "batch", "v1")!;
  const pods = registry.getByPlural("pods")!;
  const errors: unknown[] = [];
  const controller = new JobController(store, registry, { onError: (error) => errors.push(error) }) as unknown as {
    reconcile(jobs: ResourceDefinition, pods: ResourceDefinition): Promise<void>;
    removeJobControllerFinalizer(namespace: string, name: string, uid: string, resource: ResourceDefinition): Promise<void>;
    setPodTrackingFinalizer(pod: KubernetesObject, resource: ResourceDefinition, enabled: boolean,
      expectedVersion?: string): Promise<KubernetesObject>;
    expireIfNeeded(context: unknown, resource: ResourceDefinition, now: number): Promise<void>;
  };
  return { store, jobs, pods, controller, errors };
}

function job(name: string, spec: Record<string, unknown> = {}, status?: Record<string, unknown>): KubernetesObject {
  return {
    apiVersion: "batch/v1",
    kind: "Job",
    metadata: { name, namespace: "ns", uid: `${name}-uid`, generation: 1 },
    spec: {
      manualSelector: true,
      parallelism: 1,
      completions: 1,
      selector: { matchLabels: { app: "work" } },
      template: { metadata: { labels: { app: "work" } }, spec: {
        restartPolicy: "Never", containers: [{ name: "work", image: "example" }],
      } },
      ...spec,
    },
    ...(status === undefined ? {} : { status }),
  };
}

function pod(name: string, metadata: KubernetesObject["metadata"], status: Record<string, unknown> = { phase: "Running" }): KubernetesObject {
  return {
    apiVersion: "v1",
    kind: "Pod",
    metadata: { name, namespace: "ns", uid: `${name}-uid`, ...metadata },
    spec: { restartPolicy: "Never", containers: [{ name: "work", image: "example" }] },
    status,
  };
}

test("Jobs recheck owned Pod labels and retain the Pod when they change back during reconciliation", async () => {
  class RacingStore extends MemoryObjectStore {
    refreshOwnedPod = false;
    override async get(resource: ResourceDefinition, namespace: string | undefined, name: string) {
      if (this.refreshOwnedPod && resource.plural === "pods" && name === "owned") {
        this.refreshOwnedPod = false;
        const current = await super.get(resource, namespace, name);
        if (current !== undefined) {
          await super.update(resource, { ...current, metadata: { ...current.metadata, labels: { app: "work" } } },
            current.metadata.resourceVersion);
        }
      }
      return super.get(resource, namespace, name);
    }
  }
  const f = setup(new RacingStore());
  try {
    await f.store.create(f.jobs, job("work", { completions: 2 }));
    const owned = await f.store.create(f.pods, pod("owned", {
      labels: { app: "stale" },
      ownerReferences: [{ apiVersion: "batch/v1", kind: "Job", name: "work", uid: "work-uid", controller: true }],
    }));
    (f.store as RacingStore).refreshOwnedPod = true;

    await f.controller.reconcile(f.jobs, f.pods);

    const current = (await f.store.get(f.pods, "ns", "owned"))!;
    assert.deepEqual(f.errors, []);
    assert.deepEqual(current.metadata.labels, { app: "work" });
    assert.deepEqual(current.metadata.ownerReferences, owned.metadata.ownerReferences);
    assert.deepEqual(current.metadata.finalizers, [trackingFinalizer]);
    assert.equal((await f.store.get(f.jobs, "ns", "work"))?.status?.active, 1);
  } finally { await f.store.close(); }
});

test("Jobs apply only non-controller owner references from their Pod templates", async () => {
  const f = setup();
  try {
    const inherited = { apiVersion: "v1", kind: "Node", name: "worker", uid: "node-uid" };
    await f.store.create(f.jobs, job("work", { template: {
      metadata: { labels: { app: "work" }, ownerReferences: [inherited, { ...inherited, controller: true }] },
      spec: { restartPolicy: "Never", containers: [{ name: "work", image: "example" }] },
    } }));

    await f.controller.reconcile(f.jobs, f.pods);

    const created = (await f.store.list(f.pods, "ns")).items[0]!;
    assert.deepEqual(f.errors, []);
    assert.deepEqual(created.metadata.ownerReferences, [inherited,
      { apiVersion: "batch/v1", kind: "Job", name: "work", uid: "work-uid", controller: true, blockOwnerDeletion: true }]);
  } finally { await f.store.close(); }
});

test("Jobs preserve a prior completion time while adding their terminal condition", async () => {
  const f = setup();
  try {
    await f.store.create(f.jobs, job("work", {}, { completionTime: "2020-01-02T00:00:00.000Z" }));
    await f.store.create(f.pods, pod("done", {
      labels: { app: "work" },
      finalizers: [trackingFinalizer],
      ownerReferences: [{ apiVersion: "batch/v1", kind: "Job", name: "work", uid: "work-uid", controller: true }],
    }, { phase: "Succeeded" }));

    await f.controller.reconcile(f.jobs, f.pods);

    const status = (await f.store.get(f.jobs, "ns", "work"))?.status;
    assert.deepEqual(f.errors, []);
    assert.equal(status?.completionTime, "2020-01-02T00:00:00.000Z");
    assert.ok((status?.conditions as Array<{ type: string; status: string }>).some((condition) =>
      condition.type === "Complete" && condition.status === "True"));
  } finally { await f.store.close(); }
});

test("Jobs fill missing FailureTarget details with defaults", async () => {
  const f = setup();
  try {
    await f.store.create(f.jobs, job("work", {}, { conditions: [{ type: "FailureTarget", status: "True" }] }));

    await f.controller.reconcile(f.jobs, f.pods);

    const conditions = (await f.store.get(f.jobs, "ns", "work"))?.status?.conditions as Array<Record<string, unknown>>;
    const target = conditions.find((condition) => condition.type === "FailureTarget");
    assert.deepEqual(f.errors, []);
    assert.equal(target?.reason, "JobFailed");
    assert.equal(target?.message, "Job is failing");
  } finally { await f.store.close(); }
});

test("Job cleanup preserves unrelated Job finalizers", async () => {
  const f = setup();
  try {
    const current = await f.store.create(f.jobs, {
      apiVersion: "batch/v1", kind: "Job",
      metadata: { name: "held", namespace: "ns", uid: "held-uid", deletionTimestamp: "2026-12-20T00:00:00.000Z",
        finalizers: [cleanupFinalizer, "example.test/hold"] },
    });

    await f.controller.removeJobControllerFinalizer("ns", "held", current.metadata.uid!, f.jobs);

    assert.deepEqual((await f.store.get(f.jobs, "ns", "held"))?.metadata.finalizers, ["example.test/hold"]);
  } finally { await f.store.close(); }
});

test("Job tracking removes a finalizer and deletes a Pod whose grace period has elapsed", async () => {
  const f = setup();
  try {
    const current = await f.store.create(f.pods, pod("expired", {
      deletionTimestamp: "2020-01-01T00:00:00.000Z",
      deletionGracePeriodSeconds: 0,
      finalizers: [trackingFinalizer],
    }));

    await f.controller.setPodTrackingFinalizer(current, f.pods, false, current.metadata.resourceVersion);

    assert.equal(await f.store.get(f.pods, "ns", "expired"), undefined);
  } finally { await f.store.close(); }
});

test("Job TTL handling ignores malformed terminal conditions", async () => {
  const f = setup();
  try {
    const current = await f.store.create(f.jobs, job("malformed", { ttlSecondsAfterFinished: 0 }, {
      conditions: "invalid",
    }));

    await f.controller.expireIfNeeded({
      object: current,
      name: "malformed",
      namespace: "ns",
      uid: "malformed-uid",
      ttlSecondsAfterFinished: 0,
    }, f.jobs, Date.now());

    assert.ok(await f.store.get(f.jobs, "ns", "malformed"));
  } finally { await f.store.close(); }
});
