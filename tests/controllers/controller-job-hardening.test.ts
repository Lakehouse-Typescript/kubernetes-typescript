import assert from "node:assert/strict";
import test from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { ApiError } from "../../src/api/errors.js";
import { ResourceRegistry, type ResourceDefinition } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { JobController } from "../../src/cluster/job-controller.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

const registry = new ResourceRegistry();
const jobs = registry.getByPlural("jobs", "batch", "v1")!;
const pods = registry.getByPlural("pods")!;
type Condition = { type: string; status: string; reason?: string };

class CountingStore extends MemoryObjectStore {
  podGets = 0;
  podCreates = 0;
  allowed = Number.POSITIVE_INFINITY;

  override async get(resource: ResourceDefinition, namespace: string | undefined, name: string): Promise<KubernetesObject | undefined> {
    if (resource === pods) this.podGets += 1;
    return super.get(resource, namespace, name);
  }

  override async create(resource: ResourceDefinition, object: KubernetesObject): Promise<KubernetesObject> {
    if (resource === pods && ++this.podCreates > this.allowed) throw new ApiError("Forbidden", "exceeded quota");
    const metadata = { ...object.metadata, uid: object.metadata.uid ?? `${object.metadata.name}-uid` };
    return super.create(resource, { ...object, metadata });
  }
}

function job(spec: Record<string, unknown>, status: Record<string, unknown> = {}): KubernetesObject {
  return { apiVersion: "batch/v1", kind: "Job", metadata: { name: "work", namespace: "default", uid: "work-uid", generation: 1 },
    spec: { manualSelector: true, selector: { matchLabels: { app: "work" } },
      template: { metadata: { labels: { app: "work" } }, spec: { restartPolicy: "Never", containers: [{ name: "main", image: "image" }] } }, ...spec },
    status };
}

function conditions(object: KubernetesObject | undefined): string[] {
  return ((object?.status?.conditions ?? []) as Condition[]).filter((entry) => entry.status === "True")
    .map((entry) => `${entry.type}:${entry.reason}`);
}

function controllerFor(store: MemoryObjectStore, errors: unknown[]): { run(signal: AbortSignal): Promise<void>; reconcile(): Promise<void> } {
  const controller = new JobController(store, registry, { onError: (error) => errors.push(error) });
  const internals = controller as unknown as {
    reconcile(jobsResource: ResourceDefinition, podsResource: ResourceDefinition, namespace?: string): Promise<void>;
  };
  return { run: (signal) => controller.run(signal), reconcile: () => internals.reconcile(jobs, pods, "default") };
}

async function eventually(condition: () => Promise<boolean>, timeoutMs: number): Promise<number> {
  const started = performance.now();
  while (!(await condition())) {
    if (performance.now() - started > timeoutMs) assert.fail(`condition not met within ${timeoutMs} ms`);
    await delay(20);
  }
  return performance.now() - started;
}

test("rejected Pod creations are few and the created Pods are counted", async () => {
  const store = new CountingStore(), errors: unknown[] = [];
  try {
    store.allowed = 3;
    await store.create(jobs, job({ parallelism: 100, completions: 100 }));
    await controllerFor(store, errors).reconcile();
    assert.equal(store.podCreates, 7);
    assert.equal(errors.length, 1);
    assert.equal((await store.get(jobs, "default", "work"))?.status?.active, 3);
  } finally { await store.close(); }
});

test("running Pods that already carry the tracking finalizer are not read again", async () => {
  const store = new CountingStore(), errors: unknown[] = [];
  try {
    await store.create(jobs, job({ parallelism: 20, completions: 20 }));
    const controller = controllerFor(store, errors);
    await controller.reconcile();
    await controller.reconcile();
    store.podGets = 0;
    const before = (await store.get(jobs, "default", "work"))?.metadata.resourceVersion;
    await controller.reconcile();
    assert.equal(store.podGets, 0);
    assert.equal((await store.get(jobs, "default", "work"))?.metadata.resourceVersion, before);
    assert.deepEqual(errors, []);
  } finally { await store.close(); }
});

test("suspending a failing Job does not stop it from failing", async () => {
  const store = new CountingStore(), errors: unknown[] = [];
  try {
    await store.create(jobs, job({ suspend: true, parallelism: 1, completions: 1 }, {
      startTime: "2026-01-01T00:00:00Z",
      conditions: [{ type: "FailureTarget", status: "True", reason: "PodFailurePolicy", message: "failed by policy", lastTransitionTime: "2026-01-01T00:00:00Z" }],
    }));
    const controller = controllerFor(store, errors);
    await controller.reconcile();
    await controller.reconcile();
    assert.ok(conditions(await store.get(jobs, "default", "work")).includes("Failed:PodFailurePolicy"));
  } finally { await store.close(); }
});

test("deadlines and TTLs take effect when they are due", { timeout: 10_000 }, async () => {
  const store = new CountingStore(), errors: unknown[] = [], stop = new AbortController();
  try {
    await store.create(jobs, job({ activeDeadlineSeconds: 1, ttlSecondsAfterFinished: 1, parallelism: 1, completions: 1 }));
    const running = controllerFor(store, errors).run(stop.signal);
    const failedAfter = await eventually(async () =>
      conditions(await store.get(jobs, "default", "work")).includes("Failed:DeadlineExceeded"), 3_000);
    assert.ok(failedAfter >= 900, `failed after ${failedAfter} ms`);
    await eventually(async () => (await store.get(jobs, "default", "work"))?.metadata.deletionTimestamp !== undefined, 3_000);
    stop.abort();
    await running;
    assert.deepEqual(errors, []);
  } finally { stop.abort(); await store.close(); }
});
