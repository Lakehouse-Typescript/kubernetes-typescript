import assert from "node:assert/strict";
import test, { mock } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { ResourceRegistry, type ResourceDefinition } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { CronJobController } from "../../src/cluster/cron-job-controller.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

const registry = new ResourceRegistry();
const cronJobs = registry.getByPlural("cronjobs", "batch", "v1")!;
const jobs = registry.getByPlural("jobs", "batch", "v1")!;

function cronJob(name: string, creationTimestamp: string): KubernetesObject {
  return { apiVersion: "batch/v1", kind: "CronJob", metadata: { name, namespace: "default", uid: `${name}-uid`, creationTimestamp }, spec: {
    schedule: "* * * * *", concurrencyPolicy: "Allow",
    jobTemplate: { spec: { template: { spec: { restartPolicy: "Never", containers: [{ name: "main", image: "image" }] } } } } } };
}

test("a CronJob starts when its run is due", { timeout: 10_000 }, async () => {
  const store = new MemoryObjectStore(), errors: unknown[] = [], stop = new AbortController();
  // The wall clock starts one second before a full minute and advances normally.
  const offset = Date.parse("2026-03-02T10:14:59Z") - Date.now(), realNow = Date.now.bind(Date);
  const clock = mock.method(Date, "now", () => realNow() + offset);
  try {
    await store.create(cronJobs, cronJob("tick", "2026-03-02T10:14:30Z"));
    const running = new CronJobController(store, registry, { onError: (error) => errors.push(error) }).run(stop.signal);
    let created: KubernetesObject[] = [];
    const started = performance.now();
    while ((created = (await store.list(jobs, "default")).items).length === 0) {
      assert.ok(performance.now() - started < 3_000, "the run started late");
      await delay(20);
    }
    assert.equal(created[0]?.metadata.annotations?.["batch.kubernetes.io/cronjob-scheduled-timestamp"], "2026-03-02T10:15:00Z");
    stop.abort();
    await running;
    assert.deepEqual(errors, []);
  } finally { stop.abort(); clock.mock.restore(); await store.close(); }
});

test("schedules of deleted CronJobs are forgotten", async () => {
  const store = new MemoryObjectStore();
  try {
    const controller = new CronJobController(store, registry) as unknown as {
      scheduleCache: Map<string, unknown>;
      reconcile(cronJobResource: ResourceDefinition, jobResource: ResourceDefinition, namespace?: string): Promise<void>;
    };
    for (const name of ["kept", "deleted"]) await store.create(cronJobs, cronJob(name, new Date().toISOString()));
    await controller.reconcile(cronJobs, jobs, "default");
    assert.equal(controller.scheduleCache.size, 2);
    await store.delete(cronJobs, "default", "deleted");
    await controller.reconcile(cronJobs, jobs);
    assert.deepEqual([...controller.scheduleCache.keys()], ["default/kept-uid"]);
  } finally { await store.close(); }
});
