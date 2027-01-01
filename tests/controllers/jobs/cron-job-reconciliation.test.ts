import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import test from "node:test";
import { ResourceRegistry, type ResourceDefinition } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { CronJobController } from "../../../src/cluster/cron-job-controller.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

function fixture() {
  const registry = new ResourceRegistry();
  const store = new class extends MemoryObjectStore {
    override create(resource: ResourceDefinition, object: KubernetesObject) {
      return super.create(resource, { ...object, metadata: { ...object.metadata, uid: object.metadata.uid ?? randomUUID() } });
    }
  }();
  const cronJobs = registry.getByPlural("cronjobs", "batch", "v1")!;
  const jobs = registry.getByPlural("jobs", "batch", "v1")!;
  const errors: unknown[] = [];
  const controller = new CronJobController(store, registry, { onError: (error) => errors.push(error) }) as unknown as {
    reconcile(cronJobs: ResourceDefinition, jobs: ResourceDefinition, namespace?: string): Promise<void>;
  };
  const create = (name: string, spec: Record<string, unknown> = {}, creationTimestamp = "2025-03-30T00:40:00Z") =>
    store.create(cronJobs, { apiVersion: "batch/v1", kind: "CronJob", metadata: {
      name, namespace: "default", uid: name + "-uid", creationTimestamp,
    }, spec: { schedule: "*/15 * * * *", timeZone: "Europe/Berlin", jobTemplate: {
      metadata: { labels: { app: name }, annotations: { source: "template" } },
      spec: { template: { spec: { restartPolicy: "Never", containers: [{ name: "app", image: "example" }] } } },
    }, ...spec } });
  const get = async (name: string) => {
    const value = await store.get(cronJobs, "default", name);
    assert.ok(value);
    return value;
  };
  const children = async () => (await store.list(jobs, "default")).items;
  const reconcile = () => controller.reconcile(cronJobs, jobs, "default");
  return { store, cronJobs, jobs, errors, create, get, children, reconcile };
}

test("CronJob creates the latest scheduled Job across a time zone change", async (context) => {
  const { create, get, children, reconcile, errors } = fixture();
  context.mock.method(Date, "now", () => Date.parse("2025-03-30T01:16:00Z"));
  await create("backup");
  await reconcile();
  const [job] = await children();
  assert.ok(job);
  assert.equal(job.metadata.annotations?.["batch.kubernetes.io/cronjob-scheduled-timestamp"], "2025-03-30T03:15:00+02:00");
  assert.equal(job.metadata.annotations?.source, "template");
  assert.equal(job.metadata.labels?.app, "backup");
  assert.equal(job.metadata.ownerReferences?.[0]?.uid, "backup-uid");
  assert.equal((await get("backup")).status?.lastScheduleTime, "2025-03-30T01:15:00.000Z");
  await reconcile();
  assert.equal((await children()).length, 1);
  await reconcile();
  assert.equal((await children()).length, 1);
  assert.deepEqual(errors, []);
});

test("CronJob catch-up selects the latest run after a long controller outage", async (context) => {
  const { create, children, reconcile, errors } = fixture();
  context.mock.method(Date, "now", () => Date.parse("2025-03-30T01:16:40Z"));
  await create("catch-up", { schedule: "* * * * *" }, "2020-01-01T00:00:00Z");
  await reconcile();

  const [job] = await children();
  assert.ok(job);
  assert.equal(job.metadata.annotations?.["batch.kubernetes.io/cronjob-scheduled-timestamp"], "2025-03-30T03:16:00+02:00");
  assert.deepEqual(errors, []);
});

test("CronJob concurrency policies retain or replace active Jobs", async (context) => {
  const { store, cronJobs, jobs, create, get, children, reconcile, errors } = fixture();
  let now = Date.parse("2025-03-30T01:01:00Z");
  context.mock.method(Date, "now", () => now);
  await create("work", { concurrencyPolicy: "Forbid" });
  await reconcile();
  const [first] = await children();
  assert.ok(first);
  now += 15 * 60_000;
  await reconcile();
  assert.equal((await children()).length, 1);
  await store.update(jobs, { ...first, status: { conditions: [{ type: "Complete", status: "True", lastTransitionTime: "2025-03-30T01:10:00Z" }] } }, first.metadata.resourceVersion);
  await reconcile();
  assert.equal((await children()).length, 2);
  assert.equal((await get("work")).status?.lastSuccessfulTime, "2025-03-30T01:10:00.000Z");
  const cron = await get("work");
  await store.update(cronJobs, { ...cron, spec: { ...cron.spec, concurrencyPolicy: "Replace" } }, cron.metadata.resourceVersion);
  now += 15 * 60_000;
  await reconcile();
  const remaining = await children();
  assert.equal(remaining.length, 2);
  assert.ok(remaining.some((job) => job.metadata.uid === first.metadata.uid));
  assert.equal(remaining.filter((job) => job.status === undefined).length, 1);
  assert.deepEqual(errors, []);
});

test("CronJob prunes terminal history and preserves unrelated Jobs", async () => {
  const { store, jobs, create, get, children, reconcile, errors } = fixture();
  await create("archive", { suspend: true, successfulJobsHistoryLimit: 1, failedJobsHistoryLimit: 0 });
  for (const [name, type, day] of [["old", "Complete", 1], ["new", "Complete", 2], ["failed", "Failed", 3], ["running", "", 4], ["foreign", "Complete", 5]] as const) {
    await store.create(jobs, { apiVersion: "batch/v1", kind: "Job", metadata: { name, namespace: "default",
      uid: name, creationTimestamp: `2025-03-0${day}T00:00:00Z`, ownerReferences: [{ apiVersion: "batch/v1", kind: "CronJob",
        name: "archive", uid: name === "foreign" ? "another-uid" : "archive-uid", controller: true }] },
      ...(type === "" ? {} : { status: { startTime: `2025-03-0${day}T00:00:00Z`,
        conditions: [{ type, status: "True", lastTransitionTime: `2025-03-0${day}T01:00:00Z` }] } }) });
  }
  await reconcile();
  assert.deepEqual((await children()).map((job) => job.metadata.name).sort(), ["foreign", "new", "running"]);
  assert.equal((await get("archive")).status?.lastSuccessfulTime, "2025-03-02T01:00:00.000Z");
  assert.deepEqual(errors, []);
});

test("CronJob history removes Jobs by start time, then name, keeping Jobs without a start time", async () => {
  const { store, cronJobs, jobs, create, get, children, reconcile } = fixture();
  await create("archive", { suspend: true, successfulJobsHistoryLimit: 4 });
  // Upstream byJobStartTime: earliest status.startTime first, ties by name, Jobs without a start time last.
  for (const [name, startTime] of [["b-unstarted", undefined], ["tie-b", "2025-03-01T00:00:00Z"], ["later", "2025-03-02T00:00:00Z"],
    ["a-unstarted", undefined], ["earlier", "2025-03-01T00:00:00Z"]] as const) {
    await store.create(jobs, { apiVersion: "batch/v1", kind: "Job", metadata: { name, namespace: "default",
      uid: name, creationTimestamp: "2025-03-03T00:00:00Z", ownerReferences: [{ apiVersion: "batch/v1", kind: "CronJob",
        name: "archive", uid: "archive-uid", controller: true }] },
      status: { ...(startTime === undefined ? {} : { startTime }),
        conditions: [{ type: "Complete", status: "True", lastTransitionTime: "2025-03-04T00:00:00Z" }] } });
  }
  await reconcile();
  assert.deepEqual((await children()).map((job) => job.metadata.name).sort(), ["a-unstarted", "b-unstarted", "later", "tie-b"]);
  const cron = await get("archive");
  await store.update(cronJobs, { ...cron, spec: { ...cron.spec, successfulJobsHistoryLimit: 1 } }, cron.metadata.resourceVersion);
  await reconcile();
  assert.deepEqual((await children()).map((job) => job.metadata.name), ["b-unstarted"]);
});

test("CronJob runs @every schedules from creation and catches up past 100 missed runs", async (context) => {
  const { create, get, children, reconcile, errors } = fixture();
  let now = Date.parse("2025-03-30T01:00:00Z");
  context.mock.method(Date, "now", () => now);
  await create("steady", { schedule: "@every 7m" }, "2025-03-30T00:40:00Z");
  await create("behind", { schedule: "@every 1m30s" }, "2025-03-29T00:00:00Z");
  await reconcile();
  assert.deepEqual(errors, []);
  assert.equal((await get("steady")).status?.lastScheduleTime, "2025-03-30T00:54:00.000Z");
  // Upstream still starts the most recent run when more than 100 were missed: 1,000 intervals of 90s after creation.
  assert.equal((await get("behind")).status?.lastScheduleTime, "2025-03-30T01:00:00.000Z");
  assert.equal((await children()).length, 2);
  now = Date.parse("2025-03-30T01:01:00Z");
  await reconcile();
  assert.equal((await get("steady")).status?.lastScheduleTime, "2025-03-30T01:01:00.000Z");
});

test("CronJob scheduled-timestamp annotations use UTC when no time zone is set and Z for a zero offset", async (context) => {
  const { create, children, reconcile, errors } = fixture();
  context.mock.method(Date, "now", () => Date.parse("2025-03-30T01:16:40Z"));
  await create("unset", { timeZone: undefined });
  await create("london", { timeZone: "Europe/London" });
  await create("abidjan", { timeZone: "Africa/Abidjan" });
  await reconcile();
  assert.deepEqual(errors, []);
  const annotations = Object.fromEntries((await children()).map((job) =>
    [job.metadata.name!.split("-")[0], job.metadata.annotations?.["batch.kubernetes.io/cronjob-scheduled-timestamp"]]));
  assert.match(annotations.unset ?? "", /^2025-03-30T01:15:00Z$/);
  // London is still on GMT until 01:00Z on 2025-03-30, then BST; 01:15Z is 02:15+01:00.
  assert.equal(annotations.london, "2025-03-30T02:15:00+01:00");
  assert.equal(annotations.abidjan, "2025-03-30T01:15:00Z");
});

test("CronJob honors deadlines, reports invalid schedules and handles name collisions", async (context) => {
  const { store, jobs, create, get, children, reconcile, errors } = fixture();
  context.mock.method(Date, "now", () => Date.parse("2025-03-30T01:16:40Z"));
  await create("late", { startingDeadlineSeconds: 10 });
  await create("invalid", { timeZone: "Invalid/Zone" });
  await create("collision");
  const minute = Math.floor(Date.parse("2025-03-30T01:15:00Z") / 60_000);
  await store.create(jobs, { apiVersion: "batch/v1", kind: "Job", metadata: { name: `collision-${minute}`, namespace: "default", uid: "foreign" } });
  await reconcile();
  assert.equal((await children()).length, 1);
  assert.equal((await get("late")).status?.lastScheduleTime, undefined);
  assert.equal((await get("collision")).status?.lastScheduleTime, undefined);
  assert.equal(errors.length, 1);
  assert.match(String(errors[0]), /invalid time zone/);
});

test("CronJob reports malformed templates, schedules, and concurrency policies independently", async () => {
  const { create, reconcile, errors } = fixture();
  await create("template", { jobTemplate: {} });
  await create("schedule", { schedule: "not a cron schedule" });
  await create("policy", { concurrencyPolicy: "Never" });

  await reconcile();

  assert.equal(errors.length, 3);
  const messages = errors.map(String);
  assert.ok(messages.some((message) => /Job template/.test(message)));
  assert.ok(messages.some((message) => /cron|schedule/i.test(message)));
  assert.ok(messages.some((message) => /concurrencyPolicy/.test(message)));
});

test("CronJob keeps a matching scheduled Job and formats UTC timestamps", async (context) => {
  const { store, jobs, create, get, children, reconcile, errors } = fixture();
  context.mock.method(Date, "now", () => Date.parse("2025-03-30T01:01:00Z"));
  await create("existing", { timeZone: "UTC" }, "2025-03-30T00:40:00Z");
  const scheduledMinute = Math.floor(Date.parse("2025-03-30T01:00:00Z") / 60_000);
  await store.create(jobs, { apiVersion: "batch/v1", kind: "Job", metadata: {
    name: `existing-${scheduledMinute}`, namespace: "default", uid: "existing-job-uid",
    ownerReferences: [{ apiVersion: "batch/v1", kind: "CronJob", name: "existing", uid: "existing-uid", controller: true }],
  } });

  await reconcile();

  assert.equal((await children()).length, 1);
  assert.equal((await get("existing")).status?.lastScheduleTime, "2025-03-30T01:00:00.000Z");
  assert.deepEqual(errors, []);
});

test("CronJob uses safe defaults for malformed template metadata and missing terminal timestamps", async (context) => {
  const { store, jobs, create, children, reconcile, errors } = fixture();
  context.mock.method(Date, "now", () => Date.parse("2025-03-30T01:16:00Z"));
  await create("labels", { jobTemplate: {
    metadata: { labels: [], annotations: "invalid" },
    spec: { template: { spec: { restartPolicy: "Never", containers: [{ name: "app", image: "example" }] } } },
  } }, "2025-03-30T00:40:00Z");
  await create("archive", { suspend: true, successfulJobsHistoryLimit: 1 });
  for (const name of ["first", "second"]) {
    await store.create(jobs, { apiVersion: "batch/v1", kind: "Job", metadata: {
      name, namespace: "default", uid: name,
      ownerReferences: [{ apiVersion: "batch/v1", kind: "CronJob", name: "archive", uid: "archive-uid", controller: true }],
    }, status: { conditions: [{ type: "Complete", status: "True" }] } });
  }

  await reconcile();

  const created = (await children()).find((job) => job.metadata.name?.startsWith("labels-"));
  assert.ok(created);
  assert.deepEqual(created.metadata.labels, {});
  assert.equal(typeof created.metadata.annotations?.["batch.kubernetes.io/cronjob-scheduled-timestamp"], "string");
  assert.equal((await store.list(jobs, "default")).items.filter((job) => job.metadata.name === "first" || job.metadata.name === "second").length, 1);
  assert.deepEqual(errors, []);
});

test("CronJob returns cleanly when its API resources are unavailable", async () => {
  const registry = new ResourceRegistry();
  registry.getByPlural = () => undefined;
  await new CronJobController(new MemoryObjectStore(), registry).run(new AbortController().signal);
});

test("CronJob controller watches both resources and stops on cancellation", async () => {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const controller = new CronJobController(store, registry, { onError: () => undefined, resyncIntervalMs: 5 });
  const abort = new AbortController();
  const running = controller.run(abort.signal);
  setTimeout(() => abort.abort(), 15);
  await running;
  await store.close();
});

test("CronJob caches a schedule that has no matching calendar date", async (context) => {
  const { create, reconcile, children, errors } = fixture();
  context.mock.method(Date, "now", () => Date.parse("2025-03-30T01:16:00Z"));
  await create("impossible-date", { schedule: "0 0 30 2 *", timeZone: "UTC" });

  await reconcile();
  await reconcile();

  assert.deepEqual(await children(), []);
  assert.deepEqual(errors, []);
});

test("CronJob removes its deletion finalizer and leaves other finalizers in place", async () => {
  const { store, cronJobs, jobs, reconcile, errors } = fixture();
  const controllerFinalizer = "batch.kubernetes.io/cronjob-controller-cleanup";
  await store.create(cronJobs, { apiVersion: "batch/v1", kind: "CronJob", metadata: {
    name: "delete-me", namespace: "default", uid: "delete-me-uid", deletionTimestamp: "2025-03-30T01:00:00Z",
    finalizers: [controllerFinalizer],
  }, spec: { schedule: "* * * * *", jobTemplate: { spec: { template: { spec: { containers: [{ name: "task", image: "example" }] } } } } } });
  await store.create(cronJobs, { apiVersion: "batch/v1", kind: "CronJob", metadata: {
    name: "held", namespace: "default", uid: "held-uid", deletionTimestamp: "2025-03-30T01:00:00Z",
    finalizers: [controllerFinalizer, "example.test/hold"],
  }, spec: { schedule: "* * * * *", jobTemplate: { spec: { template: { spec: { containers: [{ name: "task", image: "example" }] } } } } } });

  await reconcile();

  assert.equal(await store.get(cronJobs, "default", "delete-me"), undefined);
  const held = await store.get(cronJobs, "default", "held");
  assert.deepEqual(held?.metadata.finalizers, ["example.test/hold"]);
  assert.equal((await store.list(jobs, "default")).items.length, 0);
  assert.deepEqual(errors, []);
});

test("CronJob history pruning marks finalized Jobs for deletion and waits for their finalizers", async () => {
  const { store, jobs, create, reconcile, errors } = fixture();
  await create("archive", { suspend: true, successfulJobsHistoryLimit: 0 });
  await store.create(jobs, { apiVersion: "batch/v1", kind: "Job", metadata: {
    name: "finished", namespace: "default", uid: "finished-uid", creationTimestamp: "2025-03-01T00:00:00Z",
    finalizers: ["example.test/hold"], ownerReferences: [{ apiVersion: "batch/v1", kind: "CronJob", name: "archive", uid: "archive-uid", controller: true }],
  }, status: { conditions: [{ type: "Complete", status: "True", lastTransitionTime: "2025-03-01T01:00:00Z" }] } });

  await reconcile();
  const deleting = await store.get(jobs, "default", "finished");
  assert.ok(deleting?.metadata.deletionTimestamp);
  assert.deepEqual(deleting?.metadata.finalizers, ["example.test/hold"]);
  assert.equal(deleting?.metadata.deletionGracePeriodSeconds, 0);

  await reconcile();
  const stillDeleting = await store.get(jobs, "default", "finished");
  assert.equal(stillDeleting?.metadata.deletionTimestamp, deleting?.metadata.deletionTimestamp);
  assert.deepEqual(errors, []);
});

test("CronJob ownership indexes preserve namespace, kind and name checks", async () => {
  const { store, jobs, create, get, reconcile, errors } = fixture();
  try {
    for (const name of ["a", "b", "c", "d"]) {
      await create(name, { suspend: true });
      await store.create(jobs, { apiVersion: "batch/v1", kind: "Job", metadata: { namespace: "default", name: `${name}-job`,
        ownerReferences: [{ apiVersion: "batch/v1", kind: "CronJob", name, uid: `${name}-uid`, controller: true }] },
      status: { completionTime: "2025-01-01T00:00:00Z", conditions: [{ type: "Complete", status: "True" }] } });
    }
    const extras: Array<[string, string, string]> = [["default", "CronJob", "other"], ["default", "Job", "a"], ["other", "CronJob", "a"]];
    for (const [namespace, kind, name] of extras) {
      await store.create(jobs, { apiVersion: "batch/v1", kind: "Job", metadata: { namespace, name: `extra-${kind}-${name}`,
        ownerReferences: [{ apiVersion: "batch/v1", kind, name, uid: "a-uid", controller: true }] },
      status: { completionTime: "2026-01-01T00:00:00Z", conditions: [{ type: "Complete", status: "True" }] } });
    }
    await reconcile();
    assert.deepEqual(errors, []);
    for (const name of ["a", "b", "c", "d"]) assert.equal((await get(name)).status?.lastSuccessfulTime, "2025-01-01T00:00:00.000Z");
  } finally { await store.close(); }
});

test("zero successful history still records the latest completion", async () => {
  const { store, jobs, create, get, children, reconcile, errors } = fixture();
  await create("archive", { suspend: true, successfulJobsHistoryLimit: 0 });
  const completionTime = "2025-03-30T01:00:00.000Z";
  await store.create(jobs, { apiVersion: "batch/v1", kind: "Job",
    metadata: { name: "done", namespace: "default", ownerReferences: [
      { apiVersion: "batch/v1", kind: "CronJob", name: "archive", uid: "archive-uid", controller: true },
    ] }, status: { completionTime, conditions: [{ type: "Complete", status: "True", lastTransitionTime: completionTime }] } });
  await reconcile();
  await reconcile();
  assert.deepEqual(errors, []);
  assert.deepEqual(await children(), []);
  assert.equal((await get("archive")).status?.lastSuccessfulTime, completionTime);
});
