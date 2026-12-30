import assert from "node:assert/strict";
import test from "node:test";
import { records } from "../../../src/api/json.js";
import { ResourceRegistry, type ResourceDefinition } from "../../../src/api/resources.js";
import { JobController } from "../../../src/cluster/job-controller.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

type Value = Record<string, unknown>;
const tracking = "batch.kubernetes.io/job-tracking";
const indexLabel = "batch.kubernetes.io/job-completion-index";

async function fixture(spec: Value = {}, status: Value = {}) {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const jobs = registry.getByPlural("jobs", "batch", "v1")!, pods = registry.getByPlural("pods")!;
  const errors: unknown[] = [];
  const controller = new JobController(store, registry, { onError: (error) => errors.push(error) }) as unknown as {
    reconcile(jobs: ResourceDefinition, pods: ResourceDefinition, namespace?: string): Promise<void>;
    backoffs: Map<string, { namespace: string; failures: number; lastFailure?: number; seen: Set<string> }>;
  };
  await store.create(jobs, { apiVersion: "batch/v1", kind: "Job", metadata: {
    name: "work", namespace: "ns", uid: "job-uid", generation: 1,
  }, spec: { manualSelector: true, selector: { matchLabels: { app: "work" } },
    template: { metadata: { labels: { app: "work" } }, spec: { restartPolicy: "Never",
      containers: [{ name: "work", image: "example" }] } }, ...spec }, status });
  const pod = (name: string, phase: string, extra: Value = {}, index?: number) => store.create(pods, {
    apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "ns", uid: name + "-uid", labels: {
      app: "work", ...(index === undefined ? {} : { [indexLabel]: String(index) }),
    }, finalizers: [tracking], ownerReferences: [{ apiVersion: "batch/v1", kind: "Job", name: "work", uid: "job-uid", controller: true }] },
    spec: { containers: [{ name: "work", image: "example" }] }, status: { phase, ...extra },
  });
  const sync = async () => { await controller.reconcile(jobs, pods); assert.deepEqual(errors, []); };
  const job = () => store.get(jobs, "ns", "work");
  return { store, jobs, pods, pod, sync, job, backoff: () => controller.backoffs.get("job-uid") };
}

test("Jobs report deadlines, restart limits and failed indexes", async (context) => {
  const past = new Date(Date.now() - 120_000).toISOString();
  const cases: Array<{ name: string; spec: Value; status: Value; reason: string; running?: boolean }> = [
    { name: "deadline", spec: { activeDeadlineSeconds: 30 }, status: { startTime: past }, reason: "DeadlineExceeded" },
    { name: "restarts", spec: { backoffLimit: 2, template: { spec: { restartPolicy: "OnFailure", containers: [{ name: "work", image: "example" }] } } },
      status: { startTime: past }, reason: "BackoffLimitExceeded", running: true },
    { name: "failed attempts", spec: { backoffLimit: 1 }, status: { failed: 2, startTime: past }, reason: "BackoffLimitExceeded" },
    { name: "maximum failed indexes", spec: { completionMode: "Indexed", completions: 3, maxFailedIndexes: 1 },
      status: { failedIndexes: "0-1", startTime: past }, reason: "MaxFailedIndexesExceeded" },
    { name: "all indexes accounted", spec: { completionMode: "Indexed", completions: 2 },
      status: { completedIndexes: "0", failedIndexes: "1", startTime: past }, reason: "FailedIndexes" },
  ];
  for (const entry of cases) await context.test(entry.name, async () => {
    const f = await fixture(entry.spec, entry.status);
    try {
      if (entry.running) await f.pod("running", "Running", { containerStatuses: [{ name: "work", restartCount: 1 }],
        initContainerStatuses: [{ name: "init", restartCount: 1 }] });
      await f.sync();
      const conditions = records((await f.job())?.status?.conditions);
      assert.equal(conditions.find((condition) => condition.type === "FailureTarget")?.reason, entry.reason);
      assert.equal(conditions.find((condition) => condition.type === "Failed")?.status, "True");
      if (entry.running) assert.equal(await f.store.get(f.pods, "ns", "running"), undefined);
    } finally { await f.store.close(); }
  });
});

test("Job retry timing uses container, sidecar, readiness, deletion and creation timestamps", async (context) => {
  const cases: Array<{ name: string; status: Value; metadata?: Value; spec?: Value; expected: string }> = [
    { name: "latest container completion", status: { containerStatuses: [
      { state: { terminated: { finishedAt: "2025-04-01T10:00:00.000Z" } } },
      { state: { terminated: { finishedAt: "2025-04-01T10:00:02.000Z" } } },
    ] }, expected: "2025-04-01T10:00:02.000Z" },
    { name: "restartable init completion", status: { initContainerStatuses: [
      { name: "sidecar", state: { terminated: { finishedAt: "2025-04-01T10:01:00.000Z" } } },
    ] }, spec: { initContainers: [{ name: "sidecar", restartPolicy: "Always" }] },
    expected: "2025-04-01T10:01:00.000Z" },
    { name: "readiness timestamp follows a malformed container timestamp", status: {
      containerStatuses: [{ state: { terminated: { finishedAt: "invalid" } } }],
      conditions: [{ type: "Ready", status: "False", lastTransitionTime: "2025-04-01T10:02:00.000Z" }],
    }, expected: "2025-04-01T10:02:00.000Z" },
    { name: "non-restartable init completion falls back to deletion time", status: { initContainerStatuses: [
      { name: "setup", state: { terminated: { finishedAt: "2025-04-01T10:03:00.000Z" } } },
    ] }, spec: { initContainers: [{ name: "setup", restartPolicy: "Never" }] },
    metadata: { deletionTimestamp: "2025-04-01T10:04:00.000Z", deletionGracePeriodSeconds: 5 },
    expected: "2025-04-01T10:03:55.000Z" },
    { name: "deletion time defaults to zero grace", status: {},
      metadata: { deletionTimestamp: "2025-04-01T10:04:00.000Z" }, expected: "2025-04-01T10:04:00.000Z" },
    { name: "invalid deletion time falls back to creation time", status: {},
      metadata: { deletionTimestamp: "invalid", creationTimestamp: "2025-04-01T10:04:30.000Z" },
      expected: "2025-04-01T10:04:30.000Z" },
    { name: "creation time is the final fallback", status: {},
      metadata: { creationTimestamp: "2025-04-01T10:05:00.000Z" }, expected: "2025-04-01T10:05:00.000Z" },
  ];

  for (const scenario of cases) await context.test(scenario.name, async () => {
    const f = await fixture({ backoffLimit: 10 });
    try {
      const failed = await f.pod("failed", "Failed", scenario.status);
      if (scenario.metadata !== undefined || scenario.spec !== undefined) {
        await f.store.update(f.pods, {
          ...failed,
          metadata: { ...failed.metadata, ...scenario.metadata },
          spec: { ...failed.spec, ...scenario.spec },
        }, failed.metadata.resourceVersion);
      }

      await f.sync();

      assert.equal(f.backoff()?.lastFailure, Date.parse(scenario.expected));
    } finally { await f.store.close(); }
  });
});

test("Job retry backoff ignores failures completed before the latest success", async () => {
  const f = await fixture({ backoffLimit: 10 });
  try {
    await f.pod("failed-first", "Failed", { containerStatuses: [
      { state: { terminated: { finishedAt: "2025-04-01T10:00:00.000Z" } } },
    ] });
    await f.pod("success-later", "Succeeded", { containerStatuses: [
      { state: { terminated: { finishedAt: "2025-04-01T10:00:01.000Z" } } },
    ] });
    await f.sync();
    assert.equal(f.backoff()?.failures, 0);
    assert.equal(f.backoff()?.lastFailure, undefined);
  } finally { await f.store.close(); }
});

test("Indexed Jobs retain failed Pods while their per-index retry is delayed", async () => {
  const f = await fixture({ completionMode: "Indexed", completions: 1, parallelism: 0, backoffLimitPerIndex: 2 });
  try {
    await f.pod("failed-index", "Failed", {}, 0);
    await f.sync();
    const failed = await f.store.get(f.pods, "ns", "failed-index");
    assert.ok(failed?.metadata.finalizers?.includes(tracking));
  } finally { await f.store.close(); }
});

test("Jobs suspend, resume and fold terminated Pod counts once", async () => {
  const f = await fixture({ parallelism: 1, completions: 2 }, { startTime: "2020-01-01T00:00:00Z" });
  try {
    await f.pod("running", "Running");
    let job = (await f.job())!;
    await f.store.update(f.jobs, { ...job, spec: { ...job.spec, suspend: true } });
    await f.sync();
    job = (await f.job())!;
    assert.equal(job.status?.startTime, undefined);
    assert.equal(records(job.status?.conditions).find((condition) => condition.type === "Suspended")?.status, "True");
    assert.equal(await f.store.get(f.pods, "ns", "running"), undefined);
    await f.store.update(f.jobs, { ...job, spec: { ...job.spec, suspend: false } });
    await f.sync();
    job = (await f.job())!;
    assert.ok(job.status?.startTime);
    assert.equal(records(job.status?.conditions).find((condition) => condition.type === "Suspended")?.status, "False");
    const created = (await f.store.list(f.pods, "ns")).items[0]!;
    assert.ok(created);
    await f.store.update(f.pods, { ...created, metadata: { ...created.metadata, uid: "completed-uid" }, status: { phase: "Succeeded" } });
    await f.sync();
    assert.equal((await f.job())?.status?.succeeded, 1);
    assert.equal((await f.store.get(f.pods, "ns", created.metadata.name!))?.metadata.finalizers, undefined);
    await f.sync();
    assert.equal((await f.job())?.status?.succeeded, 1);
  } finally { await f.store.close(); }
});

test("Finished Jobs expire using their terminal condition time", async () => {
  const past = new Date(Date.now() - 120_000).toISOString();
  const f = await fixture({ ttlSecondsAfterFinished: 60 }, { conditions: [
    { type: "Failed", status: "True", reason: "BackoffLimitExceeded", message: "failed", lastTransitionTime: past },
  ] });
  try {
    await f.sync();
    const expired = await f.job();
    assert.ok(expired?.metadata.deletionTimestamp);
    assert.deepEqual(expired.metadata.finalizers, ["foregroundDeletion"]);
  } finally { await f.store.close(); }
});

test("Job terminal and target conditions fill missing reasons and messages", async (context) => {
  const cases: Array<{ type: string; terminal: "Complete" | "Failed"; reason: string; message: string }> = [
    { type: "Complete", terminal: "Complete", reason: "CompletionsReached", message: "Job completed successfully" },
    { type: "Failed", terminal: "Failed", reason: "JobFailed", message: "Job failed" },
    { type: "SuccessCriteriaMet", terminal: "Complete", reason: "CompletionsReached", message: "Job completed successfully" },
  ];
  for (const scenario of cases) await context.test(scenario.type, async () => {
    const f = await fixture({}, { conditions: [{ type: scenario.type, status: "True" }] });
    try {
      await f.sync();
      const status = (await f.job())?.status;
      const terminal = records(status?.conditions).find((condition) => condition.type === scenario.terminal);
      assert.equal(terminal?.reason, scenario.reason);
      assert.equal(terminal?.message, scenario.message);
      if (scenario.type === "SuccessCriteriaMet") {
        const target = records(status?.conditions).find((condition) => condition.type === scenario.type);
        assert.equal(target?.message, "Job reached its success policy");
      }
    } finally { await f.store.close(); }
  });
});

test("Job completion replaces a prior false Complete condition", async () => {
  const f = await fixture({ completions: 1 }, { conditions: [
    { type: "Complete", status: "False", reason: "PreviouslyIncomplete", message: "waiting" },
  ] });
  try {
    await f.pod("done", "Succeeded");
    await f.sync();
    const completed = records((await f.job())?.status?.conditions).find((condition) => condition.type === "Complete");
    assert.equal(completed?.status, "True");
    assert.equal(completed?.reason, "CompletionsReached");
  } finally { await f.store.close(); }
});

test("Job selectors evaluate all supported match expressions", async () => {
  const f = await fixture({ selector: { matchLabels: { app: "work" }, matchExpressions: [
    { key: "app", operator: "In", values: ["work"] },
    { key: "zone", operator: "NotIn", values: ["west"] },
    { key: "app", operator: "Exists" },
    { key: "zone", operator: "DoesNotExist" },
  ] } });
  try {
    await f.pod("existing", "Running");
    await f.sync();
    assert.equal((await f.store.list(f.pods, "ns")).items.length, 1);
  } finally { await f.store.close(); }
});
