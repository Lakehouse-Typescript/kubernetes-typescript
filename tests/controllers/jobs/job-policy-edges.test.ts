import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { normalizeObject, ResourceRegistry } from "../../../src/api/resources.js";

const registry = new ResourceRegistry();
const jobs = registry.getByPlural("jobs", "batch", "v1")!;
const cronJobs = registry.getByPlural("cronjobs", "batch", "v1")!;
const template = { metadata: { labels: { app: "worker" } }, spec: { restartPolicy: "Never",
  initContainers: [{ name: "setup", image: "setup:1" }], containers: [{ name: "worker", image: "worker:1" }] } };

function job(spec: Record<string, unknown>) {
  return normalizeObject({ metadata: { name: "work" }, spec: { template, ...spec } }, jobs, "ns");
}

function fields(run: () => unknown): string[] {
  try { run(); } catch (error) {
    assert.ok(error instanceof ApiError);
    return (error.details.causes ?? []).map((cause) => cause.field ?? "");
  }
  assert.fail("expected a validation error");
}

test("Jobs validate external management and indexed failure limits", () => {
  assert.equal(job({ managedBy: "example.com/batch-controller" }).spec?.managedBy, "example.com/batch-controller");
  for (const managedBy of ["controller", "Bad.example/controller", "example.com/", "example.com/" + "x".repeat(64)]) {
    assert.ok(fields(() => job({ managedBy })).includes("spec.managedBy"), managedBy);
  }
  const invalid = fields(() => job({ completionMode: "Indexed", completions: 100_001, parallelism: 10_001,
    backoffLimitPerIndex: 1, maxFailedIndexes: 10_001 }));
  assert.ok(invalid.includes("spec.parallelism"));
  assert.ok(invalid.includes("spec.maxFailedIndexes"));
  assert.ok(fields(() => job({ maxFailedIndexes: 1 })).includes("spec.backoffLimitPerIndex"));
  assert.equal(job({ completionMode: "Indexed", completions: 100_001, parallelism: 10_000,
    backoffLimitPerIndex: 1, maxFailedIndexes: 10_000 }).kind, "Job");
});

test("Job failure rules validate ordering, selectors and condition limits", () => {
  const rules = [
    { action: "FailJob", onExitCodes: { containerName: "missing", operator: "In", values: [3, 0, 3, 2] } },
    { action: "Ignore", onPodConditions: Array.from({ length: 21 }, () => ({ type: "", status: "Maybe" })) },
  ];
  const invalid = fields(() => job({ podFailurePolicy: { rules } }));
  for (const field of ["spec.podFailurePolicy.rules[0].onExitCodes.values", "spec.podFailurePolicy.rules[0].onExitCodes.containerName",
    "spec.podFailurePolicy.rules[1].onPodConditions", "spec.podFailurePolicy.rules[1].onPodConditions[0].type",
    "spec.podFailurePolicy.rules[1].onPodConditions[0].status"]) assert.ok(invalid.includes(field), field);
  const valid = job({ completionMode: "Indexed", completions: 3, backoffLimitPerIndex: 1,
    podFailurePolicy: { rules: [{ action: "FailIndex", onExitCodes: { containerName: "setup", operator: "NotIn", values: [0, 2] } }] } });
  assert.equal(valid.kind, "Job");
});

test("CronJobs report nested policy fields and validate scheduling options", () => {
  const cron = (spec: Record<string, unknown>) => normalizeObject({ metadata: { name: "daily" }, spec: {
    schedule: "0 3 * * *", jobTemplate: { spec: { template } }, ...spec,
  } }, cronJobs, "ns");
  const invalid = fields(() => cron({ concurrencyPolicy: "Other", failedJobsHistoryLimit: -1,
    jobTemplate: { spec: { template, completionMode: "Indexed", completions: 2,
      successPolicy: { rules: [{ succeededIndexes: "1,0" }] } } } }));
  for (const field of ["spec.concurrencyPolicy", "spec.failedJobsHistoryLimit",
    "spec.jobTemplate.spec.successPolicy.rules[0].succeededIndexes"]) assert.ok(invalid.includes(field), field);
  for (const concurrencyPolicy of ["Allow", "Forbid", "Replace"]) assert.equal(cron({ concurrencyPolicy }).kind, "CronJob");
});
