import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { normalizeObject, ResourceRegistry } from "../../../src/api/resources.js";

const registry = new ResourceRegistry();
const jobs = registry.getByPlural("jobs", "batch", "v1")!;
const cronJobs = registry.getByPlural("cronjobs", "batch", "v1")!;
const template = { metadata: { labels: { app: "worker" } }, spec: { restartPolicy: "Never",
  initContainers: [{ name: "setup", image: "setup:1" }], containers: [{ name: "worker", image: "worker:1" }] } };

function job(spec: Record<string, unknown>, validateSchema = true) {
  return normalizeObject({ metadata: { name: "work" }, spec: { template, ...spec } }, jobs, "ns", { validateSchema });
}

function fields(run: () => unknown): string[] {
  try { run(); } catch (error) {
    assert.ok(error instanceof ApiError);
    return (error.details.causes ?? []).map((cause) => cause.field ?? "");
  }
  assert.fail("expected a validation error");
}

test("Indexed Job success policies validate ranges and required counts", () => {
  const base = { completionMode: "Indexed", completions: 8 };
  assert.equal(job({ ...base, successPolicy: { rules: [{ succeededIndexes: "0-2,4,6-7", succeededCount: 4 }] } }).kind, "Job");
  for (const indexes of ["0-2,2-4", "3-1", "0,8", "0,,2", "a"]) {
    const result = fields(() => job({ ...base, successPolicy: { rules: [{ succeededIndexes: indexes }] } }));
    assert.ok(result.includes("spec.successPolicy.rules[0].succeededIndexes"), indexes);
  }
  assert.ok(fields(() => job({ ...base, successPolicy: { rules: [] } })).includes("spec.successPolicy.rules"));
  assert.ok(fields(() => job({ ...base, successPolicy: { rules: [{}] } })).includes("spec.successPolicy.rules[0]"));
  assert.ok(fields(() => job({ ...base, successPolicy: { rules: [{ succeededIndexes: "0-1", succeededCount: 3 }] } }))
    .includes("spec.successPolicy.rules[0].succeededCount"));
  assert.ok(fields(() => job({ successPolicy: { rules: [{ succeededCount: 1 }] } })).includes("spec.successPolicy"));
});

test("Job failure policies validate exit codes, container names and conditions", () => {
  const policy = (rules: unknown[]) => ({ podFailurePolicy: { rules } });
  assert.equal(job(policy([{ action: "Ignore", onExitCodes: { containerName: "setup", operator: "NotIn", values: [0, 1] } },
    { action: "FailJob", onPodConditions: [{ type: "DisruptionTarget", status: "True" }] }])).kind, "Job");
  const result = fields(() => job({ ...policy([
    { action: "FailIndex", onExitCodes: { containerName: "missing", operator: "In", values: [3, 0, 3] } },
    { action: "Count", onExitCodes: { operator: "NotIn", values: [1] }, onPodConditions: [{ type: "Ready", status: "Maybe" }] },
    { action: "Ignore" },
  ]), podReplacementPolicy: "TerminatingOrFailed" }));
  for (const field of ["spec.backoffLimitPerIndex", "spec.podFailurePolicy.rules[0].onExitCodes.containerName",
    "spec.podFailurePolicy.rules[0].onExitCodes.values", "spec.podFailurePolicy.rules[1]",
    "spec.podFailurePolicy.rules[1].onPodConditions[0].status", "spec.podFailurePolicy.rules[2]", "spec.podReplacementPolicy"])
    assert.ok(result.includes(field), field);
});

test("Job failure policy validation covers missing, malformed, and oversized rules", () => {
  assert.ok(fields(() => job({ podFailurePolicy: {} }, false)).includes("spec.podFailurePolicy.rules"));
  const validRule = { action: "Count", onPodConditions: [{ type: "Ready", status: "Unknown" }] };
  assert.ok(fields(() => job({ podFailurePolicy: { rules: Array.from({ length: 21 }, () => validRule) } }, false))
    .includes("spec.podFailurePolicy.rules"));

  const oversizedCodes = Array.from({ length: 256 }, (_, index) => index + 1);
  const conditions = [null, { type: "", status: "Maybe" },
    ...Array.from({ length: 20 }, (_, index) => ({ type: `Condition${index}`, status: "True" }))];
  const result = fields(() => job({ backoffLimitPerIndex: 2, podReplacementPolicy: "TerminatingOrFailed",
    podFailurePolicy: { rules: [
      null,
      { action: "Unknown", onExitCodes: { operator: "Other", values: "invalid", containerName: "missing" } },
      { action: "FailIndex", onExitCodes: { operator: "In", values: [0, 3, 3, 1, "bad"], containerName: 42 } },
      { action: "Ignore", onExitCodes: { operator: "NotIn", values: oversizedCodes } },
      { action: "Count", onPodConditions: conditions },
    ] },
    template: { metadata: { labels: { app: "worker" } }, spec: {
      restartPolicy: "Never", containers: [{ name: "worker", image: "worker:1" }],
    } },
  }, false));
  for (const field of ["spec.podFailurePolicy.rules[0].action", "spec.podFailurePolicy.rules[1].action",
    "spec.podFailurePolicy.rules[1].onExitCodes.operator", "spec.podFailurePolicy.rules[1].onExitCodes.values",
    "spec.podFailurePolicy.rules[1].onExitCodes.containerName", "spec.podFailurePolicy.rules[2].onExitCodes.values",
    "spec.podFailurePolicy.rules[3].onExitCodes.values", "spec.podFailurePolicy.rules[4].onPodConditions",
    "spec.podFailurePolicy.rules[4].onPodConditions[0].type",
    "spec.podReplacementPolicy"]) assert.ok(result.includes(field), field);

  const malformedContainer = fields(() => job({ podFailurePolicy: { rules: [{ action: "FailJob",
    onExitCodes: { operator: "In", values: [1], containerName: "worker" },
  }] }, template: { metadata: { labels: { app: "worker" } }, spec: {
    restartPolicy: "Never", containers: [{ name: "other", image: "worker:1" }],
  } } }, false));
  assert.ok(malformedContainer.includes("spec.podFailurePolicy.rules[0].onExitCodes.containerName"));
});

test("Indexed Job limits and CronJob templates report their own fields", () => {
  const result = fields(() => job({ completionMode: "Indexed", completions: 100_001, parallelism: 100_001,
    backoffLimitPerIndex: 2, maxFailedIndexes: 10_001 }));
  for (const field of ["spec.parallelism", "spec.maxFailedIndexes"]) assert.ok(result.includes(field), field);
  const missing = fields(() => job({ completionMode: "Indexed", completions: 100_001, backoffLimitPerIndex: 2 }));
  assert.ok(missing.includes("spec.maxFailedIndexes"));
  const cron = (spec: Record<string, unknown>) => normalizeObject({ metadata: { name: "daily" }, spec: {
    schedule: "0 3 * * *", timeZone: "Europe/Berlin", jobTemplate: { spec: { template } }, ...spec,
  } }, cronJobs, "ns");
  assert.equal(cron({}).kind, "CronJob");
  const invalid = fields(() => cron({ schedule: "61 * * * *", timeZone: "Invalid/Zone", startingDeadlineSeconds: -1,
    successfulJobsHistoryLimit: -1, jobTemplate: { spec: { template, completionMode: "Indexed", parallelism: 100_001 } } }));
  for (const field of ["spec.schedule", "spec.timeZone", "spec.startingDeadlineSeconds", "spec.successfulJobsHistoryLimit",
    "spec.jobTemplate.spec.parallelism"]) assert.ok(invalid.includes(field), field);
});
