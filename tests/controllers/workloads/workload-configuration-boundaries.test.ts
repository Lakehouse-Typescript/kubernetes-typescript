import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { validateWorkloadConfiguration } from "../../../src/api/workload-validation.js";
import type { KubernetesObject, StatusCause } from "../../../src/api/types.js";

function workload(kind: string, spec: Record<string, unknown>): KubernetesObject {
  return { apiVersion: "scheduling.k8s.io/v1alpha3", kind, metadata: { name: "batch" }, spec };
}

function issuesFor(object: KubernetesObject): StatusCause[] {
  try {
    validateWorkloadConfiguration(object);
  } catch (error) {
    assert.ok(error instanceof ApiError);
    return error.details.causes ?? [];
  }
  return [];
}

function fieldsFor(object: KubernetesObject): string[] {
  return issuesFor(object).map((cause) => cause.field ?? "");
}

test("PodGroup and CompositePodGroup enforce policy and reference boundaries", () => {
  assert.deepEqual(fieldsFor(workload("Deployment", {})), []);
  assert.deepEqual(fieldsFor(workload("PodGroup", { schedulingPolicy: { basic: {} } })), []);
  assert.ok(fieldsFor(workload("PodGroup", {})).includes("spec.schedulingPolicy"));

  const malformedSpec = workload("PodGroup", {}) as unknown as { spec: unknown };
  malformedSpec.spec = null;
  assert.ok(fieldsFor(malformedSpec as KubernetesObject).includes("spec.schedulingPolicy"));

  const groupFields = fieldsFor(workload("PodGroup", {
    preemptionPolicy: "Unknown",
    schedulingPolicy: { basic: {}, gang: { minCount: 0 } },
    disruptionMode: { all: true },
    schedulingConstraints: { topology: [null, { key: "bad key" }] },
  }));
  for (const field of [
    "spec.preemptionPolicy", "spec.schedulingPolicy", "spec.schedulingPolicy.gang.minCount",
    "spec.schedulingConstraints.topology[0].key", "spec.schedulingConstraints.topology[1].key",
  ]) assert.ok(groupFields.includes(field), field);
  const disruptionFields = fieldsFor(workload("PodGroup", {
    schedulingPolicy: { basic: {} }, disruptionMode: { all: true },
  }));
  assert.ok(disruptionFields.includes("spec.disruptionMode"));

  const compositeFields = fieldsFor(workload("CompositePodGroup", {
    schedulingPolicy: { basic: {}, gang: { minGroupCount: 2 } },
    schedulingConstraints: { topology: [{ key: "zone" }, { key: "rack.example.com/name" }] },
  }));
  for (const field of ["spec.schedulingPolicy", "spec.workloadRef", "spec.schedulingConstraints.topology"])
    assert.ok(compositeFields.includes(field), field);

  assert.deepEqual(fieldsFor(workload("CompositePodGroup", {
    schedulingPolicy: { gang: { minGroupCount: 2 } }, workloadRef: { name: "batch" },
  })), []);
  assert.ok(fieldsFor(workload("PodGroup", {
    parentCompositePodGroupName: "parent", schedulingPolicy: { basic: {} },
  })).includes("spec.workloadRef"));

  const missingPolicies = fieldsFor(workload("Workload", { compositePodGroupTemplates: [{
    name: "parent", workloadRef: { name: "batch" }, compositePodGroupTemplates: [{ name: "child" }],
  }] }));
  assert.ok(missingPolicies.some((field) => field.endsWith("schedulingPolicy")));
});

test("topology keys accept DNS-qualified names and reject malformed forms", () => {
  for (const key of ["zone", "rack.example.com/row-1"]) {
    const good = workload("PodGroup", {
      schedulingPolicy: { basic: {} },
      schedulingConstraints: { topology: [{ key }] },
    });
    assert.deepEqual(fieldsFor(good), []);
  }

  const badKeys: unknown[] = [
    1,
    "",
    "a".repeat(318),
    "a".repeat(64),
    "bad key",
    "x/y/z",
    "a".repeat(64) + ".example.com/zone",
    "a".repeat(254) + "/zone",
  ];
  const object = workload("PodGroup", {
    schedulingPolicy: { basic: {} },
    schedulingConstraints: { topology: badKeys.map((key) => ({ key })) },
  });
  const fields = fieldsFor(object);
  for (let index = 0; index < badKeys.length; index += 1) {
    assert.ok(fields.includes(`spec.schedulingConstraints.topology[${index}].key`), String(badKeys[index]));
  }
});

test("Workloads validate template counts, unique names and matching priorities", () => {
  assert.ok(fieldsFor(workload("Workload", {})).includes("spec"));
  assert.deepEqual(fieldsFor(workload("Workload", { podGroupTemplates: [null] })), []);

  const templates = Array.from({ length: 9 }, (_, index) => ({
    name: index === 8 ? "reused" : index === 7 ? "reused" : `group-${index}`,
    priorityClassName: index === 0 ? undefined : "standard",
    priority: index === 1 ? 100 : 0,
    preemptionPolicy: "Never",
    schedulingPolicy: { basic: {} },
  }));
  const fields = fieldsFor(workload("Workload", { podGroupTemplates: [null, ...templates] }));
  assert.ok(fields.includes("spec.podGroupTemplates"));
  assert.ok(fields.includes("spec.podGroupTemplates[2]"));
  assert.ok(fields.includes("spec.podGroupTemplates[9].name"));
});

test("composite templates require children and preserve parent gang and disruption policies", () => {
  const child = {
    name: "worker",
    schedulingPolicy: { basic: {} },
    disruptionMode: { onlySinglePod: true },
  };
  const parent = {
    name: "group",
    workloadRef: { name: "batch" },
    schedulingPolicy: { gang: { minGroupCount: 1 } },
    disruptionMode: { all: true },
    compositePodGroupTemplates: [child],
  };
  const fields = fieldsFor(workload("Workload", { compositePodGroupTemplates: [parent] }));
  assert.ok(fields.includes("spec.compositePodGroupTemplates[0].compositePodGroupTemplates[0].schedulingPolicy"));
  assert.ok(fields.includes("spec.compositePodGroupTemplates[0].compositePodGroupTemplates[0].disruptionMode"));

  const emptyComposite = {
    name: "empty",
    schedulingPolicy: { basic: {} },
    podGroupTemplates: [],
    compositePodGroupTemplates: [],
  };
  assert.ok(fieldsFor(workload("Workload", { compositePodGroupTemplates: [emptyComposite] }))
    .includes("spec.compositePodGroupTemplates[0]"));

  let nested: Record<string, unknown> = { name: "leaf", schedulingPolicy: { basic: {} } };
  for (let depth = 4; depth >= 0; depth -= 1) {
    nested = { name: `level-${depth}`, schedulingPolicy: { basic: {} }, compositePodGroupTemplates: [nested] };
  }
  const nestedFields = fieldsFor(workload("Workload", { compositePodGroupTemplates: [nested] }));
  const nestedIssues = issuesFor(workload("Workload", { compositePodGroupTemplates: [nested] }));
  assert.ok(nestedIssues.some((cause) => cause.message?.includes("maximum composite template depth is 5")));
  assert.ok(nestedFields.length > 0);
});
