import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../src/api/errors.js";
import { normalizeObject, ResourceRegistry } from "../../src/api/resources.js";
import type { KubernetesObject, StatusCause } from "../../src/api/types.js";

const registry = new ResourceRegistry();

function invalidFields(plural: string, object: KubernetesObject, group = ""): string[] {
  const resource = registry.getByPlural(plural, group, "v1");
  assert.ok(resource?.validate, `${group}/${plural} has a validator`);
  try {
    resource.validate(object);
  } catch (error) {
    assert.ok(error instanceof ApiError);
    return (error.details.causes ?? []).map((cause: StatusCause) => cause.field ?? "");
  }
  assert.fail(`${group}/${plural} should reject the object`);
}

function object(kind: string, spec: unknown, status?: unknown): KubernetesObject {
  return {
    apiVersion: "v1",
    kind,
    metadata: { name: "sample" },
    spec: spec as Record<string, unknown> | undefined,
    ...(status === undefined ? {} : { status: status as Record<string, unknown> }),
  };
}

function normalizedFields(plural: string, value: KubernetesObject, group: string): string[] {
  const resource = registry.getByPlural(plural, group, "v1");
  assert.ok(resource, `${group}/${plural} exists`);
  try {
    normalizeObject({ ...value, apiVersion: resource.apiVersion, kind: resource.kind }, resource,
      resource.namespaced ? "default" : undefined, { validateSchema: false });
  } catch (error) {
    assert.ok(error instanceof ApiError);
    return (error.details.causes ?? []).map((cause) => cause.field ?? "");
  }
  assert.fail(`${group}/${plural} should reject the object`);
}

test("workload validators report malformed selectors, template labels, and strategy shapes", () => {
  const workloadCases = [
    { plural: "deployments", kind: "Deployment", strategyField: "strategy" },
    { plural: "daemonsets", kind: "DaemonSet", strategyField: "updateStrategy" },
    { plural: "statefulsets", kind: "StatefulSet", strategyField: "updateStrategy" },
  ] as const;

  for (const workload of workloadCases) {
    const fields = normalizedFields(workload.plural, object(workload.kind, {
      selector: { matchLabels: { app: 7 }, matchExpressions: "invalid" },
      template: { metadata: { labels: "invalid" }, spec: { restartPolicy: "Never", containers: [{ name: "app", image: "example/app" }] } },
      [workload.strategyField]: "invalid",
    }), "apps");
    for (const field of [
      "spec.selector.matchLabels.app",
      "spec.selector.matchExpressions",
      "spec.template.metadata.labels",
      "spec.template.spec.restartPolicy",
    ]) assert.ok(fields.includes(field), `${workload.plural}: ${field}`);

    const expressions = normalizedFields(workload.plural, object(workload.kind, {
      selector: { matchExpressions: [null] },
      template: { metadata: { labels: {} }, spec: { restartPolicy: "Never", containers: [{ name: "app", image: "example/app" }] } },
      [workload.strategyField]: {},
    }), "apps");
    assert.ok(expressions.includes("spec.selector.matchExpressions[0].key"));
  }

  const deployment = normalizedFields("deployments", object("Deployment", {
    selector: { matchExpressions: [{ key: "tier", operator: "Unknown", values: [] }] },
    template: { metadata: { labels: {} }, spec: { restartPolicy: "Always", containers: [{ name: "app", image: "example/app" }] } },
    strategy: { type: "RollingUpdate", rollingUpdate: { maxSurge: 0, maxUnavailable: 1 } },
  }), "apps");
  assert.ok(deployment.includes("spec.selector.matchExpressions[0].operator"));

  const daemon = normalizedFields("daemonsets", object("DaemonSet", {
    selector: { matchExpressions: [{ key: "tier", operator: "Unknown", values: [] }] },
    template: { metadata: { labels: {} }, spec: { restartPolicy: "Always", containers: [{ name: "app", image: "example/app" }] } },
    updateStrategy: { type: "RollingUpdate", rollingUpdate: { maxUnavailable: 0, maxSurge: 0 } },
  }), "apps");
  assert.ok(daemon.includes("spec.selector.matchExpressions[0].operator"));

  const stateful = normalizedFields("statefulsets", object("StatefulSet", {
    selector: { matchExpressions: [{ key: "tier", operator: "Unknown", values: [] }] },
    template: { metadata: { labels: {} }, spec: { restartPolicy: "Always", containers: [{ name: "app", image: "example/app" }] } },
    updateStrategy: { type: "RollingUpdate", rollingUpdate: { partition: 0, maxUnavailable: 1 } },
  }), "apps");
  assert.ok(stateful.includes("spec.selector.matchExpressions[0].operator"));
});

test("LimitRange validation handles malformed maps and default requests below minimum", () => {
  const malformedSpec = invalidFields("limitranges", object("LimitRange", null));
  assert.ok(malformedSpec.includes("spec.limits"));

  const fields = invalidFields("limitranges", object("LimitRange", { limits: [
    null,
    {
      type: "Bad Type",
      min: { "bad resource": "not-a-quantity", cpu: "2" },
      defaultRequest: { cpu: "1" },
    },
    { type: "Pod", default: { cpu: "1" } },
    { type: "PersistentVolumeClaim" },
  ] }));
  for (const field of [
    "spec.limits[0]",
    "spec.limits[1].type",
    "spec.limits[1].min.bad resource",
    "spec.limits[1].defaultRequest.cpu",
    "spec.limits[2].default",
    "spec.limits[3].max.storage",
  ]) assert.ok(fields.includes(field), field);
});

test("disruption budget validation checks selector shapes and structured status counters", () => {
  const resource = registry.getByPlural("poddisruptionbudgets", "policy", "v1");
  assert.ok(resource?.validate);
  assert.doesNotThrow(() => resource.validate!(object("PodDisruptionBudget", {}, "bad")));
  const statusFields = invalidFields("poddisruptionbudgets", object("PodDisruptionBudget", 1, { currentHealthy: -1 }), "policy");
  assert.ok(statusFields.includes("status.currentHealthy"));

  for (const selector of ["invalid", { matchLabels: "invalid" }, { matchExpressions: "invalid" }]) {
    const selectorFields = invalidFields("poddisruptionbudgets", object("PodDisruptionBudget", { selector }), "policy");
    assert.ok(selectorFields.some((field) => field.startsWith("spec.selector")), JSON.stringify(selector));
  }
});

test("DRA request policies validate malformed values and ranges", () => {
  const resource = registry.getByPlural("resourceslices", "resource.k8s.io", "v1");
  assert.ok(resource?.validate);
  const validate = (requestPolicy: unknown) => resource.validate!(object("ResourceSlice", {
    driver: "example.test",
    pool: { name: "pool", generation: 1, resourceSliceCount: 1 },
    allNodes: true,
    devices: [{ name: "device", allowMultipleAllocations: true, capacity: {
      memory: { value: "8Gi", requestPolicy },
    } }],
  }));
  const fields = (action: () => void): string[] => {
    try {
      action();
    } catch (error) {
      assert.ok(error instanceof ApiError);
      return (error.details.causes ?? []).map((cause) => cause.field ?? "");
    }
    assert.fail("expected a capacity policy error");
  };

  const malformedPolicy = fields(() => validate("invalid"));
  assert.ok(malformedPolicy.some((field) => field.endsWith("requestPolicy")));
  const malformedValues = fields(() => validate({ validValues: "invalid" }));
  assert.ok(malformedValues.some((field) => field.endsWith("validValues")));
  const missingValuesDefault = fields(() => validate({ validValues: ["2Gi", "4Gi"] }));
  assert.ok(missingValuesDefault.some((field) => field.endsWith("requestPolicy.default")));
  const malformedRange = fields(() => validate({ validRange: "invalid" }));
  assert.ok(malformedRange.some((field) => field.endsWith("validRange")));
  const missingRangeMinimum = fields(() => validate({ validRange: {} }));
  assert.ok(missingRangeMinimum.some((field) => field.endsWith("validRange.min")));
});
