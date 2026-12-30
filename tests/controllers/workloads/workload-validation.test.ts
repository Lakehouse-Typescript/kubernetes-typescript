import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { normalizeObject, ResourceRegistry } from "../../../src/api/resources.js";

const registry = new ResourceRegistry();
const workloads = [["deployments", "Deployment"], ["daemonsets", "DaemonSet"], ["statefulsets", "StatefulSet"]] as const;

function spec() {
  return { selector: { matchLabels: { app: "web" }, matchExpressions: [
    { key: "tier", operator: "In", values: ["frontend"] }, { key: "env", operator: "NotIn", values: ["test"] },
    { key: "app", operator: "Exists" }, { key: "disabled", operator: "DoesNotExist" },
  ] }, template: { metadata: { labels: { app: "web", tier: "frontend" } },
    spec: { containers: [{ name: "app", image: "example:v1" }] } } };
}

function normalize(plural: string, value: Record<string, unknown>, recreate = false, validateSchema = true) {
  const resource = registry.getByPlural(plural, "apps", "v1")!;
  return normalizeObject({ metadata: { name: "web" }, spec: value }, resource, "default", {
    allowStatefulSetRecreateStrategy: recreate,
    validateSchema,
  });
}

function errorFields(action: () => unknown): string[] {
  try { action(); } catch (error) {
    assert.ok(error instanceof ApiError);
    return (error.details.causes ?? []).map((cause) => cause.field ?? "");
  }
  assert.fail("expected a validation error");
}

test("workload selectors validate expressions and template labels", () => {
  for (const [plural, kind] of workloads) {
    assert.equal(normalize(plural, spec()).kind, kind);
    const invalid = spec();
    invalid.selector.matchExpressions = [
      { key: "tier", operator: "In", values: [] }, { key: "app", operator: "Exists", values: ["web"] },
      { key: "env", operator: "Invalid", values: [] },
    ];
    invalid.template.metadata.labels.app = "other";
    const fields = errorFields(() => normalize(plural, invalid));
    for (const field of ["spec.selector.matchExpressions[0].values", "spec.selector.matchExpressions[1].values",
      "spec.selector.matchExpressions[2].operator", "spec.template.metadata.labels"]) assert.ok(fields.includes(field), `${plural}: ${field}`);
  }
});

test("workload selectors count only string labels for keys shared with object methods", () => {
  for (const [plural, kind] of workloads) {
    const workload = spec();
    workload.selector.matchExpressions = [{ key: "constructor", operator: "DoesNotExist" }];
    assert.equal(normalize(plural, workload).kind, kind);
    workload.selector.matchExpressions = [{ key: "constructor", operator: "Exists" }];
    assert.ok(errorFields(() => normalize(plural, workload)).includes("spec.template.metadata.labels"), plural);
    Object.assign(workload.template.metadata.labels, { constructor: "" });
    assert.equal(normalize(plural, workload).kind, kind);
  }
});

test("workload rollout strategies validate limits and feature gates", () => {
  const deployment = spec();
  const deploymentFields = errorFields(() => normalize("deployments", { ...deployment, replicas: -1, progressDeadlineSeconds: 0,
    strategy: { type: "RollingUpdate", rollingUpdate: { maxSurge: 0, maxUnavailable: "0%" } },
    template: { ...deployment.template, spec: { ...deployment.template.spec, restartPolicy: "Never" } } }));
  for (const field of ["spec.replicas", "spec.progressDeadlineSeconds", "spec.strategy.rollingUpdate", "spec.template.spec.restartPolicy"])
    assert.ok(deploymentFields.includes(field), field);
  assert.ok(errorFields(() => normalize("daemonsets", { ...spec(), minReadySeconds: -1 })).includes("spec.minReadySeconds"));
  assert.deepEqual(errorFields(() => normalize("daemonsets", { ...spec(),
    updateStrategy: { type: "RollingUpdate", rollingUpdate: { maxSurge: 0, maxUnavailable: 0 } } })),
  ["spec.updateStrategy.rollingUpdate.maxUnavailable"]);
  const statefulFields = errorFields(() => normalize("statefulsets", { ...spec(), replicas: -1, podManagementPolicy: "Invalid",
    ordinals: { start: -1 }, persistentVolumeClaimRetentionPolicy: { whenScaled: "Invalid" },
    updateStrategy: { type: "RollingUpdate", rollingUpdate: { partition: -1, maxUnavailable: "101%" } },
    volumeClaimTemplates: [{ metadata: { name: "data" } }, { metadata: { name: "data" } }] }));
  for (const field of ["spec.replicas", "spec.podManagementPolicy", "spec.ordinals.start", "spec.persistentVolumeClaimRetentionPolicy.whenScaled",
    "spec.updateStrategy.rollingUpdate.partition", "spec.volumeClaimTemplates[1].metadata.name"]) assert.ok(statefulFields.includes(field), field);
  assert.ok(errorFields(() => normalize("statefulsets", { ...spec(), updateStrategy: { type: "Recreate" } })).includes("spec.updateStrategy.type"));
  assert.equal(normalize("statefulsets", { ...spec(), updateStrategy: { type: "Recreate" } }, true).kind, "StatefulSet");
});

test("workload validators cover malformed scalar and selector shapes", () => {
  const deploymentFields = errorFields(() => normalize("deployments", {
    ...spec(),
    minReadySeconds: -1,
    revisionHistoryLimit: 0.5,
    selector: { matchLabels: { app: 1 }, matchExpressions: "invalid" },
    strategy: { type: "RollingUpdate", rollingUpdate: { maxSurge: "invalid", maxUnavailable: 1.5 } },
  }, false, false));
  for (const field of ["spec.minReadySeconds", "spec.revisionHistoryLimit", "spec.selector.matchLabels.app",
    "spec.selector.matchExpressions", "spec.strategy.rollingUpdate.maxSurge", "spec.strategy.rollingUpdate.maxUnavailable"])
    assert.ok(deploymentFields.includes(field), field);

  const daemonFields = errorFields(() => normalize("daemonsets", {
    ...spec(),
    revisionHistoryLimit: -1,
    selector: { matchLabels: { app: "web" }, matchExpressions: [{ key: "tier", operator: "In", values: [1] }] },
    updateStrategy: { type: "RollingUpdate", rollingUpdate: { maxUnavailable: "invalid", maxSurge: -1 } },
  }, false, false));
  for (const field of ["spec.revisionHistoryLimit", "spec.selector.matchExpressions[0].values",
    "spec.updateStrategy.rollingUpdate.maxUnavailable", "spec.updateStrategy.rollingUpdate.maxSurge"])
    assert.ok(daemonFields.includes(field), field);

  const validDeployment = normalize("deployments", {
    ...spec(), minReadySeconds: 0, revisionHistoryLimit: 2,
    strategy: { type: "RollingUpdate", rollingUpdate: { maxSurge: "10%", maxUnavailable: 1 } },
  }, false, false);
  assert.equal(validDeployment.kind, "Deployment");
});

test("DaemonSet rolling update defaults preserve explicit values and fill null limits", () => {
  const result = normalize("daemonsets", { ...spec(), updateStrategy: {
    type: "RollingUpdate", rollingUpdate: { maxUnavailable: "25%", maxSurge: null },
  } });
  assert.deepEqual(result.spec?.updateStrategy, {
    type: "RollingUpdate", rollingUpdate: { maxUnavailable: "25%", maxSurge: 0 },
  });
  assert.deepEqual(errorFields(() => normalize("daemonsets", { ...spec(), updateStrategy: {
    type: "RollingUpdate", rollingUpdate: { maxUnavailable: null, maxSurge: 2 },
  } })), ["spec.updateStrategy.rollingUpdate.maxSurge"]);
});

test("workload selectors evaluate each operator against template labels", () => {
  const cases = [
    [{ key: "tier", operator: "In", values: ["frontend"] }, true],
    [{ key: "tier", operator: "In", values: ["backend"] }, false],
    [{ key: "tier", operator: "NotIn", values: ["backend"] }, true],
    [{ key: "tier", operator: "NotIn", values: ["frontend"] }, false],
    [{ key: "missing", operator: "NotIn", values: ["anything"] }, true],
    [{ key: "app", operator: "Exists" }, true],
    [{ key: "missing", operator: "Exists" }, false],
    [{ key: "missing", operator: "DoesNotExist" }, true],
    [{ key: "app", operator: "DoesNotExist" }, false],
  ] as const;
  for (const [plural] of workloads) {
    for (const [expression, matches] of cases) {
      const value = spec();
      const selector = { matchExpressions: [expression] };
      if (matches) assert.ok(normalize(plural, { ...value, selector }));
      else assert.ok(errorFields(() => normalize(plural, { ...value, selector })).includes("spec.template.metadata.labels"),
        `${plural}: ${expression.operator}`);
    }
    assert.ok(errorFields(() => normalize(plural, { ...spec(), selector: {} })).includes("spec.selector"));
    assert.ok(errorFields(() => normalize(plural, { ...spec(), template: undefined })).includes("spec.template"));
  }
});

test("workload strategies reject incompatible rolling settings", () => {
  const cases = [
    ["deployments", "strategy", "Recreate"],
    ["daemonsets", "updateStrategy", "OnDelete"],
    ["statefulsets", "updateStrategy", "OnDelete"],
  ] as const;
  for (const [plural, field, type] of cases) {
    const value = spec();
    assert.ok(normalize(plural, { ...value, [field]: { type } }));
    const leftover = () => normalize(plural, { ...value, [field]: { type, rollingUpdate: {} } });
    if (plural === "daemonsets") assert.ok(leftover());
    else assert.ok(errorFields(leftover).includes(`spec.${field}.rollingUpdate`));
    assert.ok(errorFields(() => normalize(plural, { ...value, [field]: { type: "Unknown" } }))
      .includes(`spec.${field}.type`));
  }
  for (const maxUnavailable of [0, "0%", "101%", "invalid", -1]) {
    assert.ok(errorFields(() => normalize("statefulsets", { ...spec(), updateStrategy: {
      type: "RollingUpdate", rollingUpdate: { maxUnavailable },
    } })).includes("spec.updateStrategy.rollingUpdate.maxUnavailable"), String(maxUnavailable));
  }
  for (const maxUnavailable of [1, "1%", "100%"]) {
    assert.ok(normalize("statefulsets", { ...spec(), updateStrategy: {
      type: "RollingUpdate", rollingUpdate: { maxUnavailable },
    } }));
  }
});
