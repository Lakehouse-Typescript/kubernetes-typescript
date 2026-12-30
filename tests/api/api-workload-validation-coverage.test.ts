import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../src/api/errors.js";
import { normalizeObject, ResourceRegistry, validateGenerateNameForCreate } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";

const registry = new ResourceRegistry();

function validateGenerateName(object: unknown, resource: Parameters<typeof validateGenerateNameForCreate>[1]): void {
  validateGenerateNameForCreate(object as KubernetesObject, resource);
}
const workloads = [
  { plural: "deployments", kind: "Deployment", strategyField: "strategy" },
  { plural: "daemonsets", kind: "DaemonSet", strategyField: "updateStrategy" },
] as const;

function workloadObject(
  kind: string,
  strategyField: string,
  strategy: unknown,
  selector: unknown = { matchLabels: { app: "web" } },
  labels: unknown = { app: "web" },
  extraSpec: Record<string, unknown> = {},
): KubernetesObject {
  return {
    apiVersion: "apps/v1",
    kind,
    metadata: { name: "web" },
    spec: {
      selector,
      template: { metadata: { labels }, spec: { restartPolicy: "Always", containers: [{ name: "web", image: "example/web" }] } },
      [strategyField]: strategy,
      ...extraSpec,
    },
  };
}

function causes(plural: string, object: KubernetesObject): string[] {
  const resource = registry.getByPlural(plural, "apps", "v1");
  assert.ok(resource, `${plural} exists`);
  try {
    normalizeObject(object, resource, "default", { validateSchema: false });
    return [];
  } catch (error) {
    assert.ok(error instanceof ApiError);
    return (error.details.causes ?? []).map((cause) => cause.field ?? "");
  }
}

test("Deployment and DaemonSet rollout validators cover strategy and value boundaries", () => {
  for (const item of workloads) {
    const validate = (strategy: unknown, extraSpec?: Record<string, unknown>) =>
      causes(item.plural, workloadObject(item.kind, item.strategyField, strategy, undefined, undefined, extraSpec));

    assert.deepEqual(validate("invalid"), []);
    assert.ok(validate({ type: "Other" }).includes(`spec.${item.strategyField}.type`));

    if (item.kind === "Deployment") {
      assert.ok(validate({ type: "Recreate", rollingUpdate: {} }).includes("spec.strategy.rollingUpdate"));
    } else assert.deepEqual(validate({ type: "OnDelete", rollingUpdate: {} }), []);

    const invalidValues = validate({ type: "RollingUpdate", rollingUpdate: { maxSurge: -1, maxUnavailable: "invalid" } });
    assert.ok(invalidValues.includes(`spec.${item.strategyField}.rollingUpdate.maxSurge`));
    assert.ok(invalidValues.includes(`spec.${item.strategyField}.rollingUpdate.maxUnavailable`));

    const zeroValues = validate({ type: "RollingUpdate", rollingUpdate: { maxSurge: 0, maxUnavailable: "0%" } });
    assert.ok(zeroValues.includes(item.kind === "Deployment"
      ? "spec.strategy.rollingUpdate" : "spec.updateStrategy.rollingUpdate.maxUnavailable"));
    assert.deepEqual(validate({ type: "RollingUpdate", rollingUpdate: { maxSurge: "25%", maxUnavailable: 1 } }),
      item.kind === "Deployment" ? [] : ["spec.updateStrategy.rollingUpdate.maxSurge"]);
  }

  const daemonFields = causes("daemonsets", workloadObject("DaemonSet", "updateStrategy", undefined,
    undefined, undefined, { minReadySeconds: -1, revisionHistoryLimit: 1.5 }));
  assert.ok(daemonFields.includes("spec.minReadySeconds"));
  assert.ok(daemonFields.includes("spec.revisionHistoryLimit"));
});

test("Deployment and DaemonSet selectors evaluate supported expressions against template labels", () => {
  const expressionCases = [
    { entry: { key: "tier", operator: "In", values: ["api"] }, labels: { app: "web", tier: "api" }, valid: true },
    { entry: { key: "tier", operator: "In", values: ["api"] }, labels: { app: "web" }, valid: false },
    { entry: { key: "tier", operator: "NotIn", values: ["worker"] }, labels: { app: "web" }, valid: true },
    { entry: { key: "tier", operator: "NotIn", values: ["worker"] }, labels: { app: "web", tier: "api" }, valid: true },
    { entry: { key: "tier", operator: "NotIn", values: ["api"] }, labels: { app: "web", tier: "api" }, valid: false },
    { entry: { key: "tier", operator: "Exists", values: [] }, labels: { app: "web", tier: "api" }, valid: true },
    { entry: { key: "tier", operator: "Exists", values: [] }, labels: { app: "web" }, valid: false },
    { entry: { key: "tier", operator: "DoesNotExist", values: [] }, labels: { app: "web" }, valid: true },
    { entry: { key: "tier", operator: "DoesNotExist", values: [] }, labels: { app: "web", tier: "api" }, valid: false },
    { entry: { key: "tier", operator: "Other", values: [] }, labels: { app: "web" }, valid: false },
  ];

  for (const item of workloads) {
    for (const expression of expressionCases) {
      const fields = causes(item.plural, workloadObject(item.kind, item.strategyField, undefined,
        { matchExpressions: [expression.entry] }, expression.labels));
      assert.equal(fields.includes("spec.template.metadata.labels"), !expression.valid,
        `${item.kind} ${expression.entry.operator} with labels ${JSON.stringify(expression.labels)}`);
    }
  }
});

test("workload defaulting preserves explicitly supplied rollout and replica settings", () => {
  const deploymentResource = registry.getByPlural("deployments", "apps", "v1");
  const daemonSetResource = registry.getByPlural("daemonsets", "apps", "v1");
  assert.ok(deploymentResource && daemonSetResource);

  const deployment = normalizeObject({
    apiVersion: "apps/v1",
    kind: "Deployment",
    metadata: { name: "web" },
    spec: {
      replicas: 3,
      minReadySeconds: 4,
      progressDeadlineSeconds: 60,
      revisionHistoryLimit: 8,
      paused: true,
      selector: { matchLabels: { app: "web" } },
      template: { metadata: { labels: { app: "web" } }, spec: { restartPolicy: "Always", containers: [{ name: "web", image: "example/web" }] } },
      strategy: { type: "RollingUpdate", rollingUpdate: { maxSurge: "10%", maxUnavailable: 2 } },
    },
  }, deploymentResource, "default", { validateSchema: false });
  assert.equal(deployment.spec?.replicas, 3);
  assert.equal(deployment.spec?.minReadySeconds, 4);
  assert.equal(deployment.spec?.progressDeadlineSeconds, 60);
  assert.equal(deployment.spec?.revisionHistoryLimit, 8);
  assert.equal(deployment.spec?.paused, true);

  const daemonSet = normalizeObject({
    apiVersion: "apps/v1",
    kind: "DaemonSet",
    metadata: { name: "agent" },
    spec: {
      minReadySeconds: 3,
      revisionHistoryLimit: 4,
      selector: { matchLabels: { app: "agent" } },
      template: { metadata: { labels: { app: "agent" } }, spec: { restartPolicy: "Always", containers: [{ name: "web", image: "example/web" }] } },
      updateStrategy: { type: "RollingUpdate", rollingUpdate: { maxUnavailable: 0, maxSurge: 2 } },
    },
  }, daemonSetResource, "default", { validateSchema: false });
  assert.equal(daemonSet.spec?.minReadySeconds, 3);
  assert.equal(daemonSet.spec?.revisionHistoryLimit, 4);
});

test("cluster trust bundle generated names validate signer-qualified prefixes", () => {
  const bundle = registry.getByPlural("clustertrustbundles", "certificates.k8s.io", "v1");
  assert.ok(bundle);

  assert.doesNotThrow(() => validateGenerateName({ metadata: { generateName: "bundle-" } }, bundle));
  assert.doesNotThrow(() => validateGenerateName({
    metadata: { generateName: "example.com:signer:bundle-" },
    spec: { signerName: "example.com/signer" },
  }, bundle));
  assert.doesNotThrow(() => validateGenerateName({
    metadata: { generateName: "bundle-" },
    spec: { signerName: 42 },
  }, bundle));
  assert.throws(() => validateGenerateName({
    metadata: { generateName: "example.com:other:bundle-" },
    spec: { signerName: "example.com/signer" },
  }, bundle), /must be a valid DNS name with the signer prefix/);
  assert.throws(() => validateGenerateName({
    metadata: { generateName: "invalid prefix-" },
  }, bundle), /must be a valid DNS name with the signer prefix/);
});

test("workload defaults and mixed rollout limits cover validation short circuits", () => {
  assert.deepEqual(causes("deployments", workloadObject("Deployment", "strategy", {
    type: "RollingUpdate", rollingUpdate: { maxSurge: 0, maxUnavailable: 1 },
  })), []);
  assert.deepEqual(causes("daemonsets", workloadObject("DaemonSet", "updateStrategy", {
    type: "RollingUpdate", rollingUpdate: { maxUnavailable: 0, maxSurge: 1 },
  })), []);

  for (const item of [
    { plural: "deployments", kind: "Deployment", spec: {} },
    { plural: "daemonsets", kind: "DaemonSet", spec: {} },
    { plural: "statefulsets", kind: "StatefulSet", spec: { serviceName: "web" } },
  ]) {
    const resource = registry.getByPlural(item.plural, "apps", "v1");
    assert.ok(resource, `${item.kind} is registered`);
    const normalized = normalizeObject({
      apiVersion: "apps/v1",
      kind: item.kind,
      metadata: { name: "web" },
      spec: {
        ...item.spec,
        selector: { matchLabels: { app: "web" } },
        template: {
          metadata: { labels: { app: "web" } },
          spec: { containers: [{ name: "web", image: "example/web" }] },
        },
      },
    }, resource, "default", { validateSchema: false });
    const templateSpec = (normalized.spec?.template as { spec?: Record<string, unknown> }).spec;
    assert.equal(templateSpec?.restartPolicy, "Always", item.kind);
  }
});
