import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { normalizeObject, ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { validateImmutableResourceFields } from "../../../src/server/immutable-resource-fields.js";

const registry = new ResourceRegistry();
const selector = { matchLabels: { app: "web" } };
const template = { metadata: { labels: { app: "web" } }, spec: { containers: [{ name: "app", image: "example/app" }] } };

function normalize(plural: string, spec: Record<string, unknown>, group = "apps", options: { previous?: KubernetesObject; statusOnly?: boolean } = {}) {
  return normalizeObject({ metadata: { name: "web" }, spec }, registry.getByPlural(plural, group, "v1")!, "default", options);
}

function causes(action: () => unknown): Array<[string, string]> {
  try { action(); } catch (error) {
    assert.ok(error instanceof ApiError);
    return (error.details.causes ?? []).map((cause) => [cause.reason ?? "", cause.field ?? ""]);
  }
  return [];
}

test("DaemonSets ignore rolling settings after a switch to OnDelete", () => {
  const rollingUpdate = { maxSurge: 0, maxUnavailable: 1 };
  assert.deepEqual(normalize("daemonsets", { selector, template, updateStrategy: { type: "OnDelete", rollingUpdate } }).spec!.updateStrategy,
    { type: "OnDelete", rollingUpdate });
});

test("DaemonSets surge or make pods unavailable, but not both", () => {
  const path = "spec.updateStrategy.rollingUpdate";
  const rolling = (rollingUpdate: Record<string, unknown>) =>
    causes(() => normalize("daemonsets", { selector, template, updateStrategy: { type: "RollingUpdate", rollingUpdate } }));
  assert.deepEqual(rolling({ maxSurge: 1, maxUnavailable: 0 }), []);
  assert.deepEqual(rolling({ maxUnavailable: "100%" }), []);
  // The default for maxUnavailable is 1.
  assert.deepEqual(rolling({ maxSurge: 1 }), [["FieldValueInvalid", path + ".maxSurge"]]);
  assert.deepEqual(rolling({ maxSurge: 0, maxUnavailable: "0%" }), [["FieldValueRequired", path + ".maxUnavailable"]]);
  assert.deepEqual(rolling({ maxUnavailable: "101%" }), [["FieldValueInvalid", path + ".maxUnavailable"]]);
  assert.deepEqual(rolling({ maxSurge: "101%", maxUnavailable: 0 }), [["FieldValueInvalid", path + ".maxSurge"]]);
});

test("Deployments bound unavailable pods and need time to become ready", () => {
  const deployment = (spec: Record<string, unknown>) => causes(() => normalize("deployments", { selector, template, ...spec }));
  assert.deepEqual(deployment({ strategy: { rollingUpdate: { maxUnavailable: "120%" } } }),
    [["FieldValueInvalid", "spec.strategy.rollingUpdate.maxUnavailable"]]);
  assert.deepEqual(deployment({ strategy: { rollingUpdate: { maxSurge: "120%" } } }), []);
  assert.deepEqual(deployment({ minReadySeconds: 600 }), [["FieldValueInvalid", "spec.progressDeadlineSeconds"]]);
  assert.deepEqual(deployment({ minReadySeconds: 599 }), []);
  assert.deepEqual(normalize("deployments", { selector, template, strategy: { type: "" } }).spec!.strategy,
    { type: "RollingUpdate", rollingUpdate: { maxSurge: "25%", maxUnavailable: "25%" } });
});

test("long-running workloads reject an active deadline and invalid selectors", () => {
  const limited = { ...template, spec: { ...template.spec, activeDeadlineSeconds: 30 } };
  for (const plural of ["deployments", "daemonsets", "statefulsets", "replicasets"]) {
    assert.deepEqual(causes(() => normalize(plural, { selector, template: limited })),
      [["FieldValueForbidden", "spec.template.spec.activeDeadlineSeconds"]], plural);
    const mismatched = { matchLabels: { app: "web" }, matchExpressions: [{ key: "bad key", operator: "DoesNotExist" }] };
    assert.deepEqual(causes(() => normalize(plural, { selector: mismatched, template })),
      [["FieldValueInvalid", "spec.selector.matchExpressions[0].key"]], plural);
  }
  assert.deepEqual(causes(() => normalize("poddisruptionbudgets", { minAvailable: 1, selector: { matchLabels: { app: "not valid" } } }, "policy")),
    [["FieldValueInvalid", "spec.selector.matchLabels"]]);
});

test("ReplicaSets and ReplicationControllers run one replica by default", () => {
  assert.equal(normalize("replicasets", { selector, template }).spec!.replicas, 1);
  assert.equal(normalize("replicationcontrollers", { selector: selector.matchLabels, template }, "").spec!.replicas, 1);
  assert.equal(normalize("replicasets", { selector, template, replicas: 0 }).spec!.replicas, 0);
  for (const field of ["replicas", "minReadySeconds"]) {
    assert.deepEqual(causes(() => normalize("replicasets", { selector, template, [field]: -1 })), [["FieldValueInvalid", "spec." + field]]);
    assert.deepEqual(causes(() => normalize("replicationcontrollers", { selector: selector.matchLabels, template, [field]: -1 }, "")),
      [["FieldValueInvalid", "spec." + field]]);
  }
});

test("CronJobs leave the Job selector to the server", () => {
  const cronJob = (spec: Record<string, unknown>) => causes(() => normalize("cronjobs", { schedule: "0 3 * * *", jobTemplate: { spec: {
    template: { ...template, spec: { ...template.spec, restartPolicy: "Never" } }, ...spec } } }, "batch"));
  assert.deepEqual(cronJob({}), []);
  assert.deepEqual(cronJob({ selector }), [["FieldValueInvalid", "spec.jobTemplate.spec.selector"]]);
  assert.deepEqual(cronJob({ selector, manualSelector: true }),
    [["FieldValueInvalid", "spec.jobTemplate.spec.selector"], ["FieldValueNotSupported", "spec.jobTemplate.spec.manualSelector"]]);
});

test("objects stored under looser rules stay updatable", () => {
  const spec = { selector, template, updateStrategy: { type: "RollingUpdate", rollingUpdate: { maxSurge: 1, maxUnavailable: 1 } } };
  const previous: KubernetesObject = { apiVersion: "apps/v1", kind: "DaemonSet", metadata: { name: "web" }, spec };
  assert.deepEqual(causes(() => normalize("daemonsets", { ...spec, minReadySeconds: 5 }, "apps", { previous })), []);
  assert.deepEqual(causes(() => normalize("daemonsets", spec, "apps", { previous, statusOnly: true })), []);
  const sound = structuredClone(previous);
  sound.spec!.updateStrategy = { type: "RollingUpdate", rollingUpdate: { maxSurge: 0, maxUnavailable: 1 } };
  assert.deepEqual(causes(() => normalize("daemonsets", spec, "apps", { previous: sound })),
    [["FieldValueInvalid", "spec.updateStrategy.rollingUpdate.maxSurge"]]);
});

test("workload status counts stay consistent", () => {
  const deployments = registry.getByPlural("deployments", "apps", "v1")!;
  const previous: KubernetesObject = { ...normalize("deployments", { selector, template }), status: { collisionCount: 2 } };
  const update = (status: Record<string, unknown>) => causes(() =>
    normalizeObject({ ...previous, status }, deployments, "default", { previous, statusOnly: true }));
  assert.deepEqual(update({ replicas: 2, readyReplicas: 2, availableReplicas: 1, updatedReplicas: 2, collisionCount: 2 }), []);
  assert.deepEqual(update({ replicas: 1, readyReplicas: 2, availableReplicas: 1, collisionCount: 2 }), [["FieldValueInvalid", "status.readyReplicas"]]);
  assert.deepEqual(update({ replicas: 2, availableReplicas: 1, collisionCount: 3 }), [["FieldValueInvalid", "status.availableReplicas"]]);
  assert.deepEqual(update({ replicas: -1, collisionCount: 2 }).slice(0, 1), [["FieldValueInvalid", "status.replicas"]]);
  assert.deepEqual(update({ replicas: 1 }), [["FieldValueInvalid", "status.collisionCount"]]);
});

test("immutable fields report invalid values in the standard message", () => {
  for (const [group, plural, before, after, field] of [
    ["apps", "replicasets", { spec: { selector } }, { spec: { selector: { matchLabels: { app: "other" } } } }, "spec.selector"],
    ["apps", "controllerrevisions", { data: { a: 1 } }, { data: { a: 2 } }, "data"],
    ["rbac.authorization.k8s.io", "rolebindings", { roleRef: { kind: "Role", name: "a" } }, { roleRef: { kind: "Role", name: "b" } }, "roleRef"],
    ["", "secrets", { type: "Opaque" }, { type: "example.com/other" }, "type"],
  ] as const) {
    const resource = registry.getByPlural(plural, group, "v1")!;
    const object = (fields: Record<string, unknown>): KubernetesObject =>
      ({ apiVersion: resource.apiVersion, kind: resource.kind, metadata: { name: "web" }, ...fields });
    const stored = object(before);
    assert.throws(() => validateImmutableResourceFields(resource, object(after), stored, stored, "web"), (error: unknown) => {
      assert.ok(error instanceof ApiError);
      assert.deepEqual(error.details.causes, [{ reason: "FieldValueInvalid", message: "field is immutable", field }]);
      assert.ok(error.message.endsWith(`"web" is invalid: ${field}: field is immutable`), error.message);
      return true;
    });
  }
});
