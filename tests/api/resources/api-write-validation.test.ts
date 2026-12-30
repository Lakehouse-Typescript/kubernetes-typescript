import assert from "node:assert/strict";
import test from "node:test";
import { customResourceSelectableFields } from "../../../src/api/custom-resource-selectable-fields.js";
import { ApiError } from "../../../src/api/errors.js";
import { validateEventWrite } from "../../../src/api/event-validation.js";
import { applyHpaToleranceGate } from "../../../src/api/hpa-tolerance.js";
import { rbacCauses } from "../../../src/api/rbac-validation.js";
import { ResourceRegistry } from "../../../src/api/resources.js";
import { validateStorageVersionMigration } from "../../../src/api/storage-version-migration.js";
import type { KubernetesObject, StatusCause } from "../../../src/api/types.js";

const registry = new ResourceRegistry();
const group = "rbac.authorization.k8s.io";

function object(kind: string, fields: Record<string, unknown> = {}): KubernetesObject {
  return { apiVersion: "v1", kind, metadata: { name: "example", namespace: "ns" }, ...fields };
}

function hasField(field: string) {
  return (error: unknown) => error instanceof ApiError && error.details.causes?.some((cause) => cause.field === field) === true;
}

test("RBAC validates policy rules, binding subjects and aggregation selectors", () => {
  const role = object("Role", { rules: [{ apiGroups: [""], resources: ["pods"], verbs: ["get"] }] });
  assert.deepEqual(rbacCauses(role), []);
  const badRole = object("Role", { rules: [{ nonResourceURLs: ["/healthz"], apiGroups: [""], resources: ["pods"] }, {}] });
  const fields = rbacCauses(badRole).map((cause) => cause.field);
  for (const field of ["rules[0].verbs", "rules[0].nonResourceURLs", "rules[1].verbs", "rules[1].apiGroups", "rules[1].resources"]) {
    assert.ok(fields.includes(field), field);
  }
  const binding = object("ClusterRoleBinding", { roleRef: { apiGroup: group, kind: "ClusterRole", name: "reader" }, subjects: [
    { kind: "ServiceAccount", name: "app", namespace: "ns" }, { kind: "User", name: "user", apiGroup: group },
    { kind: "Group", name: "team", apiGroup: group },
  ] });
  assert.deepEqual(rbacCauses(binding), []);
  const invalid = object("ClusterRoleBinding", { roleRef: { kind: "Role" }, subjects: [
    { kind: "ServiceAccount", name: "Bad", apiGroup: group }, { kind: "User", name: "user" }, { kind: "Other" },
  ] });
  const invalidFields = rbacCauses(invalid).map((cause) => cause.field);
  for (const field of ["roleRef.apiGroup", "roleRef.kind", "roleRef.name", "subjects[0].name", "subjects[0].apiGroup",
    "subjects[0].namespace", "subjects[1].apiGroup", "subjects[2].kind"]) assert.ok(invalidFields.includes(field), field);
  const invalidName = object("Role");
  invalidName.metadata.name = "invalid/name";
  assert.deepEqual(rbacCauses(invalidName).map((cause) => cause.field), ["metadata.name"]);
  const aggregate = object("ClusterRole", { aggregationRule: { clusterRoleSelectors: [{ matchLabels: { team: "bad value" } }] } });
  assert.ok(rbacCauses(aggregate).some((cause) => cause.field === "aggregationRule.clusterRoleSelectors[0].matchLabels"));
  assert.deepEqual(rbacCauses(aggregate, aggregate), []);
});

test("Event validation distinguishes legacy events, new events and series updates", () => {
  const core = registry.getByPlural("events", "", "v1")!;
  const events = registry.getByPlural("events", "events.k8s.io", "v1")!;
  const event = object("Event", { apiVersion: "events.k8s.io/v1", regarding: { kind: "Pod", name: "app", namespace: "ns" },
    eventTime: "2026-01-01T00:00:00.123456Z", reportingController: "example.com/controller", reportingInstance: "node",
    action: "Started", reason: "Started", type: "Normal", note: "Started pod" });
  assert.doesNotThrow(() => validateEventWrite(events, event));
  const series = { count: 2, lastObservedTime: "2026-01-01T00:00:01.123456Z" };
  assert.doesNotThrow(() => validateEventWrite(events, { ...event, series }, event));
  assert.throws(() => validateEventWrite(events, { ...event, series: { count: 1 } }, event), hasField("series.count"));
  assert.throws(() => validateEventWrite(events, { ...event, reason: "Changed" }, event), hasField("reason"));
  assert.throws(() => validateEventWrite(events, { ...event, eventTime: null, type: "Other", deprecatedCount: 1 }), hasField("eventTime"));
  assert.throws(() => validateEventWrite(core, object("Event", { involvedObject: { namespace: "other" } })),
    hasField("involvedObject.namespace"));
  assert.doesNotThrow(() => validateEventWrite(core, object("Event", { involvedObject: { namespace: "ns" } })));
  assert.throws(() => validateEventWrite(core, object("Event", { eventTime: "2026-01-01T00:00:00Z",
    involvedObject: {}, reportingComponent: "kubelet", message: "x".repeat(1025) })), (error) =>
    error instanceof ApiError && error.details.causes?.some((cause) => cause.field === "involvedObject.namespace") === true &&
      error.details.causes.some((cause) => cause.field === "message") === true);
});

test("custom selectable fields use schema types and report duplicate and unsupported paths", () => {
  const schema = { type: "object", properties: { spec: { type: "object", properties: {
    color: { type: "string" }, enabled: { type: "boolean" }, count: { type: "integer" },
    nested: { type: "object", additionalProperties: { type: "string" } }, list: { type: "array" },
  } } } };
  const causes: StatusCause[] = [];
  const fields = customResourceSelectableFields([{ jsonPath: ".spec.color" }, { jsonPath: ".spec.enabled" },
    { jsonPath: ".spec.count" }, { jsonPath: ".spec.nested.key" }, { jsonPath: ".spec.color" },
    { jsonPath: ".metadata.name" }, { jsonPath: ".spec.list" }, { jsonPath: "spec.color" }, {}], schema, "fields", causes);
  assert.deepEqual(fields, ["spec.color", "spec.enabled", "spec.count", "spec.nested.key"]);
  assert.deepEqual(causes.map((cause) => cause.reason), ["FieldValueDuplicate", "FieldValueInvalid", "FieldValueInvalid",
    "FieldValueInvalid", "FieldValueRequired"]);
  const malformedCauses: StatusCause[] = [];
  assert.deepEqual(customResourceSelectableFields("spec.color", schema, "fields", malformedCauses), []);
  assert.deepEqual(malformedCauses.map((cause) => cause.reason), ["FieldValueInvalid"]);
});

test("custom selectable fields handle unknown schemas and enforce the field limit", () => {
  const causes: StatusCause[] = [];
  assert.deepEqual(customResourceSelectableFields(undefined, undefined, "fields", causes), []);
  assert.deepEqual(customResourceSelectableFields(null, undefined, "fields", causes), []);
  assert.deepEqual(customResourceSelectableFields([null, { jsonPath: ".unknown" }], undefined, "fields", causes), []);
  assert.deepEqual(causes.map((cause) => cause.reason), ["FieldValueRequired", "FieldValueInvalid"]);

  const missingPropertyCauses: StatusCause[] = [];
  assert.deepEqual(customResourceSelectableFields([{ jsonPath: ".spec.missing" }], {
    type: "object", properties: { spec: { type: "object", properties: { known: { type: "string" } } } },
  }, "fields", missingPropertyCauses), []);
  assert.equal(missingPropertyCauses[0]?.reason, "FieldValueInvalid");

  const openMapCauses: StatusCause[] = [];
  assert.deepEqual(customResourceSelectableFields([{ jsonPath: ".unknown" }], {
    type: "object", additionalProperties: true,
  }, "fields", openMapCauses), []);
  assert.equal(openMapCauses[0]?.reason, "FieldValueInvalid");

  const schema = { type: "object", additionalProperties: { type: "string" } };
  const fields = Array.from({ length: 9 }, (_, index) => ({ jsonPath: ".field" + index }));
  const limitCauses: StatusCause[] = [];
  assert.equal(customResourceSelectableFields(fields, schema, "fields", limitCauses).length, 9);
  assert.deepEqual(limitCauses.map((cause) => cause.reason), ["FieldValueTooMany"]);
});

test("HPA tolerance follows the feature gate across API versions", () => {
  const current = object("HorizontalPodAutoscaler", { apiVersion: "autoscaling/v2", spec: { behavior: {
    scaleUp: { tolerance: "-1" }, scaleDown: { tolerance: "0.1" },
  } } });
  assert.deepEqual(applyHpaToleranceGate(current, undefined, true).map((cause) => cause.field), ["spec.behavior.scaleUp.tolerance"]);
  const previous = structuredClone(current);
  assert.equal(applyHpaToleranceGate(current, previous, false).length, 1);
  assert.deepEqual(applyHpaToleranceGate(current, undefined, false), []);
  assert.deepEqual(current.spec?.behavior, { scaleUp: {}, scaleDown: {} });
  const legacy = object("HorizontalPodAutoscaler", { apiVersion: "autoscaling/v1" });
  legacy.metadata.annotations = { "autoscaling.alpha.kubernetes.io/behavior": JSON.stringify({ ScaleUp: { Tolerance: "0.2" } }) };
  assert.deepEqual(applyHpaToleranceGate(legacy, undefined, false), []);
  assert.deepEqual(JSON.parse(legacy.metadata.annotations["autoscaling.alpha.kubernetes.io/behavior"]!), { ScaleUp: {} });
});

test("storage migration validates immutable resources and terminal conditions", () => {
  const migration = object("StorageVersionMigration", { spec: { resource: { group: "example.com", resource: "widgets" } } });
  assert.doesNotThrow(() => validateStorageVersionMigration(migration));
  assert.throws(() => validateStorageVersionMigration({ ...migration, spec: { resource: { group: "Bad", resource: "Bad" } } }),
    hasField("spec.resource.resource"));
  assert.throws(() => validateStorageVersionMigration({ ...migration, spec: { resource: { resource: "other" } } }, migration), hasField("spec"));
  const succeeded = { type: "Succeeded", status: "True", reason: "Done", message: "", lastTransitionTime: "2026-01-01T00:00:00Z" };
  const previous = { ...migration, status: { resourceVersion: "12", conditions: [succeeded] } };
  assert.doesNotThrow(() => validateStorageVersionMigration(previous, undefined, true));
  assert.throws(() => validateStorageVersionMigration({ ...migration, status: { resourceVersion: "13", conditions: [] } }, previous, true),
    hasField("status.resourceVersion"));
  assert.throws(() => validateStorageVersionMigration({ ...migration, status: { conditions: [succeeded,
    { ...succeeded, type: "Failed" }] } }, undefined, true), hasField("status.conditions"));
});
