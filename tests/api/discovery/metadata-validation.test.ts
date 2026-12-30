import assert from "node:assert/strict";
import test from "node:test";
import { canDecodeManagedFields, isManagedFieldsReset, metadataCauses, validFieldManager } from "../../../src/api/metadata-validation.js";
import type { KubernetesObject, ManagedFieldsEntry, OwnerReference } from "../../../src/api/types.js";

function object(metadata: KubernetesObject["metadata"]): KubernetesObject {
  return { apiVersion: "v1", kind: "ConfigMap", metadata };
}

test("metadata validates namespace scope, ownership and finalizers", () => {
  const current = object({ name: "config", namespace: "default", generation: 2, finalizers: ["example.com/hold"],
    ownerReferences: [{ apiVersion: "apps/v1", kind: "Deployment", name: "web", uid: "owner", controller: true }] });
  assert.deepEqual(metadataCauses(current, true), []);
  const invalid = object({ name: "config", namespace: "Invalid Namespace", generation: -1,
    labels: { "bad key": "bad value" }, annotations: { "bad key": "value" }, finalizers: ["orphan", "foregroundDeletion", "bad key"],
    ownerReferences: [
      { apiVersion: "v1", kind: "Event", name: "event", uid: "one", controller: true },
      { apiVersion: "apps/v1/extra", kind: "Deployment", name: "web", uid: "two", controller: true },
    ] });
  const causes = metadataCauses(invalid, true);
  for (const field of ["metadata.namespace", "metadata.labels", "metadata.annotations", "metadata.generation",
    "metadata.finalizers", "metadata.ownerReferences", "metadata.ownerReferences[0]", "metadata.ownerReferences[1].apiVersion"]) {
    assert.ok(causes.some((cause) => cause.field === field), field);
  }
  assert.ok(metadataCauses(current, false).some((cause) => cause.field === "metadata.namespace"));
  const deleting = { ...current, metadata: { ...current.metadata, deletionTimestamp: "2026-01-01T00:00:00Z" } };
  assert.deepEqual(metadataCauses({ ...deleting, metadata: { ...deleting.metadata, finalizers: [] } }, true, deleting), []);
  const changed = { ...deleting, metadata: { ...deleting.metadata, generation: 1, finalizers: ["example.com/new"] } };
  assert.deepEqual(metadataCauses(changed, true, deleting).map((cause) => cause.field), ["metadata.finalizers", "metadata.generation"]);
});

test("managed field sets recognize resets and validate field managers", () => {
  const entry = { manager: "editor", operation: "Apply" as const, apiVersion: "v1", fieldsType: "FieldsV1" as const,
    fieldsV1: { "f:data": { "f:key": {} }, "f:items": { 'k:{"name":"one"}': { ".": {} }, "i:0": {}, 'v:"one"': {} } } };
  assert.equal(canDecodeManagedFields([entry]), true);
  assert.equal(canDecodeManagedFields([{ ...entry, fieldsV1: { "f:data": "invalid" } }]), false);
  assert.equal(canDecodeManagedFields([{ ...entry, fieldsV1: { "k:[]": {} } }]), false);
  assert.equal(canDecodeManagedFields([]), false);
  assert.equal(isManagedFieldsReset([]), true);
  assert.equal(isManagedFieldsReset([{}]), true);
  assert.equal(isManagedFieldsReset([entry]), false);
  assert.equal(validFieldManager("editor café"), true);
  assert.equal(validFieldManager("editor\n"), false);
  assert.equal(validFieldManager("é".repeat(65)), false);
  const invalid = object({ name: "config", namespace: "default", managedFields: [
    { ...entry, manager: "x\n", subresource: "x".repeat(257), operation: "Invalid" as "Apply", fieldsType: "Other" as "FieldsV1" },
  ] });
  assert.deepEqual(metadataCauses(invalid, true).map((cause) => cause.field), [
    "metadata.managedFields[0].operation", "metadata.managedFields[0].fieldsType",
    "metadata.managedFields[0].manager", "metadata.managedFields[0].subresource",
  ]);
});

test("managed fields accept reset values and reject malformed field-set keys", () => {
  assert.equal(isManagedFieldsReset([{ fieldsV1: null, time: null, manager: "" }]), true);
  assert.equal(isManagedFieldsReset([{ fieldsV1: {}, manager: "editor" }]), false);
  const entry = { manager: "editor", operation: "Apply", apiVersion: "v1", fieldsType: "FieldsV1" };
  assert.equal(canDecodeManagedFields([{ ...entry, fieldsV1: { "x:unknown": 1 } }]), true);
  assert.equal(canDecodeManagedFields([{ ...entry, operation: "Update" }]), true);
  assert.equal(canDecodeManagedFields([null]), false);
  for (const fieldsV1 of [{ x: {} }, { "i:not-an-index": {} }, { "k:{bad-json": {} }, { "v:not-json": {} }]) {
    assert.equal(canDecodeManagedFields([{ ...entry, fieldsV1 }]), false, JSON.stringify(fieldsV1));
  }

  const malformed = object({ name: "config", namespace: "", ownerReferences: [null, {}] as unknown as OwnerReference[], managedFields: [null, {}] as unknown as ManagedFieldsEntry[] });
  const fields = metadataCauses(malformed, true).map((cause) => cause.field);
  for (const field of [
    "metadata.namespace", "metadata.ownerReferences[0]", "metadata.ownerReferences[1].apiVersion",
    "metadata.managedFields[0]", "metadata.managedFields[1].operation",
  ]) assert.ok(fields.includes(field), field);

  const reset = object({ name: "config", namespace: "default", managedFields: [] });
  assert.deepEqual(metadataCauses(reset, true), []);
  assert.ok(metadataCauses(object({ name: "config" }), true).some((cause) => cause.field === "metadata.namespace"));
  const previousWithoutFinalizers = object({ name: "config", namespace: "default", deletionTimestamp: "2026-01-01T00:00:00Z" });
  assert.deepEqual(metadataCauses(object({ name: "config", namespace: "default", generation: 0 }), true,
    previousWithoutFinalizers), []);
});

test("annotation size limits count UTF-8 bytes", () => {
  const value = object({ name: "config", namespace: "default", annotations: { "example.com/note": "é".repeat(131_072) } });
  assert.ok(metadataCauses(value, true).some((cause) => cause.field === "metadata.annotations" && cause.reason === "FieldValueTooLong"));
  value.metadata.annotations = { "example.com/note": "é".repeat(100) };
  assert.deepEqual(metadataCauses(value, true), []);
});

test("metadata rejects malformed reference collections", () => {
  const malformed = object({
    name: "config",
    namespace: "default",
    ownerReferences: "invalid" as unknown as KubernetesObject["metadata"]["ownerReferences"],
    managedFields: "invalid" as unknown as KubernetesObject["metadata"]["managedFields"],
    finalizers: "invalid" as unknown as KubernetesObject["metadata"]["finalizers"],
  });
  const fields = metadataCauses(malformed, true).map((cause) => cause.field);
  for (const field of ["metadata.ownerReferences", "metadata.managedFields", "metadata.finalizers"]) {
    assert.ok(fields.includes(field), field);
  }
});
