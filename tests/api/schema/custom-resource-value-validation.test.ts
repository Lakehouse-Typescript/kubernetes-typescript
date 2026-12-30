import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { normalizeObject, ResourceRegistry, type ResourceDefinition } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";

function customResource(spec: Record<string, unknown>): ResourceDefinition {
  const registry = new ResourceRegistry();
  registry.registerCustomResourceDefinition({
    apiVersion: "apiextensions.k8s.io/v1", kind: "CustomResourceDefinition", metadata: { name: "widgets.example.com" },
    spec: {
      group: "example.com", scope: "Namespaced", names: { plural: "widgets", singular: "widget", kind: "Widget" },
      versions: [{ name: "v1", served: true, storage: true, schema: { openAPIV3Schema: { type: "object", properties: { spec } } } }],
    },
  } as unknown as KubernetesObject);
  const resource = registry.getByPlural("widgets", "example.com", "v1");
  assert.ok(resource);
  return resource;
}

function causes(resource: ResourceDefinition, spec: unknown, previous?: unknown): string[] {
  const object = (value: unknown): KubernetesObject =>
    ({ apiVersion: "example.com/v1", kind: "Widget", metadata: { name: "one", namespace: "default" }, spec: value }) as KubernetesObject;
  try {
    normalizeObject(object(spec), resource, "default", previous === undefined ? {} : { previous: object(previous) });
    return [];
  } catch (error) {
    assert.ok(error instanceof ApiError);
    assert.equal(error.code, 422);
    return (error.toStatus().details as { causes: Array<{ field: string; message: string }> }).causes
      .map(({ field, message }) => field + ": " + message);
  }
}

test("custom resources enforce oneOf, anyOf, allOf and not", () => {
  const resource = customResource({
    type: "object",
    properties: { a: { type: "string" }, b: { type: "string" }, c: { type: "integer" }, d: { type: "string" } },
    oneOf: [{ required: ["a"] }, { required: ["b"] }],
    not: { required: ["d"] },
  });
  assert.deepEqual(causes(resource, { a: "x" }), []);
  assert.deepEqual(causes(resource, { c: 1 }).map((cause) => cause.split(":")[0]), ["spec", "spec.a"]);
  assert.match(causes(resource, { c: 1 })[0]!, /oneOf\)\. Found none valid/);
  assert.match(causes(resource, { a: "x", b: "y" })[0]!, /oneOf\)\. Found 2 valid alternatives/);
  assert.match(causes(resource, { a: "x", d: "y" })[0]!, /must not validate the schema \(not\)/);

  const values = customResource({
    type: "object",
    properties: {
      port: { "x-kubernetes-int-or-string": true, anyOf: [{ type: "integer" }, { type: "string" }], pattern: "^[0-9]+$" },
      name: { type: "string", allOf: [{ minLength: 2 }, { pattern: "^[a-z]+$" }] },
      any: { type: "string", anyOf: [{ enum: ["x"] }, { pattern: "^y" }] },
    },
  });
  assert.deepEqual(causes(values, { port: 80, name: "ab", any: "yes" }), []);
  assert.deepEqual(causes(values, { port: "80", any: "x" }), []);
  assert.match(causes(values, { port: "http" })[0]!, /^spec\.port: must match pattern/);
  assert.match(causes(values, { name: "A" })[0]!, /must validate all the schemas \(allOf\)\. None validated/);
  assert.match(causes(values, { name: "a" })[0]!, /must validate all the schemas \(allOf\)$/);
  assert.match(causes(values, { any: "z" })[0]!, /must validate at least one schema \(anyOf\)/);
});

test("properties below anyOf restrict objects only", () => {
  const resource = customResource({
    type: "object", "x-kubernetes-preserve-unknown-fields": true,
    anyOf: [{ properties: { size: { minimum: 10 } }, required: ["size"] }, { properties: { size: { maximum: 1 } } }],
    properties: { size: { type: "integer" } },
  });
  assert.deepEqual(causes(resource, { size: 12, other: { kept: true } }), []);
  assert.deepEqual(causes(resource, { size: 0 }), []);
  assert.match(causes(resource, { size: 5 })[0]!, /anyOf/);
});

test("custom resources enforce exclusive bounds, multipleOf and null list items", () => {
  const resource = customResource({
    type: "object",
    properties: {
      low: { type: "number", minimum: 1, exclusiveMinimum: true }, high: { type: "number", maximum: 5, exclusiveMaximum: true },
      step: { type: "integer", multipleOf: 3 }, tenth: { type: "number", multipleOf: 0.1 },
      list: { type: "array", items: { type: "string" } }, optional: { type: "array", items: { type: "string", nullable: true } },
    },
  });
  assert.deepEqual(causes(resource, { low: 1.5, high: 4.9, step: 9, tenth: 0.3, list: ["a"], optional: [null] }), []);
  assert.deepEqual(causes(resource, { low: 1, high: 5, step: 4, tenth: 0.35, list: ["a", null] }), [
    "spec.low: must be greater than 1", "spec.high: must be less than 5", "spec.step: must be a multiple of 3",
    "spec.tenth: must be a multiple of 0.1", "spec.list[1]: must be of type string",
  ]);
});

test("updates tolerate errors only in values that they leave alone", () => {
  const resource = customResource({
    type: "object",
    properties: {
      step: { type: "integer", multipleOf: 3 }, other: { type: "string" },
      rows: {
        type: "array", "x-kubernetes-list-type": "map", "x-kubernetes-list-map-keys": ["name"],
        items: { type: "object", required: ["name"], properties: { name: { type: "string" }, size: { type: "integer", multipleOf: 2 } } },
      },
    },
  });
  const old = { step: 4, rows: [{ name: "a", size: 3 }, { name: "b", size: 2 }] };
  assert.deepEqual(causes(resource, { ...old, other: "new" }, old), []);
  assert.deepEqual(causes(resource, { ...old, rows: [...old.rows].reverse() }, old), []);
  assert.deepEqual(causes(resource, { ...old, step: 5 }, old), ["spec.step: must be a multiple of 3"]);
  assert.deepEqual(causes(resource, { ...old, rows: [{ name: "a", size: 5 }] }, old), ["spec.rows[0].size: must be a multiple of 2"]);
});
