import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { normalizeObject, type ResourceDefinition } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";

function resource(openApiSchema: Record<string, unknown>): ResourceDefinition {
  return {
    apiVersion: "example.com/v1",
    group: "example.com",
    version: "v1",
    plural: "widgets",
    singularName: "widget",
    kind: "Widget",
    namespaced: true,
    verbs: ["create", "get", "list", "update"],
    openApiSchema,
  };
}

function normalize(openApiSchema: Record<string, unknown>, value: KubernetesObject): KubernetesObject {
  return normalizeObject(value, resource(openApiSchema), "test", { fieldValidation: "Strict" });
}

function nestedSchema(depth: number): Record<string, unknown> {
  let schema: Record<string, unknown> = { type: "string" };
  for (let index = 0; index < depth; index += 1) schema = { type: "object", properties: { next: schema } };
  return schema;
}

function nestedValue(depth: number): Record<string, unknown> {
  let value: Record<string, unknown> = { next: "end" };
  for (let index = 1; index < depth; index += 1) value = { next: value };
  return value;
}

test("schema validation applies defaults and handles unrecognized or inferred schema types", () => {
  const normalized = normalize({
    type: "object",
    properties: {
      spec: { type: "object", properties: {
        defaulted: { type: "string", default: "from-schema" },
        unknownType: { type: "vendor-specific", enum: ["kept"] },
        inferredObject: { properties: { value: { type: "string" } } },
        openObject: {},
      } },
    },
    additionalProperties: true,
  }, {
    apiVersion: "example.com/v1",
    kind: "Widget",
    metadata: { name: "sample" },
    spec: { unknownType: "kept", inferredObject: { value: "ok" }, openObject: { extension: true } },
  });
  assert.deepEqual(normalized.spec, {
    defaulted: "from-schema",
    unknownType: "kept",
    inferredObject: { value: "ok" },
    openObject: { extension: true },
  });
});

test("custom schemas are evaluated after changes and count Unicode characters", () => {
  const field: Record<string, unknown> = { type: "string", minLength: 2, maxLength: 2, default: "🦊a" };
  const schema = { type: "object", additionalProperties: true, properties: { value: field } };
  const value: KubernetesObject = { apiVersion: "example.com/v1", kind: "Widget", metadata: { name: "sample" } };
  assert.equal(normalize(schema, value).value, "🦊a");
  field.default = "bb";
  assert.equal(normalize(schema, value).value, "bb");
  assert.equal(normalize(schema, { ...value, value: "🦊a" }).value, "🦊a");
  field.maxLength = 1;
  assert.throws(() => normalize(schema, { ...value, value: "🦊a" }), (error: unknown) =>
    error instanceof ApiError && error.details.causes?.some((cause) => cause.field === "value") === true);
});

test("schema validation retains special property names as own values", () => {
  const properties = JSON.parse('{"__proto__":{"type":"string"},"constructor":{"type":"string"}}') as Record<string, unknown>;
  const value = JSON.parse('{"apiVersion":"example.com/v1","kind":"Widget","metadata":{"name":"sample"},"__proto__":"kept","constructor":"kept"}') as KubernetesObject;
  const result = normalize({ type: "object", properties, additionalProperties: true }, value);
  assert.equal(Object.hasOwn(result, "__proto__"), true);
  assert.equal(result["__proto__"], "kept");
  assert.equal(result.constructor, "kept");
  assert.equal(Object.getPrototypeOf(result), Object.prototype);
});

test("schema validation bounds the number of reported causes", () => {
  const required = Array.from({ length: 110 }, (_, index) => `field${index}`);
  const properties = Object.fromEntries(required.map((name) => [name, { type: "string" }]));
  assert.throws(() => normalize({
    type: "object",
    properties,
    required,
    additionalProperties: true,
  }, { apiVersion: "example.com/v1", kind: "Widget", metadata: { name: "many-errors" } }), (error: unknown) => {
    assert.ok(error instanceof ApiError);
    assert.equal(error.details.causes?.length, 100);
    return true;
  });
});

test("schema validation rejects an invalid regular expression and excessive depth", () => {
  assert.throws(() => normalize({
    type: "object",
    properties: { value: { type: "string", pattern: "[" } },
    additionalProperties: true,
  }, {
    apiVersion: "example.com/v1",
    kind: "Widget",
    metadata: { name: "invalid-pattern" },
    value: "anything",
  }), (error: unknown) => error instanceof ApiError &&
    error.details.causes?.some((cause) => cause.field === "value" && cause.message?.includes("invalid validation pattern")) === true);

  const depth = 132;
  assert.throws(() => normalize({
    type: "object",
    properties: { nested: nestedSchema(depth) },
    additionalProperties: true,
  }, {
    apiVersion: "example.com/v1",
    kind: "Widget",
    metadata: { name: "deep-schema" },
    nested: nestedValue(depth),
  }), (error: unknown) => error instanceof ApiError &&
    error.details.causes?.some((cause) => cause.message?.includes("maximum schema nesting depth")) === true);
});
