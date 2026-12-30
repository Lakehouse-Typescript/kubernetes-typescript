import assert from "node:assert/strict";
import test from "node:test";
import { customResourceDefinitionSchemaCauses } from "../../../src/api/custom-resource-definition-schema.js";
import { validateCustomResourceListTypes } from "../../../src/api/custom-resource-list-types.js";
import { ApiError } from "../../../src/api/errors.js";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";

type Schema = Record<string, unknown>;

const root = "spec.versions[0].schema.openAPIV3Schema";
const object = (properties: Schema, more: Schema = {}): Schema => ({ type: "object", properties, ...more });
const list = (items: Schema, more: Schema = {}): Schema => ({ type: "array", items, ...more });

function definition(schema: Schema, version: Schema = {}): KubernetesObject {
  return {
    apiVersion: "apiextensions.k8s.io/v1", kind: "CustomResourceDefinition", metadata: { name: "widgets.example.com" },
    spec: { group: "example.com", scope: "Namespaced", names: { plural: "widgets", kind: "Widget" },
      versions: [{ name: "v1", served: true, storage: true, schema: { openAPIV3Schema: schema }, ...version }] },
  };
}

function problems(schema: Schema, version?: Schema): string[] {
  return customResourceDefinitionSchemaCauses(definition(schema, version)).map((cause) => `${cause.field?.slice(root.length + 1)}: ${cause.message}`);
}

/** Puts the schema under test at properties.spec and returns the problems relative to it. */
function specProblems(spec: Schema): string[] {
  return problems(object({ spec })).map((problem) => problem.replaceAll(root + ".", "").replace(/^properties\.spec\.?/, ""));
}

test("ordinary custom resource schemas are accepted", () => {
  assert.deepEqual(problems(object({
    apiVersion: { type: "string" }, kind: { type: "string" },
    metadata: object({ name: { type: "string", pattern: "^w-", maxLength: 20 } }),
    spec: object({
      size: { type: "integer", minimum: 1, default: 2 },
      target: { "x-kubernetes-int-or-string": true, anyOf: [{ type: "integer" }, { type: "string" }], pattern: "^\\d+%?$" },
      other: { "x-kubernetes-int-or-string": true, allOf: [{ anyOf: [{ type: "integer" }, { type: "string" }] }, { pattern: "(?i)^a" }] },
      labels: { type: "object", additionalProperties: { type: "string", default: "" } },
      open: { type: "object", additionalProperties: true, properties: { known: { type: "string" } } },
      tags: list({ type: "string" }, { "x-kubernetes-list-type": "set" }),
      groups: list({ type: "object", "x-kubernetes-map-type": "atomic", additionalProperties: { type: "string" } }, { "x-kubernetes-list-type": "set" }),
      ports: list(object({ name: { type: "string", default: "http" }, port: { type: "integer" } }, { required: ["port"] }),
        { "x-kubernetes-list-type": "map", "x-kubernetes-list-map-keys": ["name", "port"] }),
      template: { type: "object", "x-kubernetes-embedded-resource": true, "x-kubernetes-preserve-unknown-fields": true,
        default: { apiVersion: "v1", kind: "ConfigMap", data: { a: "b" } } },
      nested: object({ value: { type: "string", default: "x" } }, { default: {} }),
    }, { anyOf: [{ required: ["size"] }, { properties: { tags: { items: { minLength: 2 } } } }], not: { properties: { size: { maximum: 0 } } } }),
  }), { subresources: { status: {} } }), []);
});

test("schemas must be structural", () => {
  const cases: Array<[Schema, string[]]> = [
    [{ type: "array" }, ["items: must be specified"]],
    [{ type: "string", pattern: "(" }, ["pattern: must be a valid regular expression"]],
    [{ type: "object", anyOf: [{ type: "object" }] }, ["anyOf[0].type: must be empty to be structural"]],
    [{ type: "integer", oneOf: [{ minimum: 1, default: 0, description: "d", nullable: true }] }, [
      "oneOf[0].default: must be undefined to be structural", "oneOf[0].description: must be empty to be structural",
      "oneOf[0].nullable: must be false to be structural"]],
    [{ type: "integer", allOf: [{ "x-kubernetes-validations": [{ rule: "self > 1" }] }] },
      ["allOf[0].x-kubernetes-validations: must be empty to be structural"]],
    [{ type: "object", not: { properties: { missing: { minimum: 1 } } } },
      ["properties.missing: Required value: because it is defined in properties.spec.not.properties.missing"]],
    [{ type: "object", allOf: [{ items: { minimum: 1 } }] },
      ["items: Required value: because it is defined in properties.spec.allOf[0].items"]],
    [object({ metadata: { type: "object" } }, { anyOf: [{ properties: { metadata: { minProperties: 1 } } }] }),
      ["anyOf[0].properties.metadata: must not be specified in a nested context"]],
    [{ "x-kubernetes-int-or-string": true, "x-kubernetes-preserve-unknown-fields": true, "x-kubernetes-embedded-resource": true }, [
      "x-kubernetes-preserve-unknown-fields: must be false if x-kubernetes-int-or-string is true",
      "x-kubernetes-embedded-resource: must be false if x-kubernetes-int-or-string is true",
      "type: must be object if x-kubernetes-embedded-resource is true"]],
    [{ type: "object", "x-kubernetes-embedded-resource": true },
      ["properties: must not be empty if x-kubernetes-embedded-resource is true without x-kubernetes-preserve-unknown-fields"]],
    [{ type: "string", "x-kubernetes-embedded-resource": true, "x-kubernetes-preserve-unknown-fields": true, additionalProperties: { type: "string" } }, [
      "additionalProperties: must not be used if x-kubernetes-embedded-resource is set",
      "type: must be object if x-kubernetes-embedded-resource is true"]],
    [object({ kind: { type: "integer" }, metadata: { type: "string" } }, { "x-kubernetes-embedded-resource": true }),
      ["properties.kind.type: must be string", "properties.metadata.type: must be object"]],
  ];
  for (const [schema, expected] of cases) assert.deepEqual(specProblems(schema), expected, JSON.stringify(schema));
});

test("the schema root and its metadata are restricted", () => {
  assert.deepEqual(problems({ type: "object", additionalProperties: { type: "string" } }), ["additionalProperties: must not be used at the root"]);
  assert.deepEqual(problems({ type: "object", nullable: true }), ["nullable: cannot be true at the root"]);
  const implicit = "properties.metadata: must not specify anything other than name and generateName, but metadata is implicitly specified";
  assert.deepEqual(problems(object({ metadata: object({ labels: { type: "object" } }) })), [implicit]);
  assert.deepEqual(problems(object({ metadata: { type: "object", required: ["name"] } })), [implicit]);
  assert.deepEqual(problems(object({ metadata: object({ name: { type: "string", default: "x" } }) })),
    ["properties.metadata.properties.name.default: must not be set in top-level metadata"]);
  assert.deepEqual(problems(object({}, { anyOf: [{ required: ["spec"] }] })), []);
  const [withStatus] = customResourceDefinitionSchemaCauses(
    definition(object({}, { anyOf: [{ required: ["spec"] }] }), { subresources: { status: {} } }));
  assert.equal(withStatus?.field, root);
  assert.match(withStatus?.message ?? "", /if the status subresource is enabled$/);
});

test("unsupported and contradictory keywords are rejected", () => {
  const exclusive = "additionalProperties: additionalProperties and properties are mutual exclusive";
  const cases: Array<[Schema, string[]]> = [
    [list({ type: "string" }, { uniqueItems: true }), ["uniqueItems: cannot be set to true since the runtime complexity becomes quadratic"]],
    [{ type: "object", patternProperties: { a: { type: "string" } }, definitions: { a: {} } },
      ["patternProperties: patternProperties is not supported", "definitions: definitions is not supported"]],
    [{ type: "object", "x-kubernetes-preserve-unknown-fields": false }, ["x-kubernetes-preserve-unknown-fields: must be true or undefined"]],
    [object({ a: { type: "string" } }, { additionalProperties: { type: "string" } }), [exclusive]],
    [object({ a: { type: "string" } }, { additionalProperties: false }), [exclusive]],
    [object({ metadata: object({ labels: { type: "object", additionalProperties: { type: "string", default: "" } } }) }, { "x-kubernetes-embedded-resource": true }),
      ["properties.metadata.properties.labels.additionalProperties.default: must not be set inside additionalProperties applying to object metadata"]],
    [object({ metadata: { type: "object", "x-kubernetes-embedded-resource": true, "x-kubernetes-preserve-unknown-fields": true } }, { "x-kubernetes-embedded-resource": true }),
      ["properties.metadata.x-kubernetes-embedded-resource: must not be used inside of resource meta"]],
  ];
  for (const [schema, expected] of cases) assert.deepEqual(specProblems(schema), expected, JSON.stringify(schema));
});

test("list and map types need matching items and keys", () => {
  const map = (items: Schema, keys?: unknown[]): Schema =>
    list(items, { "x-kubernetes-list-type": "map", ...(keys === undefined ? {} : { "x-kubernetes-list-map-keys": keys }) });
  const atomic = "must be atomic as item of a list with x-kubernetes-list-type=set";
  const cases: Array<[Schema, string[]]> = [
    [{ type: "string", "x-kubernetes-list-type": "set" }, ["type: must be array if x-kubernetes-list-type is specified"]],
    [{ type: "string", "x-kubernetes-map-type": "atomic" }, ["type: must be object if x-kubernetes-map-type is specified"]],
    [{ type: "object", "x-kubernetes-map-type": "other" }, ["x-kubernetes-map-type: must be atomic or granular"]],
    [list({ type: "string" }, { "x-kubernetes-list-type": "other" }), ["x-kubernetes-list-type: must be atomic, set, or map"]],
    [list(object({ a: { type: "string" } }), { "x-kubernetes-list-map-keys": ["a"] }),
      ["x-kubernetes-list-type: must be map if x-kubernetes-list-map-keys is non-empty"]],
    [list({ type: "object" }, { "x-kubernetes-list-type": "set" }), ["items.x-kubernetes-map-type: " + atomic]],
    [list(list({ type: "string" }, { "x-kubernetes-list-type": "set" }), { "x-kubernetes-list-type": "set" }), ["items.x-kubernetes-list-type: " + atomic]],
    [list({ type: "string", nullable: true }, { "x-kubernetes-list-type": "set" }),
      ["items.nullable: cannot be nullable when x-kubernetes-list-type is set"]],
    [map(object({ a: { type: "string" } })), ["x-kubernetes-list-map-keys: must not be empty if x-kubernetes-list-type is map"]],
    [map({ type: "string" }, ["a"]), ["items.type: must be object if parent array's x-kubernetes-list-type is map"]],
    [map(object({ a: { type: "string" } }, { required: ["a"] }), ["a", "a", "b"]), [
      "x-kubernetes-list-map-keys: must not contain duplicate entries",
      "x-kubernetes-list-map-keys: entries must all be names of item properties"]],
    [map(object({ a: { type: "object" }, b: { type: "string", nullable: true } }, { required: ["a"] }), ["a", "b"]), [
      "items.properties.a.type: must be a scalar type if parent array's x-kubernetes-list-type is map",
      "items.properties.b.default: this property is in x-kubernetes-list-map-keys, so it must have a default or be a required property",
      "items.properties.b.nullable: this property is in x-kubernetes-list-map-keys, so it cannot be nullable"]],
  ];
  for (const [schema, expected] of cases) assert.deepEqual(specProblems(schema), expected, JSON.stringify(schema));
});

test("defaults must fit their schema", () => {
  const cases: Array<[Schema, string[]]> = [
    [{ type: "integer", default: "x" }, ["default: must be of type integer"]],
    [{ type: "integer", maximum: 3, default: 5 }, ["default: must be less than or equal to 3"]],
    [object({ x: { type: "string" } }, { default: { y: 1 } }), ["default: must not have unknown fields"]],
    [object({ x: { type: "string" } }, { required: ["x"], default: {} }), ["default.x: Required value"]],
    [list({ type: "string", enum: ["a"] }, { default: ["a", "b"] }), ["default[1]: Unsupported value: \"b\": supported values: \"a\""]],
    [list(object({ n: { type: "integer", default: 1.5 } })), ["items.properties.n.default: must be of type integer"]],
  ];
  for (const [schema, expected] of cases) {
    const reported = specProblems(schema);
    assert.equal(reported.length, expected.length, JSON.stringify(reported));
    expected.forEach((problem, index) => assert.ok(reported[index]?.startsWith(problem.split(": supported")[0]!), reported[index]));
  }
});

test("definitions that already break a rule can still be updated", () => {
  const old = definition(object({ spec: object({ tags: list({ type: "object" }, { "x-kubernetes-list-type": "set" }) }) }));
  const next = structuredClone(old);
  next.metadata.labels = { changed: "yes" };
  assert.equal(customResourceDefinitionSchemaCauses(next).length, 1);
  assert.deepEqual(customResourceDefinitionSchemaCauses(next, old), []);
  const worse = definition(object({ spec: object({ tags: list({ type: "object" }, { "x-kubernetes-list-type": "set" }), pattern: { type: "string", pattern: "(" } }) }));
  assert.deepEqual(customResourceDefinitionSchemaCauses(worse, old).map((cause) => cause.message), ["must be a valid regular expression"]);
});

test("set and map lists reject repeated entries", () => {
  const registry = new ResourceRegistry();
  const [resource] = registry.registerCustomResourceDefinition(definition(object({ spec: object({
    tags: list({ type: "string" }, { "x-kubernetes-list-type": "set" }),
    ports: list(object({ name: { type: "string" }, port: { type: "integer" }, tags: list({ type: "integer" }, { "x-kubernetes-list-type": "set" }) }),
      { "x-kubernetes-list-type": "map", "x-kubernetes-list-map-keys": ["name", "port"] }),
    plain: list({ type: "string" }),
    byZone: { type: "object", additionalProperties: list({ type: "string" }, { "x-kubernetes-list-type": "set" }) },
  }) })));
  const widget = (spec: Schema): KubernetesObject => ({ apiVersion: "example.com/v1", kind: "Widget", metadata: { name: "one" }, spec });
  const fields = (spec: Schema, previous?: Schema): string[] => {
    try {
      validateCustomResourceListTypes(resource!, widget(spec), previous === undefined ? undefined : widget(previous));
      return [];
    } catch (error) {
      assert.ok(error instanceof ApiError);
      assert.equal(error.code, 422);
      return (error.details.causes ?? []).map((cause) => `${cause.field}: ${cause.message}`);
    }
  };
  assert.deepEqual(fields({ tags: ["a", "b"], plain: ["a", "a"], ports: [{ name: "a", port: 1 }, { name: "a", port: 2 }, { port: 1 }] }), []);
  assert.deepEqual(fields({ tags: ["a", "b", "a", "a"] }), ["spec.tags[2]: Duplicate value: \"a\""]);
  assert.deepEqual(fields({ byZone: { west: ["x", "x"] } }), ["spec.byZone.west[1]: Duplicate value: \"x\""]);
  assert.deepEqual(fields({ ports: [{ name: "a", port: 1, tags: [1, 1] }, { port: 1, name: "a" }] }),
    ["spec.ports[1]: Duplicate value: {\"name\":\"a\",\"port\":1}", "spec.ports[0].tags[1]: Duplicate value: 1"]);
  assert.deepEqual(fields({ ports: [{}, null] }), ["spec.ports[1]: Duplicate value: {}"]);
  assert.deepEqual(fields({ ports: ["a"] }), ["spec.ports[0]: must be an object for an array of list-type map"]);
  assert.deepEqual(fields({ tags: ["a", "a"] }, { tags: ["b", "b"] }), []);
  assert.equal(fields({ tags: ["a", "a"] }, { tags: ["b"] }).length, 1);
});
