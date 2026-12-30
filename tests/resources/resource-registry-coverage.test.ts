import assert from "node:assert/strict";
import test from "node:test";
import {
  hasBuiltinOpenApiSchema,
  ResourceRegistry,
  validateCustomResourceStoredVersions,
  validateOpenApiObject,
  type ResourceDefinition,
} from "../../src/api/resources.js";
import { ApiError } from "../../src/api/errors.js";
import type { KubernetesObject } from "../../src/api/types.js";

function customDefinition(): KubernetesObject {
  return {
    apiVersion: "apiextensions.k8s.io/v1",
    kind: "CustomResourceDefinition",
    metadata: { name: "widgets.example.com" },
    spec: {
      group: "example.com",
      scope: "Namespaced",
      names: { plural: "widgets", singular: "widget", kind: "Widget" },
      versions: [
        { name: "v1", served: true, storage: true, schema: { openAPIV3Schema: {
          type: "object", properties: { spec: { type: "object", properties: { replicas: { type: "integer" } } } },
        } } },
        { name: "v2", served: false, storage: false, schema: { openAPIV3Schema: {
          type: "object", properties: { spec: { type: "object" } },
        } } },
      ],
    },
  };
}

test("resource registries replace duplicate keys and keep kind indexes in sync", () => {
  const first: ResourceDefinition = {
    apiVersion: "example.com/v1", group: "example.com", version: "v1", plural: "widgets",
    singularName: "widget", kind: "Widget", namespaced: true, verbs: ["get"],
  };
  const replacement: ResourceDefinition = { ...first, kind: "Replacement" };
  const registry = new ResourceRegistry([first, replacement]);
  assert.equal(registry.getByPlural("widgets", "example.com")?.kind, "Replacement");
  assert.equal(registry.getByKind("Widget", "example.com"), undefined);
  assert.equal(registry.getByKind("Replacement", "example.com")?.plural, "widgets");
});

test("custom resource registration tracks served and storage versions through replacement and removal", () => {
  const registry = new ResourceRegistry([]);
  const resources = registry.registerCustomResourceDefinition(customDefinition());
  assert.equal(registry.openApiV3Revision, 1);
  assert.equal(resources.length, 2);
  const [served, unserved] = resources;
  assert.ok(served);
  assert.ok(unserved);
  assert.equal(registry.getByPlural("widgets", "example.com", "v1")?.version, "v1");
  assert.equal(registry.getByPlural("widgets", "example.com", "v2"), undefined);
  assert.equal(registry.customResourceDefinitionResources("missing.example.com").length, 0);
  assert.equal(registry.customStorageResource(unserved)?.version, "v1");

  const builtin = new ResourceRegistry().getByPlural("pods");
  assert.ok(builtin);
  assert.equal(registry.customStorageResource(builtin), undefined);

  const v2Path = "/apis/example.com/v2/namespaces/{namespace}/widgets";
  const paths = (registry.openApiV2() as { paths: Record<string, unknown> }).paths;
  assert.equal(paths[v2Path], undefined);

  registry.registerCustomResourceDefinition(customDefinition());
  assert.equal(registry.openApiV3Revision, 3);
  assert.equal(registry.customResourceDefinitionResources("widgets.example.com").length, 2);
  assert.equal(registry.removeCustomResourceDefinition("widgets.example.com").length, 2);
  assert.equal(registry.openApiV3Revision, 4);
  assert.deepEqual(registry.customResourceDefinitionResources("widgets.example.com"), []);
  assert.deepEqual(registry.removeCustomResourceDefinition("widgets.example.com"), []);
  assert.equal(registry.getByPlural("widgets", "example.com", "v1"), undefined);
});

test("OpenAPI schema helpers handle built-in, missing, and unknown schemas", () => {
  const registry = new ResourceRegistry();
  const pod = registry.getByPlural("pods");
  assert.ok(pod);
  assert.equal(hasBuiltinOpenApiSchema(pod, "1.37"), true);
  assert.equal(hasBuiltinOpenApiSchema({ ...pod, schemaName: undefined }, "1.37"), false);
  assert.equal(hasBuiltinOpenApiSchema({ ...pod, schemaName: "missing.Schema" }, "1.37"), false);

  const value = { apiVersion: "example.com/v1", kind: "Widget", metadata: { name: "sample" }, spec: { extra: true } };
  assert.equal(validateOpenApiObject(value, "missing.Schema", "Widget", "sample", { fieldValidation: "Strict" }), value);
});

test("custom resource schema validation handles missing types, malformed branches, and depth limits", () => {
  const invalidSchemas: Array<[Record<string, unknown>, string[]]> = [
    [{ properties: { spec: { type: "object" } } }, ["spec.versions[0].schema.openAPIV3Schema.type"]],
    [{ type: "object", properties: { invalid: "not-a-schema" }, allOf: "invalid" }, [
      "spec.versions[0].schema.openAPIV3Schema.properties.invalid",
      "spec.versions[0].schema.openAPIV3Schema.allOf",
    ]],
  ];
  for (const [schema, expectedFields] of invalidSchemas) {
    const definition = customDefinition();
    (definition.spec!.versions as Array<Record<string, unknown>>)[0]!.schema = { openAPIV3Schema: schema };
    assert.throws(() => new ResourceRegistry([]).validateCustomResourceDefinition(definition), (error: unknown) => {
      assert.ok(error instanceof ApiError);
      for (const field of expectedFields) assert.ok(error.details.causes?.some((cause) => cause.field === field), field);
      return true;
    });
  }

  let nested: Record<string, unknown> = { type: "string" };
  for (let index = 0; index < 132; index += 1) nested = { type: "object", properties: { next: nested } };
  const deep = customDefinition();
  (deep.spec!.versions as Array<Record<string, unknown>>)[0]!.schema = {
    openAPIV3Schema: { type: "object", properties: { nested } },
  };
  assert.throws(() => new ResourceRegistry([]).validateCustomResourceDefinition(deep), (error: unknown) =>
    error instanceof ApiError && error.details.causes?.some((cause) => cause.message?.includes("maximum schema nesting depth")) === true);
});

test("stored-version validation handles malformed spec arrays and optional storage checks", () => {
  const definition = customDefinition();
  definition.spec!.versions = "invalid";
  definition.status = { storedVersions: ["v1"] };
  assert.throws(() => validateCustomResourceStoredVersions(definition), ApiError);

  const noStorageVersion: KubernetesObject = {
    apiVersion: "apiextensions.k8s.io/v1", kind: "CustomResourceDefinition", metadata: { name: "widgets.example.com" },
    spec: { versions: [{ name: "v1", storage: false }] },
    status: { storedVersions: ["v1"] },
  };
  assert.doesNotThrow(() => validateCustomResourceStoredVersions(noStorageVersion, false));
  assert.throws(() => validateCustomResourceStoredVersions(noStorageVersion), ApiError);
});
