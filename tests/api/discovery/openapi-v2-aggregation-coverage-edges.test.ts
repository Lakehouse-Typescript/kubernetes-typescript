import assert from "node:assert/strict";
import test from "node:test";
import { convertOpenApiV2ToV3, filterOpenApiV2ForApiService, mergeOpenApiV2Documents } from "../../../src/api/openapi-v2-aggregation.js";

function at(value: unknown, ...keys: string[]): unknown {
  for (const key of keys) {
    if (typeof value !== "object" || value === null) return undefined;
    value = (value as Record<string, unknown>)[key];
  }
  return value;
}

test("OpenAPI filtering rejects unusable inputs and follows cyclic reference graphs safely", () => {
  assert.equal(filterOpenApiV2ForApiService(null, "", "v1"), undefined);
  assert.equal(filterOpenApiV2ForApiService({ paths: { "/other/v1/pods": {} } }, "", "v1"), undefined);
  const recursive: Record<string, unknown> = {};
  recursive.self = recursive;
  recursive.value = { $ref: "#/definitions/Recursive" };
  const result = filterOpenApiV2ForApiService({ paths: { "/apis/apps/v1/deployments": {} }, definitions: { Recursive: recursive } },
    "apps", "v1");
  assert.equal(at(result, "definitions", "Recursive", "self"), at(result, "definitions", "Recursive"));
  assert.deepEqual(at(convertOpenApiV2ToV3({ swagger: "2.0", paths: "invalid" }), "paths"), {});
});

test("OpenAPI conversion skips invalid references and handles nonstandard parameter forms", () => {
  const result = convertOpenApiV2ToV3({
    swagger: "2.0",
    definitions: { List: [{ type: "string" }] },
    paths: {
      "x-note": { retained: true },
      "/invalid": null,
      "/edge": {
        parameters: [null, { $ref: "#/parameters/Loop" }, { $ref: "#/parameters/Missing" }],
        get: null,
        post: {
          parameters: [
            { $ref: "#/parameters/Payload" },
            { $ref: "#/parameters/FormWithoutName" },
            { name: "tags", in: "query", type: "array", collectionFormat: "unusual", items: { type: "string" } },
          ],
          consumes: "invalid",
          produces: ["application/json"],
          responses: {
            "200": { $ref: "#/responses/Loop" },
            "201": { description: "created", headers: { Ignored: null, Tags: {
              type: "array", items: { type: "string" }, collectionFormat: "pipes",
            } } },
            default: null,
          },
        },
      },
      "/fallback": { post: {
        parameters: [
          { $ref: "#/parameters/FormList" },
          { $ref: "#/parameters/FormUnknown" },
          { $ref: "#/parameters/FormSsv" },
          { $ref: "#/parameters/FormFile" },
          { name: "pathIds", in: "path", type: "array", collectionFormat: "csv", items: { type: "string" } },
          { name: "queryIds", in: "query", type: "array", collectionFormat: "csv", items: { type: "string" } },
          { name: "bad-schema", in: "query", type: "string", schema: 2 },
        ],
        consumes: [],
        produces: [],
        responses: {
          "200": { schema: { type: "file" } },
          "404": { $ref: "#/responses/Missing" },
          default: null,
        },
      } },
      "/body-without-schema": { post: { parameters: [{ $ref: "#/parameters/MissingBody" }] } },
      "/url-form": { post: { parameters: [
        { $ref: "#/parameters/FormList" }, { $ref: "#/parameters/FormUnknown" },
      ], consumes: [] } },
    },
    parameters: {
      Loop: { $ref: "#/parameters/Loop" },
      Payload: { name: "body", in: "body", required: true, schema: { type: "object" } },
      MissingBody: { name: "body-without-schema", in: "body" },
      FormWithoutName: { in: "formData", type: "string" },
      Array: { name: "items", in: "query", type: "array", collectionFormat: "unknown", items: { type: "string" } },
      FormList: { name: "tags", in: "formData", type: "array", description: "tags", "x-form-note": true, items: { type: "string" } },
      FormUnknown: { name: "mode", in: "formData", type: "array", collectionFormat: "odd", items: { type: "string" } },
      FormSsv: { name: "words", in: "formData", type: "array", collectionFormat: "ssv", items: { type: "string" } },
      FormFile: { name: "file", in: "formData", type: "file" },
      PathCsv: { name: "pathIds", in: "path", type: "array", collectionFormat: "csv", items: { type: "string" } },
      QueryCsv: { name: "queryIds", in: "query", type: "array", collectionFormat: "csv", items: { type: "string" } },
      BadSchema: { name: "bad-schema", in: "query", type: "string", schema: 2 },
      WithSchema: { name: "with-schema", in: "query", schema: { type: "string" } },
      Invalid: null,
    },
    responses: { Loop: { $ref: "#/responses/Loop" }, Invalid: null },
    securityDefinitions: {
      UnknownFlow: { type: "oauth2", flow: "unknown", scopes: "invalid" },
      MalformedFlow: { type: "oauth2", flow: 2, scopes: {} },
      Invalid: null,
    },
  });

  assert.equal(at(result, "paths", "/invalid"), undefined);
  assert.equal(at(result, "paths", "/edge", "get"), null);
  assert.equal(at(result, "paths", "/edge", "post", "requestBody", "required"), true);
  assert.ok(at(result, "paths", "/edge", "post", "requestBody", "content", "*/*"));
  assert.equal(at(result, "paths", "/edge", "post", "parameters", "0", "x-swagger-collection-format"), "unusual");
  assert.equal(at(result, "paths", "/edge", "post", "responses", "200", "$ref"), "#/components/responses/Loop");
  assert.equal(at(result, "paths", "/edge", "post", "responses", "201", "headers", "Tags", "schema", "items", "type"), "string");
  assert.equal(at(result, "paths", "/fallback", "post", "requestBody", "required"), undefined);
  assert.equal(at(result, "paths", "/body-without-schema", "post", "requestBody"), undefined);
  assert.ok(at(result, "paths", "/fallback", "post", "requestBody", "content", "multipart/form-data"));
  assert.ok(at(result, "paths", "/url-form", "post", "requestBody", "content", "application/x-www-form-urlencoded"));
  assert.equal(at(result, "paths", "/fallback", "post", "parameters", "0", "style"), "simple");
  assert.equal(at(result, "paths", "/fallback", "post", "parameters", "1", "style"), "form");
  assert.equal(at(result, "paths", "/fallback", "post", "responses", "200", "content", "application/json", "schema", "format"), "binary");
  assert.equal(at(result, "components", "securitySchemes", "UnknownFlow", "flows"), undefined);
  assert.equal(at(result, "components", "securitySchemes", "Invalid"), undefined);
  assert.equal(at(result, "components", "schemas", "List", "0", "type"), "string");
});

test("OpenAPI conversion retains external references and initializes malformed merge paths", () => {
  const externalReference = "schemas.yaml#/definitions/External";
  const converted = convertOpenApiV2ToV3({
    swagger: "2.0",
    paths: { "/external": { get: { parameters: [{
      name: "include", in: "query", type: "string", "x-example": { $ref: externalReference },
    }] } } },
  });
  assert.equal(at(converted, "paths", "/external", "get", "parameters", "0", "x-example", "$ref"), externalReference);

  const merged = mergeOpenApiV2Documents({ paths: null }, [{ paths: { "/added": { get: {} } } }]);
  assert.deepEqual(at(merged, "paths", "/added", "get"), {});
});

test("OpenAPI merging resolves occupied suffixes and malformed component metadata", () => {
  const extension = "x-kubernetes-group-version-kind";
  const base = {
    paths: { "/base": { get: {} } },
    definitions: {
      Thing: { type: "string" },
      Thing_v3: { type: "number" },
      Equivalent: { type: "string" },
      Equivalent_v2: { type: "number" },
      Primitive: "old",
      PrimitiveSame: "same",
      SharedShape: { type: "object", [extension]: "malformed" },
      SharedNew: { type: "object" },
      Shared: { type: "object", [extension]: [{ group: "", version: "v1", kind: "Existing" }] },
    },
    securityDefinitions: { token: { type: "basic" } },
  };
  const incoming = {
    paths: {
      "/base": { get: { summary: "ignored" } },
      "/invalid": null,
      "/new": { get: { security: [null, { token: [] }], schema: { $ref: "#/definitions/Thing" } } },
    },
    definitions: {
      Thing: { type: "integer" },
      Thing_v2: { type: "boolean" },
      Equivalent: { type: "number" },
      Primitive: { type: "string" },
      PrimitiveSame: "same",
      SharedShape: { type: "object", [extension]: [{ group: "apps", version: "v1", kind: "New" }] },
      SharedNew: { type: "object", [extension]: [{ group: "apps", version: "v1", kind: "First" }] },
      Shared: { type: "object", [extension]: [null, { group: "apps", version: "v1", kind: "Incoming" }] },
    },
    securityDefinitions: { token: { type: "apiKey", name: "Authorization", in: "header" } },
  };
  const merged = mergeOpenApiV2Documents(base, [incoming, { paths: { "/base": { delete: {} } } }, { paths: "invalid" }]);
  assert.equal(at(merged, "paths", "/new", "get", "schema", "$ref"), "#/definitions/Thing_v4");
  assert.deepEqual(at(merged, "paths", "/new", "get", "security"), [null, { token_v2: [] }]);
  assert.equal(at(merged, "definitions", "Thing_v4", "type"), "integer");
  assert.equal(at(merged, "definitions", "Equivalent_v2", "type"), "number");
  assert.deepEqual(at(merged, "definitions", "Primitive_v2"), { type: "string" });
  assert.equal(at(merged, "definitions", "PrimitiveSame"), "same");
  assert.equal(at(merged, "paths", "/base", "delete"), undefined);
  assert.equal(at(merged, "definitions", "Shared", extension)?.constructor, Array);
});
