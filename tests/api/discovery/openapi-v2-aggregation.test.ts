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

test("OpenAPI filtering retains service paths and reusable definitions", () => {
  const source = { swagger: "2.0", paths: {
    "/api/v1/pods": { get: { responses: { "200": { schema: { $ref: "#/definitions/Pod~1v1" } } } } },
    "/apis/apps/v1/deployments": { get: { responses: { "200": { schema: { $ref: "#/definitions/Deployment" } } } } },
    "x-kubernetes-group-version-kind": ["extension"],
  }, definitions: { "Pod/v1": { type: "object" }, Deployment: { type: "object" }, Unused: { type: "string" } } };
  const filtered = filterOpenApiV2ForApiService(source, "", "v1");
  assert.deepEqual(Object.keys(filtered?.paths as object), ["/api/v1/pods", "x-kubernetes-group-version-kind"]);
  assert.deepEqual(Object.keys(filtered?.definitions as object), ["Pod/v1", "Unused"]);
  (at(filtered, "definitions", "Unused") as { type: string }).type = "integer";
  assert.equal(source.definitions.Unused.type, "string");
  assert.equal(filterOpenApiV2ForApiService(source, "batch", "v1"), undefined);
  assert.equal(filterOpenApiV2ForApiService({ paths: [] }, "", "v1"), undefined);
});

test("OpenAPI merging resolves component conflicts and updates dependent references", () => {
  const extension = "x-kubernetes-group-version-kind";
  const base = { swagger: "2.0", security: [{ token: [] }], paths: { "/base": { get: {} } },
    definitions: {
      Item: { type: "string" }, Parent: { properties: { item: { $ref: "#/definitions/Item" } } },
      Shared: { type: "object", [extension]: [{ group: "", version: "v1", kind: "One" }] },
      "a/b~c": { type: "string" },
    }, parameters: { limit: { in: "query", type: "string" } },
    responses: { result: { description: "old" } }, securityDefinitions: { token: { type: "basic" } } };
  const incoming = { swagger: "2.0", security: [{ token: [] }], produces: ["application/json"],
    paths: { "/base": { get: { summary: "ignored" } }, "/new": { get: { parameters: [{ $ref: "#/parameters/limit" }],
      responses: { "200": { $ref: "#/responses/result" } },
      schema: [{ $ref: "#/definitions/Parent" }, { $ref: "#/definitions/a~1b~0c/properties/name" }, { $ref: "https://example.test/schema" }] } } },
    definitions: {
      Item: { type: "integer" }, Parent: { properties: { item: { $ref: "#/definitions/Item" } } },
      Shared: { type: "object", [extension]: [{ group: "apps", version: "v1", kind: "Two" }] },
      "a/b~c": { type: "integer" },
    }, parameters: { limit: { in: "query", type: "integer" } },
    responses: { result: { description: "new", schema: { $ref: "#/definitions/Item" } } },
    securityDefinitions: { token: { type: "apiKey", in: "header", name: "Authorization" } } };
  const merged = mergeOpenApiV2Documents(base, [incoming]);
  assert.deepEqual(at(merged, "paths", "/base"), { get: {} });
  const operation = at(merged, "paths", "/new", "get");
  assert.deepEqual(at(operation, "parameters"), [{ $ref: "#/parameters/limit_v2" }]);
  assert.equal(at(operation, "responses", "200", "$ref"), "#/responses/result_v2");
  assert.deepEqual(at(operation, "security"), [{ token_v2: [] }]);
  assert.deepEqual(at(operation, "produces"), ["application/json"]);
  assert.deepEqual(at(operation, "schema"), [{ $ref: "#/definitions/Parent_v2" },
    { $ref: "#/definitions/a~1b~0c_v2/properties/name" }, { $ref: "https://example.test/schema" }]);
  assert.equal(at(merged, "definitions", "Parent_v2", "properties", "item", "$ref"), "#/definitions/Item_v2");
  assert.deepEqual(at(merged, "definitions", "Shared", extension), [{ group: "", version: "v1", kind: "One" },
    { group: "apps", version: "v1", kind: "Two" }]);
  assert.equal(incoming.paths["/new"].get.responses["200"].$ref, "#/responses/result");
  assert.equal(Object.hasOwn(base.definitions, "Item_v2"), false);
  assert.deepEqual(mergeOpenApiV2Documents(null, []), { paths: {}, definitions: {}, parameters: {} });
});

test("OpenAPI merging keeps conflict-free results independent of the input", () => {
  const incoming = {
    swagger: "2.0",
    produces: ["application/json"],
    paths: { "/new": { get: { responses: { "200": { schema: { $ref: "#/definitions/Item" } } } } } },
    definitions: { Item: { type: "object", properties: { value: { type: "string" } } } },
  };
  const original = structuredClone(incoming);
  const merged = mergeOpenApiV2Documents({ swagger: "2.0", paths: {}, definitions: {} }, [incoming]);
  (at(merged, "definitions", "Item", "properties", "value") as { type: string }).type = "integer";
  (at(merged, "paths", "/new", "get", "produces") as string[]).push("application/yaml");
  assert.deepEqual(incoming, original);
});

test("OpenAPI conversion handles schemas, parameters, responses and security", () => {
  const source = { swagger: "2.0", info: { title: "Example", version: "v1" }, produces: ["application/json"],
    consumes: ["application/json"], externalDocs: { url: "https://example.test" }, tags: [{ name: "test" }],
    security: [{ basic: [] }], "x-extra": { value: 1 },
    definitions: { Item: { type: "object", discriminator: "kind", properties: {
      kind: { type: "string", "x-nullable": true }, count: { type: "string", format: "int-or-string" },
      files: { type: "array", items: { type: "file" } }, child: { $ref: "#/definitions/Item" },
    }, additionalProperties: false } },
    parameters: { Body: { name: "body", in: "body", required: true, schema: { $ref: "#/definitions/Item" } },
      Limit: { name: "limit", in: "query", type: "integer", minimum: 0 },
      Loop: { $ref: "#/parameters/Loop" } },
    responses: { Result: { description: "ok", schema: { $ref: "#/definitions/Item" },
      headers: { "X-Count": { type: "integer", description: "count" } }, examples: { "application/json": { count: 1 } } } },
    securityDefinitions: { basic: { type: "basic" }, oauth: { type: "oauth2", flow: "accessCode",
      authorizationUrl: "https://example.test/authorize", tokenUrl: "https://example.test/token", scopes: { read: "Read" } },
      key: { type: "apiKey", in: "header", name: "X-Key" } },
    paths: { "/items/{id}": { parameters: [{ $ref: "#/parameters/Body" }, { name: "id", in: "path", type: "string" }],
      post: { parameters: [{ $ref: "#/parameters/Limit" }, { name: "tags", in: "query", type: "array", items: { type: "string" }, collectionFormat: "multi" }],
        produces: ["application/yaml"], responses: { "200": { $ref: "#/responses/Result" } } },
      get: { responses: { "200": { $ref: "#/responses/Result" } } } }, "x-note": "retained" } };
  const result = convertOpenApiV2ToV3(source);
  assert.equal(result?.openapi, "3.0.0");
  const item = at(result, "components", "schemas", "Item");
  assert.deepEqual(at(item, "discriminator"), { propertyName: "kind" });
  assert.equal(at(item, "properties", "kind", "nullable"), true);
  assert.deepEqual(at(item, "properties", "count", "oneOf"), [{ type: "integer" }, { type: "string" }]);
  assert.deepEqual(at(item, "properties", "files", "items"), { type: "string", format: "binary" });
  assert.equal(at(item, "properties", "child", "$ref"), "#/components/schemas/Item");
  assert.equal(at(result, "components", "parameters", "Body"), undefined);
  assert.deepEqual(at(result, "components", "parameters", "Limit", "schema"), { type: "integer", minimum: 0 });
  const post = at(result, "paths", "/items/{id}", "post");
  assert.equal(at(post, "requestBody", "content", "application/json", "schema", "$ref"), "#/components/schemas/Item");
  assert.deepEqual(at(post, "parameters", "1"), { name: "tags", in: "query", schema: { type: "array", items: { type: "string" } }, style: "form", explode: true });
  assert.equal(at(post, "responses", "200", "content", "application/yaml", "schema", "$ref"), "#/components/schemas/Item");
  assert.deepEqual(at(post, "responses", "200", "headers", "X-Count", "schema"), { type: "integer" });
  assert.equal(at(result, "paths", "/items/{id}", "get", "responses", "200", "$ref"), "#/components/responses/Result");
  assert.deepEqual(at(result, "components", "securitySchemes", "basic"), { type: "http", scheme: "basic" });
  assert.deepEqual(at(result, "components", "securitySchemes", "oauth", "flows", "authorizationCode", "scopes"), { read: "Read" });
  assert.equal(at(result, "paths", "x-note"), "retained");
  assert.equal(convertOpenApiV2ToV3({ swagger: "1.2" }), undefined);
});

test("OpenAPI conversion preserves form encodings and parameter collection formats", () => {
  const result = convertOpenApiV2ToV3({ swagger: "2.0", paths: { "/upload": { post: {
    consumes: ["application/x-www-form-urlencoded", "multipart/form-data"], parameters: [
      { name: "file", in: "formData", type: "file", required: true },
      { name: "tags", in: "formData", type: "array", items: { type: "string" }, collectionFormat: "pipes" },
      { name: "words", in: "query", type: "array", items: { type: "string" }, collectionFormat: "ssv" },
      { name: "ids", in: "query", type: "array", items: { type: "integer" }, collectionFormat: "pipes" },
      { name: "path", in: "path", type: "array", items: { type: "string" } },
    ], responses: { "204": { description: "empty" } },
  } } } });
  const post = at(result, "paths", "/upload", "post");
  const form = at(post, "requestBody", "content", "application/x-www-form-urlencoded");
  assert.equal(at(post, "requestBody", "required"), true);
  assert.deepEqual(at(form, "schema", "properties", "file"), { type: "string", format: "binary" });
  assert.deepEqual(at(form, "encoding", "tags"), { style: "pipeDelimited", explode: false });
  const parameters = at(post, "parameters");
  assert.ok(Array.isArray(parameters));
  assert.deepEqual(parameters.map((parameter: unknown) => at(parameter, "style")), ["spaceDelimited", "pipeDelimited", "simple"]);
  assert.deepEqual(at(post, "responses", "204"), { description: "empty" });
});
