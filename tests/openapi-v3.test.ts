import assert from "node:assert/strict";
import test from "node:test";
import { record } from "../src/api/json.js";
import { buildOpenApiV3Document } from "../src/api/openapi-v3.js";
import { ResourceRegistry, type ResourceDefinition } from "../src/api/resources.js";
import { KubeApiServer } from "../src/server/kube-api-server.js";

test("custom resource schemas use upstream REST-friendly names", () => {
  const registry = new ResourceRegistry();
  const [widget] = registry.registerCustomResourceDefinition({
    apiVersion: "apiextensions.k8s.io/v1", kind: "CustomResourceDefinition", metadata: { name: "widgets.example.com" },
    spec: { group: "example.com", scope: "Namespaced", names: { plural: "widgets", singular: "widget", kind: "Widget" },
      versions: [{ name: "v1", served: true, storage: true, schema: { openAPIV3Schema: { type: "object" } } }] },
  });
  assert.equal(widget?.schemaName, "com.example.v1.Widget");
  const v2 = record(registry.openApiV2());
  const v3 = registry.openApiV3("example.com", "v1");
  assert.ok(record(v2?.definitions)?.["com.example.v1.Widget"]);
  assert.ok(record(record(v3?.components)?.schemas)?.["com.example.v1.Widget"]);
  const properties = record(record(record(record(v3?.components)?.schemas)?.["com.example.v1.Widget"])?.properties);
  assert.match(String(record(properties?.apiVersion)?.description), /^APIVersion defines/);
  assert.match(String(record(properties?.kind)?.description), /^Kind is a string/);
  assert.match(String(record(properties?.metadata)?.description), /^Standard object's metadata/);
  assert.deepEqual(record(properties?.metadata)?.allOf, [
    { $ref: "#/components/schemas/io.k8s.apimachinery.pkg.apis.meta.v1.ObjectMeta" },
  ]);
  const v2Properties = record(record(record(v2?.definitions)?.["com.example.v1.Widget"])?.properties);
  assert.match(String(record(v2Properties?.apiVersion)?.description), /^APIVersion defines/);
});

test("OpenAPI v2 leaves preserved fields open for kubectl validation", () => {
  const registry = new ResourceRegistry();
  const schema = { type: "object", "x-kubernetes-preserve-unknown-fields": true,
    properties: { spec: { type: "object", properties: { value: { type: "string" } } } } };
  const [resource] = registry.registerCustomResourceDefinition({
    apiVersion: "apiextensions.k8s.io/v1", kind: "CustomResourceDefinition", metadata: { name: "widgets.example.com" },
    spec: { group: "example.com", scope: "Namespaced", names: { plural: "widgets", singular: "widget", kind: "Widget" },
      versions: [{ name: "v1", served: true, storage: true, schema: { openAPIV3Schema: schema } }] },
  });
  assert.ok(resource);
  const published = record(record(registry.openApiV2())?.definitions)?.["com.example.v1.Widget"];
  assert.deepEqual(record(published), { type: "object", "x-kubernetes-group-version-kind": [
    { group: "example.com", version: "v1", kind: "Widget" },
  ] });
  assert.equal(resource.openApiSchema?.["x-kubernetes-preserve-unknown-fields"], true);
  assert.ok(record(resource.openApiSchema?.properties)?.spec);
});

test("OpenAPI v2 entity tags follow CRD changes immediately", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token" });
  await server.listen();
  const native = (server as unknown as { server: { address(): { port: number } } }).server;
  const base = "http://127.0.0.1:" + native.address().port;
  const headers = { authorization: "Bearer admin-token", "content-type": "application/json" };
  try {
    const initial = await fetch(base + "/openapi/v2", { headers });
    const etag = initial.headers.get("etag");
    assert.ok(etag);
    await initial.arrayBuffer();
    const created = await fetch(base + "/apis/apiextensions.k8s.io/v1/customresourcedefinitions", { method: "POST", headers,
      body: JSON.stringify({ apiVersion: "apiextensions.k8s.io/v1", kind: "CustomResourceDefinition", metadata: { name: "widgets.example.com" },
        spec: { group: "example.com", scope: "Cluster", names: { plural: "widgets", kind: "Widget" },
          versions: [{ name: "v1", served: true, storage: true, schema: { openAPIV3Schema: { type: "object" } } }] } }) });
    assert.equal(created.status, 201, await created.text());
    const changed = await fetch(base + "/openapi/v2", { headers: { ...headers, "if-none-match": etag } });
    assert.equal(changed.status, 200);
    const nextTag = changed.headers.get("etag");
    assert.ok(nextTag);
    assert.notEqual(nextTag, etag);
    const document = await changed.json() as { definitions: Record<string, unknown> };
    assert.ok(document.definitions["com.example.v1.Widget"]);
    const unchanged = await fetch(base + "/openapi/v2", { headers: { ...headers, "if-none-match": nextTag } });
    assert.equal(unchanged.status, 304);
  } finally { await server.close(); }
});

test("custom resource OpenAPI describes apply patches and their options", () => {
  const resource: ResourceDefinition = {
    apiVersion: "example.com/v1", group: "example.com", version: "v1", plural: "widgets",
    singularName: "widget", kind: "Widget", namespaced: true,
    verbs: ["get", "list", "patch"], subresources: ["status", "scale"],
    schemaName: "example.Widget", openApiSchema: { type: "object" },
  };
  const document = buildOpenApiV3Document("example.com", "v1", [resource]);
  const paths = record(document?.paths);
  const collection = record(record(paths?.["/apis/example.com/v1/namespaces/{namespace}/widgets"])?.get);
  assert.deepEqual(collection?.["x-kubernetes-group-version-kind"], { group: "example.com", version: "v1", kind: "Widget" });
  const path = "/apis/example.com/v1/namespaces/{namespace}/widgets/{name}";
  const patch = record(record(paths?.[path])?.patch);
  const content = record(record(patch?.requestBody)?.content);
  assert.deepEqual(record(content?.["application/apply-patch+yaml"])?.schema, { $ref: "#/components/schemas/example.Widget" });
  assert.ok(Array.isArray(patch?.parameters) && patch.parameters.some((parameter: unknown) => record(parameter)?.name === "fieldManager"));
  const scale = record(record(paths?.[path + "/scale"])?.patch);
  assert.equal(record(record(scale?.requestBody)?.content)?.["application/apply-patch+yaml"], undefined);
});
