import assert from "node:assert/strict";
import test from "node:test";
import { record } from "../../../src/api/json.js";
import { buildOpenApiV3Document, createOpenApiV3Payload, OpenApiV3Service, openApiV3SchemaAtPath } from "../../../src/api/openapi-v3.js";
import { ResourceRegistry, type ResourceDefinition } from "../../../src/api/resources.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";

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

test("OpenAPI v2 transforms nested nullable and preserved schemas without changing the source", () => {
  const registry = new ResourceRegistry();
  const schema = { type: "object", properties: { spec: { type: "object", properties: {
    optional: { type: "array", nullable: true, items: { type: "string" } },
    extension: { type: "object", "x-kubernetes-preserve-unknown-fields": true,
      properties: { known: { type: "string" } } },
    values: { type: "object", additionalProperties: { type: "number", nullable: true } },
    entries: { type: "array", items: { type: "object", properties: {
      value: { type: "string", anyOf: [{ minLength: 1 }, { maxLength: 10 }] },
    } } },
  } } } };
  const [resource] = registry.registerCustomResourceDefinition({
    apiVersion: "apiextensions.k8s.io/v1", kind: "CustomResourceDefinition", metadata: { name: "widgets.example.com" },
    spec: { group: "example.com", scope: "Cluster", names: { plural: "widgets", kind: "Widget" },
      versions: [{ name: "v1", served: true, storage: true, schema: { openAPIV3Schema: schema } }] },
  });
  assert.ok(resource);
  const definitions = (registry.openApiV2() as { definitions: Record<string, {
    properties: { spec: { properties: Record<string, unknown> } };
  }> }).definitions;
  const properties = definitions["com.example.v1.Widget"]!.properties.spec.properties;
  assert.deepEqual(properties.optional, {});
  assert.deepEqual(properties.extension, { "x-kubernetes-preserve-unknown-fields": true });
  assert.deepEqual(properties.values, { type: "object", additionalProperties: {} });
  assert.deepEqual(properties.entries, { type: "array", items: { type: "object", properties: { value: { type: "string" } } } });
  assert.deepEqual(record(resource.openApiSchema?.properties)?.spec, schema.properties.spec);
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

test("custom OpenAPI documents include every resource verb and supported subresource", () => {
  const resource: ResourceDefinition = {
    apiVersion: "example.com/v1", group: "example.com", version: "v1", plural: "widgets",
    singularName: "widget", kind: "Widget", namespaced: true,
    verbs: ["get", "list", "create", "deletecollection", "update", "patch", "delete"],
    subresources: ["status", "resize", "scale"], schemaName: "example.Widget", openApiSchema: { type: "object" },
  };
  const document = buildOpenApiV3Document("example.com", "v1", [resource]);
  assert.ok(document);
  const paths = record(document.paths);
  const collection = "/apis/example.com/v1/namespaces/{namespace}/widgets";
  const item = collection + "/{name}";
  assert.deepEqual(Object.keys(record(paths?.[collection]) ?? {}).sort(), ["delete", "get", "post"]);
  assert.deepEqual(Object.keys(record(paths?.["/apis/example.com/v1/widgets"]) ?? {}).sort(), ["get"]);
  assert.deepEqual(Object.keys(record(paths?.[item]) ?? {}).sort(), ["delete", "get", "patch", "put"]);
  for (const subresource of ["status", "resize", "scale"]) {
    assert.deepEqual(Object.keys(record(paths?.[item + "/" + subresource]) ?? {}).sort(), ["get", "patch", "put"]);
  }

  const noSchema = { ...resource, schemaName: undefined, openApiSchema: undefined };
  const malformedSchema = { ...resource, schemaName: "example.Invalid", openApiSchema: [] as unknown as Record<string, unknown> };
  const skipped = buildOpenApiV3Document("example.com", "v2", [noSchema, malformedSchema]);
  assert.ok(skipped);
  assert.equal(record(record(skipped.components)?.schemas)?.["example.Invalid"], undefined);
});

test("OpenAPI v2 publishes custom resource status and scale operations", () => {
  const registry = new ResourceRegistry();
  const definition = {
    apiVersion: "apiextensions.k8s.io/v1", kind: "CustomResourceDefinition", metadata: { name: "widgets.example.com" },
    spec: { group: "example.com", scope: "Namespaced", names: { plural: "widgets", kind: "Widget" },
      versions: [{ name: "v1", served: true, storage: true, schema: { openAPIV3Schema: { type: "object", properties: {
        spec: { type: "object", properties: { replicas: { type: "integer" } } },
        status: { type: "object", properties: { replicas: { type: "integer" } } },
      } } }, subresources: { status: {}, scale: { specReplicasPath: ".spec.replicas", statusReplicasPath: ".status.replicas" } } }] },
  };
  registry.registerCustomResourceDefinition(definition);
  const paths = record(record(registry.openApiV2())?.paths);
  const collection = "/apis/example.com/v1/namespaces/{namespace}/widgets";
  const item = collection + "/{name}";
  assert.deepEqual(Object.keys(record(paths?.[collection]) ?? {}).sort(), ["get", "post"]);
  assert.deepEqual(Object.keys(record(paths?.[item]) ?? {}).sort(), ["delete", "get", "patch", "put"]);
  for (const suffix of ["/status", "/scale"]) {
    const operations = record(paths?.[item + suffix]);
    assert.deepEqual(Object.keys(operations ?? {}).sort(), ["get", "patch", "put"]);
    assert.ok(Array.isArray(record(operations?.put)?.parameters));
  }
  const scale = record(record(paths?.[item + "/scale"])?.get);
  assert.deepEqual(record(record(scale?.responses)?.["200"])?.schema, { $ref: "#/definitions/io.k8s.api.autoscaling.v1.Scale" });
  registry.removeCustomResourceDefinition("widgets.example.com");
  assert.equal(record(record(registry.openApiV2())?.paths)?.[collection], undefined);
});

test("OpenAPI v3 discovery refreshes local and remote paths when their definitions change", () => {
  const registry = new ResourceRegistry([]), service = new OpenApiV3Service(registry);
  assert.equal(service.document("apis/example.com"), undefined);
  assert.equal(service.document("apis/example.com/v1"), undefined);
  assert.ok(service.document("api/v1"));
  assert.equal(service.document("api/v2"), undefined);
  const remote = { "apis/remote.example/v1": { serverRelativeURL: "/remote?hash=first" } };
  const initial = service.discovery([], remote);
  assert.equal(service.discovery([], remote), initial);
  assert.equal(JSON.parse(initial.body).paths["apis/remote.example/v1"].serverRelativeURL, "/remote?hash=first");
  const definition = { apiVersion: "apiextensions.k8s.io/v1", kind: "CustomResourceDefinition", metadata: { name: "widgets.example.com" },
    spec: { group: "example.com", scope: "Namespaced", names: { plural: "widgets", kind: "Widget" },
      versions: [{ name: "v1", served: true, storage: true, schema: { openAPIV3Schema: { type: "object", properties: {
        spec: { type: "object", properties: { value: { type: "string" } } },
      } } } }] } };
  const [resource] = registry.registerCustomResourceDefinition(definition);
  assert.ok(resource);
  assert.ok(service.document("apis/example.com"));
  const document = service.document("apis/example.com/v1");
  assert.ok(document);
  assert.equal(service.document("apis/example.com/v1"), document);
  const updated = service.discovery([], { ...remote, "apis/example.com/v1": { serverRelativeURL: "/remote-collision" } });
  const paths = (JSON.parse(updated.body) as { paths: Record<string, { serverRelativeURL: string }> }).paths;
  assert.equal(paths["apis/example.com/v1"]?.serverRelativeURL, `/openapi/v3/apis/example.com/v1?hash=${document.hash}`);
  assert.notEqual(service.discovery([], { "apis/remote.example/v1": { serverRelativeURL: "/remote?hash=second" } }).hash, updated.hash);
  registry.removeCustomResourceDefinition("widgets.example.com");
  assert.equal(service.document("apis/example.com/v1"), undefined);
  assert.equal(service.discovery([], remote).hash, initial.hash);
});

test("OpenAPI v3 schema paths resolve array items and map values", () => {
  const resource: ResourceDefinition = { apiVersion: "example.com/v1", group: "example.com", version: "v1", plural: "widgets",
    singularName: "widget", kind: "Widget", namespaced: true, verbs: ["get"], openApiSchema: {
      allOf: [{ type: "object", properties: { spec: { type: "object", properties: {
        items: { type: "array", items: { type: "object", properties: { value: { type: "string" } } } },
        labels: { type: "object", additionalProperties: { type: "string" } },
      } } } }],
    } };
  assert.deepEqual(openApiV3SchemaAtPath(resource, ["spec", "items", "@item", "value"]), { type: "string" });
  assert.deepEqual(openApiV3SchemaAtPath(resource, ["spec", "items", "k:name", "value"]), { type: "string" });
  assert.deepEqual(openApiV3SchemaAtPath(resource, ["spec", "items", "v:name", "value"]), { type: "string" });
  assert.deepEqual(openApiV3SchemaAtPath(resource, ["spec", "items", "i:0", "value"]), { type: "string" });
  assert.deepEqual(openApiV3SchemaAtPath(resource, ["spec", "labels", "team"]), { type: "string" });
  assert.equal(openApiV3SchemaAtPath(resource, ["spec", "missing"]), undefined);
});

test("OpenAPI v3 resolves built-in references and creates stable payloads", () => {
  const core: ResourceDefinition = {
    apiVersion: "v1", group: "", version: "v1", plural: "pods", singularName: "pod", kind: "Pod",
    namespaced: true, verbs: ["get"], schemaName: "io.k8s.api.core.v1.Pod", openApiSchema: {
      $ref: "#/components/schemas/io.k8s.api.core.v1.PodSpec",
    },
  };
  assert.equal(openApiV3SchemaAtPath(core, ["containers", "@item", "name"])?.type, "string");
  assert.equal(openApiV3SchemaAtPath({ ...core, schemaName: undefined, openApiSchema: undefined }, []), undefined);
  assert.ok(buildOpenApiV3Document("", "v1", []));
  assert.equal(buildOpenApiV3Document("missing.example", "v1", []), undefined);
  assert.equal(buildOpenApiV3Document("missing.example", "v1", []), undefined);
  assert.deepEqual(openApiV3SchemaAtPath({ ...core, openApiSchema: { $ref: "#/components/schemas/missing" } }, []),
    { $ref: "#/components/schemas/missing" });

  const payload = createOpenApiV3Payload({ openapi: "3.0.0", paths: {} });
  assert.equal(payload.body, JSON.stringify({ openapi: "3.0.0", paths: {} }));
  assert.match(payload.hash, /^[A-F0-9]{128}$/);
});
