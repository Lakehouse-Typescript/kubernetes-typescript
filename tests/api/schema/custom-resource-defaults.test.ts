import assert from "node:assert/strict";
import test from "node:test";
import { defaultCustomResource, pruneCustomResource } from "../../../src/api/custom-resource-defaults.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";

test("custom resource defaults recurse through objects, arrays and maps without changing stored values", () => {
  const value = { spec: { entries: [{}, { value: null }], map: { one: {} }, nullable: null } };
  const item = { type: "object", properties: { value: { type: "string", default: "A" } } };
  const schema = { type: "object", properties: { spec: { type: "object", properties: {
    entries: { type: "array", items: item }, map: { type: "object", additionalProperties: item },
    nullable: { type: "string", nullable: true, default: "fallback" },
  } } } };
  assert.deepEqual(defaultCustomResource(value, schema), {
    spec: { entries: [{ value: "A" }, { value: "A" }], map: { one: { value: "A" } }, nullable: null },
  });
  assert.deepEqual(value.spec.entries, [{}, { value: null }]);
});

test("custom resource pruning honors preserved fields and removes undeclared fields", () => {
  const value = { apiVersion: "example.com/v1", kind: "Widget", metadata: { name: "item", extra: true },
    spec: { color: "blue", plugin: { mode: "fast" }, entries: [{ color: "green", internal: true }] },
    status: { phase: "Ready", internal: true } };
  const schema = { type: "object", properties: {
    spec: { type: "object", properties: { color: { type: "string" }, entries: { type: "array", items: {
      type: "object", properties: { color: { type: "string" } },
    } } }, "x-kubernetes-preserve-unknown-fields": true },
    status: { type: "object", properties: { phase: { type: "string" } } },
  } };
  assert.deepEqual(pruneCustomResource(value, schema), {
    apiVersion: "example.com/v1", kind: "Widget", metadata: { name: "item", extra: true },
    spec: { color: "blue", plugin: { mode: "fast" }, entries: [{ color: "green" }] }, status: { phase: "Ready" },
  });
});

test("CRD schema changes default existing resources on read and preserve previously stored defaults", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "test-token" });
  await server.listen();
  const native = (server as unknown as { server: { address(): { port: number } } }).server;
  const base = "http://127.0.0.1:" + native.address().port;
  const call = async (path: string, method = "GET", body?: unknown) => {
    const response = await fetch(base + path, { method, headers: {
      authorization: "Bearer test-token",
      "content-type": method === "PATCH" ? "application/merge-patch+json" : "application/json",
    }, ...(body === undefined ? {} : { body: JSON.stringify(body) }) });
    const result: unknown = await response.json();
    assert.ok(response.ok, JSON.stringify(result));
    return result as Record<string, unknown>;
  };
  const crds = "/apis/apiextensions.k8s.io/v1/customresourcedefinitions";
  const path = "/apis/example.com/v1/widgets";
  const versions = (a?: string, b?: string) => [{ name: "v1", served: true, storage: true, schema: {
    openAPIV3Schema: { type: "object", properties: {
      a: { type: "string", ...(a === undefined ? {} : { default: a }) },
      b: { type: "string", ...(b === undefined ? {} : { default: b }) },
    } },
  } }];
  const widget = (name: string) => ({ apiVersion: "example.com/v1", kind: "Widget", metadata: { name } });
  try {
    await call(crds, "POST", { apiVersion: "apiextensions.k8s.io/v1", kind: "CustomResourceDefinition",
      metadata: { name: "widgets.example.com" }, spec: { group: "example.com", scope: "Cluster",
        names: { plural: "widgets", kind: "Widget" }, versions: versions() } });
    await call(path, "POST", widget("old"));
    await call(crds + "/widgets.example.com", "PATCH", { spec: { versions: versions("A") } });
    assert.equal((await call(path + "/old")).a, "A");
    assert.equal((await call(path, "POST", widget("new"))).a, "A");
    await call(crds + "/widgets.example.com", "PATCH", { spec: { versions: versions(undefined, "B") } });
    assert.equal((await call(path + "/old")).a, undefined);
    const newer = await call(path + "/new");
    assert.equal(newer.a, "A");
    assert.equal(newer.b, "B");
  } finally { await server.close(); }
});
