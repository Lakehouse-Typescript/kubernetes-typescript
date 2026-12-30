import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import { ApiServiceProxy } from "../../../src/server/api-service-proxy.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

async function remoteProxy(group: string) {
  const registry = new ResourceRegistry();
  const resource = registry.getByPlural("apiservices", "apiregistration.k8s.io", "v1");
  assert.ok(resource);
  const store = new MemoryObjectStore();
  await store.create(resource, { apiVersion: resource.apiVersion, kind: resource.kind,
    metadata: { name: "v1." + group }, spec: { group, version: "v1", service: { name: group, namespace: "ns" } } });
  return { proxy: new ApiServiceProxy(store, registry), store };
}

test("APIService OpenAPI v3 skips failed and malformed remote documents", async (context) => {
  const { proxy, store } = await remoteProxy("v3-errors.example");
  let now = Date.now();
  let mode: "status" | "shape" | "json" | "valid" = "status";
  context.mock.method(Date, "now", () => now);
  context.mock.method(proxy, "backendTarget", async () => ({ hostname: "localhost", port: 443,
    servername: "localhost", host: "localhost", rejectUnauthorized: true }));
  context.mock.method(proxy, "requestBody", async () => {
    if (mode === "status") return { statusCode: 503, body: Buffer.alloc(0) };
    if (mode === "shape") return { statusCode: 200, body: Buffer.from(JSON.stringify({ paths: [] })) };
    if (mode === "json") return { statusCode: 200, body: Buffer.from("not-json") };
    return { statusCode: 200, body: Buffer.from(JSON.stringify({ paths: {
      "apis/v3-errors.example/v1": { serverRelativeURL: "/openapi/v3/schema?hash=not%20safe" },
    } })) };
  });
  try {
    for (const nextMode of ["status", "shape", "json"] as const) {
      mode = nextMode;
      now += 16_000;
      assert.deepEqual((await proxy.openApiV3Discovery()).paths, {});
    }
    mode = "valid";
    now += 16_000;
    assert.deepEqual((await proxy.openApiV3Discovery()).paths, {
      "apis/v3-errors.example/v1": { serverRelativeURL: "/openapi/v3/apis/v3-errors.example/v1" },
    });
  } finally {
    await store.close();
  }
});

test("APIService OpenAPI v2 ignores non-Swagger and unrelated documents", async (context) => {
  const { proxy, store } = await remoteProxy("v2-errors.example");
  let now = Date.now();
  let mode: "swagger" | "unrelated" | "valid" = "swagger";
  context.mock.method(Date, "now", () => now);
  context.mock.method(proxy, "backendTarget", async () => ({ hostname: "localhost", port: 443,
    servername: "localhost", host: "localhost", rejectUnauthorized: true }));
  context.mock.method(proxy, "requestBody", async () => {
    if (mode === "swagger") return { statusCode: 200, body: Buffer.from(JSON.stringify({ swagger: "1.2", paths: {} })) };
    const path = mode === "valid" ? "/apis/v2-errors.example/v1/widgets" : "/apis/other.example/v1/widgets";
    return { statusCode: 200, body: Buffer.from(JSON.stringify({ swagger: "2.0", paths: {
      [path]: { get: { responses: { "200": { description: "ok" } } } },
    } })) };
  });
  try {
    let document = await proxy.openApiV2Document();
    assert.equal((document.paths as Record<string, unknown>)["/apis/v2-errors.example/v1/widgets"], undefined);
    mode = "unrelated";
    now += 16_000;
    document = await proxy.openApiV2Document();
    assert.equal((document.paths as Record<string, unknown>)["/apis/v2-errors.example/v1/widgets"], undefined);
    mode = "valid";
    now += 16_000;
    document = await proxy.openApiV2Document();
    assert.ok((document.paths as Record<string, unknown>)["/apis/v2-errors.example/v1/widgets"]);
  } finally {
    await store.close();
  }
});
