import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { ApiServiceProxy } from "../../../src/server/api-service-proxy.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

function response(value: unknown, statusCode = 200): { statusCode: number; body: Buffer } {
  return { statusCode, body: Buffer.from(typeof value === "string" ? value : JSON.stringify(value)) };
}

test("aggregated resources reject malformed scale responses and handle missing endpoints", async (context) => {
  const registry = new ResourceRegistry();
  const services = registry.getByPlural("apiservices", "apiregistration.k8s.io", "v1");
  assert.ok(services);
  const store = new MemoryObjectStore();
  await store.create(services, {
    apiVersion: services.apiVersion,
    kind: services.kind,
    metadata: { name: "v1.example.com" },
    spec: { group: "example.com", version: "v1" },
  });
  const proxy = new ApiServiceProxy(store, registry);
  const target = { hostname: "localhost", port: 443, servername: "backend", host: "backend", rejectUnauthorized: true };
  context.mock.method(proxy, "backendTarget", async () => target);
  let reply = response({}, 404);
  context.mock.method(proxy, "requestBody", async () => reply);
  const resource = { group: "example.com", version: "v1", plural: "widgets", kind: "Widget" };
  const scale: KubernetesObject = { apiVersion: "autoscaling/v1", kind: "Scale", metadata: { name: "demo", namespace: "team" },
    spec: { replicas: 2 }, status: { replicas: 1 } };

  try {
    assert.equal(await proxy.getScale(resource, "team", "demo"), undefined);
    await assert.rejects(proxy.getScale(resource, "team", "../demo"), /Invalid scale target name/);
    await assert.rejects(proxy.updateScale(resource, "team", "demo", scale), /Scale update returned HTTP 404/);
    await assert.rejects(proxy.updateScale(resource, "team", "..", scale), /Invalid scale target name/);

    reply = response({ metadata: {}, spec: {}, status: {} });
    const normalized = await proxy.getScale(resource, "team", "demo");
    assert.equal(normalized?.apiVersion, "autoscaling/v1");
    assert.equal(normalized?.metadata.name, "demo");
    reply = response({ metadata: { name: "other" }, spec: {}, status: {} });
    await assert.rejects(proxy.getScale(resource, "team", "demo"), /Invalid scale response/);

    reply = response({}, 503);
    await assert.rejects(proxy.getScale(resource, "team", "demo"), /Scale read returned HTTP 503/);
    await assert.rejects(proxy.updateScale(resource, "team", "demo", scale), /Scale update returned HTTP 503/);

    const noList = { group: "example.com", version: "v1", plural: "widgets", verbs: [] };
    assert.deepEqual(await proxy.listNamespacedResource(noList, "team"), []);
    reply = response({}, 500);
    await assert.rejects(proxy.listNamespacedResource({ ...noList, verbs: ["list"] }, "team"), /List returned HTTP 500/);
    reply = response("not-json");
    await assert.rejects(proxy.listNamespacedResource({ ...noList, verbs: ["list"] }, "team"), SyntaxError);

    const noDeleteCollection = { ...noList, verbs: [] };
    assert.equal(await proxy.deleteNamespacedCollection(noDeleteCollection, "team"), false);
    const deleteCollection = { ...noList, verbs: ["deletecollection"] };
    reply = response({}, 500);
    await assert.rejects(proxy.deleteNamespacedCollection(deleteCollection, "team"), /Collection deletion returned HTTP 500/);
    reply = response({}, 200);
    assert.equal(await proxy.deleteNamespacedCollection(deleteCollection, "team"), true);

    await assert.rejects(proxy.deleteNamespacedResource({ ...noList, verbs: ["delete"] }, "team", {
      apiVersion: "example.com/v1", kind: "Widget", metadata: {},
    }), /Resource name is required/);
    reply = response({}, 500);
    await assert.rejects(proxy.deleteNamespacedResource({ ...noList, verbs: ["delete"] }, "team", {
      apiVersion: "example.com/v1", kind: "Widget", metadata: { name: "demo" },
    }), /Resource deletion returned HTTP 500/);
  } finally {
    await store.close();
  }
});
