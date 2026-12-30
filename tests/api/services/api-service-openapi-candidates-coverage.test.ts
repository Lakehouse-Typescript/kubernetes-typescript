import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { ApiServiceProxy } from "../../../src/server/api-service-proxy.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

test("OpenAPI v3 candidates handle malformed specs and missing priority fields", async (context) => {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const proxy = new ApiServiceProxy(store, registry);
  const apiServices: KubernetesObject[] = [
    { apiVersion: "apiregistration.k8s.io/v1", kind: "APIService", metadata: { name: "bad-spec" },
      spec: null as unknown as KubernetesObject["spec"] },
    { apiVersion: "apiregistration.k8s.io/v1", kind: "APIService", metadata: { name: "v1.remote.example" },
      spec: { group: "remote.example", version: "v1", service: {}, groupPriorityMinimum: "invalid", versionPriority: "invalid" } },
    { apiVersion: "apiregistration.k8s.io/v1", kind: "APIService", metadata: { name: "v2.remote.example" },
      spec: { group: "remote.example", version: "v2", service: {}, groupPriorityMinimum: 0, versionPriority: 1 } },
    { apiVersion: "apiregistration.k8s.io/v1", kind: "APIService", metadata: {},
      spec: { group: "remote.example", version: "v3", service: {}, groupPriorityMinimum: 0, versionPriority: 0 } },
  ];
  const internal = proxy as unknown as { objects(): Promise<KubernetesObject[]> };
  context.mock.method(internal, "objects", async () => apiServices);
  context.mock.method(proxy, "backendTarget", async () => ({ hostname: "localhost", port: 443,
    servername: "localhost", host: "localhost", rejectUnauthorized: true }));
  context.mock.method(proxy, "requestBody", async () => ({ statusCode: 503, body: Buffer.alloc(0) }));

  try {
    assert.deepEqual((await proxy.openApiV3Discovery()).paths, {});
  } finally {
    await store.close();
  }
});
