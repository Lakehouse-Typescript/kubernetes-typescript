import assert from "node:assert/strict";
import test from "node:test";
import { initialBuiltinStatus } from "../../src/api/builtin-status-defaults.js";
import { ResourceRegistry } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { KubeApiServer } from "../../src/server/kube-api-server.js";

test("built-in status defaults follow the versioned API and return independent copies", () => {
  const registry = new ResourceRegistry();
  const service = registry.getByPlural("services", "", "v1")!;
  const status = initialBuiltinStatus(service)!;
  assert.deepEqual(status, { loadBalancer: {} });
  (status.loadBalancer as Record<string, unknown>).ingress = [];
  assert.deepEqual(initialBuiltinStatus(service), { loadBalancer: {} });
  assert.deepEqual(initialBuiltinStatus({ ...service, schemaVersion: "1.36" }), { loadBalancer: {} });
  assert.deepEqual(initialBuiltinStatus(registry.getByPlural("daemonsets", "apps", "v1")!), {
    currentNumberScheduled: 0, numberMisscheduled: 0, desiredNumberScheduled: 0, numberReady: 0,
  });
  assert.equal(initialBuiltinStatus({ ...service, apiVersion: "example.com/v1", kind: "CustomStatus" }), undefined);
  assert.equal(initialBuiltinStatus({ ...service, customResourceDefinition: "services.example.com" }), undefined);
  assert.equal(initialBuiltinStatus(registry.getByPlural("configmaps", "", "v1")!), undefined);
});

test("ResourceClaim starts with an empty status and accepts status JSON patches", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token" });
  await server.listen();
  const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
  const collection = `http://127.0.0.1:${port}/apis/resource.k8s.io/v1/namespaces/default/resourceclaims`;
  const headers = { authorization: "Bearer admin-token", "content-type": "application/json" };
  try {
    const created = await fetch(collection, { method: "POST", headers, body: JSON.stringify({
      apiVersion: "resource.k8s.io/v1", kind: "ResourceClaim", metadata: { name: "claim" },
      spec: { devices: { requests: [{ name: "req-0", exactly: { deviceClassName: "dra.example.com" } }] } },
      status: { allocation: {} },
    }) });
    assert.equal(created.status, 201, await created.clone().text());
    assert.deepEqual((await created.json() as KubernetesObject).status, {});
    const patched = await fetch(collection + "/claim/status", { method: "PATCH",
      headers: { ...headers, "content-type": "application/json-patch+json" },
      body: JSON.stringify([{ op: "add", path: "/status/allocation", value: {} }]),
    });
    assert.equal(patched.status, 200, await patched.clone().text());
    assert.deepEqual((await patched.json() as KubernetesObject).status?.allocation, {});
    const updated = await fetch(collection + "/claim", { method: "PATCH",
      headers: { ...headers, "content-type": "application/merge-patch+json" },
      body: JSON.stringify({ status: { allocation: null } }),
    });
    assert.equal(updated.status, 200, await updated.clone().text());
    assert.deepEqual((await updated.json() as KubernetesObject).status?.allocation, {});
  } finally {
    await server.close();
  }
});

test("Node creation preserves supplied status alongside its API defaults", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token" });
  await server.listen();
  const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
  try {
    const response = await fetch(`http://127.0.0.1:${port}/api/v1/nodes`, { method: "POST",
      headers: { authorization: "Bearer admin-token", "content-type": "application/json" },
      body: JSON.stringify({ apiVersion: "v1", kind: "Node", metadata: { name: "worker" },
        status: { capacity: { cpu: "4" } } }),
    });
    assert.equal(response.status, 201, await response.clone().text());
    const status = (await response.json() as KubernetesObject).status;
    assert.deepEqual(status?.capacity, { cpu: "4" });
    assert.deepEqual(status?.daemonEndpoints, { kubeletEndpoint: { Port: 0 } });
  } finally {
    await server.close();
  }
});
