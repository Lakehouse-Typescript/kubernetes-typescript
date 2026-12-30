import assert from "node:assert/strict";
import test from "node:test";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";

test("ResourceQuota status updates validate both status maps through the API", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token" });
  await server.listen();
  const native = (server as unknown as { server: { address(): { port: number } | string | null } }).server;
  const address = native.address();
  assert.ok(address !== null && typeof address !== "string");
  const url = "http://127.0.0.1:" + address.port + "/api/v1/namespaces/default/resourcequotas/compute/status";
  const headers = { authorization: "Bearer admin-token", "content-type": "application/json" };
  try {
    const quotas = server.registry.getByPlural("resourcequotas")!;
    const quota = await server.store.create(quotas, { apiVersion: "v1", kind: "ResourceQuota",
      metadata: { name: "compute", namespace: "default" }, spec: { hard: { pods: "10" } },
      status: { hard: { pods: "10" }, used: { pods: "1" } } });
    const request = (status: unknown) => fetch(url, { method: "PUT", headers, body: JSON.stringify({
      apiVersion: "v1", kind: "ResourceQuota", metadata: { name: "compute", namespace: "default",
        resourceVersion: quota.metadata.resourceVersion }, status,
    }) });

    const malformed = await request({ hard: { pods: "1.5" }, used: { "requests.cpu": "invalid" } });
    assert.equal(malformed.status, 422, await malformed.clone().text());
    const invalid = await malformed.json() as { details?: { causes?: Array<{ field?: string }> } };
    assert.deepEqual(invalid.details?.causes?.map((cause) => cause.field), ["status.hard[pods]", "status.used[requests.cpu]"]);

    const valid = await request({ hard: { pods: "10" }, used: { pods: "2" } });
    assert.equal(valid.status, 200, await valid.clone().text());
    const updated = await valid.json() as { status: { used: Record<string, string> } };
    assert.deepEqual(updated.status.used, { pods: "2" });
  } finally { await server.close(); }
});
