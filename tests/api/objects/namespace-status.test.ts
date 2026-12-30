import assert from "node:assert/strict";
import test from "node:test";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";

test("namespace status updates preserve metadata changes and protect the spec", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "test-token",
    shutdownGracePeriodMs: 0, shutdownWatchTerminationGracePeriodMs: 0 });
  await server.listen();
  const native = (server as unknown as { server: { address(): { port: number } } }).server;
  const base = "http://127.0.0.1:" + native.address().port + "/api/v1/namespaces";
  const request = (path: string, method: string, body: unknown, contentType: string) => fetch(base + path, {
    method, headers: { authorization: "Bearer test-token", "content-type": contentType }, body: JSON.stringify(body),
  });
  try {
    const create = await request("", "POST", { apiVersion: "v1", kind: "Namespace", metadata: { name: "example" } }, "application/json");
    assert.equal(create.status, 201);
    const patch = await request("/example/status", "PATCH", {
      metadata: { annotations: { example: "value" } },
      spec: { finalizers: ["other"] }, status: { phase: "Terminating" },
    }, "application/merge-patch+json");
    assert.equal(patch.status, 200);
    const updated = await patch.json() as { metadata: { annotations: Record<string, string> }; spec: { finalizers: string[] }; status: { phase: string } };
    assert.equal(updated.metadata.annotations.example, "value");
    assert.deepEqual(updated.spec.finalizers, ["kubernetes"]);
    assert.equal(updated.status.phase, "Terminating");
    const remove = await request("/example/status", "PATCH", { metadata: { annotations: null } }, "application/merge-patch+json");
    assert.equal(remove.status, 200);
    assert.equal((await remove.json() as { metadata: { annotations?: unknown } }).metadata.annotations, undefined);
  } finally {
    await server.close();
  }
});
