import assert from "node:assert/strict";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";

test("Namespace updates preserve finalizers until the finalize subresource changes them", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token" });
  await server.listen();
  const native = (server as unknown as { server: { address(): { port: number } | string | null } }).server;
  const address = native.address();
  assert.ok(address !== null && typeof address !== "string");
  const base = "http://127.0.0.1:" + address.port + "/api/v1/namespaces";
  const headers = { authorization: "Bearer admin-token", "content-type": "application/json" };
  try {
    const created = await fetch(base, { method: "POST", headers, body: JSON.stringify({
      apiVersion: "v1", kind: "Namespace", metadata: { name: "update-case" },
      spec: { finalizers: ["example.com/cleanup"] },
    }) });
    assert.equal(created.status, 201, await created.clone().text());
    const candidate = await created.json() as KubernetesObject;
    const expectedFinalizers = structuredClone(candidate.spec?.finalizers);
    candidate.metadata.labels = { team: "platform" };
    candidate.spec = { finalizers: [] };

    const ordinaryUpdate = await fetch(base + "/update-case", { method: "PUT", headers, body: JSON.stringify(candidate) });
    assert.equal(ordinaryUpdate.status, 200, await ordinaryUpdate.clone().text());
    const updated = await ordinaryUpdate.json() as KubernetesObject;
    assert.deepEqual(updated.spec?.finalizers, expectedFinalizers);
    assert.equal(updated.metadata.labels?.team, "platform");

    const finalizedCandidate = structuredClone(updated);
    finalizedCandidate.spec = {};
    const finalized = await fetch(base + "/update-case/finalize", { method: "PUT", headers, body: JSON.stringify(finalizedCandidate) });
    assert.equal(finalized.status, 200, await finalized.clone().text());
    const result = await finalized.json() as KubernetesObject;
    assert.deepEqual(result.spec?.finalizers, []);

    const namespaces = server.registry.getByPlural("namespaces")!;
    const withoutFinalizers = await server.store.create(namespaces, { apiVersion: "v1", kind: "Namespace",
      metadata: { name: "without-finalizers" }, spec: {} });
    withoutFinalizers.metadata.labels = { team: "platform" };
    const updatedWithoutFinalizers = await fetch(base + "/without-finalizers", { method: "PUT", headers,
      body: JSON.stringify(withoutFinalizers) });
    assert.equal(updatedWithoutFinalizers.status, 200, await updatedWithoutFinalizers.clone().text());
    const resultWithoutFinalizers = await updatedWithoutFinalizers.json() as KubernetesObject;
    assert.equal(resultWithoutFinalizers.spec?.finalizers, undefined);
  } finally { await server.close(); }
});
