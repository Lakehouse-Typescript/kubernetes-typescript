import assert from "node:assert/strict";
import test from "node:test";
import { KubeApiServer } from "../../src/server/kube-api-server.js";
import type { KubernetesObject } from "../../src/api/types.js";

test("Secrets and ConfigMaps store canonical data and enforce immutability", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "test" });
  await server.listen();
  const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
  const base = "http://127.0.0.1:" + port + "/api/v1/namespaces/default";
  const request = async (path: string, method: string, body: unknown, status: number) => {
    const response = await fetch(base + path, { method, headers: { authorization: "Bearer test",
      "content-type": method === "PATCH" ? "application/merge-patch+json" : "application/json" }, body: JSON.stringify(body) });
    const result = await response.json() as KubernetesObject;
    assert.equal(response.status, status, JSON.stringify(result));
    return result;
  };
  try {
    const secret = await request("/secrets", "POST", { apiVersion: "v1", kind: "Secret",
      metadata: { name: "secret" }, data: { key: "b2xk" }, stringData: { key: "new", extra: "value" }, immutable: true }, 201);
    assert.equal(secret.type, "Opaque");
    assert.equal(secret.stringData, undefined);
    assert.deepEqual(secret.data, { key: "bmV3", extra: "dmFsdWU=" });
    await request("/secrets/secret", "PATCH", { metadata: { labels: { owner: "app" } } }, 200);
    await request("/secrets/secret", "PATCH", { stringData: { key: "changed" } }, 422);
    await request("/secrets/secret", "PATCH", { immutable: false }, 422);
    await request("/secrets/secret", "PATCH", { type: "other" }, 422);
    await request("/secrets", "POST", { apiVersion: "v1", kind: "Secret", metadata: { name: "bad" }, data: { key: "not base64" } }, 422);
    await request("/configmaps", "POST", { apiVersion: "v1", kind: "ConfigMap", metadata: { name: "map" },
      immutable: true, data: { key: "value" }, binaryData: { bytes: "AAE=" } }, 201);
    await request("/configmaps/map", "PATCH", { binaryData: { bytes: "AgM=" } }, 422);
    await request("/configmaps", "POST", { apiVersion: "v1", kind: "ConfigMap", metadata: { name: "duplicate" },
      data: { key: "value" }, binaryData: { key: "AA==" } }, 422);
  } finally {
    await server.close();
  }
});
