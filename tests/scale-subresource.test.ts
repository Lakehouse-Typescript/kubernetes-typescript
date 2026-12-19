import assert from "node:assert/strict";
import test from "node:test";
import { KubeApiServer } from "../src/server/kube-api-server.js";

test("built-in scales support unconditional updates and strategic patches", { timeout: 15_000 }, async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "test" });
  await server.listen();
  const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
  const base = `http://127.0.0.1:${port}`;
  const collection = "/apis/apps/v1/namespaces/default/deployments";
  const scale = collection + "/web/scale";
  const request = async (path: string, method = "GET", body?: unknown, contentType = "application/json") =>
    fetch(base + path, { method, headers: { authorization: "Bearer test", "content-type": contentType },
      ...(body === undefined ? {} : { body: JSON.stringify(body) }) });
  try {
    const created = await request(collection, "POST", { apiVersion: "apps/v1", kind: "Deployment",
      metadata: { name: "web" }, spec: { replicas: 1, selector: { matchLabels: { app: "web" } },
        template: { metadata: { labels: { app: "web" } }, spec: { containers: [{ name: "web", image: "example" }] } } } });
    assert.equal(created.status, 201, await created.clone().text());
    const original = await (await request(scale)).json() as { metadata: { resourceVersion: string }; spec: { replicas: number } };
    const unconditional = structuredClone(original);
    unconditional.metadata.resourceVersion = "";
    unconditional.spec.replicas = 2;
    const updated = await request(scale, "PUT", unconditional);
    assert.equal(updated.status, 200, await updated.clone().text());
    assert.equal((await request(scale, "PUT", original)).status, 409);
    const patched = await request(scale, "PATCH", { spec: { replicas: 3 } }, "application/strategic-merge-patch+json");
    assert.equal(patched.status, 200, await patched.clone().text());
    assert.equal(((await patched.json()) as { spec: { replicas: number } }).spec.replicas, 3);
  } finally {
    await server.close();
  }
});

test("PUT follows each resource's update strategy", { timeout: 15_000 }, async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "test" });
  await server.listen();
  const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
  const request = (path: string, method: string, body: unknown) => fetch(`http://127.0.0.1:${port}${path}`, {
    method, headers: { authorization: "Bearer test", "content-type": "application/json" }, body: JSON.stringify(body),
  });
  try {
    const maps = "/api/v1/namespaces/default/configmaps";
    const map = { apiVersion: "v1", kind: "ConfigMap", metadata: { name: "settings", resourceVersion: "" }, data: { key: "one" } };
    assert.equal((await request(maps, "POST", map)).status, 201);
    map.data.key = "two";
    const updated = await request(maps + "/settings", "PUT", map);
    assert.equal(updated.status, 200, await updated.clone().text());
    const leases = "/apis/coordination.k8s.io/v1/namespaces/default/leases";
    const lease = { apiVersion: "coordination.k8s.io/v1", kind: "Lease", metadata: { name: "lock" }, spec: { holderIdentity: "one" } };
    assert.equal((await request(leases, "POST", lease)).status, 201);
    assert.equal((await request(leases + "/lock", "PUT", lease)).status, 409);
  } finally {
    await server.close();
  }
});
