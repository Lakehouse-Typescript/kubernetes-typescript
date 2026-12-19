import assert from "node:assert/strict";
import test from "node:test";
import type { KubernetesObject } from "../src/api/types.js";
import { KubeApiServer } from "../src/server/kube-api-server.js";

test("Pod deletion honors query grace periods and exposes the deadline", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "test-token" });
  await server.listen();
  const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
  const base = "http://127.0.0.1:" + port;
  const headers = { authorization: "Bearer test-token", "content-type": "application/json" };
  const pods = "/api/v1/namespaces/default/pods";
  const request = (path: string, method: string, body?: unknown) => fetch(base + path, {
    method, headers, ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
  try {
    const create = await request(pods, "POST", { apiVersion: "v1", kind: "Pod", metadata: { name: "app" },
      spec: { nodeName: "worker", terminationGracePeriodSeconds: 0, containers: [{ name: "app", image: "example/app" }] } });
    assert.equal(create.status, 201);
    const start = Date.now();
    const first = await request(pods + "/app?gracePeriodSeconds=60", "DELETE");
    assert.equal(first.status, 200);
    const deleting = await first.json() as KubernetesObject;
    assert.equal(deleting.metadata.generation, 2);
    assert.equal(deleting.metadata.deletionGracePeriodSeconds, 60);
    const deadline = Date.parse(deleting.metadata.deletionTimestamp!);
    assert.ok(deadline >= Math.floor(start / 1_000) * 1_000 + 60_000 && deadline <= Date.now() + 60_000);
    const shorter = await request(pods + "/app?gracePeriodSeconds=20", "DELETE");
    assert.equal(shorter.status, 200);
    const shortened = await shorter.json() as KubernetesObject;
    assert.equal(shortened.metadata.generation, 2);
    assert.equal(shortened.metadata.deletionGracePeriodSeconds, 20);
    assert.equal(Date.parse(shortened.metadata.deletionTimestamp!), deadline - 40_000);
    const longer = await request(pods + "/app?gracePeriodSeconds=90", "DELETE");
    const unchanged = await longer.json() as KubernetesObject;
    assert.equal(unchanged.metadata.deletionTimestamp, shortened.metadata.deletionTimestamp);
    assert.equal(unchanged.metadata.deletionGracePeriodSeconds, 20);
    assert.equal((await request(pods + "/app?gracePeriodSeconds=invalid", "DELETE")).status, 400);
    assert.equal((await request(pods + "/app?gracePeriodSeconds=invalid", "DELETE", { gracePeriodSeconds: 0 })).status, 200);
    assert.equal((await request(pods + "/app", "GET")).status, 404);
  } finally {
    await server.close();
    await server.store.close?.();
  }
});
