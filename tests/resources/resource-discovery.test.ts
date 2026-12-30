import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../src/api/resources.js";
import { KubeApiServer } from "../../src/server/kube-api-server.js";

test("legacy operation paths are excluded from resource discovery", () => {
  const registry = new ResourceRegistry();
  assert.ok(registry.getByPlural("services"));
  assert.equal(registry.getByPlural("watch"), undefined);
  assert.equal(registry.getByPlural("proxy"), undefined);
  assert.deepEqual(registry.list().filter((resource) => resource.group === "" && resource.version === "v1" && resource.kind === "Service")
    .map((resource) => resource.plural), ["services"]);
  assert.ok(registry.list().every((resource) => resource.plural !== "watch"));
});

test("legacy named watches stream only the requested resource", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token" });
  await server.listen();
  const native = (server as unknown as { server: { address(): { port: number } } }).server;
  const base = `http://127.0.0.1:${native.address().port}/api/v1`;
  const headers = { authorization: "Bearer admin-token", "content-type": "application/json" };
  try {
    for (const name of ["first", "second"]) {
      const response = await fetch(base + "/namespaces/default/configmaps", { method: "POST", headers,
        body: JSON.stringify({ apiVersion: "v1", kind: "ConfigMap", metadata: { name }, data: { value: name } }) });
      assert.equal(response.status, 201, await response.text());
    }
    const response = await fetch(base + "/watch/namespaces/default/configmaps/second", { headers, signal: AbortSignal.timeout(5000) });
    assert.equal(response.status, 200);
    const reader = response.body!.getReader();
    const chunk = await reader.read();
    assert.ok(chunk.value);
    const events = new TextDecoder().decode(chunk.value).trim().split("\n").map((line) => JSON.parse(line) as {
      type: string; object: { metadata: { name: string } };
    });
    assert.deepEqual(events.map((event) => [event.type, event.object.metadata.name]), [["ADDED", "second"]]);
    await reader.cancel();
    const rejected = await fetch(base + "/watch/namespaces/default/configmaps", { method: "POST", headers, body: "{}" });
    assert.equal(rejected.status, 405);
  } finally { await server.close(); }
});
