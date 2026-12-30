import assert from "node:assert/strict";
import test from "node:test";
import { KubernetesApiClient } from "../../src/client/index.js";

test("apply and patchStatus preserve write options on the requested resource", async (context) => {
  const requests: URL[] = [];
  context.mock.method(globalThis, "fetch", async (url: URL) => {
    requests.push(url);
    return Response.json({});
  });
  const client = new KubernetesApiClient("http://localhost", "test-token");
  const path = "/api/v1/namespaces/default/pods/web";
  await client.apply(path + "?dryRun=All&force=true&fieldManager=old", {}, "new/manager +");
  await client.patchStatus(path + "?dryRun=All", "12", { phase: "Running" });
  assert.equal(requests[0]?.pathname, path);
  assert.deepEqual(requests[0]?.searchParams.getAll("fieldManager"), ["new/manager +"]);
  assert.equal(requests[0]?.searchParams.get("force"), "true");
  assert.equal(requests[1]?.pathname, path + "/status");
  for (const url of requests) assert.equal(url.searchParams.get("dryRun"), "All");
});

test("apply preserves one rendered manifest and catches a document stream before writing", async (context) => {
  const bodies: unknown[] = [];
  context.mock.method(globalThis, "fetch", async (_url: URL, init: RequestInit) => {
    assert.equal(new Headers(init.headers).get("content-type"), "application/apply-patch+yaml");
    bodies.push(init.body);
    return Response.json({});
  });
  const client = new KubernetesApiClient("http://localhost", "test-token");
  const path = "/api/v1/namespaces/default/configmaps/web";
  const json = '{"kind":"ConfigMap","metadata":{"name":"web"},"data":{"id":"9007199254740993"}}';
  const yaml = "# Source: web/templates/config.yaml\r\n---\r\nkind: ConfigMap\r\nmetadata: {name: web}\r\ndata:\r\n  sql: |-\r\n    ---\r\n    SELECT 1\r\n...\r\n";
  for (const document of [json, yaml]) await client.apply(path, document, "render");
  await client.apply(path, JSON.parse(json), "render");
  for (const document of [yaml + "---\r\n" + json, json + "\n---\n" + json, json + "\n...\n" + json]) {
    await assert.rejects(client.apply(path, document, "render"), /one Kubernetes resource/);
  }
  assert.deepEqual(bodies, [json, yaml, json]);
});
