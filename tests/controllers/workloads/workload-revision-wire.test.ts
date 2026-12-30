import assert from "node:assert/strict";
import test from "node:test";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";

test("ControllerRevision patches retain Go JSON bytes in JSON and Protobuf responses", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "test" });
  await server.listen();
  const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
  const base = `http://127.0.0.1:${port}/apis/apps/v1/namespaces/default/controllerrevisions`;
  const headers = { authorization: "Bearer test", "content-type": "application/json" };
  const data = { spec: { template: { z: "<&>", "2": "two", "12": "twelve", $patch: "replace" } } };
  const expected = '{"spec":{"template":{"$patch":"replace","12":"twelve","2":"two","z":"\\u003c\\u0026\\u003e"}}}';
  try {
    const created = await fetch(base + "?fieldValidation=Strict", { method: "POST", headers, body: JSON.stringify({
      apiVersion: "apps/v1", kind: "ControllerRevision", metadata: { name: "example" }, data, revision: 1,
    }) });
    assert.equal(created.status, 201, await created.clone().text());
    for (const path of ["", "/example"]) {
      const json = await fetch(base + path, { headers });
      const body = await json.text();
      assert.ok(body.includes('"data":' + expected), body);
      const protobuf = await fetch(base + path, { headers: { ...headers, accept: "application/vnd.kubernetes.protobuf" } });
      assert.equal(protobuf.headers.get("content-type"), "application/vnd.kubernetes.protobuf");
      assert.ok(Buffer.from(await protobuf.arrayBuffer()).includes(Buffer.from(expected)));
    }
  } finally {
    await server.close();
  }
});
