import assert from "node:assert/strict";
import test from "node:test";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";

test("streamed and paginated list requests reject a future resource version", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "test", shutdownGracePeriodMs: 0 });
  try {
    await server.listen();
    assert.ok(server.address);
    const base = `http://127.0.0.1:${server.address.port}/api/v1/namespaces/default/configmaps`;

    for (const query of [
      "?resourceVersion=999999",
      "?resourceVersion=999999&resourceVersionMatch=NotOlderThan&limit=1",
    ]) {
      const response = await fetch(base + query, { headers: { authorization: "Bearer test" } });
      const status = await response.json() as { reason: string; code: number; details: { causes: Array<{ reason: string }> } };
      assert.equal(response.status, 504);
      assert.equal(status.reason, "Timeout");
      assert.equal(status.code, 504);
      assert.equal(status.details.causes[0]?.reason, "ResourceVersionTooLarge");
    }
  } finally {
    await server.close();
  }
});
