import assert from "node:assert/strict";
import test from "node:test";
import { KubeApiServer } from "../src/server/kube-api-server.js";

test("API server rejects a second listen attempt on the same instance", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token" });
  try {
    await server.listen();
    await assert.rejects(server.listen(), /API server is already running/);
  } finally {
    await server.close();
  }
});
