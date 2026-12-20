import assert from "node:assert/strict";
import os from "node:os";
import test from "node:test";
import { KubeApiServer } from "../src/server/kube-api-server.js";

test("API server skips interface discovery for loopback and explicit addresses", async (context) => {
  let discoveryCalls = 0;
  context.mock.method(os, "networkInterfaces", () => {
    discoveryCalls += 1;
    throw new Error("network interface discovery is unavailable");
  });

  for (const advertiseAddress of [undefined, "127.0.0.2"]) {
    const api = new KubeApiServer({
      host: "127.0.0.1",
      port: 0,
      bearerToken: "admin-token",
      ...(advertiseAddress === undefined ? {} : { advertiseAddress }),
    });
    try {
      await api.listen();
      assert.equal(discoveryCalls, 0);
    } finally {
      await api.close();
    }
  }
});
