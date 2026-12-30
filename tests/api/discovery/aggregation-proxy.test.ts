import assert from "node:assert/strict";
import test from "node:test";
import { aggregatedApiRequestHeaders } from "../../../src/server/aggregation-proxy.js";

test("aggregated API requests remove caller credentials and replace remote identity headers", () => {
  const headers = aggregatedApiRequestHeaders({
    authorization: "Bearer caller-token",
    "proxy-authorization": "Basic caller-credentials",
    "x-remote-user": "spoofed-user",
    "x-remote-group": "spoofed-group",
    "impersonate-user": "spoofed-impersonation",
    "content-type": "application/json",
    connection: "keep-alive, x-trace-secret",
    "x-trace-secret": "connection-specific",
  }, "metrics.internal", {
    username: "user03",
    uid: "uid-123",
    groups: ["team-a", "system:authenticated"],
    extra: { scope: ["metrics:read"], "": ["ignored"] },
  }, true);

  assert.equal(headers.host, "metrics.internal");
  assert.equal(headers["content-type"], "application/json");
  assert.equal(headers.authorization, undefined);
  assert.equal(headers["proxy-authorization"], undefined);
  assert.equal(headers["x-remote-user"], "user03");
  assert.deepEqual(headers["x-remote-group"], ["team-a", "system:authenticated"]);
  assert.equal(headers["x-remote-uid"], "uid-123");
  assert.deepEqual(headers["x-remote-extra-scope"], ["metrics:read"]);
  assert.equal(headers["x-remote-extra-"], undefined);
  assert.equal(headers["impersonate-user"], undefined);
  assert.equal(headers["x-trace-secret"], undefined);
});

test("aggregated API requests do not forward remote identity without proxy client certificates", () => {
  const headers = aggregatedApiRequestHeaders({ authorization: "Bearer caller-token" }, "metrics.internal", {
    username: "user03",
    groups: [],
  }, false);

  assert.equal(headers.authorization, undefined);
  assert.equal(headers["x-remote-user"], undefined);
  assert.equal(headers.host, "metrics.internal");
});
