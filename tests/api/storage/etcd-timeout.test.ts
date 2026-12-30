import assert from "node:assert/strict";
import { createServer } from "node:http";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { EtcdV3ObjectStore } from "../../../src/storage/etcd-v3-object-store.js";

test("etcd request deadlines are validated and bound stalled requests", async () => {
  for (const timeout of [0, -1, NaN, 2_147_483_648]) {
    assert.throws(() => new EtcdV3ObjectStore({ requestTimeoutMs: timeout }), /request timeout/);
  }
  const server = createServer(() => {});
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  assert.ok(address !== null && typeof address !== "string");
  const store = new EtcdV3ObjectStore({ endpoints: [`http://127.0.0.1:${address.port}`], requestTimeoutMs: 30 });
  try {
    await assert.rejects(store.currentRevision(), (error: unknown) => error instanceof ApiError && error.reason === "ServiceUnavailable");
  } finally {
    await store.close();
    server.closeAllConnections();
    await new Promise<void>((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
  }
});
