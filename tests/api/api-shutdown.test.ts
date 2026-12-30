import assert from "node:assert/strict";
import type { IncomingMessage, ServerResponse } from "node:http";
import test from "node:test";
import { setImmediate as yieldToEventLoop } from "node:timers/promises";
import { KubeApiServer } from "../../src/server/kube-api-server.js";

async function fixture(shutdownGracePeriodMs: number) {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "test", shutdownGracePeriodMs,
    shutdownSendRetryAfter: true, shutdownWatchTerminationGracePeriodMs: 20 });
  await server.listen();
  const internal = server as unknown as {
    server: { address(): { port: number } };
    rejectingNewRequests: boolean;
    handleRequest(request: IncomingMessage, response: ServerResponse): Promise<void>;
  };
  const base = `http://127.0.0.1:${internal.server.address().port}`;
  const headers = { authorization: "Bearer test", connection: "close" };
  let entered!: () => void, release!: () => void;
  const started = new Promise<void>((resolve) => { entered = resolve; });
  const gate = new Promise<void>((resolve) => { release = resolve; });
  const handle = internal.handleRequest.bind(server);
  internal.handleRequest = async (request, response) => {
    if (request.url === "/api/v1/namespaces/default/pods") { entered(); await gate; }
    return handle(request, response);
  };
  return { server, internal, base, headers, started, release };
}

test("API shutdown rejects new requests while existing requests drain", { timeout: 15_000 }, async () => {
  const f = await fixture(5_000);
  const pending = fetch(f.base + "/api/v1/namespaces/default/pods", { headers: f.headers });
  try {
    await f.started;
    const closing = f.server.close();
    const deadline = Date.now() + 3_000;
    while (!f.internal.rejectingNewRequests) {
      if (Date.now() > deadline) assert.fail("shutdown did not begin rejecting requests");
      await yieldToEventLoop();
    }
    const rejected = await fetch(f.base + "/version", { headers: f.headers });
    assert.equal(rejected.status, 429);
    assert.equal(rejected.headers.get("retry-after"), "1");
    await rejected.text();
    f.release();
    const drained = await pending;
    assert.equal(drained.status, 200); await drained.text();
    await closing;
    await f.server.close();
  } finally { f.release(); await pending.catch(() => undefined); await f.server.close(); }
});

test("API shutdown closes watches after their grace period", { timeout: 15_000 }, async () => {
  const f = await fixture(1_000);
  try {
    const response = await fetch(f.base + "/api/v1/namespaces/default/pods?watch=true", { headers: f.headers });
    assert.equal(response.status, 200);
    const ended = response.text();
    await f.server.close();
    assert.equal(await ended, "");
  } finally { f.release(); await f.server.close(); }
});
