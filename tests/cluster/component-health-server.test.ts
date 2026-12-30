import assert from "node:assert/strict";
import { createServer } from "node:net";
import { request } from "node:https";
import test from "node:test";
import { ApiError } from "../../src/api/errors.js";
import { ComponentHealthServer } from "../../src/server/component-health-server.js";

async function availablePort(): Promise<number> {
  const listener = createServer();
  await new Promise<void>((resolve, reject) => listener.once("error", reject).listen(0, "127.0.0.1", resolve));
  const address = listener.address();
  assert.ok(address !== null && typeof address !== "string");
  await new Promise<void>((resolve, reject) => listener.close((error) => error ? reject(error) : resolve()));
  return address.port;
}

function read(port: number, path: string, method = "GET"): Promise<{ status: number; body: string }> {
  return new Promise((resolve, reject) => {
    const call = request({ host: "127.0.0.1", port, path, method, rejectUnauthorized: false, agent: false }, (response) => {
      const chunks: Buffer[] = [];
      response.on("data", (chunk: Buffer) => chunks.push(chunk));
      response.on("end", () => resolve({ status: response.statusCode ?? 0, body: Buffer.concat(chunks).toString() }));
      response.on("error", reject);
    });
    call.on("error", reject).end();
  });
}

test("component health endpoints reflect election and shutdown state", async () => {
  const port = await availablePort();
  let electionError: string | undefined, shuttingDown = false, denied = false;
  const authorized: string[] = [];
  const component = new ComponentHealthServer({ name: "scheduler", host: "127.0.0.1", port,
    authorize: async (_request, path) => { authorized.push(path); if (denied) throw new ApiError("Forbidden", "access denied"); },
    election: () => ({ healthError: () => electionError, metrics: () => "election 1\n" }),
    additionalMetrics: () => "requests 2\n", shuttingDown: () => shuttingDown,
  });
  try {
    await component.start();
    await assert.rejects(component.start(), /already running/);
    assert.deepEqual(await read(port, "/readyz"), { status: 200, body: "ok\n" });
    electionError = "renewal failed";
    assert.equal((await read(port, "/healthz?verbose")).status, 500);
    assert.deepEqual(await read(port, "/healthz/leaderElection"), { status: 500, body: "renewal failed\n" });
    assert.equal((await read(port, "/livez")).status, 200);
    assert.equal((await read(port, "/readyz?exclude=leaderElection")).status, 200);
    shuttingDown = true;
    assert.equal((await read(port, "/readyz/shutdown")).status, 500);
    assert.deepEqual(await read(port, "/metrics"), { status: 200, body: "election 1\nrequests 2\n" });
    assert.deepEqual(await read(port, "/metrics", "HEAD"), { status: 200, body: "" });
    assert.equal((await read(port, "/readyz/unknown")).status, 404);
    assert.equal((await read(port, "/unknown")).status, 404);
    assert.equal((await read(port, "/readyz", "POST")).status, 405);
    denied = true;
    assert.deepEqual(await read(port, "/metrics"), { status: 403, body: "access denied\n" });
    assert.ok(authorized.includes("/healthz") && authorized.includes("/metrics"));
  } finally { await component.close(); }
  await component.close();
});

test("component health configuration validates ports and supports a disabled listener", async () => {
  const options = { name: "controller", host: "127.0.0.1", port: 0, authorize: async () => {},
    election: () => undefined, shuttingDown: () => false };
  assert.throws(() => new ComponentHealthServer({ ...options, port: 65536 }));
  assert.throws(() => new ComponentHealthServer({ ...options, host: "" }));
  const component = new ComponentHealthServer(options);
  await component.start();
  await component.close();
});
