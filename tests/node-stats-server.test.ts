import assert from "node:assert/strict";
import { request as httpRequest } from "node:http";
import { createServer as createTcpServer } from "node:net";
import test from "node:test";
import { NodeStatsServer } from "../src/node/node-stats-server.js";

async function freePort(): Promise<number> {
  const server = createTcpServer();
  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", resolve);
  });
  const address = server.address();
  assert.ok(address !== null && typeof address !== "string");
  await new Promise<void>((resolve, reject) => server.close((error) => error === undefined ? resolve() : reject(error)));
  return address.port;
}

function unauthorizedUpgrade(port: number): Promise<number> {
  return new Promise((resolve, reject) => {
    const request = httpRequest({
      host: "127.0.0.1",
      port,
      path: "/exec/default/example-pod/pod-uid/container",
      method: "GET",
      headers: {
        connection: "Upgrade",
        upgrade: "websocket",
        "sec-websocket-key": Buffer.from("0123456789abcdef").toString("base64"),
        "sec-websocket-version": "13",
      },
    }, (response) => {
      response.resume();
      response.once("end", () => resolve(response.statusCode ?? 500));
    });
    request.once("upgrade", () => resolve(101));
    request.once("error", reject);
    request.end();
  });
}

test("loopback Pod streaming requires a bearer token", async () => {
  const port = await freePort();
  let streamResolutionCalls = 0;
  const server = new NodeStatsServer({ host: "127.0.0.1", port, bearerToken: "node-secret" },
    () => ({}),
    () => [],
    async () => {
      streamResolutionCalls += 1;
      return "http://127.0.0.1:1/";
    });
  await server.listen();

  try {
    assert.equal(await unauthorizedUpgrade(port), 401);
    assert.equal(streamResolutionCalls, 0);
  } finally {
    server.close();
  }
});

test("node Pod lists require authentication and distinguish desired and running Pods", async () => {
  const port = await freePort();
  const server = new NodeStatsServer({ host: "127.0.0.1", port, bearerToken: "node-secret" }, () => ({}), () => [],
    undefined, undefined, (running) => running ? [{ metadata: { name: "running" } }] : [{ metadata: { name: "desired" } }]);
  await server.listen();
  try {
    const base = `http://127.0.0.1:${port}`;
    assert.equal((await fetch(base + "/pods")).status, 401);
    for (const [path, name] of [["/pods", "desired"], ["/runningpods/", "running"]]) {
      const response = await fetch(base + path, { headers: { authorization: "Bearer node-secret" } });
      assert.equal(response.status, 200);
      assert.deepEqual(await response.json(), { apiVersion: "v1", kind: "PodList", metadata: {}, items: [{ metadata: { name } }] });
    }
    assert.equal((await fetch(base + "/pods", { method: "POST", headers: { authorization: "Bearer node-secret" } })).status, 405);
  } finally { server.close(); }
});
