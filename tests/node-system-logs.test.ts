import assert from "node:assert/strict";
import { mkdir, mkdtemp, rm, symlink, writeFile } from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { parseNodeKubeletConfiguration } from "../src/node/node-allocatable.js";
import { NodeStatsServer } from "../src/node/node-stats-server.js";

async function freePort(): Promise<number> {
  const server = createServer();
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  assert.ok(address !== null && typeof address !== "string");
  await new Promise<void>((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
  return address.port;
}

test("system logs require authentication and stay within the configured directory", { skip: process.platform === "win32" }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "node-system-logs-"));
  const logs = join(directory, "logs");
  await mkdir(join(logs, "nested"), { recursive: true });
  await writeFile(join(logs, "node.log"), "abcdef\n");
  await writeFile(join(directory, "outside"), "private");
  await symlink(join(directory, "outside"), join(logs, "escape"));
  const port = await freePort();
  const server = new NodeStatsServer({ host: "127.0.0.1", port, bearerToken: "node-token", systemLogDirectory: logs },
    () => ({}), () => []);
  await server.listen();
  const base = "http://127.0.0.1:" + port;
  const headers = { authorization: "Bearer node-token" };
  try {
    assert.equal((await fetch(base + "/logs/")).status, 401);
    const listing = await fetch(base + "/logs/", { headers });
    assert.equal(listing.status, 200);
    assert.match(await listing.text(), /href="node.log"/);
    const redirect = await fetch(base + "/logs/nested?x=1", { headers, redirect: "manual" });
    assert.equal(redirect.status, 301);
    assert.equal(redirect.headers.get("location"), "/logs/nested/?x=1");
    const file = await fetch(base + "/logs/node.log", { headers });
    assert.equal(await file.text(), "abcdef\n");
    const partial = await fetch(base + "/logs/node.log", { headers: { ...headers, range: "bytes=1-3" } });
    assert.equal(partial.status, 206);
    assert.equal(await partial.text(), "bcd");
    assert.equal((await fetch(base + "/logs/node.log", { headers: { ...headers, range: "bytes=90-" } })).status, 416);
    assert.equal((await fetch(base + "/logs/escape", { headers })).status, 403);
    assert.equal((await fetch(base + "/logs/..%2Foutside", { headers })).status, 400);
    assert.equal((await fetch(base + "/logs/absent", { headers })).status, 404);
    assert.equal((await fetch(base + "/logs/", { headers, method: "POST" })).status, 405);
  } finally {
    server.close();
    await rm(directory, { recursive: true, force: true });
  }
});

test("system log and debugging handlers follow kubelet configuration", async () => {
  const config = "apiVersion: kubelet.config.k8s.io/v1beta1\nkind: KubeletConfiguration\n";
  assert.equal(parseNodeKubeletConfiguration(config + "enableSystemLogHandler: false\n").enableSystemLogHandler, false);
  assert.equal(parseNodeKubeletConfiguration(config + "enableDebuggingHandlers: false\n").enableDebuggingHandlers, false);
  assert.throws(() => parseNodeKubeletConfiguration(config + "enableSystemLogHandler: invalid\n"));
  for (const options of [{ enableSystemLogHandler: false }, { enableDebuggingHandlers: false }]) {
    const port = await freePort();
    const server = new NodeStatsServer({ host: "127.0.0.1", port, bearerToken: "node-token", ...options }, () => ({}), () => []);
    await server.listen();
    try {
      assert.equal((await fetch(`http://127.0.0.1:${port}/logs/`, { headers: { authorization: "Bearer node-token" } })).status, 405);
    } finally { server.close(); }
  }
});
