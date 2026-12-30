import assert from "node:assert/strict";
import { mkdir, mkdtemp, rm, symlink, writeFile } from "node:fs/promises";
import { createServer } from "node:net";
import type { IncomingMessage, ServerResponse } from "node:http";
import { createRequire, syncBuiltinESMExports } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { parseNodeKubeletConfiguration } from "../../src/node/node-allocatable.js";
import { serveSystemLogs } from "../../src/node/system-log-server.js";
import { NodeStatsServer } from "../../src/node/node-stats-server.js";

const fsPromises = createRequire(import.meta.url)("node:fs/promises") as typeof import("node:fs/promises");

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
  await writeFile(join(logs, "opaque.bin"), "opaque");
  await writeFile(join(logs, "nested", "index.html"), "<h1>Nested</h1>\n");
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
    const rootRedirect = await fetch(base + "/logs?view=all", { headers, redirect: "manual" });
    assert.equal(rootRedirect.status, 301);
    assert.equal(rootRedirect.headers.get("location"), "/logs/?view=all");
    const redirect = await fetch(base + "/logs/nested?x=1", { headers, redirect: "manual" });
    assert.equal(redirect.status, 301);
    assert.equal(redirect.headers.get("location"), "/logs/nested/?x=1");
    const indexRedirect = await fetch(base + "/logs/nested/index.html?x=1", { headers, redirect: "manual" });
    assert.equal(indexRedirect.headers.get("location"), "/logs/nested/?x=1");
    const index = await fetch(base + "/logs/nested/", { headers });
    assert.equal(await index.text(), "<h1>Nested</h1>\n");
    const file = await fetch(base + "/logs/node.log", { headers });
    assert.equal(await file.text(), "abcdef\n");
    const fileSlashRedirect = await fetch(base + "/logs/node.log/", { headers, redirect: "manual" });
    assert.equal(fileSlashRedirect.status, 301);
    assert.equal(fileSlashRedirect.headers.get("location"), "/logs/node.log");
    const opaque = await fetch(base + "/logs/opaque.bin", { headers });
    assert.equal(opaque.headers.get("content-type"), "application/octet-stream");
    assert.equal((await fetch(base + "/logs//etc/passwd", { headers })).status, 403);
    const partial = await fetch(base + "/logs/node.log", { headers: { ...headers, range: "bytes=1-3" } });
    assert.equal(partial.status, 206);
    assert.equal(await partial.text(), "bcd");
    const suffix = await fetch(base + "/logs/node.log", { headers: { ...headers, range: "bytes=-3" } });
    assert.equal(await suffix.text(), "ef\n");
    assert.equal((await fetch(base + "/logs/node.log", { headers: { ...headers, range: "bytes=1-2,4-5" } })).status, 416);
    const ifRangeMatch = await fetch(base + "/logs/node.log", { headers: { ...headers, range: "bytes=1-2",
      "if-range": "Fri, 31 Dec 2099 23:59:59 GMT" } });
    assert.equal(ifRangeMatch.status, 206);
    assert.equal(await ifRangeMatch.text(), "bc");
    const ifRangeMismatch = await fetch(base + "/logs/node.log", { headers: { ...headers, range: "bytes=1-2",
      "if-range": "Thu, 01 Jan 1970 00:00:00 GMT" } });
    assert.equal(ifRangeMismatch.status, 200);
    assert.equal(await ifRangeMismatch.text(), "abcdef\n");
    assert.equal((await fetch(base + "/logs/node.log", { headers: { ...headers,
      "if-modified-since": "Fri, 31 Dec 2099 23:59:59 GMT" } })).status, 304);
    assert.equal((await fetch(base + "/logs/node.log", { headers: { ...headers,
      "if-modified-since": "invalid-date" } })).status, 200);
    assert.equal((await fetch(base + "/logs/node.log", { headers: { ...headers, range: "bytes=90-" } })).status, 416);
    assert.equal((await fetch(base + "/logs/escape", { headers })).status, 403);
    assert.equal((await fetch(base + "/logs/..%2Foutside", { headers })).status, 400);
    assert.equal((await fetch(base + "/logs/%00", { headers })).status, 400);
    assert.equal((await fetch(base + "/logs/%5Coutside", { headers })).status, 400);
    assert.equal((await fetch(base + "/logs/%E0%A4%A", { headers })).status, 400);
    assert.equal((await fetch(base + "/logs/absent", { headers })).status, 404);
    assert.equal((await fetch(base + "/logs/", { headers, method: "POST" })).status, 405);
    const socketPath = join(logs, "non-file.sock");
    const socket = createServer();
    await new Promise<void>((resolve, reject) => {
      socket.once("error", reject);
      socket.listen(socketPath, resolve);
    });
    try {
      assert.equal((await fetch(base + "/logs/non-file.sock", { headers })).status, 404);
    } finally {
      await new Promise<void>((resolve, reject) => socket.close((error) => error ? reject(error) : resolve()));
    }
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

test("system log listings sort entries and map filesystem failures to HTTP responses", async () => {
  const directory = await mkdtemp(join(tmpdir(), "node-system-log-errors-"));
  await writeFile(join(directory, "not-a-file-at-open"), "x");
  const originalReaddir = fsPromises.readdir;
  const originalRealpath = fsPromises.realpath;
  const originalOpen = fsPromises.open;
  const response = (headersSent = false) => {
    const value = {
      headersSent,
      destroyed: false,
      statusCode: 0,
      body: "",
      writeHead(statusCode: number) { this.statusCode = statusCode; this.headersSent = true; return this; },
      end(body?: string) { this.body = body ?? ""; return this; },
      destroy() { this.destroyed = true; return this; },
    };
    return value as unknown as ServerResponse & typeof value;
  };
  fsPromises.readdir = (async (path: import("node:fs").PathLike, ...args: unknown[]) => {
    if (String(path) === directory) {
      return ["a-entry", "a-entry", "z-entry", "middle-entry"].map((name) => ({ name, isDirectory: () => false }));
    }
    return Reflect.apply(originalReaddir, fsPromises, [path, ...args]);
  }) as typeof fsPromises.readdir;
  fsPromises.realpath = (async (path: import("node:fs").PathLike | URL, ...args: unknown[]) => {
    const value = String(path);
    if (["denied-root", "failed-root", "sent-root"].includes(value)) {
      const error = new Error("simulated filesystem error") as NodeJS.ErrnoException;
      error.code = value === "denied-root" ? "EACCES" : "EIO";
      throw error;
    }
    return Reflect.apply(originalRealpath, fsPromises, [path, ...args]);
  }) as typeof fsPromises.realpath;
  fsPromises.open = (async (path: import("node:fs").PathLike | URL, ...args: unknown[]) => {
    if (String(path) === join(directory, "not-a-file-at-open")) {
      return { stat: async () => ({ isFile: () => false }), close: async () => {} } as never;
    }
    return Reflect.apply(originalOpen, fsPromises, [path, ...args]);
  }) as typeof fsPromises.open;
  syncBuiltinESMExports();
  try {
    const listing = response();
    await serveSystemLogs({ headers: {} } as IncomingMessage, listing, new URL("http://node/logs/"), directory);
    assert.equal(listing.statusCode, 200);
    assert.ok(listing.body.indexOf("a-entry") < listing.body.indexOf("middle-entry"));
    assert.ok(listing.body.indexOf("middle-entry") < listing.body.indexOf("z-entry"));
    const changedFile = response();
    await serveSystemLogs({ headers: {} } as IncomingMessage, changedFile,
      new URL("http://node/logs/not-a-file-at-open"), directory);
    assert.equal(changedFile.statusCode, 404);

    const denied = response();
    await serveSystemLogs({ headers: {} } as IncomingMessage, denied, new URL("http://node/logs/"), "denied-root");
    assert.equal(denied.statusCode, 403);
    const failed = response();
    await serveSystemLogs({ headers: {} } as IncomingMessage, failed, new URL("http://node/logs/"), "failed-root");
    assert.equal(failed.statusCode, 500);
    const sent = response(true);
    await serveSystemLogs({ headers: {} } as IncomingMessage, sent, new URL("http://node/logs/"), "sent-root");
    assert.equal(sent.destroyed, true);
  } finally {
    fsPromises.readdir = originalReaddir;
    fsPromises.realpath = originalRealpath;
    fsPromises.open = originalOpen;
    syncBuiltinESMExports();
    await rm(directory, { recursive: true, force: true });
  }
});
