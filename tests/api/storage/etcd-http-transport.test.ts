import assert from "node:assert/strict";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { rootCertificates } from "node:tls";
import { setTimeout as delay } from "node:timers/promises";
import test from "node:test";
import { EtcdHttpTransport } from "../../../src/storage/etcd-http-transport.js";

test("etcd TLS rejects invalid reload intervals", () => {
  for (const reloadIntervalMs of [0, -1, 1.5, 2_147_483_648]) {
    assert.throws(() => new EtcdHttpTransport(["https://127.0.0.1"], {
      caFile: "/unused/ca.pem", reloadIntervalMs,
    }), /positive timer interval/);
  }
});

test("etcd TLS requires paired client credentials and HTTPS endpoints", () => {
  assert.throws(() => new EtcdHttpTransport(["https://127.0.0.1"], { certificateFile: "/unused/client.pem" }),
    /requires both a client certificate and key/);
  assert.throws(() => new EtcdHttpTransport(["http://127.0.0.1"], { caFile: "/unused/ca.pem" }),
    /require HTTPS endpoints/);
});

test("etcd transport rejects unsafe target URLs before sending requests", async () => {
  const transport = new EtcdHttpTransport(["http://127.0.0.1"]);
  try {
    await assert.rejects(transport.fetch("ftp://127.0.0.1/path", {}), /requires an HTTP or HTTPS URL/);
    await assert.rejects(transport.fetch("http://user:password@127.0.0.1/path", {}), /requires an HTTP or HTTPS URL/);
  } finally { await transport.close(); }
});

test("etcd HTTPS requests use the TLS transport path", async () => {
  const transport = new EtcdHttpTransport(["https://127.0.0.1"]);
  try {
    await assert.rejects(transport.fetch("https://127.0.0.1:0", {}));
  } finally { await transport.close(); }
});

test("etcd TLS reloads rotated credentials and recovers from invalid reloads", async (context) => {
  const directory = await mkdtemp(join(tmpdir(), "etcd-tls-reload-"));
  const caFile = join(directory, "ca.pem");
  const errors: unknown[][] = [];
  context.mock.method(console, "error", (...args: unknown[]) => { errors.push(args); });
  await writeFile(caFile, rootCertificates[0]!);
  const transport = new EtcdHttpTransport(["https://127.0.0.1"], { caFile, reloadIntervalMs: 10 });
  const currentGeneration = () => (transport as unknown as { generation?: { fingerprint: string; watches: AbortController } }).generation;
  const waitFor = async (check: () => boolean): Promise<void> => {
    const deadline = Date.now() + 2_000;
    while (!check()) {
      if (Date.now() >= deadline) throw new Error("etcd TLS reload timed out");
      await delay(5);
    }
  };
  try {
    const first = currentGeneration();
    assert.ok(first);
    await delay(30);
    assert.equal(first.watches.signal.aborted, false);

    await writeFile(caFile, "invalid certificate");
    await waitFor(() => errors.length === 1);
    await delay(30);
    assert.equal(errors.length, 1, "identical reload errors are logged once");

    await writeFile(caFile, rootCertificates[1]!);
    await waitFor(() => first.watches.signal.aborted);
    const rotated = currentGeneration();
    assert.ok(rotated);
    assert.notEqual(rotated.fingerprint, first.fingerprint);

    await writeFile(caFile, "invalid certificate");
    await waitFor(() => errors.length === 2);
  } finally {
    await transport.close();
    await rm(directory, { recursive: true, force: true });
  }
});

test("etcd watches survive idle HTTP timeouts and respond to cancellation", { timeout: 15_000 }, async (context) => {
  context.mock.method(globalThis, "fetch", () => Promise.reject(new Error("global fetch is unavailable")));
  const transport = new EtcdHttpTransport(["http://127.0.0.1"]);
  const finishWatch: Array<() => void> = [];
  const server = createServer((request, response) => {
    response.writeHead(200, { "content-type": "application/json" });
    response.write("start\n");
    if (request.url === "/watch") finishWatch.push(() => response.end("finish\n"));
  });
  try {
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const address = server.address();
    assert.ok(address && typeof address !== "string");
    const endpoint = `http://127.0.0.1:${address.port}`;
    const requestController = new AbortController();
    const ordinary = await transport.fetch(endpoint, { signal: requestController.signal });
    requestController.abort(new DOMException("Request timed out", "TimeoutError"));
    await assert.rejects(ordinary.text(), { name: "TimeoutError" });
    const pendingWatch = await transport.fetch(endpoint + "/pending", {}, true);
    const pendingReader = pendingWatch.body!.getReader();
    assert.equal((await pendingReader.read()).done, false);
    const pending = pendingReader.read();
    await pendingReader.cancel();
    assert.equal((await pending).done, true);
    const watch = await transport.fetch(endpoint + "/watch", { headersTimeoutMs: 1_000 }, true);
    await delay(1_100);
    finishWatch[0]!();
    assert.equal(await watch.text(), "start\nfinish\n");
    const controller = new AbortController();
    const canceled = await transport.fetch(endpoint + "/cancel", { signal: controller.signal }, true);
    const reader = canceled.body!.getReader();
    await reader.read();
    controller.abort();
    await assert.rejects(reader.read());
  } finally {
    await transport.close();
    await new Promise<void>((resolve) => { server.close(() => resolve()); server.closeAllConnections(); });
  }
});

test("etcd transport rejects redirects and closes active streams", { timeout: 5_000 }, async () => {
  let redirected = false;
  const server = createServer((request, response) => {
    if (request.url === "/redirect") {
      response.writeHead(302, { location: "/target" }).end();
    } else if (request.url === "/target") {
      redirected = true;
      response.end();
    } else {
      response.writeHead(200).write("start\n");
    }
  });
  const transport = new EtcdHttpTransport(["http://127.0.0.1"]);
  try {
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const address = server.address();
    assert.ok(address && typeof address !== "string");
    const endpoint = `http://127.0.0.1:${address.port}`;
    await assert.rejects(transport.fetch(endpoint + "/redirect", { headers: { authorization: "test" } }));
    assert.equal(redirected, false);
    const response = await transport.fetch(endpoint + "/stream", {}, true);
    const reader = response.body!.getReader();
    await reader.read();
    await transport.close();
    await assert.rejects(reader.read());
    await assert.rejects(transport.fetch(endpoint, {}), /closed/);
  } finally {
    await transport.close();
    await new Promise<void>((resolve) => { server.close(() => resolve()); server.closeAllConnections(); });
  }
});

test("etcd watch connections time out before headers", { timeout: 5_000 }, async () => {
  const server = createServer(() => undefined);
  const transport = new EtcdHttpTransport(["http://127.0.0.1"]);
  try {
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const address = server.address();
    assert.ok(address && typeof address !== "string");
    await assert.rejects(transport.fetch(`http://127.0.0.1:${address.port}`, { headersTimeoutMs: 50 }, true),
      /headers timed out/);
  } finally {
    await transport.close();
    await new Promise<void>((resolve) => { server.close(() => resolve()); server.closeAllConnections(); });
  }
});

test("etcd transport rejects request construction errors and protocol upgrades", { timeout: 5_000 }, async () => {
  const server = createServer((_request, response) => response.end("ok"));
  server.on("upgrade", (_request, socket) => {
    socket.end("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: test\r\n\r\n");
  });
  const transport = new EtcdHttpTransport(["http://127.0.0.1"]);
  try {
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const address = server.address();
    assert.ok(address && typeof address !== "string");
    const endpoint = `http://127.0.0.1:${address.port}`;
    await assert.rejects(transport.fetch(endpoint, { method: "bad method" }), /valid HTTP token/);
    await assert.rejects(transport.fetch(endpoint + "/upgrade", {
      headers: { connection: "Upgrade", upgrade: "test" },
    }), /does not support protocol upgrades/);
  } finally {
    await transport.close();
    await new Promise<void>((resolve) => { server.close(() => resolve()); server.closeAllConnections(); });
  }
});

test("etcd transport closes responses when a header cannot be represented", async (context) => {
  const server = createServer((_request, response) => response.writeHead(200, { "x-test": "value" }).end("ok"));
  const transport = new EtcdHttpTransport(["http://127.0.0.1"]);
  try {
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const address = server.address();
    assert.ok(address && typeof address !== "string");
    context.mock.method(Headers.prototype, "append", () => { throw new Error("header conversion failed"); });
    await assert.rejects(transport.fetch(`http://127.0.0.1:${address.port}`, {}), /header conversion failed/);
  } finally {
    await transport.close();
    await new Promise<void>((resolve) => { server.close(() => resolve()); server.closeAllConnections(); });
  }
});
