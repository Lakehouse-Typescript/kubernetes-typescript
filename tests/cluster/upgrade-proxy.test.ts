import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import type { IncomingMessage } from "node:http";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Duplex, PassThrough } from "node:stream";
import { createServer as createTlsServer } from "node:tls";
import test from "node:test";
import { openUpgradeTarget, proxyUpgradeRequest, writeUpgradeError } from "../../src/server/upgrade-proxy.js";

const opensslAvailable = spawnSync("openssl", ["version"], { stdio: "ignore" }).status === 0;

function fakeSocket(): Duplex {
  return new Duplex({ read() {}, write(_chunk, _encoding, callback) { callback(); } });
}

function fakeRequest(socket: Duplex, headers: Record<string, string | string[]> = {}): IncomingMessage {
  return { method: "GET", headers: { connection: "Upgrade", upgrade: "websocket", ...headers }, socket } as unknown as IncomingMessage;
}

async function listen(server: ReturnType<typeof createServer>): Promise<number> {
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  assert.ok(address && typeof address !== "string");
  return address.port;
}

async function close(server: ReturnType<typeof createServer>): Promise<void> {
  await new Promise<void>((resolve) => server.close(() => resolve()));
}

test("an upgraded proxy flushes pending data when the upstream closes", { timeout: 10_000 }, async () => {
  const payload = Buffer.alloc(256 * 1024, 42);
  const response = Buffer.concat([Buffer.from("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n"), payload]);
  let upstreamRequest = "";
  const upstream = createServer((socket) => {
    socket.on("data", (chunk) => {
      upstreamRequest += chunk.toString("latin1");
      if (upstreamRequest.includes("\r\n\r\n")) socket.end(response);
    });
  });
  await new Promise<void>((resolve) => upstream.listen(0, "127.0.0.1", resolve));
  const address = upstream.address();
  assert.ok(address && typeof address !== "string");
  const chunks: Buffer[] = [];
  const client = new Duplex({
    read() {},
    write(chunk: Buffer, _encoding, callback) {
      setTimeout(() => { chunks.push(Buffer.from(chunk)); callback(); }, 20);
    },
  });
  const request = fakeRequest(client, {
    "x-remote-user": "spoofed", "x-forwarded-for": "spoofed", "impersonate-user": "spoofed",
    "x-multi": ["first", "second"], "proxy-authorization": "hidden",
  });
  try {
    const session = await proxyUpgradeRequest(request, client, Buffer.alloc(0), new URL(`http://127.0.0.1:${address.port}/`), {
      headers: { "X-Added": ["first", "second"] }, stripIdentityHeaders: true,
    });
    assert.equal(session.statusCode, 101);
    assert.match(upstreamRequest, /x-multi: first, second/i);
    assert.match(upstreamRequest, /x-added: first\r\nx-added: second/i);
    assert.doesNotMatch(upstreamRequest, /x-remote-user:|x-forwarded-for:|impersonate-user:|proxy-authorization:|keep-alive:/i);
    await session.closed;
    assert.deepEqual(Buffer.concat(chunks), response);
  } finally {
    client.destroy();
    await new Promise<void>((resolve) => upstream.close(() => resolve()));
  }
});

test("an upstream close waits for delayed client writes before ending the tunnel", { timeout: 5_000 }, async () => {
  const response = Buffer.from("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\nframe");
  const upstream = createServer((socket) => socket.once("data", () => {
    socket.write(response);
    socket.destroySoon();
  }));
  const port = await listen(upstream);
  const chunks: Buffer[] = [];
  const client = new Duplex({
    read() {},
    write(chunk: Buffer, _encoding, callback) {
      chunks.push(Buffer.from(chunk));
      callback();
    },
    final(callback) { setTimeout(callback, 250); },
  });
  try {
    const session = await proxyUpgradeRequest(fakeRequest(fakeSocket()), client, Buffer.alloc(0), new URL(`http://127.0.0.1:${port}/`));
    assert.equal(session.statusCode, 101);
    await session.closed;
    assert.deepEqual(Buffer.concat(chunks), response);
  } finally {
    client.destroy();
    await close(upstream);
  }
});

test("an upstream socket reset ends a still-writable client after forwarding buffered bytes", { timeout: 5_000 }, async () => {
  const response = Buffer.from("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\nframe");
  const upstream = createServer((socket) => socket.once("data", () => {
    socket.write(response, () => setTimeout(() => socket.destroy(), 10));
  }));
  const port = await listen(upstream);
  const chunks: Buffer[] = [];
  let finalized = false;
  const client = new Duplex({
    read() {},
    write(chunk: Buffer, _encoding, callback) {
      chunks.push(Buffer.from(chunk));
      callback();
    },
    final(callback) { finalized = true; callback(); },
  });
  try {
    const session = await proxyUpgradeRequest(fakeRequest(fakeSocket()), client, Buffer.alloc(0), new URL(`http://127.0.0.1:${port}/`));
    assert.equal(session.statusCode, 101);
    await session.closed;
    assert.equal(finalized, true);
    assert.deepEqual(Buffer.concat(chunks), response);
  } finally {
    client.destroy();
    await close(upstream);
  }
});

test("upgrade proxy rejects unsupported targets, credentials and missing protocols", async () => {
  const socket = fakeSocket();
  const request = fakeRequest(socket, { upgrade: "" });
  try {
    await assert.rejects(openUpgradeTarget(request, new URL("ws://127.0.0.1/")), /must use HTTP or HTTPS/);
    await assert.rejects(openUpgradeTarget(request, new URL("http://user:pass@127.0.0.1/")), /must not include URL credentials/);
    await assert.rejects(proxyUpgradeRequest(request, socket, Buffer.alloc(0), new URL("ftp://127.0.0.1/")), /must use HTTP or HTTPS/);
    await assert.rejects(proxyUpgradeRequest(request, socket, Buffer.alloc(0), new URL("http://user:pass@127.0.0.1/")), /must not include URL credentials/);
    await assert.rejects(proxyUpgradeRequest(request, socket, Buffer.alloc(0), new URL("http://127.0.0.1/")), /upgrade protocol is required/);
  } finally {
    socket.destroy();
  }
});

test("open upgrade targets parse headers and preserve handshake bytes", async () => {
  const response = Buffer.from("HTTP/1.1 101 Switching Protocols\r\nMalformed-Header\r\nX-Repeat: first\r\nx-repeat: second\r\n\r\nframe");
  const requests: string[] = [];
  const upstream = createServer((socket) => {
    let received = "";
    let responded = false;
    socket.on("data", (chunk) => {
      received += chunk.toString("latin1");
      if (!responded && received.includes("\r\n\r\n")) {
        responded = true;
        requests.push(received);
        socket.write(response);
      }
    });
  });
  const port = await listen(upstream);
  const client = fakeSocket();
  let session: Awaited<ReturnType<typeof openUpgradeTarget>> | undefined;
  try {
    session = await openUpgradeTarget(fakeRequest(client, {
      host: "ignored.example", authorization: "hidden", "sec-websocket-key": "hidden-key", "x-client": "kept",
    }), new URL(`http://127.0.0.1:${port}/stream?follow=true`), {
      method: "POST", headers: { "X-Added": "present" }, stripWebSocketHeaders: true,
    });
    assert.equal(session.statusCode, 101);
    assert.equal(session.headers.get("x-repeat"), "first, second");
    assert.deepEqual(session.head, Buffer.from("frame"));
    assert.match(requests[0] ?? "", /^POST \/stream\?follow=true HTTP\/1\.1\r\n/);
    assert.match(requests[0] ?? "", new RegExp(`host: 127\\.0\\.0\\.1:${port}`, "i"));
    assert.match(requests[0] ?? "", /upgrade: websocket/i);
    assert.match(requests[0] ?? "", /x-client: kept/i);
    assert.match(requests[0] ?? "", /x-added: present/i);
    assert.doesNotMatch(requests[0] ?? "", /authorization:|sec-websocket-key:/i);
    session.socket.destroy();
    client.destroy();

    const noMethodSocket = fakeSocket();
    const noMethodRequest = fakeRequest(noMethodSocket);
    delete (noMethodRequest as unknown as { method?: string }).method;
    delete noMethodRequest.headers.connection;
    const noMethodSession = await openUpgradeTarget(noMethodRequest, new URL(`http://127.0.0.1:${port}`));
    assert.match(requests[1] ?? "", /^GET \/ HTTP\/1\.1\r\n/);
    noMethodSession.socket.destroy();
    noMethodSocket.destroy();
  } finally {
    session?.socket.destroy();
    client.destroy();
    await close(upstream);
  }
});

test("TLS upgrade targets use trusted certificates and explicit proxy server names", { skip: !opensslAvailable }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "upgrade-proxy-tls-"));
  const certificatePath = join(directory, "server.crt");
  const keyPath = join(directory, "server.key");
  const generated = spawnSync("openssl", ["req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256",
    "-nodes", "-keyout", keyPath, "-out", certificatePath, "-days", "1", "-subj", "/CN=localhost",
    "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1"], { encoding: "utf8" });
  assert.equal(generated.status, 0, generated.stderr);
  const certificate = await readFile(certificatePath);
  const requests: string[] = [];
  const response = Buffer.from("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\r\nframe");
  let connection = 0;
  const upstream = createTlsServer({ cert: certificate, key: await readFile(keyPath) }, (socket) => {
    const index = ++connection;
    let received = "";
    let responded = false;
    socket.on("error", () => {});
    socket.on("data", (chunk) => {
      received += chunk.toString("latin1");
      if (!responded && received.includes("\r\n\r\n") && (index === 1 || received.includes("client-frame"))) {
        responded = true;
        requests.push(received);
        if (index === 1) socket.write(response);
        else socket.end(response);
      }
    });
  });
  const port = await listen(upstream);
  const openClient = fakeSocket();
  const requestSocket = fakeSocket();
  const proxyClient = new PassThrough();
  const proxied: Buffer[] = [];
  proxyClient.on("data", (chunk: Buffer | string) => proxied.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk)));
  proxyClient.on("error", () => {});
  let openSession: Awaited<ReturnType<typeof openUpgradeTarget>> | undefined;

  try {
    openSession = await openUpgradeTarget(fakeRequest(openClient), new URL(`https://127.0.0.1:${port}/open`), { ca: certificate });
    assert.equal(openSession.statusCode, 101);
    openSession.socket.destroy();
    openClient.destroy();

    const untrustedClient = fakeSocket();
    await assert.rejects(
      openUpgradeTarget(fakeRequest(untrustedClient), new URL(`https://localhost:${port}/untrusted`)),
      /certificate/,
    );
    untrustedClient.destroy();

    const proxySession = await proxyUpgradeRequest(
      fakeRequest(requestSocket), proxyClient, Buffer.from("client-frame"),
      new URL(`https://127.0.0.1:${port}/proxy`),
      { ca: certificate, servername: "localhost", skipTLSVerification: true },
    );
    assert.equal(proxySession.statusCode, 101);
    await proxySession.closed;
    assert.match(requests[0] ?? "", /^GET \/open HTTP\/1\.1\r\n/);
    assert.match(requests[1] ?? "", /^GET \/proxy HTTP\/1\.1\r\n/);
    assert.match(requests[1] ?? "", /client-frame/);
    assert.match(Buffer.concat(proxied).toString("latin1"), /HTTP\/1\.1 101 Switching Protocols[\s\S]*frame/);
  } finally {
    openSession?.socket.destroy();
    openClient.destroy();
    requestSocket.destroy();
    proxyClient.destroy();
    await close(upstream);
    await rm(directory, { recursive: true, force: true });
  }
});

test("open upgrade targets report malformed, oversized, closed and timed out handshakes", { timeout: 5_000 }, async (context) => {
  const scenarios = [
    { name: "invalid status line", response: "not an HTTP status\r\n\r\n", options: {}, error: /invalid HTTP status line/ },
    { name: "oversized headers", response: "HTTP/1.1 101 Switching Protocols\r\nX-Large: " + "x".repeat(66_000), options: {}, error: /oversized HTTP headers/ },
    { name: "timed out waiting for headers", response: "", options: { timeoutMs: 20 }, error: /upgrade timed out/ },
  ] as const;
  for (const scenario of scenarios) {
    await context.test(scenario.name, async () => {
      const upstream = createServer((socket) => {
        socket.once("data", () => {
          if (scenario.response !== "") socket.end(scenario.response);
        });
      });
      const port = await listen(upstream);
      const client = fakeSocket();
      try {
        await assert.rejects(
          openUpgradeTarget(fakeRequest(client), new URL(`http://127.0.0.1:${port}/`), scenario.options),
          scenario.error,
        );
      } finally {
        client.destroy();
        await close(upstream);
      }
    });
  }
});

test("open upgrade targets reject a client that already closed", async () => {
  const client = fakeSocket();
  client.destroy();
  await assert.rejects(
    openUpgradeTarget(fakeRequest(client), new URL("http://127.0.0.1:1/")),
    /client closed before the upstream handshake/,
  );
});

test("open upgrade targets stop when the upstream ends before sending headers", { timeout: 5_000 }, async () => {
  const upstream = createServer((socket) => socket.once("data", () => socket.end()));
  const port = await listen(upstream);
  const client = fakeSocket();
  const startedAt = Date.now();
  try {
    await assert.rejects(
      openUpgradeTarget(fakeRequest(client), new URL(`http://127.0.0.1:${port}/`), { timeoutMs: 100 }),
      /closed before the upgrade handshake/,
    );
    assert.ok(Date.now() - startedAt < 1_000);
  } finally {
    client.destroy();
    await close(upstream);
  }
});

test("proxy upgrade fails invalid and oversized upstream handshakes", { timeout: 5_000 }, async (context) => {
  for (const [name, response, error] of [
    ["invalid status line", "invalid\r\n\r\n", /invalid HTTP status line/],
    ["oversized headers", "HTTP/1.1 101 Switching Protocols\r\nX-Large: " + "x".repeat(66_000), /oversized HTTP headers/],
  ] as const) {
    await context.test(name, async () => {
      const upstream = createServer((socket) => socket.once("data", () => socket.end(response)));
      const port = await listen(upstream);
      const client = fakeSocket();
      try {
        await assert.rejects(proxyUpgradeRequest(fakeRequest(client), client, Buffer.alloc(0), new URL(`http://127.0.0.1:${port}/`)), error);
      } finally {
        client.destroy();
        await close(upstream);
      }
    });
  }
});

test("proxy upgrade propagates client failures before a handshake", { timeout: 5_000 }, async () => {
  let receivedRequest!: () => void;
  const received = new Promise<void>((resolve) => { receivedRequest = resolve; });
  const upstream = createServer((socket) => {
    socket.on("error", () => {});
    socket.once("data", receivedRequest);
  });
  const port = await listen(upstream);
  const client = new PassThrough();
  client.on("error", () => {});
  try {
    const pending = proxyUpgradeRequest(fakeRequest(fakeSocket()), client, Buffer.alloc(0), new URL(`http://127.0.0.1:${port}/`));
    await received;
    client.destroy(new Error("client stream failed"));
    await assert.rejects(pending, /client stream failed/);
  } finally {
    client.destroy();
    await close(upstream);
  }
});

test("proxy upgrade closes both sockets after an upstream error post-handshake", { timeout: 5_000 }, async () => {
  const response = "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n";
  const upstream = createServer((socket) => {
    socket.on("error", () => {});
    socket.once("data", () => {
      socket.write(response);
      setTimeout(() => socket.resetAndDestroy(), 10);
    });
  });
  const port = await listen(upstream);
  const client = new PassThrough();
  const chunks: Buffer[] = [];
  client.on("data", (chunk: Buffer | string) => chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk)));
  client.on("error", () => {});
  try {
    const session = await proxyUpgradeRequest(fakeRequest(fakeSocket()), client, Buffer.alloc(0), new URL(`http://127.0.0.1:${port}/`));
    assert.equal(session.statusCode, 101);
    await session.closed;
    assert.match(Buffer.concat(chunks).toString("latin1"), /HTTP\/1\.1 101 Switching Protocols/);
    assert.equal(client.destroyed, true);
  } finally {
    client.destroy();
    await close(upstream);
  }
});

test("upgrade error responses map HTTP status text and ignore unavailable sockets", async () => {
  const cases = [
    [400, "Bad Request"], [401, "Unauthorized"], [403, "Forbidden"], [404, "Not Found"],
    [405, "Method Not Allowed"], [409, "Conflict"], [415, "Unsupported Media Type"],
    [422, "Unprocessable Entity"], [429, "Too Many Requests"], [502, "Bad Gateway"],
    [503, "Service Unavailable"], [504, "Gateway Timeout"], [418, "Internal Server Error"],
  ] as const;
  for (const [status, message] of cases) {
    const socket = new PassThrough();
    const chunks: Buffer[] = [];
    socket.on("data", (chunk: Buffer | string) => chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk)));
    const ended = new Promise<void>((resolve) => socket.once("end", resolve));
    writeUpgradeError(socket, status, "failure", "application/json", { "retry-after": "1" });
    await ended;
    const response = Buffer.concat(chunks).toString("utf8");
    assert.match(response, new RegExp(`HTTP/1\\.1 ${status} ${message}`));
    assert.match(response, /content-type: application\/json/i);
    assert.match(response, /retry-after: 1/i);
    assert.match(response, /failure$/);
  }
  const destroyed = new PassThrough();
  destroyed.destroy();
  writeUpgradeError(destroyed, 500, "ignored");
  const ended = new PassThrough();
  writeUpgradeError(ended, 500, "first");
  writeUpgradeError(ended, 500, "ignored");
});
