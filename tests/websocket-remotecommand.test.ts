import assert from "node:assert/strict";
import { createServer } from "node:http";
import { createRequire } from "node:module";
import { randomBytes } from "node:crypto";
import { connect, createServer as createTcpServer } from "node:net";
import type { Duplex } from "node:stream";
import test from "node:test";
import { WebSocket } from "ws";
import { translateRemoteCommandWebSocket } from "../src/server/websocket-remotecommand-translator.js";
import { proxySpdyWebSocketTunnel } from "../src/server/spdy-websocket-tunnel.js";

interface TestSpdyStream extends Duplex {
  headers: Record<string, string>;
  respond(status: number, headers: Record<string, string>): void;
}

for (const emptyReply of [false, true]) test(`remote command WebSockets handle ${emptyReply ? "Kubernetes" : "HTTP"} SPDY replies`, { timeout: 15_000 }, async () => {
  const require = createRequire(import.meta.url);
  const transport = require("spdy-transport") as { connection: {
    create(socket: Duplex, options: { protocol: string; isServer: boolean }): {
      on(event: "stream", callback: (stream: TestSpdyStream) => void): void;
      start(version: number): void;
    };
  } };
  const runtime = createServer();
  runtime.on("upgrade", (_request, socket, head) => {
    socket.write("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: SPDY/3.1\r\nX-Stream-Protocol-Version: v4.channel.k8s.io\r\n\r\n");
    if (head.length > 0) socket.unshift(head);
    const spdy = transport.connection.create(socket, { protocol: "spdy", isServer: true });
    let configured = false;
    spdy.on("stream", (stream) => {
      if (emptyReply && !configured) {
        configured = true;
        const framer = (stream as unknown as { _spdyState: { framer: {
          headersToDict(headers: Record<string, string>, preprocess: ((headers: Record<string, string>) => void) | undefined,
            callback: (error: Error | null, chunks: unknown) => void): void;
        } } })._spdyState.framer;
        const encode = framer.headersToDict.bind(framer);
        framer.headersToDict = (headers, preprocess, callback) => encode(headers, (values) => {
          preprocess?.(values);
          delete values[":status"];
          delete values[":version"];
        }, callback);
      }
      stream.respond(200, {});
      const type = stream.headers.streamtype;
      if (emptyReply && type === "error") stream.write('{"status":"Success"}');
      else stream.end(type === "stdout" ? "output" : type === "stderr" ? "warning" : "");
    });
    spdy.start(3.1);
  });
  await new Promise<void>((resolve) => runtime.listen(0, "127.0.0.1", resolve));
  const runtimeAddress = runtime.address();
  assert.ok(runtimeAddress && typeof runtimeAddress !== "string");
  const proxy = createServer();
  proxy.on("upgrade", (request, socket, head) => {
    void translateRemoteCommandWebSocket(request, socket, head, new URL(`http://127.0.0.1:${runtimeAddress.port}/exec`));
  });
  await new Promise<void>((resolve) => proxy.listen(0, "127.0.0.1", resolve));
  const proxyAddress = proxy.address();
  assert.ok(proxyAddress && typeof proxyAddress !== "string");
  try {
    const frames: Buffer[] = [];
    const closeCode = await new Promise<number>((resolve, reject) => {
      const client = new WebSocket(`ws://127.0.0.1:${proxyAddress.port}/exec?stdout=true&stderr=true`, "v5.channel.k8s.io");
      client.on("message", (data) => frames.push(Buffer.isBuffer(data) ? data : Buffer.from(data as ArrayBuffer)));
      client.once("error", reject);
      client.once("close", resolve);
    });
    assert.equal(closeCode, 1000);
    const channel = (id: number) => Buffer.concat(frames.filter((frame) => frame[0] === id).map((frame) => frame.subarray(1))).toString();
    assert.equal(channel(1), "output");
    assert.equal(channel(2), "warning");
    assert.equal(JSON.parse(channel(3)).status, "Success");
  } finally {
    await Promise.all([runtime, proxy].map((server) => new Promise<void>((resolve) => server.close(() => resolve()))));
  }
});

test("SPDY WebSocket tunnels forward data and close cleanly", { timeout: 15_000 }, async () => {
  const runtime = createTcpServer((socket) => {
    socket.once("data", () => socket.end(Buffer.concat([Buffer.from(
      "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: SPDY/3.1\r\nX-Stream-Protocol-Version: portforward.k8s.io\r\n\r\n",
    ), Buffer.from("forwarded")])));
  });
  await new Promise<void>((resolve) => runtime.listen(0, "127.0.0.1", resolve));
  const runtimeAddress = runtime.address();
  assert.ok(runtimeAddress && typeof runtimeAddress !== "string");
  const proxy = createServer();
  proxy.on("upgrade", (request, socket, head) => {
    void proxySpdyWebSocketTunnel(request, socket, head, new URL(`http://127.0.0.1:${runtimeAddress.port}/forward`));
  });
  await new Promise<void>((resolve) => proxy.listen(0, "127.0.0.1", resolve));
  const proxyAddress = proxy.address();
  assert.ok(proxyAddress && typeof proxyAddress !== "string");
  try {
    const result = await new Promise<{ headers: string; data: string; closeCode: number }>((resolve, reject) => {
      const socket = connect(proxyAddress.port, "127.0.0.1");
      let bytes = Buffer.alloc(0), headers = "", data = "", closeCode = 0;
      socket.once("connect", () => socket.write(`GET /forward HTTP/1.1\r\nHost: localhost\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: ${randomBytes(16).toString("base64")}\r\nSec-WebSocket-Protocol: SPDY/3.1+portforward.k8s.io\r\n\r\n`));
      socket.on("data", (chunk) => {
        bytes = Buffer.concat([bytes, chunk]);
        if (headers === "") {
          const end = bytes.indexOf("\r\n\r\n");
          if (end < 0) return;
          headers = bytes.subarray(0, end).toString();
          bytes = bytes.subarray(end + 4);
        }
        while (bytes.length >= 2) {
          const length = (bytes[1] ?? 0) & 0x7f;
          if (length > 125 || bytes.length < length + 2) return;
          const opcode = (bytes[0] ?? 0) & 0x0f;
          const payload = bytes.subarray(2, length + 2);
          bytes = bytes.subarray(length + 2);
          if (opcode === 2) data += payload.toString();
          if (opcode === 8) {
            closeCode = payload.readUInt16BE(0);
            const mask = Buffer.from([1, 2, 3, 4]);
            socket.end(Buffer.from([0x88, 0x82, ...mask, 0x03 ^ 1, 0xe8 ^ 2]));
          }
        }
      });
      socket.once("error", reject);
      socket.once("close", () => resolve({ headers, data, closeCode }));
    });
    assert.match(result.headers, /Sec-WebSocket-Protocol: SPDY\/3\.1\+portforward\.k8s\.io/i);
    assert.equal(result.closeCode, 1000);
    assert.equal(result.data, "forwarded");
  } finally {
    await Promise.all([runtime, proxy].map((server) => new Promise<void>((resolve) => server.close(() => resolve()))));
  }
});
