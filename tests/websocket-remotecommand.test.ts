import assert from "node:assert/strict";
import { createServer } from "node:http";
import { createRequire } from "node:module";
import { randomBytes } from "node:crypto";
import { connect, createServer as createTcpServer } from "node:net";
import { PassThrough, type Duplex } from "node:stream";
import test from "node:test";
import { WebSocket } from "ws";
import { isRemoteCommandV5WebSocket, translateRemoteCommandWebSocket } from "../src/server/websocket-remotecommand-translator.js";
import { isSpdyWebSocketTunnelRequest, proxySpdyWebSocketTunnel } from "../src/server/spdy-websocket-tunnel.js";

interface TestSpdyStream extends Duplex {
  headers: Record<string, string>;
  respond(status: number, headers: Record<string, string>): void;
}

test("remote command requires the V5 WebSocket protocol", async () => {
  const request = { url: "/exec", headers: { upgrade: "websocket", "sec-websocket-protocol": "v4.channel.k8s.io" } } as never;
  assert.equal(isRemoteCommandV5WebSocket(request), false);
  await assert.rejects(translateRemoteCommandWebSocket(request, new PassThrough(), Buffer.alloc(0), new URL("http://runtime.test/exec")),
    /remote command V5 WebSocket protocol is required/);
});

for (const { name, emptyReply, errorText } of [
  { name: "HTTP", emptyReply: false, errorText: "" },
  { name: "Kubernetes", emptyReply: true, errorText: '{"status":"Success"}' },
  { name: "plain-text runtime errors", emptyReply: false, errorText: "runtime reported a stream failure" },
]) test(`remote command WebSockets handle ${name} SPDY replies`, { timeout: 15_000 }, async () => {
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
      else stream.end(type === "error" ? errorText : type === "stdout" ? "output" : type === "stderr" ? "warning" : "");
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
    const status = JSON.parse(channel(3)) as { status: string; message?: string };
    assert.equal(status.status, errorText === "runtime reported a stream failure" ? "Failure" : "Success");
    if (errorText !== "" && errorText !== '{"status":"Success"}') assert.equal(status.message, errorText);
  } finally {
    await Promise.all([runtime, proxy].map((server) => new Promise<void>((resolve) => server.close(() => resolve()))));
  }
});

test("remote command forwards terminal input, resize and stream close", { timeout: 15_000 }, async () => {
  const require = createRequire(import.meta.url);
  const transport = require("spdy-transport") as { connection: {
    create(socket: Duplex, options: { protocol: string; isServer: boolean }): {
      on(event: "stream", callback: (stream: TestSpdyStream) => void): void;
      start(version: number): void;
    };
  } };
  const runtime = createServer(), streams = new Map<string, TestSpdyStream>();
  const received = new Map<string, string>(), ended = new Set<string>();
  runtime.on("upgrade", (_request, socket, head) => {
    socket.write("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: SPDY/3.1\r\nX-Stream-Protocol-Version: v4.channel.k8s.io\r\n\r\n");
    if (head.length > 0) socket.unshift(head);
    const spdy = transport.connection.create(socket, { protocol: "spdy", isServer: true });
    spdy.on("stream", (stream) => {
      const type = stream.headers.streamtype!;
      streams.set(type, stream);
      stream.respond(200, {});
      if (type === "stdin" || type === "resize") {
        stream.on("data", (chunk: Buffer) => received.set(type, (received.get(type) ?? "") + chunk.toString()));
        stream.once("end", () => {
          ended.add(type);
          if (ended.size === 2) {
            streams.get("stdout")?.end("terminal output");
            streams.get("error")?.end('{"status":"Success"}');
          }
        });
      }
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
      const client = new WebSocket(`ws://127.0.0.1:${proxyAddress.port}/exec?stdin=true&stdout=true&stderr=true&tty=true`, "v5.channel.k8s.io");
      client.once("open", () => {
        client.send(Buffer.concat([Buffer.from([0]), Buffer.from("hello")]));
        client.send(Buffer.concat([Buffer.from([4]), Buffer.from('{"Width":80,"Height":24}')]));
        client.send(Buffer.from([255, 0]));
        client.send(Buffer.from([255, 4]));
      });
      client.on("message", (data) => frames.push(Buffer.isBuffer(data) ? data : Buffer.from(data as ArrayBuffer)));
      client.once("error", reject);
      client.once("close", resolve);
    });
    assert.equal(closeCode, 1000);
    assert.equal(received.get("stdin"), "hello");
    assert.equal(received.get("resize"), '{"Width":80,"Height":24}\n');
    assert.equal(streams.has("stderr"), false);
    assert.equal(Buffer.concat(frames.filter((frame) => frame[0] === 1).map((frame) => frame.subarray(1))).toString(), "terminal output");
    assert.equal(JSON.parse(Buffer.concat(frames.filter((frame) => frame[0] === 3).map((frame) => frame.subarray(1))).toString()).status, "Success");
  } finally {
    await Promise.all([runtime, proxy].map((server) => new Promise<void>((resolve) => server.close(() => resolve()))));
  }
});

test("remote command rejects text, empty, unsupported and malformed resize messages", { timeout: 15_000 }, async () => {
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
    spdy.on("stream", (stream) => {
      stream.respond(200, {});
      if (stream.headers.streamtype === "error") stream.end('{"status":"Success"}');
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
    const cases: Array<{ query: string; send: (client: WebSocket) => void; closeCode: number }> = [
      { query: "?stdout=true", send: (client) => client.send("text"), closeCode: 1003 },
      { query: "?stdout=true", send: (client) => client.send(Buffer.alloc(0)), closeCode: 1002 },
      { query: "?stdout=true", send: (client) => client.send(Buffer.from([9])), closeCode: 1002 },
      { query: "?stdout=true&tty=true", send: (client) => client.send(Buffer.concat([Buffer.from([4]), Buffer.from("{")])), closeCode: 1002 },
      { query: "?stdout=true&tty=true", send: (client) => client.send(Buffer.from([4, 0x7b, 0x7d])), closeCode: 1002 },
      { query: "?stdout=true", send: (client) => {
        client.send(Buffer.from([4, 0x7b, 0x7d]));
        client.send(Buffer.from([0]));
      }, closeCode: 1002 },
      { query: "?stdout=true", send: (client) => {
        client.send(Buffer.from([255, 0]));
        client.send(Buffer.from([255, 4]));
        client.send(Buffer.from([255, 2]));
        client.send(Buffer.from([9]));
      }, closeCode: 1002 },
    ];
    for (const scenario of cases) {
      const closeCode = await new Promise<number>((resolve, reject) => {
        const client = new WebSocket(`ws://127.0.0.1:${proxyAddress.port}/exec${scenario.query}`, "v5.channel.k8s.io");
        client.once("open", () => setTimeout(() => scenario.send(client), 30));
        client.once("error", reject);
        client.once("close", resolve);
      });
      assert.equal(closeCode, scenario.closeCode);
    }
  } finally {
    await Promise.all([runtime, proxy].map((server) => new Promise<void>((resolve) => server.close(() => resolve()))));
  }
});

test("remote command reports an upstream upgrade failure on the status channel", { timeout: 15_000 }, async () => {
  const runtime = createServer();
  runtime.on("upgrade", (_request, socket) => socket.end("HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\n\r\n"));
  await new Promise<void>((resolve) => runtime.listen(0, "127.0.0.1", resolve));
  const address = runtime.address();
  assert.ok(address && typeof address !== "string");
  const proxy = createServer();
  proxy.on("upgrade", (request, socket, head) => {
    void translateRemoteCommandWebSocket(request, socket, head, new URL(`http://127.0.0.1:${address.port}/exec`));
  });
  await new Promise<void>((resolve) => proxy.listen(0, "127.0.0.1", resolve));
  const proxyAddress = proxy.address();
  assert.ok(proxyAddress && typeof proxyAddress !== "string");
  try {
    const frames: Buffer[] = [];
    const closeCode = await new Promise<number>((resolve, reject) => {
      const client = new WebSocket(`ws://127.0.0.1:${proxyAddress.port}/exec?stdout=true`, "v5.channel.k8s.io");
      client.on("message", (data) => frames.push(Buffer.isBuffer(data) ? data : Buffer.from(data as ArrayBuffer)));
      client.once("error", reject);
      client.once("close", resolve);
    });
    assert.equal(closeCode, 1000);
    assert.equal(frames[0]?.[0], 3);
    const status = JSON.parse(frames[0]!.subarray(1).toString()) as { status: string; message: string };
    assert.equal(status.status, "Failure");
    assert.match(status.message, /rejected the SPDY upgrade with status 503/);
  } finally {
    await Promise.all([runtime, proxy].map((server) => new Promise<void>((resolve) => server.close(() => resolve()))));
  }
});

test("remote command reports a rejected runtime stream", { timeout: 15_000 }, async () => {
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
    spdy.on("stream", (stream) => {
      stream.respond(stream.headers.streamtype === "stdout" ? 503 : 200, {});
      if (stream.headers.streamtype === "error") stream.end("");
      else stream.end();
    });
    spdy.start(3.1);
  });
  await new Promise<void>((resolve) => runtime.listen(0, "127.0.0.1", resolve));
  const address = runtime.address();
  assert.ok(address && typeof address !== "string");
  const proxy = createServer();
  proxy.on("upgrade", (request, socket, head) => {
    void translateRemoteCommandWebSocket(request, socket, head, new URL(`http://127.0.0.1:${address.port}/exec`));
  });
  await new Promise<void>((resolve) => proxy.listen(0, "127.0.0.1", resolve));
  const proxyAddress = proxy.address();
  assert.ok(proxyAddress && typeof proxyAddress !== "string");
  try {
    const frames: Buffer[] = [];
    const closeCode = await new Promise<number>((resolve, reject) => {
      const client = new WebSocket(`ws://127.0.0.1:${proxyAddress.port}/exec?stdout=true`, "v5.channel.k8s.io");
      client.on("message", (data) => frames.push(Buffer.isBuffer(data) ? data : Buffer.from(data as ArrayBuffer)));
      client.once("error", reject);
      client.once("close", resolve);
    });
    assert.equal(closeCode, 1000);
    const status = JSON.parse(frames[0]!.subarray(1).toString()) as { status: string; message: string };
    assert.equal(status.status, "Failure");
    assert.match(status.message, /runtime rejected the stdout stream with status 503/);
  } finally {
    await Promise.all([runtime, proxy].map((server) => new Promise<void>((resolve) => server.close(() => resolve()))));
  }
});

test("SPDY WebSocket tunnels forward data and close cleanly", { timeout: 15_000 }, async () => {
  const request = (upgrade: string, protocol: string) => ({
    headers: { upgrade, "sec-websocket-protocol": protocol },
  } as unknown as Parameters<typeof isSpdyWebSocketTunnelRequest>[0]);
  assert.equal(isSpdyWebSocketTunnelRequest(request("WebSocket", "SPDY/3.1+portforward.k8s.io")), true);
  assert.equal(isSpdyWebSocketTunnelRequest(request("websocket", "SPDY/3.1+invalid/protocol")), false);
  assert.equal(isSpdyWebSocketTunnelRequest(request("http", "SPDY/3.1+portforward.k8s.io")), false);
  const received: string[] = [];
  const runtime = createTcpServer((socket) => {
    let upgraded = false;
    socket.on("data", (chunk) => {
      if (!upgraded) {
        upgraded = true;
        socket.write("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: SPDY/3.1\r\nX-Stream-Protocol-Version: portforward.k8s.io\r\n\r\n");
        return;
      }
      received.push(chunk.toString());
      socket.end(Buffer.from("forwarded"));
    });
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
          const payload = Buffer.from("client-stream");
          const mask = Buffer.from([1, 2, 3, 4]);
          const masked = Buffer.from(payload.map((value, index) => value ^ mask[index % mask.length]!));
          socket.write(Buffer.concat([Buffer.from([0x82, 0x80 | payload.length, ...mask]), masked]));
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
    assert.deepEqual(received, ["client-stream"]);
  } finally {
    await Promise.all([runtime, proxy].map((server) => new Promise<void>((resolve) => server.close(() => resolve()))));
  }
});
