import assert from "node:assert/strict";
import { createServer } from "node:http";
import { createRequire } from "node:module";
import { randomBytes } from "node:crypto";
import { connect, createServer as createTcpServer } from "node:net";
import { PassThrough, type Duplex } from "node:stream";
import test from "node:test";
import { WebSocket } from "ws";
import { isRemoteCommandV5WebSocket, translateRemoteCommandWebSocket } from "../../../src/server/websocket-remotecommand-translator.js";
import { isSpdyWebSocketTunnelRequest, proxySpdyWebSocketTunnel } from "../../../src/server/spdy-websocket-tunnel.js";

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

for (const { name, emptyReply, errorText, selectedProtocol = "v4.channel.k8s.io" } of [
  { name: "HTTP", emptyReply: false, errorText: "" },
  { name: "Kubernetes", emptyReply: true, errorText: '{"status":"Success"}' },
  { name: "V3 stream status", emptyReply: false, errorText: '{"status":"Success"}', selectedProtocol: "v3.channel.k8s.io" },
  { name: "plain-text runtime errors", emptyReply: false, errorText: "runtime reported a stream failure" },
  { name: "JSON without a status", emptyReply: false, errorText: "{}" },
  { name: "JSON arrays", emptyReply: false, errorText: "[]" },
  { name: "JSON null", emptyReply: false, errorText: "null" },
  { name: "whitespace-only errors", emptyReply: false, errorText: "   " },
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
    socket.write(`HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: SPDY/3.1\r\nX-Stream-Protocol-Version: ${selectedProtocol}\r\n\r\n`);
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
    const reportsFailure = errorText !== "" && errorText !== '{"status":"Success"}';
    assert.equal(status.status, reportsFailure ? "Failure" : "Success");
    if (reportsFailure) {
      assert.equal(status.message, errorText.trim() || "container runtime reported a streaming error");
    }
  } finally {
    await Promise.all([runtime, proxy].map((server) => new Promise<void>((resolve) => server.close(() => resolve()))));
  }
});

test("remote command handles legacy SPDY protocols without optional streams", { timeout: 15_000 }, async () => {
  const require = createRequire(import.meta.url);
  const transport = require("spdy-transport") as { connection: {
    create(socket: Duplex, options: { protocol: string; isServer: boolean }): {
      on(event: "stream", callback: (stream: TestSpdyStream) => void): void;
      start(version: number): void;
    };
  } };
  const runtime = createServer();
  runtime.on("upgrade", (_request, socket, head) => {
    socket.write("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: SPDY/3.1\r\nX-Stream-Protocol-Version: v2.channel.k8s.io\r\n\r\n");
    if (head.length > 0) socket.unshift(head);
    const spdy = transport.connection.create(socket, { protocol: "spdy", isServer: true });
    spdy.on("stream", (stream) => {
      assert.equal(stream.headers.streamtype, "error");
      stream.respond(200, {});
      setTimeout(() => stream.end(), 100);
    });
    spdy.start(3.1);
  });
  await new Promise<void>((resolve) => runtime.listen(0, "127.0.0.1", resolve));
  const runtimeAddress = runtime.address();
  assert.ok(runtimeAddress && typeof runtimeAddress !== "string");
  const proxy = createServer();
  proxy.on("upgrade", (request, socket, head) => {
    request.url = undefined;
    void translateRemoteCommandWebSocket(request, socket, head, new URL(`http://127.0.0.1:${runtimeAddress.port}/exec`));
  });
  await new Promise<void>((resolve) => proxy.listen(0, "127.0.0.1", resolve));
  const proxyAddress = proxy.address();
  assert.ok(proxyAddress && typeof proxyAddress !== "string");
  try {
    const frames: Buffer[] = [];
    const closeCode = await new Promise<number>((resolve, reject) => {
      const client = new WebSocket(`ws://127.0.0.1:${proxyAddress.port}/exec?tty=true`, "v5.channel.k8s.io");
      client.once("open", () => {
        client.send(Buffer.from([4]));
        client.send(Buffer.from([255, 0]));
        client.send(Buffer.from([255, 4]));
      });
      client.on("message", (data) => frames.push(Buffer.isBuffer(data) ? data : Buffer.from(data as ArrayBuffer)));
      client.once("error", reject);
      client.once("close", resolve);
    });
    assert.equal(closeCode, 1000);
    assert.equal(frames[0]?.[0], 3);
    const status = JSON.parse(frames[0]!.subarray(1).toString()) as { status: string };
    assert.equal(status.status, "Success");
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
    const largeInput = "x".repeat(256 * 1024);
    const largeResize = `{"Width":${" ".repeat(128 * 1024)}80,"Height":24}`;
    const closeCode = await new Promise<number>((resolve, reject) => {
      const client = new WebSocket(`ws://127.0.0.1:${proxyAddress.port}/exec?stdin=true&stdout=true&stderr=true&tty=true`, "v5.channel.k8s.io");
      client.once("open", () => {
        client.send(Buffer.from([0]));
        client.send(Buffer.concat([Buffer.from([0]), Buffer.from("hello")]));
        client.send(Buffer.concat([Buffer.from([0]), Buffer.from(largeInput)]));
        client.send(Buffer.from([4]));
        client.send(Buffer.concat([Buffer.from([4]), Buffer.from('{"Width":80,"Height":24}')]));
        client.send(Buffer.concat([Buffer.from([4]), Buffer.from(largeResize)]));
        client.send(Buffer.from([255, 0]));
        client.send(Buffer.from([255, 4]));
      });
      client.on("message", (data) => frames.push(Buffer.isBuffer(data) ? data : Buffer.from(data as ArrayBuffer)));
      client.once("error", reject);
      client.once("close", resolve);
    });
    assert.equal(closeCode, 1000);
    assert.equal(received.get("stdin"), "hello" + largeInput);
    assert.equal(received.get("resize"), '{"Width":80,"Height":24}\n' + largeResize + "\n");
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
      { query: "?stdout=true&tty=true", send: (client) => client.send(Buffer.from([4, 0x5b, 0x5d])), closeCode: 1002 },
      { query: "?stdout=true&tty=true", send: (client) => client.send(Buffer.from([4, ...Buffer.from("null")])), closeCode: 1002 },
      { query: "?stdout=true&tty=true", send: (client) => client.send(Buffer.from([4, 0x31])), closeCode: 1002 },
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

test("remote command reports missing and unsupported runtime stream protocols", { timeout: 15_000 }, async () => {
  const runtime = createServer();
  runtime.on("upgrade", (request, socket) => {
    const caseName = new URL(request.url ?? "/", "http://runtime.test").searchParams.get("case");
    const protocolHeader = caseName === "missing" ? "" : "X-Stream-Protocol-Version: v5.channel.k8s.io\r\n";
    socket.end(`HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: SPDY/3.1\r\n${protocolHeader}\r\n`);
  });
  await new Promise<void>((resolve) => runtime.listen(0, "127.0.0.1", resolve));
  const address = runtime.address();
  assert.ok(address && typeof address !== "string");
  const proxy = createServer();
  proxy.on("upgrade", (request, socket, head) => {
    const caseName = new URL(request.url ?? "/", "http://proxy.test").searchParams.get("case");
    void translateRemoteCommandWebSocket(request, socket, head,
      new URL(`http://127.0.0.1:${address.port}/exec?case=${caseName}`));
  });
  await new Promise<void>((resolve) => proxy.listen(0, "127.0.0.1", resolve));
  const proxyAddress = proxy.address();
  assert.ok(proxyAddress && typeof proxyAddress !== "string");
  try {
    for (const caseName of ["missing", "unsupported"]) {
      const frames: Buffer[] = [];
      const closeCode = await new Promise<number>((resolve, reject) => {
        const client = new WebSocket(`ws://127.0.0.1:${proxyAddress.port}/exec?case=${caseName}`, "v5.channel.k8s.io");
        client.on("message", (data) => frames.push(Buffer.isBuffer(data) ? data : Buffer.from(data as ArrayBuffer)));
        client.once("error", reject);
        client.once("close", resolve);
      });
      assert.equal(closeCode, 1000);
      assert.equal(frames[0]?.[0], 3);
      const status = JSON.parse(frames[0]!.subarray(1).toString()) as { status: string; message: string };
      assert.equal(status.status, "Failure");
      assert.match(status.message, /selected an unsupported remote command protocol/);
    }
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

test("remote command reports a runtime stream closed before acceptance", { timeout: 15_000 }, async () => {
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
    spdy.on("stream", (stream) => stream.destroy());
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
      const client = new WebSocket(`ws://127.0.0.1:${proxyAddress.port}/exec`, "v5.channel.k8s.io");
      client.on("message", (data) => frames.push(Buffer.isBuffer(data) ? data : Buffer.from(data as ArrayBuffer)));
      client.once("error", reject);
      client.once("close", resolve);
    });
    assert.equal(closeCode, 1000);
    const status = JSON.parse(frames[0]!.subarray(1).toString()) as { status: string; message: string };
    assert.equal(status.status, "Failure");
    assert.match(status.message, /runtime closed the error stream before accepting it/);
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
  assert.equal(isSpdyWebSocketTunnelRequest(request("websocket", "v5.channel.k8s.io")), false);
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

test("SPDY WebSocket tunnels reject invalid runtime upgrades and stop when the client closes", { timeout: 15_000 }, async () => {
  const noProtocolRequest = { headers: { upgrade: "websocket", "sec-websocket-protocol": "SPDY/3.1+invalid/protocol" } } as never;
  await assert.rejects(proxySpdyWebSocketTunnel(noProtocolRequest, new PassThrough(), Buffer.alloc(0), new URL("http://127.0.0.1/")),
    /SPDY WebSocket tunnel protocol is required/);

  const rejectedUpgrades = [
    { name: "non-101 response", response: "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\n\r\n", error: /rejected the SPDY upgrade with status 503/ },
    { name: "missing SPDY upgrade header", response: "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\n\r\n", error: /rejected the SPDY upgrade with status 101/ },
    { name: "missing selected protocol", response: "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: SPDY/3.1\r\n\r\n", error: /selected an unsupported SPDY streaming protocol/ },
    { name: "unsupported selected protocol", response: "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: SPDY/3.1\r\nX-Stream-Protocol-Version: exec.k8s.io\r\n\r\n", error: /selected an unsupported SPDY streaming protocol/ },
  ];
  for (const scenario of rejectedUpgrades) {
    const runtimeSockets = new Set<Duplex>();
    const proxySockets = new Set<Duplex>();
    const runtime = createTcpServer((socket) => socket.once("data", () => socket.end(scenario.response)));
    runtime.on("connection", (socket) => { runtimeSockets.add(socket); socket.once("close", () => runtimeSockets.delete(socket)); });
    await new Promise<void>((resolve) => runtime.listen(0, "127.0.0.1", resolve));
    const runtimeAddress = runtime.address();
    assert.ok(runtimeAddress && typeof runtimeAddress !== "string");
    const proxy = createServer();
    proxy.on("connection", (socket) => { proxySockets.add(socket); socket.once("close", () => proxySockets.delete(socket)); });
    let complete!: (error: unknown) => void;
    const tunnel = new Promise<unknown>((resolve) => { complete = resolve; });
    proxy.on("upgrade", (request, socket, head) => {
      void proxySpdyWebSocketTunnel(request, socket, head, new URL(`http://127.0.0.1:${runtimeAddress.port}/forward`))
        .then(() => complete(undefined), complete);
    });
    await new Promise<void>((resolve) => proxy.listen(0, "127.0.0.1", resolve));
    const proxyAddress = proxy.address();
    assert.ok(proxyAddress && typeof proxyAddress !== "string");
    const client = connect(proxyAddress.port, "127.0.0.1");
    try {
      client.once("connect", () => client.write(`GET /forward HTTP/1.1\r\nHost: localhost\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: ${randomBytes(16).toString("base64")}\r\nSec-WebSocket-Protocol: SPDY/3.1+portforward.k8s.io\r\n\r\n`));
      const error = await tunnel;
      assert.ok(error instanceof Error, `${scenario.name} should reject the tunnel upgrade`);
      assert.match(error.message, scenario.error);
    } finally {
      client.destroy();
      for (const socket of [...runtimeSockets, ...proxySockets]) socket.destroy();
      await Promise.all([runtime, proxy].map((server) => new Promise<void>((resolve) => server.close(() => resolve()))));
    }
  }

  const runtime = createTcpServer((socket) => socket.once("data", () => socket.end(
    "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: SPDY/3.1\r\nX-Stream-Protocol-Version: portforward.k8s.io\r\n\r\n")));
  await new Promise<void>((resolve) => runtime.listen(0, "127.0.0.1", resolve));
  const runtimeAddress = runtime.address();
  assert.ok(runtimeAddress && typeof runtimeAddress !== "string");
  const requestSocket = new PassThrough();
  const clientSocket = new PassThrough();
  clientSocket.destroy();
  try {
    await proxySpdyWebSocketTunnel({
      method: "GET",
      headers: { upgrade: "websocket", connection: "Upgrade", "sec-websocket-protocol": "SPDY/3.1+portforward.k8s.io" },
      socket: requestSocket,
    } as never, clientSocket, Buffer.alloc(0), new URL(`http://127.0.0.1:${runtimeAddress.port}/forward`));
  } finally {
    requestSocket.destroy();
    await new Promise<void>((resolve) => runtime.close(() => resolve()));
  }
});

test("SPDY WebSocket tunnels close text messages with an unsupported-data code", { timeout: 15_000 }, async () => {
  const runtimeSockets = new Set<Duplex>(), proxySockets = new Set<Duplex>();
  const runtime = createTcpServer((socket) => {
    let upgraded = false;
    socket.on("data", () => {
      if (upgraded) return;
      upgraded = true;
      socket.write("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: SPDY/3.1\r\nX-Stream-Protocol-Version: portforward.k8s.io\r\n\r\n");
    });
  });
  runtime.on("connection", (socket) => { runtimeSockets.add(socket); socket.once("close", () => runtimeSockets.delete(socket)); });
  await new Promise<void>((resolve) => runtime.listen(0, "127.0.0.1", resolve));
  const runtimeAddress = runtime.address();
  assert.ok(runtimeAddress && typeof runtimeAddress !== "string");
  const proxy = createServer();
  proxy.on("connection", (socket) => { proxySockets.add(socket); socket.once("close", () => proxySockets.delete(socket)); });
  proxy.on("upgrade", (request, socket, head) => {
    void proxySpdyWebSocketTunnel(request, socket, head, new URL(`http://127.0.0.1:${runtimeAddress.port}/forward`));
  });
  await new Promise<void>((resolve) => proxy.listen(0, "127.0.0.1", resolve));
  const proxyAddress = proxy.address();
  assert.ok(proxyAddress && typeof proxyAddress !== "string");
  try {
    const closeCode = await new Promise<number>((resolve, reject) => {
      const socket = connect(proxyAddress.port, "127.0.0.1");
      let bytes = Buffer.alloc(0), headers = "", closeCode = 0;
      socket.once("connect", () => socket.write(`GET /forward HTTP/1.1\r\nHost: localhost\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: ${randomBytes(16).toString("base64")}\r\nSec-WebSocket-Protocol: SPDY/3.1+portforward.k8s.io\r\n\r\n`));
      socket.on("data", (chunk) => {
        bytes = Buffer.concat([bytes, chunk]);
        if (headers === "") {
          const end = bytes.indexOf("\r\n\r\n");
          if (end < 0) return;
          headers = bytes.subarray(0, end).toString();
          bytes = bytes.subarray(end + 4);
          const payload = Buffer.from("text stream data");
          const mask = Buffer.from([9, 8, 7, 6]);
          const masked = Buffer.from(payload.map((value, index) => value ^ mask[index % mask.length]!));
          socket.write(Buffer.concat([Buffer.from([0x81, 0x80 | payload.length, ...mask]), masked]));
        }
        while (bytes.length >= 2) {
          const length = (bytes[1] ?? 0) & 0x7f;
          if (length > 125 || bytes.length < length + 2) return;
          const opcode = (bytes[0] ?? 0) & 0x0f;
          const payload = bytes.subarray(2, length + 2);
          bytes = bytes.subarray(length + 2);
          if (opcode === 8) {
            closeCode = payload.readUInt16BE(0);
            const mask = Buffer.from([1, 3, 5, 7]);
            const masked = Buffer.from(payload.map((value, index) => value ^ mask[index % mask.length]!));
            socket.end(Buffer.concat([Buffer.from([0x88, 0x80 | payload.length, ...mask]), masked]));
            return;
          }
        }
      });
      socket.once("error", reject);
      socket.once("close", () => resolve(closeCode));
    });
    assert.equal(closeCode, 1003);
  } finally {
    for (const socket of [...runtimeSockets, ...proxySockets]) socket.destroy();
    await Promise.all([runtime, proxy].map((server) => new Promise<void>((resolve) => server.close(() => resolve()))));
  }
});
