import assert from "node:assert/strict";
import { createServer, type IncomingMessage } from "node:http";
import { PassThrough, Readable } from "node:stream";
import test from "node:test";
import { WebSocket } from "ws";
import { ApiError } from "../../../src/api/errors.js";
import { streamWebSocketReader, webSocketReaderProtocol } from "../../../src/server/websocket-stream-reader.js";

test("stream reader selects supported protocols and rejects unsupported offers", () => {
  assert.equal(webSocketReaderProtocol({ headers: {} } as IncomingMessage), "");
  assert.equal(webSocketReaderProtocol({ headers: { "sec-websocket-protocol": "other, base64.binary.k8s.io" } } as IncomingMessage),
    "base64.binary.k8s.io");
  assert.equal(webSocketReaderProtocol({ headers: { "sec-websocket-protocol": "binary.k8s.io" } } as IncomingMessage), "binary.k8s.io");
  assert.throws(() => webSocketReaderProtocol({ headers: { "sec-websocket-protocol": "unsupported" } } as IncomingMessage),
    (error: unknown) => error instanceof ApiError && error.reason === "BadRequest");
});

async function readStream(protocol: string, source: Readable): Promise<{ messages: string[]; closeCode: number }> {
  const server = createServer();
  let resolveSession!: () => void;
  const sessionClosed = new Promise<void>((resolve) => { resolveSession = resolve; });
  server.on("upgrade", (request, socket, head) => {
    try {
      const selected = webSocketReaderProtocol(request);
      void streamWebSocketReader(request, socket, head, source, selected).then((session) => {
        void session.closed.then(resolveSession);
      }, resolveSession);
    } catch {
      socket.destroy();
    }
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  assert.ok(address !== null && typeof address !== "string");
  const client = new WebSocket(`ws://127.0.0.1:${address.port}/stream`, protocol);
  const messages: string[] = [];
  const result = await new Promise<{ messages: string[]; closeCode: number }>((resolve, reject) => {
    client.on("message", (data) => messages.push(Buffer.isBuffer(data) ? data.toString() : String(data)));
    client.once("error", reject);
    client.once("close", (closeCode) => resolve({ messages, closeCode }));
  });
  await sessionClosed;
  await new Promise<void>((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
  return result;
}

test("stream reader sends chunked binary and base64 data before clean close", async () => {
  const payload = Buffer.from("a".repeat(2050));
  const binary = await readStream("binary.k8s.io", Readable.from([payload]));
  assert.equal(binary.closeCode, 1000);
  assert.deepEqual(binary.messages, ["", "a".repeat(2048), "aa"]);

  const base64 = await readStream("base64.binary.k8s.io", Readable.from([Buffer.from("hello")]));
  assert.equal(base64.closeCode, 1000);
  assert.deepEqual(base64.messages, ["", "aGVsbG8="]);

  const textChunk = await readStream("binary.k8s.io", Readable.from(["text chunk"]));
  assert.deepEqual(textChunk.messages, ["", "text chunk"]);
});

test("stream reader reports a source failure with an internal close code", async () => {
  let failed = false;
  const source = new Readable({ read() {
    if (failed) return;
    failed = true;
    setTimeout(() => this.destroy(new Error("source failed")), 10);
  } });
  const result = await readStream("binary.k8s.io", source);
  assert.equal(result.closeCode, 1011);
});

test("stream reader cleans up when a WebSocket upgrade cannot be written", async () => {
  const socket = new PassThrough();
  socket.write = (() => { throw new Error("upgrade socket write failed"); }) as typeof socket.write;
  const source = new Readable({ read() {} });
  const request = { method: "GET", headers: {} } as IncomingMessage;
  await assert.rejects(streamWebSocketReader(request, socket, Buffer.alloc(0), source, "binary.k8s.io"),
    /WebSocket upgrade failed/);
  assert.equal(source.destroyed, true);
  socket.destroy();
});

test("stream reader rejects malformed request objects and destroys the source", async () => {
  const socket = new PassThrough();
  const source = new Readable({ read() {} });
  const request = { headers: null } as unknown as IncomingMessage;
  await assert.rejects(streamWebSocketReader(request, socket, Buffer.alloc(0), source, "binary.k8s.io"));
  assert.equal(source.destroyed, true);
  socket.destroy();
});
