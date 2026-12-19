import assert from "node:assert/strict";
import type { IncomingMessage } from "node:http";
import { createServer } from "node:net";
import { Duplex } from "node:stream";
import test from "node:test";
import { proxyUpgradeRequest } from "../src/server/upgrade-proxy.js";

test("an upgraded proxy flushes pending data when the upstream closes", { timeout: 10_000 }, async () => {
  const payload = Buffer.alloc(256 * 1024, 42);
  const response = Buffer.concat([Buffer.from("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n"), payload]);
  const upstream = createServer((socket) => {
    socket.once("data", () => socket.end(response));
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
  const request = { method: "GET", headers: { connection: "Upgrade", upgrade: "websocket" } } as IncomingMessage;
  try {
    const session = await proxyUpgradeRequest(request, client, Buffer.alloc(0), new URL(`http://127.0.0.1:${address.port}/`));
    assert.equal(session.statusCode, 101);
    await session.closed;
    assert.deepEqual(Buffer.concat(chunks), response);
  } finally {
    client.destroy();
    await new Promise<void>((resolve) => upstream.close(() => resolve()));
  }
});
