import assert from "node:assert/strict";
import { createServer, type IncomingMessage } from "node:http";
import { PassThrough } from "node:stream";
import test from "node:test";
import { WebSocket, WebSocketServer } from "ws";
import { acceptWebSocket } from "../../../src/server/websocket-upgrade.js";

test("WebSocket upgrades accept clients without an optional stream protocol", async () => {
  const server = createServer();
  let headerAfterUpgrade: string | undefined;
  server.on("upgrade", (request, socket, head) => {
    acceptWebSocket(request, socket, head, "", (webSocket) => webSocket.send("ready"));
    headerAfterUpgrade = request.headers["sec-websocket-protocol"];
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  assert.ok(address && typeof address !== "string");
  const client = new WebSocket(`ws://127.0.0.1:${address.port}`);
  try {
    const message = await new Promise<string>((resolve, reject) => {
      client.once("message", (data) => resolve(data.toString()));
      client.once("error", reject);
    });
    assert.equal(message, "ready");
    assert.equal(client.protocol, "");
    assert.equal(headerAfterUpgrade, undefined);
  } finally {
    client.terminate();
    await new Promise<void>((resolve) => server.close(() => resolve()));
  }
});

test("WebSocket upgrades reject an unsupported offered protocol", async () => {
  const server = createServer();
  let accepted = false;
  server.on("upgrade", (request, socket, head) => {
    acceptWebSocket(request, socket, head, "", () => { accepted = true; });
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  assert.ok(address && typeof address !== "string");
  const client = new WebSocket(`ws://127.0.0.1:${address.port}`, "unsupported-stream");
  try {
    const error = await new Promise<Error>((resolve) => client.once("error", resolve));
    assert.match(error.message, /no subprotocol/i);
    assert.equal(accepted, true);
  } finally {
    client.terminate();
    await new Promise<void>((resolve) => server.close(() => resolve()));
  }
});

test("WebSocket protocol selection declines protocols the server did not request", () => {
  const originalHandleUpgrade = WebSocketServer.prototype.handleUpgrade;
  const request = { headers: {} } as IncomingMessage;
  const socket = new PassThrough();
  let selected: string | false | undefined;
  WebSocketServer.prototype.handleUpgrade = function (upgradeRequest, _socket, _head, _callback) {
    selected = this.options.handleProtocols?.(new Set(["unrequested-stream"]), upgradeRequest);
  };
  try {
    acceptWebSocket(request, socket, Buffer.alloc(0), "requested-stream", () => {});
    assert.equal(selected, false);
  } finally {
    WebSocketServer.prototype.handleUpgrade = originalHandleUpgrade;
    socket.destroy();
  }
});

test("failed SPDY upgrades remove their temporary subprotocol header", () => {
  const request = { headers: {} } as IncomingMessage;
  const socket = new PassThrough();
  acceptWebSocket(request, socket, Buffer.alloc(0), "SPDY/3.1+v4.channel.k8s.io", () => {});
  assert.equal(request.headers["sec-websocket-protocol"], undefined);
  socket.destroy();
});
