import type { IncomingMessage } from "node:http";
import type { Duplex } from "node:stream";
import { WebSocket, type RawData } from "ws";
import { openUpgradeTarget } from "./upgrade-proxy.js";
import { acceptWebSocket, offeredWebSocketProtocols } from "./websocket-upgrade.js";

const websocketSpdyPrefix = "SPDY/3.1+";
const kubernetesProtocolSuffix = ".k8s.io";
const protocolToken = /^[A-Za-z0-9][A-Za-z0-9.-]*\.k8s\.io$/;

function spdyProtocols(request: IncomingMessage): string[] {
  return offeredWebSocketProtocols(request).flatMap((protocol) => {
    if (!protocol.startsWith(websocketSpdyPrefix)) return [];
    const spdyProtocol = protocol.slice(websocketSpdyPrefix.length);
    return protocolToken.test(spdyProtocol) && spdyProtocol.endsWith(kubernetesProtocolSuffix)
      ? [spdyProtocol]
      : [];
  });
}

export function isSpdyWebSocketTunnelRequest(request: IncomingMessage): boolean {
  return request.headers.upgrade?.toLowerCase() === "websocket" && spdyProtocols(request).length > 0;
}

function toBuffer(data: RawData): Buffer {
  if (Buffer.isBuffer(data)) return data;
  if (Array.isArray(data)) return Buffer.concat(data);
  return Buffer.from(data);
}

export async function proxySpdyWebSocketTunnel(
  request: IncomingMessage,
  clientSocket: Duplex,
  head: Buffer,
  target: URL,
): Promise<void> {
  const requestedProtocols = spdyProtocols(request);
  if (requestedProtocols.length === 0) throw new Error("SPDY WebSocket tunnel protocol is required");
  const upstream = await openUpgradeTarget(request, target, {
    method: "POST",
    headers: {
      upgrade: "SPDY/3.1",
      "x-stream-protocol-version": requestedProtocols,
    },
    stripWebSocketHeaders: true,
  });
  if (clientSocket.destroyed) {
    upstream.socket.destroy();
    return;
  }
  const upgradedProtocol = upstream.headers.get("upgrade")?.toLowerCase().split(",").map((value) => value.trim()) ?? [];
  if (upstream.statusCode !== 101 || !upgradedProtocol.includes("spdy/3.1")) {
    upstream.socket.destroy();
    throw new Error(`container runtime rejected the SPDY upgrade with status ${upstream.statusCode}`);
  }
  const selectedProtocol = upstream.headers.get("x-stream-protocol-version");
  if (selectedProtocol === undefined || !requestedProtocols.includes(selectedProtocol)) {
    upstream.socket.destroy();
    throw new Error("container runtime selected an unsupported SPDY streaming protocol");
  }
  const websocketProtocol = `${websocketSpdyPrefix}${selectedProtocol}`;
  if (!offeredWebSocketProtocols(request).includes(websocketProtocol)) {
    upstream.socket.destroy();
    throw new Error("container runtime selected a protocol the WebSocket client did not offer");
  }

  await new Promise<void>((resolve) => {
    let finished = false;
    let webSocket: WebSocket | undefined;
    const finish = (): void => {
      if (finished) return;
      finished = true;
      upstream.socket.destroy();
      webSocket?.terminate();
      resolve();
    };

    acceptWebSocket(request, clientSocket, head, websocketProtocol, (accepted) => {
      webSocket = accepted;
      accepted.on("message", (data, isBinary) => {
        if (!isBinary) {
          accepted.close(1003, "binary stream data required");
          return;
        }
        if (!upstream.socket.write(toBuffer(data))) {
          accepted.pause();
          upstream.socket.once("drain", () => accepted.resume());
        }
      });
      accepted.on("close", finish);
      accepted.on("error", finish);
      upstream.socket.on("data", (chunk: Buffer) => {
        if (accepted.readyState !== WebSocket.OPEN) {
          upstream.socket.pause();
          return;
        }
        upstream.socket.pause();
        accepted.send(chunk, { binary: true }, (error) => {
          if (error !== undefined && error !== null) finish();
          else if (!finished && accepted.readyState === WebSocket.OPEN) upstream.socket.resume();
        });
      });
      upstream.socket.once("end", () => accepted.close(1000, "runtime stream closed"));
      upstream.socket.once("close", (hadError) => {
        if (hadError || accepted.readyState !== WebSocket.CLOSING) finish();
      });
      upstream.socket.once("error", finish);
      upstream.socket.resume();
    });
    clientSocket.once("close", finish);
    clientSocket.once("error", finish);
  });
}
