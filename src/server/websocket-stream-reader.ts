import type { IncomingMessage } from "node:http";
import type { Duplex, Readable } from "node:stream";
import { WebSocket } from "ws";
import { ApiError } from "../api/errors.js";
import { acceptWebSocket, offeredWebSocketProtocols } from "./websocket-upgrade.js";

export type WebSocketReaderProtocol = "" | "binary.k8s.io" | "base64.binary.k8s.io";

export function webSocketReaderProtocol(request: IncomingMessage): WebSocketReaderProtocol {
  const offered = offeredWebSocketProtocols(request);
  if (offered.length === 0) return "";
  const protocol = offered.find((entry) => entry === "binary.k8s.io" || entry === "base64.binary.k8s.io");
  if (protocol === undefined) throw new ApiError("BadRequest", "requested WebSocket stream protocol is not supported");
  return protocol as WebSocketReaderProtocol;
}

export function streamWebSocketReader(
  request: IncomingMessage, socket: Duplex, head: Buffer, source: Readable, protocol: WebSocketReaderProtocol,
): Promise<{ closed: Promise<void> }> {
  return new Promise((resolve, reject) => {
    const failedUpgrade = (): void => {
      source.destroy();
      reject(new Error("WebSocket upgrade failed"));
    };
    socket.once("close", failedUpgrade);
    try {
      acceptWebSocket(request, socket, head, protocol, (webSocket) => {
        socket.removeListener("close", failedUpgrade);
        const closed = new Promise<void>((done) => {
          webSocket.once("close", () => { source.destroy(); done(); });
        });
        webSocket.on("error", () => source.destroy());
        const send = (data: Buffer): Promise<void> => new Promise((done, failed) => {
          if (webSocket.readyState !== WebSocket.OPEN) { failed(new Error("WebSocket closed")); return; }
          const message = protocol === "base64.binary.k8s.io" ? data.toString("base64") : data;
          webSocket.send(message, (error) => error ? failed(error) : done());
        });
        const copy = async (): Promise<void> => {
          try {
            await send(Buffer.alloc(0));
            for await (const chunk of source) {
              const data = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk as Uint8Array);
              for (let offset = 0; offset < data.length; offset += 2048) {
                await send(data.subarray(offset, offset + 2048));
              }
            }
            if (webSocket.readyState === WebSocket.OPEN) webSocket.close(1000);
          } catch {
            source.destroy();
            if (webSocket.readyState === WebSocket.OPEN) webSocket.close(1011);
          }
        };
        void copy();
        resolve({ closed });
      });
    } catch (error) {
      socket.removeListener("close", failedUpgrade);
      source.destroy();
      reject(error instanceof Error ? error : new Error(String(error)));
    }
  });
}
