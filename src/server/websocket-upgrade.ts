import { WebSocketServer, type WebSocket } from "ws";
import type { IncomingMessage } from "node:http";
import type { Duplex } from "node:stream";

const maxWebSocketMessageBytes = 64 * 1024 * 1024;

export function offeredWebSocketProtocols(request: IncomingMessage): string[] {
  const value = request.headers["sec-websocket-protocol"];
  if (typeof value !== "string") return [];
  return value.split(",").map((protocol) => protocol.trim()).filter((protocol) => protocol !== "");
}

export function acceptWebSocket(
  request: IncomingMessage,
  socket: Duplex,
  head: Buffer,
  protocol: string,
  onConnection: (webSocket: WebSocket) => void,
): void {
  const originalProtocols = request.headers["sec-websocket-protocol"];
  const needsProtocolTranslation = protocol.startsWith("SPDY/3.1+");
  const internalProtocol = needsProtocolTranslation ? "kubernetes-stream" : protocol;
  const server = new WebSocketServer({
    noServer: true,
    maxPayload: maxWebSocketMessageBytes,
    perMessageDeflate: false,
    handleProtocols: (protocols) => protocols.has(internalProtocol) ? internalProtocol : false,
  });
  if (needsProtocolTranslation) {
    // Kubernetes uses a slash in its SPDY tunnel protocol, which ws rejects as a token.
    request.headers["sec-websocket-protocol"] = internalProtocol;
    server.on("headers", (headers) => {
      const index = headers.findIndex((header) => header.toLowerCase().startsWith("sec-websocket-protocol:"));
      if (index >= 0) headers[index] = `Sec-WebSocket-Protocol: ${protocol}`;
    });
  }
  try {
    server.handleUpgrade(request, socket, head, onConnection);
  } finally {
    if (needsProtocolTranslation) {
      if (originalProtocols === undefined) delete request.headers["sec-websocket-protocol"];
      else request.headers["sec-websocket-protocol"] = originalProtocols;
    }
  }
}
