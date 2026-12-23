import { connect as connectTcp, type Socket } from "node:net";
import { connect as connectTls, type TLSSocket } from "node:tls";
import type { IncomingMessage } from "node:http";
import { isIP } from "node:net";
import type { Duplex } from "node:stream";

type UpstreamSocket = Socket | TLSSocket;

export interface UpgradeProxyOptions {
  headers?: Record<string, string | readonly string[]>;
  ca?: Buffer;
  servername?: string;
  skipTLSVerification?: boolean;
  stripIdentityHeaders?: boolean;
}

export interface UpgradeProxySession {
  statusCode: number;
  closed: Promise<void>;
}

export interface OpenUpgradeOptions {
  method?: string;
  headers?: Record<string, string | readonly string[]>;
  ca?: Buffer;
  timeoutMs?: number;
  stripWebSocketHeaders?: boolean;
}

export interface OpenUpgradeSession {
  statusCode: number;
  headers: Map<string, string>;
  socket: UpstreamSocket;
  head: Buffer;
}

function requestHeaders(
  request: IncomingMessage,
  target: URL,
  additions: Record<string, string | readonly string[]>,
  method = request.method ?? "GET",
  stripWebSocketHeaders = false,
  stripIdentityHeaders = false,
): string {
  const headers = new Map<string, string[]>();
  const connectionHeaders = new Set((request.headers.connection ?? "").split(",").map((value) => value.trim().toLowerCase()));
  const hopHeaders = new Set(["connection", "keep-alive", "proxy-authenticate", "te", "trailer", "upgrade", "proxy-connection"]);
  for (const [name, value] of Object.entries(request.headers)) {
    if (value === undefined || ["host", "authorization", "proxy-authorization", "proxy-connection", "content-length", "transfer-encoding"].includes(name) ||
      (stripWebSocketHeaders && name.startsWith("sec-websocket-")) ||
      (stripIdentityHeaders && ((name !== "upgrade" && (hopHeaders.has(name) || connectionHeaders.has(name))) ||
        name.startsWith("impersonate-") || name.startsWith("x-remote-") || name.startsWith("x-forwarded-")))) {
      continue;
    }
    headers.set(name, [Array.isArray(value) ? value.join(", ") : value]);
  }
  headers.set("host", [target.host]);
  headers.set("connection", ["Upgrade"]);
  for (const [name, value] of Object.entries(additions)) {
    headers.set(name.toLowerCase(), Array.isArray(value) ? [...value] : [value]);
  }
  const targetPath = `${target.pathname || "/"}${target.search}`;
  const lines = [`${method} ${targetPath} HTTP/1.1`];
  for (const [name, values] of headers) {
    for (const value of values) lines.push(`${name}: ${value}`);
  }
  return `${lines.join("\r\n")}\r\n\r\n`;
}

function connect(target: URL, ca?: Buffer, servername?: string, skipTLSVerification = false): UpstreamSocket {
  const host = target.hostname.replace(/^\[|\]$/g, "");
  const port = Number(target.port || (target.protocol === "https:" ? 443 : 80));
  if (target.protocol === "https:") {
    return connectTls({
      host,
      port,
      ...(servername !== undefined ? { servername } : isIP(host) === 0 ? { servername: host } : {}),
      ...(ca === undefined ? {} : { ca }),
      rejectUnauthorized: !skipTLSVerification,
    });
  }
  return connectTcp({ host, port, allowHalfOpen: true });
}

export function openUpgradeTarget(
  request: IncomingMessage,
  target: URL,
  options: OpenUpgradeOptions = {},
): Promise<OpenUpgradeSession> {
  if (target.protocol !== "http:" && target.protocol !== "https:") {
    return Promise.reject(new Error("streaming target must use HTTP or HTTPS"));
  }
  if (target.username !== "" || target.password !== "") {
    return Promise.reject(new Error("streaming target must not include URL credentials"));
  }

  const upstream = connect(target, options.ca);
  upstream.pause();
  return new Promise<OpenUpgradeSession>((resolve, reject) => {
    let responseBuffer = Buffer.alloc(0);
    let settled = false;
    const timeout = setTimeout(() => fail(new Error("streaming target upgrade timed out")), options.timeoutMs ?? 30_000);
    timeout.unref();

    const fail = (error: Error): void => {
      if (settled) return;
      settled = true;
      clearTimeout(timeout);
      request.socket.removeListener("close", onClientClose);
      request.socket.removeListener("error", onClientClose);
      upstream.destroy();
      reject(error);
    };
    const onClientClose = (): void => fail(new Error("streaming client closed before the upstream handshake"));

    const readResponseHeaders = (chunk: Buffer): void => {
      if (settled) return;
      responseBuffer = Buffer.concat([responseBuffer, chunk]);
      if (responseBuffer.length > 65_536) {
        fail(new Error("streaming target returned oversized HTTP headers"));
        return;
      }
      const boundary = responseBuffer.indexOf("\r\n\r\n");
      if (boundary < 0) return;
      const headerBlock = responseBuffer.subarray(0, boundary).toString("latin1");
      const [statusLine, ...headerLines] = headerBlock.split("\r\n");
      const match = /^HTTP\/\d(?:\.\d)?\s+(\d{3})\b/.exec(statusLine ?? "");
      if (match?.[1] === undefined) {
        fail(new Error("streaming target returned an invalid HTTP status line"));
        return;
      }
      const headers = new Map<string, string>();
      for (const line of headerLines) {
        const colon = line.indexOf(":");
        if (colon <= 0) continue;
        const name = line.slice(0, colon).trim().toLowerCase();
        const value = line.slice(colon + 1).trim();
        const previous = headers.get(name);
        headers.set(name, previous === undefined ? value : `${previous}, ${value}`);
      }
      settled = true;
      clearTimeout(timeout);
      request.socket.removeListener("close", onClientClose);
      request.socket.removeListener("error", onClientClose);
      upstream.removeListener("data", readResponseHeaders);
      upstream.removeListener("error", onError);
      upstream.pause();
      const head = responseBuffer.subarray(boundary + 4);
      if (head.length > 0) upstream.unshift(head);
      resolve({ statusCode: Number(match[1]), headers, socket: upstream, head });
    };
    const onError = (error: Error): void => fail(error);

    upstream.once(target.protocol === "https:" ? "secureConnect" : "connect", () => {
      upstream.write(requestHeaders(
        request,
        target,
        options.headers ?? {},
        options.method,
        options.stripWebSocketHeaders ?? false,
      ));
      upstream.on("data", readResponseHeaders);
      upstream.resume();
    });
    upstream.once("error", onError);
    upstream.once("end", () => {
      if (!settled) fail(new Error("streaming target closed before the upgrade handshake completed"));
    });
    request.socket.once("close", onClientClose);
    request.socket.once("error", onClientClose);
    if (request.socket.destroyed) onClientClose();
    upstream.once("close", () => {
      if (!settled) fail(new Error("streaming target closed before the upgrade handshake completed"));
    });
  });
}

export function proxyUpgradeRequest(
  request: IncomingMessage,
  clientSocket: Duplex,
  head: Buffer,
  target: URL,
  options: UpgradeProxyOptions = {},
): Promise<UpgradeProxySession> {
  if (target.protocol !== "http:" && target.protocol !== "https:") {
    return Promise.reject(new Error("streaming target must use HTTP or HTTPS"));
  }
  if (target.username !== "" || target.password !== "") {
    return Promise.reject(new Error("streaming target must not include URL credentials"));
  }
  const upgrade = request.headers.upgrade;
  if (typeof upgrade !== "string" || upgrade.trim() === "") {
    return Promise.reject(new Error("connection upgrade protocol is required"));
  }
  // A closed socket emits no further events, so the tunnel would never end.
  if (clientSocket.destroyed) return Promise.reject(new Error("streaming client closed before the upstream handshake"));

  clientSocket.pause();
  const upstream = connect(target, options.ca, options.servername, options.skipTLSVerification);
  const closed = new Promise<void>((resolve) => {
    let settled = false;
    const finish = (): void => {
      if (settled) return;
      settled = true;
      if (!clientSocket.destroyed) clientSocket.destroy();
      if (!upstream.destroyed) upstream.destroy();
      resolve();
    };
    clientSocket.once("close", finish);
    upstream.once("end", () => {
      if (clientSocket.destroyed || clientSocket.writableFinished) finish();
      else {
        clientSocket.once("finish", finish);
        clientSocket.end();
      }
    });
    upstream.once("close", (hadError) => {
      if (hadError || clientSocket.destroyed || !clientSocket.writable) {
        finish();
        return;
      }
      // Let buffered frames reach the client before closing the upgraded socket.
      if (clientSocket.writableFinished) finish();
      else {
        clientSocket.once("finish", finish);
        clientSocket.end();
      }
    });
    clientSocket.once("error", finish);
    upstream.once("error", finish);
  });

  return new Promise<UpgradeProxySession>((resolve, reject) => {
    let responseBuffer = Buffer.alloc(0);
    let responseReceived = false;
    const fail = (error: Error): void => {
      if (responseReceived) {
        clientSocket.destroy(error);
        upstream.destroy(error);
        return;
      }
      upstream.destroy();
      reject(error);
    };
    const beginTunnel = (): void => {
      clientSocket.pipe(upstream, { end: false });
      upstream.pipe(clientSocket, { end: false });
      clientSocket.once("end", () => upstream.end());
      clientSocket.resume();
    };
    const readResponseHeaders = (chunk: Buffer): void => {
      if (responseReceived) return;
      responseBuffer = Buffer.concat([responseBuffer, chunk]);
      if (responseBuffer.length > 65_536) {
        fail(new Error("streaming target returned oversized HTTP headers"));
        return;
      }
      const boundary = responseBuffer.indexOf("\r\n\r\n");
      if (boundary < 0) return;
      const statusLine = responseBuffer.subarray(0, responseBuffer.indexOf("\r\n")).toString("latin1");
      const match = /^HTTP\/\d(?:\.\d)?\s+(\d{3})\b/.exec(statusLine);
      if (match?.[1] === undefined) {
        fail(new Error("streaming target returned an invalid HTTP status line"));
        return;
      }
      responseReceived = true;
      upstream.removeListener("data", readResponseHeaders);
      clientSocket.write(responseBuffer);
      const statusCode = Number(match[1]);
      responseBuffer = Buffer.alloc(0);
      beginTunnel();
      resolve({ statusCode, closed });
    };

    upstream.once(target.protocol === "https:" ? "secureConnect" : "connect", () => {
      upstream.write(requestHeaders(request, target, options.headers ?? {}, undefined, false, options.stripIdentityHeaders ?? false));
      if (head.length > 0) upstream.write(head);
      upstream.on("data", readResponseHeaders);
      upstream.resume();
    });
    upstream.once("error", fail);
    upstream.once("end", () => {
      if (!responseReceived) reject(new Error("streaming target closed before the upgrade handshake completed"));
    });
    clientSocket.once("error", (error) => {
      upstream.destroy(error);
      if (!responseReceived) reject(error);
    });
    clientSocket.once("close", () => {
      if (!responseReceived) fail(new Error("streaming client closed before the upstream handshake"));
    });
  });
}

export function writeUpgradeError(
  socket: Duplex,
  statusCode: number,
  body: string,
  contentType = "text/plain; charset=utf-8",
  headers: Record<string, string> = {},
): void {
  if (socket.destroyed || !socket.writable) return;
  const statusText = statusCode === 400 ? "Bad Request"
    : statusCode === 401 ? "Unauthorized"
      : statusCode === 403 ? "Forbidden"
        : statusCode === 404 ? "Not Found"
          : statusCode === 405 ? "Method Not Allowed"
            : statusCode === 409 ? "Conflict"
              : statusCode === 415 ? "Unsupported Media Type"
                : statusCode === 422 ? "Unprocessable Entity"
                  : statusCode === 429 ? "Too Many Requests"
                    : statusCode === 502 ? "Bad Gateway"
                      : statusCode === 503 ? "Service Unavailable"
                        : statusCode === 504 ? "Gateway Timeout"
                          : "Internal Server Error";
  const content = Buffer.from(body);
  socket.end([
    `HTTP/1.1 ${statusCode} ${statusText}`,
    `content-type: ${contentType}`,
    ...Object.entries(headers).map(([name, value]) => `${name}: ${value}`),
    `content-length: ${content.byteLength}`,
    "connection: close",
    "",
    "",
  ].join("\r\n") + content.toString("utf8"));
}
