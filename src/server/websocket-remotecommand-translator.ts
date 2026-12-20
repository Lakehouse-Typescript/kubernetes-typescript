import { createRequire } from "node:module";
import type { IncomingMessage } from "node:http";
import type { Duplex } from "node:stream";
import { WebSocket, type RawData } from "ws";
import { openUpgradeTarget } from "./upgrade-proxy.js";
import { acceptWebSocket, offeredWebSocketProtocols } from "./websocket-upgrade.js";

const streamProtocolV1 = "channel.k8s.io";
const streamProtocolV2 = "v2.channel.k8s.io";
const streamProtocolV3 = "v3.channel.k8s.io";
const streamProtocolV4 = "v4.channel.k8s.io";
const streamProtocolV5 = "v5.channel.k8s.io";
const supportedSpdyProtocols = [streamProtocolV4, streamProtocolV3, streamProtocolV2, streamProtocolV1] as const;
const streamStdin = 0;
const streamStdout = 1;
const streamStderr = 2;
const streamError = 3;
const streamResize = 4;
const streamClose = 255;
const maxErrorBytes = 1024 * 1024;

interface SpdyStream extends Duplex {
  id: number;
  abort(code?: string): void;
}

interface SpdyFrame {
  type: string;
  id?: number;
  headers?: Record<string, string>;
}

interface SpdyStreamRequest {
  method: string;
  path: string;
  host: string;
  headers: Record<string, string>;
}

interface SpdyConnection {
  request(request: SpdyStreamRequest): SpdyStream;
  ping(callback?: (error?: Error) => void): void;
  start(version: number): void;
  on(event: "error", listener: (error: Error) => void): void;
  on(event: "frame", listener: (frame: SpdyFrame) => void): void;
}

interface SpdyTransportModule {
  connection: {
    create(socket: Duplex, options: { protocol: "spdy"; isServer: false; maxChunk: number }): SpdyConnection;
  };
}

const require = createRequire(import.meta.url);
const spdyTransport = require("spdy-transport") as SpdyTransportModule;

interface RemoteCommandOptions {
  stdin: boolean;
  stdout: boolean;
  stderr: boolean;
  tty: boolean;
}

function toBuffer(data: RawData): Buffer {
  if (Buffer.isBuffer(data)) return data;
  if (Array.isArray(data)) return Buffer.concat(data);
  return Buffer.from(data);
}

function optionsFromRequest(request: IncomingMessage): RemoteCommandOptions {
  const url = new URL(request.url ?? "/", "http://localhost");
  return {
    stdin: url.searchParams.get("stdin") === "true",
    stdout: url.searchParams.get("stdout") === "true",
    stderr: url.searchParams.get("stderr") === "true",
    tty: url.searchParams.get("tty") === "true",
  };
}

function isSuccessfulStatus(statusCode: number): boolean {
  return statusCode >= 200 && statusCode < 300;
}

function createRemoteStream(
  connection: SpdyConnection,
  target: URL,
  type: string,
  onStreamError: (error: Error) => void,
  pendingStreams: Set<number>,
): Promise<SpdyStream> {
  return new Promise<SpdyStream>((resolve, reject) => {
    const stream = connection.request({
      method: "POST",
      path: `${target.pathname || "/"}${target.search}`,
      host: target.host,
      headers: { streamType: type },
    });
    pendingStreams.add(stream.id);
    let settled = false;
    const timer = setTimeout(() => fail(new Error(`runtime did not accept the ${type} stream`)), 30_000);
    timer.unref();
    const fail = (error: Error): void => {
      if (settled) {
        onStreamError(error);
        return;
      }
      settled = true;
      pendingStreams.delete(stream.id);
      clearTimeout(timer);
      reject(error);
      stream.abort();
    };
    stream.on("error", fail);
    stream.once("response", (statusCode: number) => {
      if (!isSuccessfulStatus(statusCode)) {
        fail(new Error(`runtime rejected the ${type} stream with status ${statusCode}`));
        return;
      }
      if (settled) return;
      settled = true;
      pendingStreams.delete(stream.id);
      clearTimeout(timer);
      resolve(stream);
    });
    stream.once("close", () => {
      if (!settled) fail(new Error(`runtime closed the ${type} stream before accepting it`));
    });
  });
}

function successStatus(): Record<string, unknown> {
  return { apiVersion: "v1", kind: "Status", metadata: {}, status: "Success", code: 0 };
}

function failureStatus(message: string): Record<string, unknown> {
  return {
    apiVersion: "v1",
    kind: "Status",
    metadata: {},
    status: "Failure",
    reason: "InternalError",
    message,
    code: 500,
  };
}

function decodeErrorStatus(protocol: string, bytes: Buffer): Record<string, unknown> {
  if (bytes.length === 0) return successStatus();
  const message = bytes.subarray(0, maxErrorBytes).toString("utf8").trim();
  if (protocol === streamProtocolV3 || protocol === streamProtocolV4) {
    try {
      const value: unknown = JSON.parse(message);
      if (typeof value === "object" && value !== null && !Array.isArray(value) && "status" in value) {
        return value as Record<string, unknown>;
      }
    } catch {
      // Older runtime error streams can contain plain text even after negotiating v3 or v4.
    }
  }
  return failureStatus(message || "container runtime reported a streaming error");
}

function sendChannel(
  webSocket: WebSocket,
  channel: number,
  data: Buffer,
  onError: (error: Error) => void,
  onSent?: () => void,
): void {
  if (webSocket.readyState !== WebSocket.OPEN) return;
  const message = Buffer.allocUnsafe(data.length + 1);
  message[0] = channel;
  data.copy(message, 1);
  webSocket.send(message, { binary: true }, (error) => {
    if (error !== undefined && error !== null) onError(error);
    else onSent?.();
  });
}

export function isRemoteCommandV5WebSocket(request: IncomingMessage): boolean {
  return request.headers.upgrade?.toLowerCase() === "websocket" &&
    offeredWebSocketProtocols(request).includes(streamProtocolV5);
}

export async function translateRemoteCommandWebSocket(
  request: IncomingMessage,
  clientSocket: Duplex,
  head: Buffer,
  target: URL,
): Promise<void> {
  if (!isRemoteCommandV5WebSocket(request)) throw new Error("remote command V5 WebSocket protocol is required");
  const options = optionsFromRequest(request);

  await new Promise<void>((resolve) => {
    let webSocket: WebSocket | undefined;
    let upstreamSocket: Duplex | undefined;
    let pingTimer: NodeJS.Timeout | undefined;
    let finished = false;
    let statusSent = false;
    const finish = (): void => {
      if (finished) return;
      finished = true;
      if (pingTimer !== undefined) clearInterval(pingTimer);
      upstreamSocket?.destroy();
      webSocket?.terminate();
      resolve();
    };
    const writeStatus = (status: Record<string, unknown>): void => {
      if (statusSent || webSocket === undefined || webSocket.readyState !== WebSocket.OPEN) return;
      statusSent = true;
      const message = Buffer.concat([Buffer.from([streamError]), Buffer.from(JSON.stringify(status))]);
      webSocket.send(message, { binary: true }, (error) => {
        if (error !== undefined && error !== null) finish();
        else if (webSocket?.readyState === WebSocket.OPEN) {
          webSocket.resume();
          webSocket.close(1000, "stream completed");
        }
      });
    };
    const fail = (error: Error): void => {
      writeStatus(failureStatus(error.message));
    };

    acceptWebSocket(request, clientSocket, head, streamProtocolV5, (accepted) => {
      webSocket = accepted;
      accepted.pause();
      accepted.on("close", finish);
      accepted.on("error", finish);
      void (async () => {
        const upstream = await openUpgradeTarget(request, target, {
          method: "POST",
          headers: {
            upgrade: "SPDY/3.1",
            "x-stream-protocol-version": supportedSpdyProtocols,
          },
          stripWebSocketHeaders: true,
        });
        upstreamSocket = upstream.socket;
        if (finished || clientSocket.destroyed) {
          upstream.socket.destroy();
          return;
        }
        const upgradedProtocol = upstream.headers.get("upgrade")?.toLowerCase().split(",").map((value) => value.trim()) ?? [];
        if (upstream.statusCode !== 101 || !upgradedProtocol.includes("spdy/3.1")) {
          throw new Error(`container runtime rejected the SPDY upgrade with status ${upstream.statusCode}`);
        }
        const selectedProtocol = upstream.headers.get("x-stream-protocol-version");
        if (selectedProtocol === undefined || !(supportedSpdyProtocols as readonly string[]).includes(selectedProtocol)) {
          throw new Error("container runtime selected an unsupported remote command protocol");
        }
        const spdy = spdyTransport.connection.create(upstream.socket, {
          protocol: "spdy",
          isServer: false,
          maxChunk: 8192,
        });
        const pendingStreams = new Set<number>();
        spdy.on("frame", (frame) => {
          // Kubernetes accepts SPDY streams with an empty SYN_REPLY header block.
          // spdy-transport expects an HTTP status before it emits the response event.
          if (frame.type === "HEADERS" && frame.id !== undefined && pendingStreams.has(frame.id) &&
            frame.headers !== undefined && frame.headers[":status"] === undefined) {
            frame.headers[":status"] = "200";
          }
        });
        const onSpdyError = (error: Error): void => fail(error);
        spdy.on("error", onSpdyError);
        spdy.start(3.1);
        pingTimer = setInterval(() => {
          try {
            spdy.ping((error) => {
              if (error !== undefined && error !== null) fail(error);
            });
          } catch (error) {
            fail(error instanceof Error ? error : new Error("SPDY ping failed"));
          }
        }, 5_000);
        pingTimer.unref();

        const errorStream = await createRemoteStream(spdy, target, "error", onSpdyError, pendingStreams);
        const stdin = options.stdin
          ? await createRemoteStream(spdy, target, "stdin", onSpdyError, pendingStreams)
          : undefined;
        const stdout = options.stdout
          ? await createRemoteStream(spdy, target, "stdout", onSpdyError, pendingStreams)
          : undefined;
        const stderr = options.stderr && !options.tty
          ? await createRemoteStream(spdy, target, "stderr", onSpdyError, pendingStreams)
          : undefined;
        const resize = options.tty && (selectedProtocol === streamProtocolV3 || selectedProtocol === streamProtocolV4)
          ? await createRemoteStream(spdy, target, "resize", onSpdyError, pendingStreams)
          : undefined;

        let errorBytes = Buffer.alloc(0);
        let errorComplete = false;
        let outputsRemaining = Number(stdout !== undefined) + Number(stderr !== undefined);
        const maybeComplete = (): void => {
          if (!errorComplete || outputsRemaining !== 0 || statusSent) return;
          writeStatus(decodeErrorStatus(selectedProtocol, errorBytes));
        };
        const pipeOutput = (stream: SpdyStream | undefined, channel: number): void => {
          if (stream === undefined) return;
          stream.on("data", (chunk: Buffer) => {
            if (webSocket?.readyState !== WebSocket.OPEN) return;
            stream.pause();
            sendChannel(webSocket, channel, chunk, fail, () => {
              if (!finished && webSocket?.readyState === WebSocket.OPEN) stream.resume();
            });
          });
          stream.once("end", () => {
            outputsRemaining -= 1;
            maybeComplete();
          });
        };
        pipeOutput(stdout, streamStdout);
        pipeOutput(stderr, streamStderr);
        errorStream.on("data", (chunk: Buffer) => {
          if (errorBytes.length < maxErrorBytes) {
            errorBytes = Buffer.concat([errorBytes, chunk.subarray(0, maxErrorBytes - errorBytes.length)]);
          }
          if (selectedProtocol === streamProtocolV4 || selectedProtocol === streamProtocolV3) {
            try {
              const status: unknown = JSON.parse(errorBytes.toString("utf8"));
              if (typeof status === "object" && status !== null && "status" in status) {
                // Some runtimes send the status without closing the error stream.
                errorComplete = true;
                maybeComplete();
              }
            } catch {
              // A status can span multiple SPDY frames.
            }
          }
        });
        errorStream.once("end", () => {
          errorComplete = true;
          maybeComplete();
        });

        accepted.on("message", (rawData: RawData, isBinary: boolean) => {
          if (!isBinary) {
            accepted.close(1003, "binary stream data required");
            return;
          }
          const message = toBuffer(rawData);
          if (message.length === 0) {
            accepted.close(1002, "stream channel is required");
            return;
          }
          const channel = message[0];
          const payload = message.subarray(1);
          if (channel === streamStdin && stdin !== undefined) {
            if (payload.length > 0 && !stdin.write(payload)) {
              accepted.pause();
              stdin.once("drain", () => accepted.resume());
            }
            return;
          }
          if (channel === streamResize && resize !== undefined) {
            if (payload.length > 0) {
              try {
                const value: unknown = JSON.parse(payload.toString("utf8"));
                if (typeof value !== "object" || value === null || Array.isArray(value)) throw new Error("terminal size must be an object");
                const size = value as Record<string, unknown>;
                if (!Number.isSafeInteger(size.Width) || !Number.isSafeInteger(size.Height)) throw new Error("terminal size must include integer width and height");
                if (!resize.write(Buffer.concat([payload, Buffer.from("\n")]))) {
                  accepted.pause();
                  resize.once("drain", () => accepted.resume());
                }
              } catch {
                accepted.close(1002, "invalid terminal size");
              }
            }
            return;
          }
          if (channel === streamResize && resize === undefined) return;
          if (channel === streamClose && payload.length === 1) {
            if (payload[0] === streamStdin && stdin !== undefined) stdin.end();
            else if (payload[0] === streamResize && resize !== undefined) resize.end();
            else if (payload[0] !== streamStdin && payload[0] !== streamResize) return;
            return;
          }
          accepted.close(1002, "unsupported stream channel");
        });
        accepted.resume();
      })().catch((error: unknown) => {
        fail(error instanceof Error ? error : new Error("remote command stream failed"));
      });
    });
    clientSocket.once("close", finish);
    clientSocket.once("error", finish);
  });
}
