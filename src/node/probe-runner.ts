import { record, records } from "../api/json.js";
import { request as httpRequest } from "node:http";
import { request as httpsRequest } from "node:https";
import { connect as tcpConnect, isIP } from "node:net";
import * as http2 from "node:http2";
import { CriV1Client } from "../runtime/cri-client.js";
import { expandValue } from "./pod-volume-manager.js";

type JsonRecord = Record<string, unknown>;

export interface ProbeRunOptions {
  action: JsonRecord;
  container: JsonRecord;
  containerId: string;
  podIp: string;
  timeoutSeconds: number;
  signal?: AbortSignal;
}

export interface LifecycleRunOptions {
  action: JsonRecord;
  container: JsonRecord;
  containerId: string;
  podIp: string;
  timeoutMs?: number;
  signal?: AbortSignal;
}


function stringValue(value: unknown): string | undefined {
  return typeof value === "string" ? value : undefined;
}

function portNumber(value: unknown, container: JsonRecord): number | undefined {
  if (typeof value === "number" && Number.isSafeInteger(value) && value > 0 && value <= 65_535) return value;
  if (typeof value !== "string") return undefined;
  const port = records(container.ports).find((entry) => entry.name === value);
  const number = port?.containerPort;
  return typeof number === "number" && Number.isSafeInteger(number) && number > 0 && number <= 65_535
    ? number
    : undefined;
}

function authority(host: string, port: number): string {
  const unwrapped = host.replace(/^\[|\]$/g, "");
  return `${isIP(unwrapped) === 6 ? `[${unwrapped}]` : unwrapped}:${port}`;
}

function requestHeaders(value: unknown): Record<string, string | string[]> {
  const headers: Record<string, string | string[]> = {};
  for (const header of records(value)) {
    const name = stringValue(header.name);
    const headerValue = stringValue(header.value);
    if (name === undefined || headerValue === undefined) continue;
    const key = name.toLowerCase();
    const current = headers[key];
    headers[key] = current === undefined
      ? headerValue
      : Array.isArray(current)
        ? [...current, headerValue]
        : [current, headerValue];
  }
  if (headers["user-agent"] === undefined) headers["user-agent"] = "kube-probe/1.37";
  if (headers.accept === undefined) headers.accept = "*/*";
  else if ((Array.isArray(headers.accept) ? headers.accept[0] : headers.accept) === "") delete headers.accept;
  return headers;
}

function probeUrl(action: JsonRecord, podIp: string, container: JsonRecord): URL | undefined {
  const port = portNumber(action.port, container);
  if (port === undefined) return undefined;
  const host = stringValue(action.host) || podIp;
  if (host === "") return undefined;
  const scheme = stringValue(action.scheme)?.toUpperCase() === "HTTPS" ? "https" : "http";
  const base = new URL(`${scheme}://${authority(host, port)}`);
  const path = stringValue(action.path) || "/";
  const target = new URL(path, base);
  if (target.origin !== base.origin) return undefined;
  return target;
}

function listenForAbort(signal: AbortSignal | undefined, abort: () => void): () => void {
  if (signal === undefined) return () => undefined;
  if (signal.aborted) abort();
  else signal.addEventListener("abort", abort, { once: true });
  return () => signal.removeEventListener("abort", abort);
}

interface HttpResult {
  status?: number;
  location?: string;
  error?: Error;
}

const maxHttpResponseBytes = 10 * 1024;
const maxGrpcResponseBytes = 4 * 1024 * 1024;
const grpcDeadlineExceeded = 4;

function redirectTarget(initial: URL, current: URL, result: HttpResult, redirects: number): URL | Error | undefined {
  if (![301, 302, 303, 307, 308].includes(result.status ?? 0) || !result.location) return undefined;
  let target: URL;
  try { target = new URL(result.location, current); }
  catch { return new Error("invalid HTTP redirect"); }
  if (target.hostname !== initial.hostname) return undefined;
  if (target.protocol !== "http:" && target.protocol !== "https:") return new Error("unsupported HTTP redirect");
  if (redirects >= 9) return new Error("stopped after 10 redirects");
  return target;
}

function httpGetOnce(
  url: URL, headers: Record<string, string | string[]>, timeoutMs: number, signal?: AbortSignal,
): Promise<HttpResult> {
  return new Promise((resolvePromise) => {
    let settled = false;
    let removeAbortListener = (): void => undefined;
    let receivedHeaders: HttpResult = {};
    // The result never waits for the request to report its own end: an upgraded or destroyed request may stay silent.
    const finish = (result: HttpResult): void => {
      if (settled) return;
      settled = true;
      if (timer !== undefined) clearTimeout(timer);
      removeAbortListener();
      request.destroy();
      resolvePromise(result);
    };
    const request = (url.protocol === "https:" ? httpsRequest : httpRequest)(url, {
      method: "GET",
      headers,
      // A kept-alive socket would hide a server that no longer accepts connections.
      agent: false,
      ...(url.protocol === "https:" ? { rejectUnauthorized: false } : {}),
    }, (response) => {
      const status = response.statusCode ?? 0;
      const result = { status, ...(response.headers.location === undefined ? {} : { location: response.headers.location }) };
      receivedHeaders = result;
      let received = 0;
      response.on("data", (chunk: Buffer) => {
        received += chunk.length;
        if (received >= maxHttpResponseBytes) finish(result);
      });
      response.once("end", () => finish(result));
      response.on("error", (error) => finish({ ...result, error }));
    });
    const timer = timeoutMs > 0
      ? setTimeout(() => finish({ ...receivedHeaders, error: new Error("HTTP request timed out") }), timeoutMs) : undefined;
    request.once("upgrade", (response, socket) => {
      socket.destroy();
      finish({ status: response.statusCode ?? 101 });
    });
    request.on("error", (error) => finish({ ...receivedHeaders, error }));
    request.once("close", () => finish({ ...receivedHeaders, error: new Error("HTTP connection closed early") }));
    removeAbortListener = listenForAbort(signal, () => finish({ error: new Error("HTTP request aborted") }));
    request.end();
  });
}

async function requestHttpGet(
  url: URL,
  headers: Record<string, string | string[]>,
  timeoutMs: number,
  signal?: AbortSignal,
): Promise<HttpResult> {
  const deadline = timeoutMs > 0 ? Date.now() + timeoutMs : undefined;
  let current = url;
  for (let redirects = 0; ; redirects += 1) {
    if (signal?.aborted) return { error: new Error("HTTP request aborted") };
    const remaining = deadline === undefined ? 0 : deadline - Date.now();
    if (deadline !== undefined && remaining <= 0) return { error: new Error("HTTP request timed out") };
    const result = await httpGetOnce(current, headers, remaining, signal);
    const target = redirectTarget(url, current, result, redirects);
    if (target instanceof Error) return { error: target };
    if (target === undefined) return result;
    current = target;
  }
}

async function httpProbe(
  url: URL, headers: Record<string, string | string[]>, timeoutMs: number, signal?: AbortSignal,
): Promise<boolean> {
  const result = await requestHttpGet(url, headers, timeoutMs, signal);
  return result.error === undefined && result.status !== undefined && result.status >= 200 && result.status < 400;
}

const connectionHeaders = new Set(["connection", "host", "keep-alive", "proxy-connection", "transfer-encoding", "upgrade"]);

/** Opens one stream. Node rejects some headers synchronously, when the session is already connecting. */
function openHttp2(
  origin: string, headers: http2.OutgoingHttpHeaders, insecureTLS: boolean, fail: (error: Error) => void,
): { session: http2.ClientHttp2Session; request: http2.ClientHttp2Stream } | undefined {
  const session = http2.connect(origin, insecureTLS ? { rejectUnauthorized: false } : {});
  session.on("error", fail);
  try { return { session, request: session.request(headers) }; }
  catch (error) {
    session.destroy();
    fail(error instanceof Error ? error : new Error(String(error)));
    return undefined;
  }
}

function http2GetOnce(
  url: URL, headers: Record<string, string | string[]>, timeoutMs: number, signal?: AbortSignal,
): Promise<HttpResult> {
  return new Promise((resolvePromise) => {
    let settled = false;
    let result: HttpResult = {};
    let removeAbortListener = (): void => undefined;
    const finish = (outcome: HttpResult): void => {
      if (settled) return;
      settled = true;
      if (timer !== undefined) clearTimeout(timer);
      removeAbortListener();
      opened?.request.close();
      opened?.session.destroy();
      resolvePromise(outcome);
    };
    const timer = timeoutMs > 0 ? setTimeout(() => finish({ error: new Error("HTTP request timed out") }), timeoutMs) : undefined;
    let opened: ReturnType<typeof openHttp2> | undefined = undefined;
    opened = openHttp2(url.origin, {
      ...Object.fromEntries(Object.entries(headers).filter(([name]) => !connectionHeaders.has(name))),
      ":method": "GET",
      ":path": `${url.pathname}${url.search}`,
      ...(typeof headers.host === "string" && headers.host !== "" ? { ":authority": headers.host } : {}),
    }, url.protocol === "https:", (error) => finish({ error }));
    if (opened === undefined) return;
    const { request } = opened;
    request.on("response", (responseHeaders) => {
      const location = responseHeaders.location;
      result = { status: Number(responseHeaders[":status"] ?? 0), ...(typeof location === "string" ? { location } : {}) };
    });
    let received = 0;
    request.on("data", (chunk: Buffer) => {
      received += chunk.length;
      if (received >= maxHttpResponseBytes) finish(result);
    });
    request.on("end", () => finish(result));
    request.on("error", (error) => finish({ error }));
    request.on("close", () => finish({ ...result, error: new Error("HTTP connection closed early") }));
    removeAbortListener = listenForAbort(signal, () => finish({ error: new Error("HTTP request aborted") }));
    request.end();
  });
}

async function http2Probe(
  url: URL, headers: Record<string, string | string[]>, timeoutMs: number, signal?: AbortSignal,
): Promise<boolean> {
  const deadline = timeoutMs > 0 ? Date.now() + timeoutMs : undefined;
  let current = url;
  for (let redirects = 0; ; redirects += 1) {
    if (signal?.aborted) return false;
    const remaining = deadline === undefined ? 0 : deadline - Date.now();
    if (deadline !== undefined && remaining <= 0) return false;
    const result = await http2GetOnce(current, headers, remaining, signal);
    const target = redirectTarget(url, current, result, redirects);
    if (target instanceof Error || result.error !== undefined) return false;
    if (target === undefined) {
      return result.status !== undefined && result.status >= 200 && result.status < 400;
    }
    current = target;
  }
}

function tcpProbe(host: string, port: number, timeoutMs: number, signal?: AbortSignal): Promise<boolean> {
  return new Promise((resolvePromise) => {
    const socket = tcpConnect({ host, port });
    let settled = false;
    let removeAbortListener = (): void => undefined;
    const finish = (result: boolean): void => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      removeAbortListener();
      socket.destroy();
      resolvePromise(result);
    };
    const timer = setTimeout(() => finish(false), timeoutMs);
    socket.once("connect", () => finish(true));
    socket.once("error", () => finish(false));
    removeAbortListener = listenForAbort(signal, () => finish(false));
  });
}

function encodeVarint(value: number): Buffer {
  const bytes: number[] = [];
  let remaining = value;
  while (remaining >= 0x80) {
    bytes.push((remaining & 0x7f) | 0x80);
    remaining = Math.floor(remaining / 128);
  }
  bytes.push(remaining);
  return Buffer.from(bytes);
}

function encodeHealthRequest(service: string): Buffer {
  if (service === "") return Buffer.alloc(0);
  const value = Buffer.from(service, "utf8");
  return Buffer.concat([Buffer.from([0x0a]), encodeVarint(value.length), value]);
}

function readVarint(value: Buffer, offset: number): { value: number; next: number } | undefined {
  let result = 0;
  let shift = 0;
  let next = offset;
  while (next < value.length && shift <= 28) {
    const byte = value[next] ?? 0;
    next += 1;
    result += (byte & 0x7f) * 2 ** shift;
    if ((byte & 0x80) === 0) return { value: result, next };
    shift += 7;
  }
  return undefined;
}

function grpcServingStatus(frame: Buffer): number | undefined {
  if (frame.length < 5 || frame[0] !== 0) return undefined;
  const messageLength = frame.readUInt32BE(1);
  const messageEnd = 5 + messageLength;
  if (messageEnd > frame.length) return undefined;
  let offset = 5;
  while (offset < messageEnd) {
    const tag = readVarint(frame, offset);
    if (tag === undefined) return undefined;
    offset = tag.next;
    const field = tag.value >>> 3;
    const wireType = tag.value & 0x07;
    if (field === 1 && wireType === 0) {
      const status = readVarint(frame, offset);
      return status?.value;
    }
    if (wireType === 0) {
      const skipped = readVarint(frame, offset);
      if (skipped === undefined) return undefined;
      offset = skipped.next;
    } else if (wireType === 1) offset += 8;
    else if (wireType === 2) {
      const length = readVarint(frame, offset);
      if (length === undefined) return undefined;
      offset = length.next + length.value;
    } else if (wireType === 5) offset += 4;
    else return undefined;
    if (offset > messageEnd) return undefined;
  }
  return undefined;
}

function grpcProbe(
  host: string,
  port: number,
  service: string,
  useTls: boolean,
  timeoutMs: number,
  signal?: AbortSignal,
): Promise<boolean> {
  return new Promise((resolvePromise) => {
    const payload = encodeHealthRequest(service);
    const frame = Buffer.allocUnsafe(5 + payload.length);
    frame[0] = 0;
    frame.writeUInt32BE(payload.length, 1);
    payload.copy(frame, 5);

    let settled = false;
    let grpcStatus: string | undefined;
    const chunks: Buffer[] = [];
    let received = 0;
    let removeAbortListener = (): void => undefined;
    let opened: ReturnType<typeof openHttp2> | undefined = undefined;
    const finish = (result: boolean): void => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      removeAbortListener();
      opened?.request.close();
      opened?.session.destroy();
      resolvePromise(result);
    };
    const timer = setTimeout(() => finish(false), timeoutMs);
    opened = openHttp2(`${useTls ? "https" : "http"}://${authority(host, port)}`, {
      ":method": "POST",
      ":path": "/grpc.health.v1.Health/Check",
      "content-type": "application/grpc",
      te: "trailers",
    }, useTls, () => finish(false));
    if (opened === undefined) return;
    const { request } = opened;
    request.on("response", (headers) => {
      const value = headers["grpc-status"];
      if (value !== undefined) grpcStatus = String(value);
    });
    request.on("trailers", (trailers) => {
      const value = trailers["grpc-status"];
      if (value !== undefined) grpcStatus = String(value);
    });
    request.on("data", (chunk: Buffer) => {
      received += chunk.length;
      if (received > maxGrpcResponseBytes) finish(false);
      else chunks.push(chunk);
    });
    request.on("end", () => finish(grpcStatus === "0" && grpcServingStatus(Buffer.concat(chunks)) === 1));
    request.on("error", () => finish(false));
    request.on("close", () => finish(false));
    removeAbortListener = listenForAbort(signal, () => finish(false));
    request.end(frame);
  });
}

/** Exec probes see the literal values of the container's environment only, as in the kubelet. */
function staticVariables(container: JsonRecord): Map<string, string> {
  return new Map(records(container.env).flatMap((entry) =>
    typeof entry.name === "string" ? [[entry.name, stringValue(entry.value) ?? ""] as const] : []));
}

export class ProbeRunner {
  constructor(private readonly cri: CriV1Client, private readonly features: { grpcTLS?: boolean; h2c?: boolean } = {}) {}

  /** Undefined means the probe could not run, which says nothing about the container. */
  async run(options: ProbeRunOptions): Promise<boolean | undefined> {
    if (options.signal?.aborted) return false;
    const timeoutMs = Math.max(1, options.timeoutSeconds) * 1_000;
    try {
      const exec = record(options.action.exec);
      if (exec !== undefined) {
        const command = Array.isArray(exec.command)
          ? exec.command.filter((entry): entry is string => typeof entry === "string").map((entry) => expandValue(entry, staticVariables(options.container)))
          : [];
        if (command.length === 0) return false;
        try {
          const result = await this.cri.execSync({
            container_id: options.containerId,
            cmd: command,
            timeout: Math.max(1, options.timeoutSeconds),
          }, { signal: options.signal });
          return result.exit_code === 0;
        } catch (error) {
          // A command that ran too long failed. Any other error comes from the runtime, for example while it restarts.
          return record(error)?.code === grpcDeadlineExceeded ? false : undefined;
        }
      }

      const httpGet = record(options.action.httpGet);
      if (httpGet !== undefined) {
        const url = probeUrl(httpGet, options.podIp, options.container);
        if (url === undefined) return false;
        const headers = requestHeaders(httpGet.httpHeaders);
        const protocol = stringValue(httpGet.protocol)?.toUpperCase();
        return this.features.h2c === true && protocol === "HTTP2"
          ? await http2Probe(url, headers, timeoutMs, options.signal)
          : await httpProbe(url, headers, timeoutMs, options.signal);
      }

      const tcpSocket = record(options.action.tcpSocket);
      if (tcpSocket !== undefined) {
        const port = portNumber(tcpSocket.port, options.container);
        const host = stringValue(tcpSocket.host) || options.podIp;
        if (port === undefined || host === "") return false;
        return await tcpProbe(host, port, timeoutMs, options.signal);
      }

      const grpc = record(options.action.grpc);
      if (grpc !== undefined) {
        const port = typeof grpc.port === "number" ? grpc.port : Number.NaN;
        if (!Number.isSafeInteger(port) || port <= 0 || port > 65_535 || options.podIp === "") return false;
        return await grpcProbe(
          options.podIp,
          port,
          stringValue(grpc.service) ?? "",
          this.features.grpcTLS === true && stringValue(grpc.mode) === "TLS",
          timeoutMs,
          options.signal,
        );
      }
    } catch {
      return false;
    }
    return false;
  }

  async runLifecycle(options: LifecycleRunOptions): Promise<boolean> {
    if (options.signal?.aborted) return false;
    const timeoutMs = Math.max(0, options.timeoutMs ?? 0);
    try {
      const exec = record(options.action.exec);
      if (exec !== undefined) {
        const command = Array.isArray(exec.command)
          ? exec.command.filter((entry): entry is string => typeof entry === "string")
          : [];
        if (command.length === 0) return false;
        const result = await this.cri.execSync({
          container_id: options.containerId,
          cmd: command,
          timeout: 0,
        }, {
          ...(timeoutMs > 0 ? { timeoutMs } : {}),
          ...(options.signal === undefined ? {} : { signal: options.signal }),
        });
        return result.exit_code === 0;
      }

      const httpGet = record(options.action.httpGet);
      if (httpGet !== undefined) {
        const url = probeUrl(httpGet, options.podIp, options.container);
        if (url === undefined) return false;
        const headers = requestHeaders(httpGet.httpHeaders);
        const response = await requestHttpGet(url, headers, timeoutMs, options.signal);
        if (response.status !== undefined) return true;
        const tlsAsHttp = response.error?.message.toLowerCase().includes("wrong version number") ||
          response.error?.message.toLowerCase().includes("http request");
        if (url.protocol !== "https:" || !tlsAsHttp) return false;
        const fallback = new URL(url);
        fallback.protocol = "http:";
        const fallbackHeaders = { ...headers };
        delete fallbackHeaders.authorization;
        const retried = await requestHttpGet(fallback, fallbackHeaders, timeoutMs, options.signal);
        return retried.status !== undefined;
      }

      const sleep = record(options.action.sleep);
      if (sleep !== undefined) {
        const seconds = typeof sleep.seconds === "number" ? sleep.seconds : Number.NaN;
        if (!Number.isSafeInteger(seconds) || seconds < 0 || !Number.isSafeInteger(seconds * 1_000)) return false;
        return await lifecycleSleep(seconds * 1_000, options.signal);
      }

      return false;
    } catch {
      return false;
    }
  }
}

function lifecycleSleep(durationMs: number, signal?: AbortSignal): Promise<boolean> {
  if (signal?.aborted) return Promise.resolve(false);
  if (durationMs === 0) return Promise.resolve(true);
  return new Promise((resolvePromise) => {
    let remainingMs = durationMs;
    let timer: NodeJS.Timeout | undefined;
    const finish = (result: boolean): void => {
      if (timer !== undefined) clearTimeout(timer);
      signal?.removeEventListener("abort", abort);
      resolvePromise(result);
    };
    const abort = (): void => finish(false);
    const step = (): void => {
      const delay = Math.min(remainingMs, 2_147_000_000);
      timer = setTimeout(() => {
        remainingMs -= delay;
        if (remainingMs <= 0) finish(true);
        else step();
      }, delay);
    };
    if (signal === undefined) step();
    else {
      signal.addEventListener("abort", abort, { once: true });
      step();
    }
  });
}
