import { createHash, createPrivateKey, X509Certificate } from "node:crypto";
import { readFileSync } from "node:fs";
import { Agent as HttpAgent, request as httpRequest, type IncomingMessage } from "node:http";
import { Agent as HttpsAgent, request as httpsRequest } from "node:https";
import { Readable } from "node:stream";
import { createSecureContext } from "node:tls";
import { parseCertificateAuthorityBundle } from "../auth/x509-trust.js";

export interface EtcdTlsFiles {
  caFile?: string;
  certificateFile?: string;
  keyFile?: string;
  reloadIntervalMs?: number;
}

interface TransportGeneration {
  fingerprint: string;
  http: HttpAgent;
  https: HttpsAgent;
  watches: AbortController;
  shutdown: AbortController;
  // Cancel callbacks for requests that read their whole response.
  requests: Set<(error: Error) => void>;
  active: number;
  retiring: boolean;
  drained: Array<() => void>;
}

interface EtcdRequestInit {
  method?: string;
  headers?: Record<string, string>;
  body?: string;
  signal?: AbortSignal;
  headersTimeoutMs?: number;
  connectTimeoutMs?: number;
}

interface EtcdUnaryRequestInit {
  headers: Record<string, string>;
  body: string;
  timeoutMs: number;
  connectTimeoutMs: number;
  signal?: AbortSignal;
}

export interface EtcdRequestFailure {
  // False when no connection was established, so etcd cannot have seen the request.
  sent: boolean;
  // An idle connection can close just as a request is written to it.
  reusedConnection: boolean;
}

const requestFailures = new WeakMap<object, EtcdRequestFailure>();

export function etcdRequestFailure(error: unknown): EtcdRequestFailure | undefined {
  return typeof error === "object" && error !== null ? requestFailures.get(error) : undefined;
}

function loadGeneration(files: EtcdTlsFiles = {}): TransportGeneration {
  const read = (path: string | undefined) => path === undefined ? undefined : readFileSync(path);
  const ca = read(files.caFile), cert = read(files.certificateFile), key = read(files.keyFile);
  if (ca) parseCertificateAuthorityBundle(ca, "etcd CA");
  if (cert && key) {
    const certificate = new X509Certificate(cert);
    if (!certificate.checkPrivateKey(createPrivateKey(key))) throw new Error("etcd client certificate and key do not match");
  }
  createSecureContext({ ca, cert, key });
  const hash = createHash("sha256");
  for (const value of [ca, cert, key]) {
    hash.update(String(value?.length ?? 0)).update(":");
    if (value) hash.update(value);
  }
  return {
    fingerprint: hash.digest("hex"), http: new HttpAgent({ keepAlive: true }),
    https: new HttpsAgent({ keepAlive: true, ca, cert, key }), watches: new AbortController(),
    shutdown: new AbortController(), requests: new Set(), active: 0, retiring: false, drained: [],
  };
}

function destroyGeneration(generation: TransportGeneration): void {
  generation.http.destroy();
  generation.https.destroy();
}

const redirectStatuses = new Set([301, 302, 303, 307, 308]);

function invalidStatus(status: number): boolean {
  return status < 200 || status > 599 || redirectStatuses.has(status);
}

function responseBody(response: IncomingMessage, signal: AbortSignal): ReadableStream<Uint8Array> {
  const stream = Readable.toWeb(response, {
    strategy: { highWaterMark: 64 * 1024, size: (chunk: Uint8Array) => chunk.byteLength },
  }) as ReadableStream<Uint8Array>;
  const reader = stream.getReader();
  let canceled = false;
  return new ReadableStream<Uint8Array>({
    async pull(controller) {
      try {
        const chunk = await reader.read();
        if (canceled) return;
        signal.throwIfAborted();
        if (!chunk.done) return controller.enqueue(chunk.value);
        controller.close();
      } catch (error) {
        if (canceled) return;
        controller.error(signal.aborted ? signal.reason : error);
      }
      reader.releaseLock();
    },
    cancel(reason) {
      // An outstanding pull resolves as done when the reader is canceled.
      canceled = true;
      const cleanup = reader.cancel(reason);
      reader.releaseLock();
      return cleanup;
    },
  }, { highWaterMark: 0 });
}

export class EtcdHttpTransport {
  private generation: TransportGeneration;
  private timer?: NodeJS.Timeout;
  private readonly retiring = new Set<TransportGeneration>();
  private lastError?: string;
  private closed = false;

  constructor(endpoints: string[], files?: EtcdTlsFiles) {
    const configured = files !== undefined && Boolean(files.caFile || files.certificateFile || files.keyFile);
    if (configured) {
      if (Boolean(files.certificateFile) !== Boolean(files.keyFile)) {
        throw new Error("etcd TLS requires both a client certificate and key");
      }
      if (endpoints.some((endpoint) => new URL(endpoint).protocol !== "https:")) {
        throw new Error("etcd TLS files require HTTPS endpoints");
      }
      const interval = files.reloadIntervalMs ?? 60_000;
      if (!Number.isSafeInteger(interval) || interval <= 0 || interval > 2_147_483_647) {
        throw new Error("etcd TLS reload interval must be a positive timer interval in milliseconds");
      }
      this.generation = loadGeneration(files);
      this.timer = setInterval(() => {
        try {
          const next = loadGeneration(files);
          const previous = this.generation;
          if (next.fingerprint === previous.fingerprint) {
            destroyGeneration(next);
          } else {
            this.generation = next;
            previous.retiring = true;
            this.retiring.add(previous);
            // Watches reconnect with the new credentials while ordinary requests drain.
            previous.watches.abort();
            this.finishRetirement(previous);
          }
          this.lastError = undefined;
        } catch (error) {
          const message = error instanceof Error ? error.message : String(error);
          if (message !== this.lastError) console.error("etcd TLS configuration could not be reloaded:", message);
          this.lastError = message;
        }
      }, interval);
      this.timer.unref();
    } else {
      this.generation = loadGeneration();
    }
  }

  private target(url: string): URL {
    if (this.closed) throw new Error("etcd HTTP transport is closed");
    const target = new URL(url);
    if (!["http:", "https:"].includes(target.protocol) || target.username || target.password) {
      throw new Error("etcd HTTP transport requires an HTTP or HTTPS URL without credentials");
    }
    return target;
  }

  private release(generation: TransportGeneration): void {
    generation.active -= 1;
    if (generation.active > 0) return;
    for (const drained of generation.drained.splice(0)) drained();
    this.finishRetirement(generation);
  }

  // Send a request and read its whole response. Every read and write uses this path,
  // so it avoids the cost of web streams and combined abort signals.
  async send(url: string, init: EtcdUnaryRequestInit): Promise<{ status: number; text: string }> {
    const target = this.target(url), secure = target.protocol === "https:";
    init.signal?.throwIfAborted();
    const generation = this.generation;
    return new Promise((resolve, reject) => {
      let connected = false, settled = false;
      let connectTimeout: NodeJS.Timeout | undefined;
      const settle = (): boolean => {
        if (settled) return false;
        settled = true;
        clearTimeout(timeout);
        clearTimeout(connectTimeout);
        init.signal?.removeEventListener("abort", onAbort);
        generation.requests.delete(fail);
        this.release(generation);
        return true;
      };
      const fail = (error: Error): void => {
        if (!settle()) return;
        requestFailures.set(error, { sent: connected, reusedConnection: request.reusedSocket });
        reject(error);
        request.destroy();
      };
      const onAbort = (): void => {
        const reason: unknown = init.signal?.reason;
        fail(reason instanceof Error ? reason : new Error("etcd request was canceled", { cause: reason }));
      };
      const request = (secure ? httpsRequest : httpRequest)(target, {
        method: "POST", headers: { ...init.headers, "content-length": Buffer.byteLength(init.body) },
        agent: secure ? generation.https : generation.http,
      }, (response) => {
        const chunks: Buffer[] = [];
        response.on("data", (chunk: Buffer) => { chunks.push(chunk); });
        response.on("error", fail);
        response.once("close", () => fail(new Error("etcd closed the connection before its response was complete")));
        response.once("end", () => {
          const status = response.statusCode ?? 0;
          if (invalidStatus(status)) fail(new Error("etcd HTTP transport received an invalid or redirect response"));
          else if (settle()) resolve({ status, text: Buffer.concat(chunks).toString("utf8") });
        });
      });
      generation.active += 1;
      generation.requests.add(fail);
      const timeout = setTimeout(() => fail(new Error("etcd request timed out")), init.timeoutMs);
      init.signal?.addEventListener("abort", onAbort, { once: true });
      request.on("error", fail);
      request.once("upgrade", (_response, socket) => {
        socket.destroy();
        fail(new Error("etcd HTTP transport does not support protocol upgrades"));
      });
      request.once("socket", (socket) => {
        connected = !socket.connecting;
        if (connected) return;
        connectTimeout = setTimeout(() => fail(new Error("etcd connection timed out")), init.connectTimeoutMs);
        socket.once(secure ? "secureConnect" : "connect", () => {
          connected = true;
          clearTimeout(connectTimeout);
        });
      });
      request.end(init.body);
    });
  }

  async fetch(url: string, init: EtcdRequestInit, watch = false): Promise<Response> {
    const target = this.target(url);
    const generation = this.generation;
    const signal = AbortSignal.any([
      generation.shutdown.signal, ...(watch ? [generation.watches.signal] : []), ...(init.signal ? [init.signal] : []),
    ]);
    signal.throwIfAborted();
    generation.active += 1;
    return new Promise<Response>((resolve, reject) => {
      let received = false;
      let finished = false;
      let connected = false;
      let headersTimeout: NodeJS.Timeout | undefined;
      let connectTimeout: NodeJS.Timeout | undefined;
      const finish = () => {
        if (finished) return;
        finished = true;
        if (headersTimeout) clearTimeout(headersTimeout);
        if (connectTimeout) clearTimeout(connectTimeout);
        this.release(generation);
      };
      const onResponse = (response: IncomingMessage) => {
        received = true;
        if (headersTimeout) clearTimeout(headersTimeout);
        response.once("end", finish);
        response.once("close", finish);
        response.on("error", finish);
        const status = response.statusCode ?? 0;
        if (invalidStatus(status)) {
          response.destroy();
          reject(new Error("etcd HTTP transport received an invalid or redirect response"));
          return;
        }
        try {
          const headers = new Headers();
          for (let i = 0; i < response.rawHeaders.length; i += 2) {
            headers.append(response.rawHeaders[i]!, response.rawHeaders[i + 1]!);
          }
          const noBody = init.method === "HEAD" || [204, 205, 304].includes(status);
          const body = noBody ? null : responseBody(response, signal);
          if (noBody) response.resume();
          resolve(new Response(body, { status, headers }));
        } catch (error) {
          response.destroy();
          reject(error);
        }
      };
      try {
        const request = target.protocol === "https:"
          ? httpsRequest(target, { method: init.method, headers: init.headers, signal, agent: generation.https }, onResponse)
          : httpRequest(target, { method: init.method, headers: init.headers, signal, agent: generation.http }, onResponse);
        request.once("socket", (socket) => {
          const onConnected = (): void => {
            connected = true;
            if (connectTimeout) clearTimeout(connectTimeout);
          };
          if (!socket.connecting) onConnected();
          else {
            socket.once(target.protocol === "https:" ? "secureConnect" : "connect", onConnected);
            if (init.connectTimeoutMs === undefined) return;
            connectTimeout = setTimeout(() => request.destroy(new Error("etcd connection timed out")), init.connectTimeoutMs);
            connectTimeout.unref();
          }
        });
        request.on("error", (error) => {
          if (!received) finish();
          requestFailures.set(error, { sent: connected, reusedConnection: request.reusedSocket });
          reject(error);
        });
        request.once("upgrade", (_response, socket) => {
          socket.destroy();
          finish();
          reject(new Error("etcd HTTP transport does not support protocol upgrades"));
        });
        if (init.headersTimeoutMs !== undefined) {
          headersTimeout = setTimeout(() => request.destroy(new Error("etcd response headers timed out")), init.headersTimeoutMs);
          headersTimeout.unref();
        }
        request.end(init.body);
      } catch (error) {
        finish();
        reject(error);
      }
    });
  }

  private finishRetirement(generation: TransportGeneration): void {
    if (!generation.retiring || generation.active !== 0) return;
    destroyGeneration(generation);
    this.retiring.delete(generation);
  }

  async close(): Promise<void> {
    this.closed = true;
    if (this.timer) clearInterval(this.timer);
    this.timer = undefined;
    const generations = new Set([this.generation, ...this.retiring]);
    await Promise.all([...generations].map(async (generation) => {
      generation.shutdown.abort();
      for (const cancel of generation.requests) cancel(new Error("etcd HTTP transport is closed"));
      generation.watches.abort();
      destroyGeneration(generation);
      if (generation.active > 0) await new Promise<void>((resolve) => generation.drained.push(resolve));
    }));
    this.retiring.clear();
  }
}
