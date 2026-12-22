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
    shutdown: new AbortController(), active: 0, retiring: false, drained: [],
  };
}

function destroyGeneration(generation: TransportGeneration): void {
  generation.http.destroy();
  generation.https.destroy();
}

function responseBody(response: IncomingMessage, signal: AbortSignal): ReadableStream<Uint8Array> {
  const stream = Readable.toWeb(response, {
    strategy: { highWaterMark: 64 * 1024, size: (chunk: Uint8Array) => chunk.byteLength },
  }) as ReadableStream<Uint8Array>;
  const reader = stream.getReader();
  return new ReadableStream<Uint8Array>({
    async pull(controller) {
      try {
        const chunk = await reader.read();
        if (chunk.done) controller.close();
        else controller.enqueue(chunk.value);
      } catch (error) {
        controller.error(signal.aborted ? signal.reason : error);
      }
    },
    cancel(reason) { return reader.cancel(reason); },
  });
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

  async fetch(url: string, init: EtcdRequestInit, watch = false): Promise<Response> {
    if (this.closed) throw new Error("etcd HTTP transport is closed");
    const target = new URL(url);
    if (!["http:", "https:"].includes(target.protocol) || target.username || target.password) {
      throw new Error("etcd HTTP transport requires an HTTP or HTTPS URL without credentials");
    }
    const generation = this.generation;
    const signal = AbortSignal.any([
      generation.shutdown.signal, ...(watch ? [generation.watches.signal] : []), ...(init.signal ? [init.signal] : []),
    ]);
    signal.throwIfAborted();
    generation.active += 1;
    return new Promise<Response>((resolve, reject) => {
      let received = false;
      let finished = false;
      let headersTimeout: NodeJS.Timeout | undefined;
      const finish = () => {
        if (finished) return;
        finished = true;
        if (headersTimeout) clearTimeout(headersTimeout);
        generation.active -= 1;
        if (generation.active === 0) {
          for (const drained of generation.drained.splice(0)) drained();
          this.finishRetirement(generation);
        }
      };
      const onResponse = (response: IncomingMessage) => {
        received = true;
        if (headersTimeout) clearTimeout(headersTimeout);
        response.once("end", finish);
        response.once("close", finish);
        response.once("error", finish);
        const status = response.statusCode ?? 0;
        if (status < 200 || status > 599 || [301, 302, 303, 307, 308].includes(status)) {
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
        request.once("error", (error) => {
          if (!received) finish();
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
      generation.watches.abort();
      destroyGeneration(generation);
      if (generation.active > 0) await new Promise<void>((resolve) => generation.drained.push(resolve));
    }));
    this.retiring.clear();
  }
}
