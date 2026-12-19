import { createHash, createPrivateKey, X509Certificate } from "node:crypto";
import { readFileSync } from "node:fs";
import { createSecureContext } from "node:tls";
import { Agent } from "undici";
import { parseCertificateAuthorityBundle } from "../auth/x509-trust.js";

export interface EtcdTlsFiles {
  caFile?: string;
  certificateFile?: string;
  keyFile?: string;
  reloadIntervalMs?: number;
}

interface TransportGeneration {
  fingerprint: string;
  agent: Agent;
  watches: AbortController;
}

function loadGeneration(files: EtcdTlsFiles): TransportGeneration {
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
  return { fingerprint: hash.digest("hex"), agent: new Agent({ bodyTimeout: 0, connect: { ca, cert, key } }), watches: new AbortController() };
}

export class EtcdHttpTransport {
  // Watch streams can stay idle until the next event or cancellation.
  private readonly streamingAgent = new Agent({ bodyTimeout: 0 });
  private generation?: TransportGeneration;
  private timer?: NodeJS.Timeout;
  private readonly retiring = new Set<Agent>();
  private lastError?: string;
  private closed = false;

  constructor(endpoints: string[], files?: EtcdTlsFiles) {
    if (files === undefined || (!files.caFile && !files.certificateFile && !files.keyFile)) return;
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
        const previous = this.generation!;
        if (next.fingerprint === previous.fingerprint) {
          void next.agent.close();
        } else {
          this.generation = next;
          // Watches reconnect with the new credentials while ordinary requests drain.
          previous.watches.abort();
          this.retiring.add(previous.agent);
          void previous.agent.close().finally(() => this.retiring.delete(previous.agent)).catch(() => undefined);
        }
        this.lastError = undefined;
      } catch (error) {
        const message = error instanceof Error ? error.message : String(error);
        if (message !== this.lastError) console.error("etcd TLS configuration could not be reloaded:", message);
        this.lastError = message;
      }
    }, interval);
    this.timer.unref();
  }

  fetch(url: string, init: RequestInit, watch = false): Promise<Response> {
    if (this.closed) return Promise.reject(new Error("etcd HTTP transport is closed"));
    const generation = this.generation;
    if (!generation) {
      const options: RequestInit & { dispatcher?: Agent } = {
        ...init, redirect: "error", ...(watch ? { dispatcher: this.streamingAgent } : {}),
      };
      return fetch(url, options);
    }
    const signal = watch
      ? AbortSignal.any([generation.watches.signal, ...(init.signal ? [init.signal] : [])])
      : init.signal;
    const options: RequestInit & { dispatcher: Agent } = { ...init, signal, redirect: "error", dispatcher: generation.agent };
    return fetch(url, options);
  }

  async close(): Promise<void> {
    this.closed = true;
    if (this.timer) clearInterval(this.timer);
    this.timer = undefined;
    this.generation?.watches.abort();
    const agents = [this.streamingAgent, ...this.retiring, ...(this.generation ? [this.generation.agent] : [])];
    await Promise.allSettled(agents.map((agent) => agent.destroy()));
    this.retiring.clear();
    this.generation = undefined;
  }
}
