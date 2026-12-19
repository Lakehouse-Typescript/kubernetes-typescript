import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { createSecureContext, type SecureContextOptions } from "node:tls";
import { parseCertificateAuthorityBundle, type CertificateAuthorityBundle } from "../auth/x509-trust.js";

export interface TlsFiles {
  certificate: string;
  key: string;
  clientCa?: string;
  requestHeaderCa?: string;
}

export interface TlsConfiguration {
  certificate: Buffer;
  key: Buffer;
  options: SecureContextOptions;
  clientCa?: CertificateAuthorityBundle;
  requestHeaderCa?: CertificateAuthorityBundle;
  fingerprint: string;
}

function readConfiguration(files: TlsFiles): TlsConfiguration {
  const cert = readFileSync(files.certificate);
  const key = readFileSync(files.key);
  const clientPem = files.clientCa === undefined ? undefined : readFileSync(files.clientCa);
  const requestHeaderPem = files.requestHeaderCa === undefined ? undefined : readFileSync(files.requestHeaderCa);
  const clientCa = clientPem === undefined ? undefined : parseCertificateAuthorityBundle(clientPem, "client CA");
  const requestHeaderCa = requestHeaderPem === undefined ? undefined : parseCertificateAuthorityBundle(requestHeaderPem, "request-header client CA");
  const ca = [clientPem, requestHeaderPem].flatMap((value) => value === undefined ? [] : [value]);
  const options: SecureContextOptions = { cert, key, ...(ca.length === 0 ? {} : { ca }) };
  // Validate the complete pair before publishing any part of the new configuration.
  createSecureContext(options);
  const hash = createHash("sha256");
  for (const value of [cert, key, clientPem, requestHeaderPem]) {
    hash.update(String(value?.length ?? 0)).update(":");
    if (value !== undefined) hash.update(value);
  }
  return { certificate: cert, key, options, clientCa, requestHeaderCa, fingerprint: hash.digest("hex") };
}

export class TlsFileReloader {
  private configuration: TlsConfiguration;
  private timer?: NodeJS.Timeout;
  private lastError?: string;

  constructor(private readonly files: TlsFiles, private readonly intervalMs = 60_000) {
    if (!Number.isSafeInteger(intervalMs) || intervalMs <= 0 || intervalMs > 2_147_483_647) {
      throw new Error("TLS reload interval must be a positive timer interval in milliseconds");
    }
    this.configuration = readConfiguration(files);
  }

  get current(): TlsConfiguration {
    return this.configuration;
  }

  reload(apply: (configuration: TlsConfiguration) => void): boolean {
    const next = readConfiguration(this.files);
    if (next.fingerprint === this.configuration.fingerprint) return false;
    apply(next);
    this.configuration = next;
    return true;
  }

  start(apply: (configuration: TlsConfiguration) => void): void {
    if (this.timer !== undefined) throw new Error("TLS reload is already running");
    this.timer = setInterval(() => {
      try {
        this.reload(apply);
        this.lastError = undefined;
      } catch (error) {
        const message = String(error);
        if (message !== this.lastError) console.error("API TLS configuration could not be reloaded", error);
        this.lastError = message;
      }
    }, this.intervalMs);
    this.timer.unref();
  }

  stop(): void {
    if (this.timer !== undefined) clearInterval(this.timer);
    this.timer = undefined;
  }
}
