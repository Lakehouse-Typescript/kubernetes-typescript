import "reflect-metadata";
import {
  BasicConstraintsExtension, ExtendedKeyUsage, ExtendedKeyUsageExtension, KeyUsageFlags, KeyUsagesExtension,
  SubjectAlternativeNameExtension, X509CertificateGenerator, type JsonGeneralNames,
} from "@peculiar/x509";
import { createPrivateKey } from "node:crypto";
import type { IncomingMessage, ServerResponse } from "node:http";
import { createServer, type Server } from "node:https";
import { isIP } from "node:net";
import { ApiError } from "../api/errors.js";
import { TlsFileReloader, type TlsFiles } from "./tls-file-reloader.js";

export interface ComponentHealthOptions {
  name: string;
  host: string;
  port: number;
  tls?: TlsFiles;
  tlsReloadIntervalMs?: number;
  authorize: (request: IncomingMessage, path: string) => Promise<void>;
  election: () => { healthError(): string | undefined; metrics(): string } | undefined;
  additionalMetrics?: () => string;
  shuttingDown: () => boolean;
}

async function selfSignedCredentials(name: string, host: string): Promise<{ cert: string; key: string }> {
  const keys = await crypto.subtle.generateKey({ name: "ECDSA", namedCurve: "P-256" }, true, ["sign", "verify"]);
  const names: JsonGeneralNames = [
    { type: "dns", value: "localhost" },
    { type: "ip", value: "127.0.0.1" },
    { type: "ip", value: "::1" },
  ];
  if (!["localhost", "127.0.0.1", "::1", "0.0.0.0", "::"].includes(host)) {
    names.push({ type: isIP(host) ? "ip" : "dns", value: host });
  }
  const now = Date.now();
  const certificate = await X509CertificateGenerator.createSelfSigned({
    name: "CN=" + name,
    keys,
    signingAlgorithm: { name: "ECDSA", hash: "SHA-256" } as EcdsaParams,
    notBefore: new Date(now - 300_000),
    notAfter: new Date(now + 365 * 24 * 60 * 60 * 1_000),
    extensions: [
      new BasicConstraintsExtension(false, undefined, true),
      new KeyUsagesExtension(KeyUsageFlags.digitalSignature, true),
      new ExtendedKeyUsageExtension([ExtendedKeyUsage.serverAuth]),
      new SubjectAlternativeNameExtension(names),
    ],
  });
  const privateKey = await crypto.subtle.exportKey("pkcs8", keys.privateKey);
  return {
    cert: certificate.toString("pem"),
    key: createPrivateKey({ key: Buffer.from(privateKey), format: "der", type: "pkcs8" })
      .export({ format: "pem", type: "pkcs8" }).toString(),
  };
}

export class ComponentHealthServer {
  private server?: Server;
  private tls?: TlsFileReloader;

  constructor(private readonly options: ComponentHealthOptions) {
    if (!Number.isSafeInteger(options.port) || options.port < 0 || options.port > 65_535 || options.host.trim() === "") {
      throw new Error("component health listener requires a host and a port from 0 to 65535");
    }
  }

  async start(): Promise<void> {
    if (this.options.port === 0) return;
    if (this.server !== undefined) throw new Error("component health listener is already running");
    this.tls = this.options.tls === undefined ? undefined :
      new TlsFileReloader(this.options.tls, this.options.tlsReloadIntervalMs);
    const current = this.tls?.current;
    const credentials = current?.options ?? await selfSignedCredentials(this.options.name, this.options.host);
    const server = createServer({
      ...credentials,
      ...(current?.clientCa === undefined && current?.requestHeaderCa === undefined
        ? {} : { requestCert: true, rejectUnauthorized: false }),
    }, (request, response) => {
      void this.handle(request, response).catch((error: unknown) => {
        if (response.headersSent) {
          response.destroy();
          return;
        }
        response.statusCode = error instanceof ApiError ? error.code : 500;
        response.setHeader("content-type", "text/plain; charset=utf-8");
        response.end(error instanceof ApiError ? error.message + "\n" : "internal error\n");
      });
    });
    await new Promise<void>((resolve, reject) => {
      server.once("error", reject);
      server.listen(this.options.port, this.options.host, () => {
        server.removeListener("error", reject);
        server.on("error", (error) => console.error("Component health listener failed to accept a connection", error));
        resolve();
      });
    });
    this.server = server;
    this.tls?.start((configuration) => server.setSecureContext(configuration.options));
  }

  async close(): Promise<void> {
    this.tls?.stop();
    const server = this.server;
    this.server = undefined;
    if (server === undefined) return;
    await new Promise<void>((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
  }

  private async handle(request: IncomingMessage, response: ServerResponse): Promise<void> {
    const url = new URL(request.url ?? "/", "https://localhost");
    const parts = url.pathname.split("/").filter(Boolean);
    const root = parts[0];
    const health = root !== undefined && ["healthz", "livez", "readyz"].includes(root) && parts.length <= 2;
    const metrics = root === "metrics" && parts.length === 1;
    if (!health && !metrics) {
      response.writeHead(404).end();
      return;
    }
    if (request.method !== "GET" && request.method !== "HEAD") {
      response.writeHead(405, { allow: "GET, HEAD" }).end();
      return;
    }
    await this.options.authorize(request, "/" + root);
    response.setHeader("content-type", metrics ? "text/plain; version=0.0.4; charset=utf-8" : "text/plain; charset=utf-8");
    if (metrics) {
      response.end(request.method === "HEAD" ? undefined :
        (this.options.election()?.metrics() ?? "") + (this.options.additionalMetrics?.() ?? ""));
      return;
    }
    const checks = new Map<string, string | undefined>([["ping", undefined]]);
    if (root !== "livez") {
      const election = this.options.election();
      if (election !== undefined) checks.set("leaderElection", election.healthError());
    }
    if (root === "readyz") checks.set("shutdown", this.options.shuttingDown() ? "component is shutting down" : undefined);
    const checkName = parts[1];
    if (checkName !== undefined && !checks.has(checkName)) {
      response.writeHead(404).end();
      return;
    }
    const excluded = new Set(url.searchParams.getAll("exclude"));
    const selected = [...checks].filter(([name]) => checkName !== undefined ? name === checkName : !excluded.has(name));
    const failed = selected.some(([, error]) => error !== undefined);
    response.statusCode = failed ? 500 : 200;
    const verbose = url.searchParams.has("verbose");
    const body = checkName !== undefined
      ? selected[0]?.[1] ?? "ok"
      : verbose || failed
        ? selected.map(([name, error]) => error === undefined ? "[+] " + name + " ok" : "[-] " + name + " failed: " + error).join("\n")
        : "ok";
    response.end(request.method === "HEAD" ? undefined : body + "\n");
  }
}
