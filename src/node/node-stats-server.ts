import { timingSafeEqual } from "node:crypto";
import { createServer, type IncomingMessage, type Server as HttpServer, type ServerResponse } from "node:http";
import { createServer as createSecureServer, type Server as HttpsServer } from "node:https";
import { isIP } from "node:net";
import type { Duplex } from "node:stream";
import { Readable } from "node:stream";
import { pipeline } from "node:stream/promises";
import { ApiError } from "../api/errors.js";
import { KubernetesApiError } from "./kubernetes-api-client.js";
import { record } from "../api/json.js";
import type { CsiVolumeStats } from "./pod-volume-manager.js";
import { PodStreamError, type PodStreamingRequest } from "./pod-runtime-reconciler.js";
import { proxyUpgradeRequest, writeUpgradeError } from "../server/upgrade-proxy.js";
import { isSpdyWebSocketTunnelRequest, proxySpdyWebSocketTunnel } from "../server/spdy-websocket-tunnel.js";
import { isRemoteCommandV5WebSocket, translateRemoteCommandWebSocket } from "../server/websocket-remotecommand-translator.js";
import { TlsFileReloader } from "../server/tls-file-reloader.js";
import { prometheusLabel, resourceMetrics } from "./resource-metrics.js";
import { serveSystemLogs } from "./system-log-server.js";
import { isAbsolute } from "node:path";

type JsonRecord = Record<string, unknown>;
interface SummarySample { observedAt: number; value: JsonRecord; resourceMetricsAvailable: boolean }
const summaryCacheDurationMs = 5_000;
type NodeStatsHttpServer = HttpServer | HttpsServer;

function writeNodeStreamError(socket: Duplex, code: number, message: string): void {
  const reason = code === 400 ? "BadRequest"
    : code === 401 ? "Unauthorized"
      : code === 403 ? "Forbidden"
        : code === 404 ? "NotFound"
          : code === 405 ? "MethodNotAllowed"
            : "InternalError";
  writeUpgradeError(socket, code, JSON.stringify({
    apiVersion: "v1",
    kind: "Status",
    metadata: {},
    status: "Failure",
    message,
    reason,
    code,
  }), "application/json; charset=utf-8");
}

export interface NodeStatsServerOptions {
  host?: string;
  port?: number;
  tlsCertificateFile?: string;
  tlsKeyFile?: string;
  tlsReloadIntervalMs?: number;
  bearerToken?: string;
  systemLogDirectory?: string;
  enableSystemLogHandler?: boolean;
  enableDebuggingHandlers?: boolean;
}

function isLoopbackAddress(host: string): boolean {
  const normalized = host.toLowerCase().replace(/^\[|\]$/g, "");
  if (normalized === "localhost" || normalized === "::1") return true;
  if (isIP(normalized) === 4) return normalized.startsWith("127.");
  return normalized.startsWith("::ffff:127.");
}

function jsonText(value: unknown): string {
  if (value === null || typeof value === "string" || typeof value === "boolean") return JSON.stringify(value);
  if (typeof value === "bigint") return value.toString();
  if (typeof value === "number") return Number.isFinite(value) ? JSON.stringify(value) : "null";
  if (Array.isArray(value)) return `[${value.map(jsonText).join(",")}]`;
  if (typeof value === "object") {
    const entries = Object.entries(value as JsonRecord).filter(([, entry]) => entry !== undefined);
    return `{${entries.map(([key, entry]) => `${JSON.stringify(key)}:${jsonText(entry)}`).join(",")}}`;
  }
  return "null";
}

function prometheusVolumeStats(stats: CsiVolumeStats[]): string {
  const metrics = [
    ["capacity_bytes", "Capacity in bytes of the volume", (item: CsiVolumeStats) => item.capacityBytes],
    ["available_bytes", "Number of available bytes in the volume", (item: CsiVolumeStats) => item.availableBytes],
    ["used_bytes", "Number of used bytes in the volume", (item: CsiVolumeStats) => item.usedBytes],
    ["inodes", "Maximum number of inodes in the volume", (item: CsiVolumeStats) => item.inodes],
    ["inodes_free", "Number of free inodes in the volume", (item: CsiVolumeStats) => item.inodesFree],
    ["inodes_used", "Number of used inodes in the volume", (item: CsiVolumeStats) => item.inodesUsed],
  ] as const;
  const byClaim = new Map<string, CsiVolumeStats>();
  for (const item of stats) {
    if (item.pvcRef === undefined) continue;
    const key = `${item.pvcRef.namespace}\0${item.pvcRef.name}`;
    if (!byClaim.has(key)) byClaim.set(key, item);
  }
  return metrics.flatMap(([suffix, help, getValue]) => {
    const name = `kubelet_volume_stats_${suffix}`;
    const lines = [`# HELP ${name} ${help}`, `# TYPE ${name} gauge`];
    for (const item of byClaim.values()) {
      const value = getValue(item);
      if (value === undefined || item.pvcRef === undefined) continue;
      const namespace = prometheusLabel(item.pvcRef.namespace);
      const claim = prometheusLabel(item.pvcRef.name);
      lines.push(`${name}{namespace="${namespace}",persistentvolumeclaim="${claim}"} ${value}`);
    }
    return lines;
  }).join("\n") + "\n";
}

export class NodeStatsServer {
  private readonly host: string;
  private readonly port: number;
  private readonly tlsCertificateFile?: string;
  private readonly tlsKeyFile?: string;
  private readonly tlsReloadIntervalMs: number;
  private tlsReloader?: TlsFileReloader;
  private readonly bearerToken?: Buffer;
  private readonly systemLogDirectory: string;
  private readonly enableSystemLogHandler: boolean;
  private readonly enableDebuggingHandlers: boolean;
  private summaryCache?: SummarySample;
  private summaryInFlight?: Promise<SummarySample>;
  private resourceSummaryCache?: SummarySample;
  private resourceSummaryInFlight?: Promise<SummarySample>;
  private summaryCacheExpiry?: NodeJS.Timeout;
  private summaryGeneration = 0;
  private readonly activeUpgradeSockets = new Set<Duplex>();
  private server?: NodeStatsHttpServer;

  constructor(
    options: NodeStatsServerOptions,
    private readonly summary: (resourceMetricsOnly?: boolean) => JsonRecord | Promise<JsonRecord>,
    private readonly volumeStats: () => CsiVolumeStats[],
    private readonly resolveStreamUrl?: (request: PodStreamingRequest) => Promise<string>,
    private readonly resolveContainerLogs?: (namespace: string, name: string, uid: string | undefined, container: string,
      query: URLSearchParams, signal: AbortSignal) => Promise<AsyncGenerator<Buffer>>,
    private readonly podList?: (running: boolean) => unknown[] | Promise<unknown[]>,
    private readonly resourceMetricsAvailable: () => boolean = () => true,
  ) {
    this.host = options.host ?? "127.0.0.1";
    this.port = options.port ?? 10_250;
    this.tlsCertificateFile = options.tlsCertificateFile;
    this.tlsKeyFile = options.tlsKeyFile;
    this.tlsReloadIntervalMs = options.tlsReloadIntervalMs ?? 60_000;
    this.systemLogDirectory = options.systemLogDirectory ?? "/var/log";
    this.enableSystemLogHandler = options.enableSystemLogHandler ?? true;
    this.enableDebuggingHandlers = options.enableDebuggingHandlers ?? true;
    if (!isAbsolute(this.systemLogDirectory)) throw new Error("node system log directory must be absolute");
    if (!Number.isSafeInteger(this.port) || this.port < 1 || this.port > 65_535) {
      throw new Error("node stats server port must be an integer from 1 to 65535");
    }
    if ((this.tlsCertificateFile === undefined) !== (this.tlsKeyFile === undefined)) {
      throw new Error("node stats server TLS certificate and key must be configured together");
    }
    if (options.bearerToken !== undefined) {
      if (options.bearerToken.trim() === "") throw new Error("node stats bearer token must not be empty");
      this.bearerToken = Buffer.from(options.bearerToken);
    }
    if (!isLoopbackAddress(this.host) && (this.tlsCertificateFile === undefined || this.bearerToken === undefined)) {
      throw new Error("node stats server requires TLS and a bearer token when binding outside loopback");
    }
  }

  async listen(): Promise<void> {
    if (this.server !== undefined) throw new Error("node stats server is already running");
    const handler = (request: IncomingMessage, response: ServerResponse): void => {
      void this.handle(request, response).catch((error: unknown) => {
        console.error("node stats request boundary failed", error);
        if (!response.headersSent && !response.destroyed) response.writeHead(500).end();
        else if (!response.writableEnded && !response.destroyed) response.destroy();
      });
    };
    if (this.tlsCertificateFile !== undefined && this.tlsKeyFile !== undefined) {
      const reloader = new TlsFileReloader({
        certificate: this.tlsCertificateFile, key: this.tlsKeyFile,
      }, this.tlsReloadIntervalMs);
      const secureServer = createSecureServer(reloader.current.options, handler);
      this.server = secureServer;
      this.tlsReloader = reloader;
      reloader.start((configuration) => secureServer.setSecureContext(configuration.options));
    } else {
      this.server = createServer(handler);
    }
    this.server.on("upgrade", (request, socket, head) => {
      void this.handleUpgrade(request, socket, head).catch((error: unknown) => {
        console.error("node stats streaming boundary failed", error);
        if (!socket.destroyed) writeNodeStreamError(socket, 500, "node stats server could not process the request");
      });
    });
    await new Promise<void>((resolve, reject) => {
      const server = this.server;
      if (server === undefined) {
        reject(new Error("node stats server failed to initialize"));
        return;
      }
      server.once("error", reject);
      server.listen(this.port, this.host, () => {
        server.removeListener("error", reject);
        // Accepting fails while the process has no free descriptors.
        server.on("error", (error) => console.error("node stats server failed to accept a connection", error));
        resolve();
      });
    }).catch((error: unknown) => {
      this.tlsReloader?.stop();
      this.server = undefined;
      throw error;
    });
  }

  close(): void {
    this.summaryGeneration++;
    this.summaryInFlight = undefined;
    this.resourceSummaryInFlight = undefined;
    this.clearSummaryCache();
    this.tlsReloader?.stop();
    const server = this.server;
    this.server = undefined;
    if (server === undefined) return;
    for (const socket of this.activeUpgradeSockets) socket.destroy();
    this.activeUpgradeSockets.clear();
    server.closeAllConnections();
    server.close();
  }

  private authorized(request: IncomingMessage, requireBearerToken = false): boolean {
    if (this.bearerToken === undefined) return !requireBearerToken;
    const header = request.headers.authorization;
    if (typeof header !== "string" || !header.startsWith("Bearer ")) return false;
    const candidate = Buffer.from(header.slice("Bearer ".length));
    return candidate.length === this.bearerToken.length && timingSafeEqual(candidate, this.bearerToken);
  }

  private async handleUpgrade(
    request: IncomingMessage,
    socket: Duplex,
    head: Buffer,
  ): Promise<void> {
    // Node removes its own error listener before this event. A reset must not end the process.
    socket.on("error", () => socket.destroy());
    this.activeUpgradeSockets.add(socket);
    socket.once("close", () => this.activeUpgradeSockets.delete(socket));
    if (!this.authorized(request, true)) {
      writeNodeStreamError(socket, 401, "node streaming request is unauthorized");
      return;
    }
    if (!this.enableDebuggingHandlers) {
      writeNodeStreamError(socket, 405, "Debug endpoints are disabled.");
      return;
    }
    let url: URL;
    try {
      url = new URL(request.url ?? "/", "http://localhost");
    } catch {
      writeNodeStreamError(socket, 400, "streaming request URL is invalid");
      return;
    }
    const segments = url.pathname.split("/").filter((segment) => segment !== "");
    let operation: PodStreamingRequest["operation"] | undefined;
    if ((segments[0] === "exec" || segments[0] === "attach") && segments.length === 5) {
      operation = segments[0];
    } else if (segments[0] === "portForward" && segments.length === 4) {
      operation = "portforward";
    }
    if (operation === undefined || this.resolveStreamUrl === undefined) {
      writeNodeStreamError(socket, 404, "node streaming endpoint was not found");
      return;
    }
    if (request.method !== "GET" && request.method !== "POST") {
      writeNodeStreamError(socket, 405, "streaming endpoints accept GET and POST");
      return;
    }
    let namespace: string;
    let podName: string;
    let podUid: string;
    let containerName: string | undefined;
    try {
      namespace = decodeURIComponent(segments[1] ?? "");
      podName = decodeURIComponent(segments[2] ?? "");
      podUid = decodeURIComponent(segments[3] ?? "");
      containerName = operation === "portforward" ? undefined : decodeURIComponent(segments[4] ?? "");
    } catch {
      writeNodeStreamError(socket, 400, "streaming path contains invalid encoding");
      return;
    }
    if (namespace === "" || podName === "" || podUid === "" || (operation !== "portforward" && containerName === "")) {
      writeNodeStreamError(socket, 400, "streaming path is incomplete");
      return;
    }
    const controller = new AbortController();
    const abort = (): void => controller.abort();
    socket.once("close", abort);
    try {
      const targetUrl = await this.resolveStreamUrl({
        operation,
        namespace,
        podName,
        podUid,
        ...(containerName === undefined ? {} : { containerName }),
        query: url.searchParams,
        signal: controller.signal,
      });
      if (controller.signal.aborted) return;
      const target = new URL(targetUrl);
      if (operation === "portforward" && isSpdyWebSocketTunnelRequest(request)) {
        await proxySpdyWebSocketTunnel(request, socket, head, target);
        return;
      }
      if ((operation === "exec" || operation === "attach") && isRemoteCommandV5WebSocket(request)) {
        await translateRemoteCommandWebSocket(request, socket, head, target);
        return;
      }
      const session = await proxyUpgradeRequest(request, socket, head, target);
      await session.closed;
    } catch (error) {
      if (socket.destroyed) return;
      const statusCode = error instanceof PodStreamError ? error.statusCode : 502;
      const message = error instanceof Error ? error.message : "node streaming request failed";
      writeNodeStreamError(socket, statusCode, message);
    } finally {
      socket.removeListener("close", abort);
    }
  }

  private clearSummaryCache(): void {
    if (this.summaryCacheExpiry !== undefined) clearTimeout(this.summaryCacheExpiry);
    this.summaryCacheExpiry = undefined;
    this.summaryCache = undefined;
    this.resourceSummaryCache = undefined;
  }

  private async currentSummary(resourceMetricsOnly = false): Promise<SummarySample> {
    const generation = this.summaryGeneration;
    if (this.summaryCache !== undefined) {
      if (Date.now() - this.summaryCache.observedAt < summaryCacheDurationMs) return this.summaryCache;
      this.clearSummaryCache();
    }
    if (this.summaryInFlight !== undefined) return this.summaryInFlight;
    if (resourceMetricsOnly) {
      if (this.resourceSummaryCache !== undefined) {
        if (Date.now() - this.resourceSummaryCache.observedAt < summaryCacheDurationMs) return this.resourceSummaryCache;
        this.clearSummaryCache();
      }
      if (this.resourceSummaryInFlight !== undefined) return this.resourceSummaryInFlight;
    } else if (this.resourceSummaryInFlight !== undefined) {
      // Finish the smaller sample before starting a full one.
      try { await this.resourceSummaryInFlight; } catch {}
      if (generation !== this.summaryGeneration) throw new Error("node stats server closed");
      return this.currentSummary();
    }
    const request = Promise.resolve().then(() => this.summary(resourceMetricsOnly)).then((value) => {
      const sample = { observedAt: Date.now(), value, resourceMetricsAvailable: this.resourceMetricsAvailable() };
      if (generation === this.summaryGeneration) {
        this.clearSummaryCache();
        if (resourceMetricsOnly) this.resourceSummaryCache = sample;
        else this.summaryCache = sample;
        this.summaryCacheExpiry = setTimeout(() => this.clearSummaryCache(), summaryCacheDurationMs);
        this.summaryCacheExpiry.unref();
      }
      return sample;
    }).finally(() => {
      if (generation === this.summaryGeneration) {
        if (resourceMetricsOnly) this.resourceSummaryInFlight = undefined;
        else this.summaryInFlight = undefined;
      }
    });
    if (resourceMetricsOnly) this.resourceSummaryInFlight = request;
    else this.summaryInFlight = request;
    return request;
  }

  private async handle(request: IncomingMessage, response: ServerResponse): Promise<void> {
    response.setHeader("cache-control", "no-store");
    if (!this.authorized(request)) {
      response.setHeader("www-authenticate", "Bearer");
      response.writeHead(401).end();
      return;
    }
    let url: URL;
    try {
      url = new URL(request.url ?? "/", "http://localhost");
    } catch {
      response.writeHead(400).end();
      return;
    }
    const systemLogs = url.pathname === "/logs" || url.pathname.startsWith("/logs/");
    const debugEndpoint = systemLogs || url.pathname.startsWith("/containerLogs/") || url.pathname.startsWith("/runningpods");
    if (debugEndpoint && !this.enableDebuggingHandlers) {
      response.writeHead(405, { "content-type": "text/plain; charset=utf-8" }).end("Debug endpoints are disabled.\n");
      return;
    }
    if (systemLogs) {
      if (!this.authorized(request, true)) { response.writeHead(401).end(); return; }
      if (!this.enableSystemLogHandler) {
        response.writeHead(405, { "content-type": "text/plain; charset=utf-8" }).end("logs endpoint is disabled.\n");
        return;
      }
      if (request.method !== "GET") { response.writeHead(405, { allow: "GET" }).end(); return; }
      await serveSystemLogs(request, response, url, this.systemLogDirectory);
      return;
    }
    if (request.method !== "GET" && !(request.method === "POST" && url.pathname === "/stats/summary")) {
      response.setHeader("allow", url.pathname === "/stats/summary" ? "GET, POST" : "GET");
      response.writeHead(405).end();
      return;
    }
    if (url.pathname.startsWith("/containerLogs/")) {
      if (!this.authorized(request, true)) {
        response.writeHead(401).end();
        return;
      }
      const parts = url.pathname.split("/");
      if (parts.length !== 5 || this.resolveContainerLogs === undefined) {
        response.writeHead(404).end();
        return;
      }
      const controller = new AbortController();
      const abort = (): void => controller.abort();
      response.once("close", abort);
      try {
        const [namespace, name, container] = parts.slice(2).map(decodeURIComponent);
        const uid = url.searchParams.get("uid") ?? undefined;
        if (!namespace || !name || !container) throw new PodStreamError(400, "Pod log identity is required");
        const logs = await this.resolveContainerLogs(namespace, name, uid, container, url.searchParams, controller.signal);
        response.writeHead(200, { "content-type": "text/plain; charset=utf-8" });
        await pipeline(Readable.from(logs), response, { signal: controller.signal });
      } catch (error) {
        if (controller.signal.aborted) return;
        const code = error instanceof PodStreamError || error instanceof KubernetesApiError ? error.statusCode
          : error instanceof ApiError ? error.code : 400;
        if (!response.headersSent) response.writeHead(code, { "content-type": "text/plain; charset=utf-8" })
          .end(error instanceof Error ? error.message : "unable to read Pod logs");
        else response.destroy();
      } finally { response.removeListener("close", abort); }
      return;
    }
    if (url.pathname === "/healthz") {
      response.writeHead(200, { "content-type": "text/plain; charset=utf-8" }).end("ok\n");
      return;
    }
    try {
      if (url.pathname === "/pods" || url.pathname === "/runningpods" || url.pathname === "/runningpods/") {
        if (!this.authorized(request, true)) {
          response.writeHead(401).end();
          return;
        }
        if (this.podList === undefined) {
          response.writeHead(404).end();
          return;
        }
        const items = await this.podList(url.pathname.startsWith("/runningpods"));
        response.writeHead(200, { "content-type": "application/json; charset=utf-8" })
          .end(jsonText({ apiVersion: "v1", kind: "PodList", metadata: {}, items }));
        return;
      }
      if (url.pathname === "/stats/summary") {
        const onlyCpuAndMemory = url.searchParams.get("only_cpu_and_memory") === "true";
        const { value: summary } = await this.currentSummary(onlyCpuAndMemory);
        if (onlyCpuAndMemory) {
          const source = summary as JsonRecord;
          const node = record(source.node) ?? {};
          const pods = Array.isArray(source.pods) ? source.pods : [];
          const cpuAndMemory = {
            node: {
              ...(node.nodeName === undefined ? {} : { nodeName: node.nodeName }),
              ...(node.startTime === undefined ? {} : { startTime: node.startTime }),
              ...(node.cpu === undefined ? {} : { cpu: node.cpu }),
              ...(node.memory === undefined ? {} : { memory: node.memory }),
            },
            pods: pods.map((pod) => {
              const entry = pod as JsonRecord;
              const containers = Array.isArray(entry.containers) ? entry.containers : [];
              return {
                podRef: entry.podRef,
                startTime: entry.startTime,
                ...(entry.cpu === undefined ? {} : { cpu: entry.cpu }),
                ...(entry.memory === undefined ? {} : { memory: entry.memory }),
                containers: containers.map((container) => {
                  const stats = container as JsonRecord;
                  return {
                    name: stats.name,
                    startTime: stats.startTime,
                    ...(stats.cpu === undefined ? {} : { cpu: stats.cpu }),
                    ...(stats.memory === undefined ? {} : { memory: stats.memory }),
                  };
                }),
              };
            }),
          };
          response.writeHead(200, { "content-type": "application/json; charset=utf-8" }).end(jsonText(cpuAndMemory));
          return;
        }
        response.writeHead(200, { "content-type": "application/json; charset=utf-8" }).end(jsonText(summary));
        return;
      }
      if (url.pathname === "/metrics") {
        response.writeHead(200, { "content-type": "text/plain; version=0.0.4; charset=utf-8" })
          .end(prometheusVolumeStats(this.volumeStats()));
        return;
      }
      if (url.pathname === "/metrics/resource") {
        let metrics: string;
        try {
          const sample = await this.currentSummary(true);
          metrics = resourceMetrics(sample.value, !sample.resourceMetricsAvailable);
        } catch (error) {
          console.error("node resource metrics collection failed", error);
          metrics = resourceMetrics(undefined, true);
        }
        response.writeHead(200, { "content-type": "text/plain; version=0.0.4; charset=utf-8" }).end(metrics);
        return;
      }
      response.writeHead(404).end();
    } catch (error) {
      console.error("node stats request failed", error);
      response.writeHead(500).end();
    }
  }
}
