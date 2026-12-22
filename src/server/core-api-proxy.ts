import { lookup } from "node:dns/promises";
import { request as requestHttp, type IncomingMessage, type ServerResponse } from "node:http";
import { request as requestHttps } from "node:https";
import { BlockList, isIP } from "node:net";
import { pipeline } from "node:stream/promises";
import { ApiError, notFound } from "../api/errors.js";
import type { ResourceRegistry } from "../api/resources.js";
import { isRecord } from "../api/types.js";
import type { ObjectStore } from "../storage/object-store.js";
import { proxyHTMLTransforms, rewriteProxyURL, type ProxyRewriteContext } from "./core-proxy-rewrite.js";
import type { ParsedRoute } from "./request-route.js";

const blocked = new BlockList();
for (const [address, prefix, family] of [
  ["0.0.0.0", 8, "ipv4"], ["127.0.0.0", 8, "ipv4"], ["169.254.0.0", 16, "ipv4"],
  ["224.0.0.0", 4, "ipv4"], ["255.255.255.255", 32, "ipv4"],
  ["::", 128, "ipv6"], ["::1", 128, "ipv6"], ["fe80::", 10, "ipv6"], ["ff00::", 8, "ipv6"],
] as const) blocked.addSubnet(address, prefix, family);

export function proxyableAddress(address: string): boolean {
  const family = isIP(address);
  return family !== 0 && !blocked.check(address, family === 4 ? "ipv4" : "ipv6");
}

export function splitProxyName(value: string): { scheme: string; name: string; port: string } {
  const parts = value.split(":");
  const [scheme, name, port] = parts.length === 3 ? parts as [string, string, string]
    : parts.length === 2 ? ["", parts[0]!, parts[1]!] : ["", parts[0]!, ""];
  if (parts.length > 3 || !name || !["", "http", "https"].includes(scheme)) {
    throw new ApiError("BadRequest", "invalid proxy resource name");
  }
  return { scheme, name, port };
}

function portNumber(value: string): number {
  if (!/^\d+$/.test(value)) throw new ApiError("BadRequest", "proxy port must be numeric");
  const port = Number(value);
  if (!Number.isSafeInteger(port) || port < 1 || port > 65535) throw new ApiError("BadRequest", "invalid proxy port");
  return port;
}

export interface CoreProxyTarget {
  url: URL;
  hostHeader: string;
  servername?: string;
  ca?: Buffer;
  authorization?: string;
  skipTLSVerification?: boolean;
}

type NodeAddressLookup = (host: string) => Promise<string[]>;

function targetURL(scheme: string, address: string, port: number | undefined, route: ParsedRoute, source: URL): URL {
  const host = isIP(address) === 6 ? "[" + address + "]" : address;
  const target = new URL((scheme || "http") + "://" + host + (port === undefined ? "" : ":" + port));
  const path = (route.proxyPath ?? []).map(encodeURIComponent).join("/");
  target.pathname = "/" + path + (path && source.pathname.endsWith("/") ? "/" : "");
  target.search = source.search;
  return target;
}

export class CoreApiProxy {
  constructor(
    private readonly store: ObjectStore,
    private readonly registry: ResourceRegistry,
    private readonly resolveNodeAddresses: NodeAddressLookup = async (host) =>
      (await lookup(host, { all: true, verbatim: true })).map((entry) => entry.address),
  ) {}

  async target(
    route: ParsedRoute, source: URL, nodeTarget: (name: string) => Promise<URL>,
    nodeCredentials: { ca?: Buffer; authorization?: string },
  ): Promise<CoreProxyTarget> {
    const resource = route.resource;
    if (resource?.group !== "" || !["pods", "services", "nodes"].includes(resource.plural) || route.name === undefined) {
      throw new ApiError("NotFound", "proxy subresource not found");
    }
    const { scheme, name, port } = splitProxyName(route.name);
    if (resource.plural === "nodes") {
      const base = await nodeTarget(name);
      const host = base.hostname.replace(/^\[|\]$/g, "");
      let addresses: string[];
      try { addresses = isIP(host) ? [host] : await this.resolveNodeAddresses(host); }
      catch { throw new ApiError("ServiceUnavailable", "node proxy address could not be resolved"); }
      if (addresses.length === 0 || addresses.some((address) => !proxyableAddress(address))) {
        throw new ApiError("BadRequest", "node proxy address is not allowed");
      }
      const kubeletPort = Number(base.port || (base.protocol === "https:" ? 443 : 80));
      const useKubelet = port === "" || port === String(kubeletPort);
      const selectedScheme = useKubelet ? base.protocol.slice(0, -1) : scheme || "http";
      const selectedPort = useKubelet ? kubeletPort : portNumber(port);
      const url = targetURL(selectedScheme, addresses[0]!, selectedPort, route, source);
      const hostHeader = (isIP(host) === 6 ? "[" + host + "]" : host) + ":" + selectedPort;
      return { url, hostHeader, ...(isIP(host) === 0 ? { servername: host } : {}),
        ...(useKubelet ? nodeCredentials : { skipTLSVerification: true }) };
    }
    if (route.namespace === undefined) throw new ApiError("BadRequest", "proxy requires a namespace");
    const object = await this.store.get(resource, route.namespace, name);
    if (object === undefined) throw notFound(resource.kind, name, route.namespace);
    if (resource.plural === "pods") {
      const podIPs = Array.isArray(object.status?.podIPs) ? object.status.podIPs.filter(isRecord) : [];
      const address = podIPs[0]?.ip;
      if (typeof address !== "string" || !proxyableAddress(address)) throw new ApiError("BadRequest", "pod proxy address is not allowed");
      const containers = Array.isArray(object.spec?.containers) ? object.spec.containers.filter(isRecord) : [];
      const firstPort = containers.flatMap((container) => Array.isArray(container.ports) ? container.ports.filter(isRecord) : [])[0]?.containerPort;
      const selectedPort = port ? portNumber(port) : typeof firstPort === "number" ? portNumber(String(firstPort)) : undefined;
      const url = targetURL(scheme, address, selectedPort, route, source);
      return { url, hostHeader: url.host, skipTLSVerification: true };
    }
    const ports = Array.isArray(object.spec?.ports) ? object.spec.ports.filter(isRecord) : [];
    let portName = port;
    if (/^\d+$/.test(port)) {
      const servicePort = ports.find((entry) => entry.port === Number(port));
      if (servicePort === undefined) throw new ApiError("ServiceUnavailable", "service port was not found");
      portName = typeof servicePort.name === "string" ? servicePort.name : "";
    }
    const slices = this.registry.getByPlural("endpointslices", "discovery.k8s.io", "v1");
    const pods = this.registry.getByPlural("pods", "", "v1");
    if (slices === undefined || pods === undefined) throw new ApiError("ServiceUnavailable", "service endpoints are unavailable");
    const candidates: Array<{ address: string; port: number; family: unknown }> = [];
    for (const slice of (await this.store.list(slices, route.namespace)).items) {
      if (slice.metadata.labels?.["kubernetes.io/service-name"] !== name) continue;
      const slicePorts = Array.isArray(slice.ports) ? slice.ports.filter(isRecord) : [];
      const endpointPort = slicePorts.find((entry) => (entry.name ?? "") === portName && (entry.protocol ?? "TCP") === "TCP")?.port;
      if (typeof endpointPort !== "number" || !Number.isInteger(endpointPort) || endpointPort < 1 || endpointPort > 65535) continue;
      for (const endpoint of Array.isArray(slice.endpoints) ? slice.endpoints.filter(isRecord) : []) {
        const conditions = isRecord(endpoint.conditions) ? endpoint.conditions : {};
        const ref = isRecord(endpoint.targetRef) ? endpoint.targetRef : {};
        const address = Array.isArray(endpoint.addresses) ? endpoint.addresses[0] : undefined;
        if (conditions.ready === false || ref.namespace !== route.namespace || typeof ref.name !== "string" ||
            typeof address !== "string" || !proxyableAddress(address)) continue;
        const pod = await this.store.get(pods, route.namespace, ref.name);
        const podIPs = Array.isArray(pod?.status?.podIPs) ? pod.status.podIPs.filter(isRecord) : [];
        if (podIPs.some((entry) => entry.ip === address)) candidates.push({ address, port: endpointPort, family: slice.addressType });
      }
    }
    if (candidates.length === 0) throw new ApiError("ServiceUnavailable", "no valid service endpoints are available");
    const preferred = typeof object.spec?.clusterIP === "string" ? isIP(object.spec.clusterIP) : 0;
    const matching = candidates.filter((candidate) => candidate.family === (preferred === 6 ? "IPv6" : "IPv4"));
    const pool = matching.length ? matching : candidates;
    const selected = pool[Math.floor(Math.random() * pool.length)]!;
    const url = targetURL(scheme, selected.address, selected.port, route, source);
    return { url, hostHeader: url.host, skipTLSVerification: true };
  }
}

const hopHeaders = new Set(["connection", "keep-alive", "proxy-authenticate", "proxy-authorization", "te",
  "trailer", "transfer-encoding", "upgrade", "proxy-connection"]);
const corsHeaders = new Set(["access-control-allow-credentials", "access-control-allow-headers",
  "access-control-allow-methods", "access-control-allow-origin"]);

export function proxyRequestHeaders(request: IncomingMessage, target: CoreProxyTarget): Record<string, string | string[]> {
  const connection = new Set((request.headers.connection ?? "").split(",").map((value) => value.trim().toLowerCase()));
  const headers: Record<string, string | string[]> = {};
  for (const [name, value] of Object.entries(request.headers)) {
    if (value === undefined || hopHeaders.has(name) || connection.has(name) || name === "host" || name === "authorization" ||
        name.startsWith("impersonate-") || name.startsWith("x-remote-") || name.startsWith("x-forwarded-")) continue;
    headers[name] = value;
  }
  headers.host = request.headers.host ?? target.hostHeader;
  if (target.authorization !== undefined) headers.authorization = target.authorization;
  const address = request.socket.remoteAddress;
  if (address !== undefined) headers["x-forwarded-for"] = address;
  headers["x-forwarded-host"] = request.headers.host ?? "";
  headers["x-forwarded-proto"] = "encrypted" in request.socket && request.socket.encrypted ? "https" : "http";
  headers["x-forwarded-uri"] = new URL(request.url ?? "/", "http://kubernetes.default").pathname;
  return headers;
}

async function forwardCoreResponse(
  request: IncomingMessage, response: ServerResponse, incoming: IncomingMessage, target: CoreProxyTarget,
): Promise<void> {
  const context: ProxyRewriteContext = {
    sourcePath: new URL(request.url ?? "/", "http://kubernetes.default").pathname,
    sourceHost: request.headers.host ?? "", targetPath: target.url.pathname, targetHost: target.url.host,
  };
  const contentType = incoming.headers["content-type"]?.split(";", 1)[0]?.trim().toLowerCase();
  const encoding = incoming.headers["content-encoding"] ?? "";
  const rewrite = request.method !== "HEAD" && incoming.statusCode !== 204 && incoming.statusCode !== 304 &&
    incoming.headers.location === undefined && contentType === "text/html" && ["", "gzip", "deflate"].includes(encoding);
  response.statusCode = incoming.statusCode ?? 502;
  const connection = new Set((incoming.headers.connection ?? "").split(",").map((value) => value.trim().toLowerCase()));
  for (const [name, value] of Object.entries(incoming.headers)) {
    if (value === undefined || hopHeaders.has(name) || corsHeaders.has(name) || connection.has(name) ||
        (rewrite && name === "content-length")) continue;
    response.setHeader(name, name === "location" && typeof value === "string" ? rewriteProxyURL(value, context) : value);
  }
  if (rewrite) {
    await pipeline([incoming, ...proxyHTMLTransforms(encoding, context), response]);
  } else {
    incoming.once("error", (error) => response.destroy(error));
    incoming.pipe(response);
  }
}

export async function forwardCoreProxy(
  request: IncomingMessage, response: ServerResponse, target: CoreProxyTarget, releaseRequestSeat: () => void,
): Promise<void> {
  await new Promise<void>((resolve, reject) => {
    let settled = false;
    const finish = (): void => { if (!settled) { settled = true; resolve(); } };
    const send = target.url.protocol === "https:" ? requestHttps : requestHttp;
    const upstream = send(target.url, {
      method: request.method, headers: proxyRequestHeaders(request, target),
      ...(target.ca === undefined ? {} : { ca: target.ca }),
      ...(target.servername === undefined ? {} : { servername: target.servername }),
      rejectUnauthorized: target.skipTLSVerification !== true,
    }, (incoming) => {
      releaseRequestSeat();
      void forwardCoreResponse(request, response, incoming, target).catch(() => {
        if (response.destroyed) { finish(); return; }
        if (response.headersSent) { response.destroy(); finish(); return; }
        reject(new ApiError("ServiceUnavailable", "proxy response could not be processed"));
      });
    });
    upstream.once("error", () => {
      if (!response.headersSent && !response.destroyed) reject(new ApiError("ServiceUnavailable", "proxy target could not be reached"));
      else { response.destroy(); finish(); }
    });
    request.once("aborted", () => upstream.destroy());
    response.once("finish", finish);
    response.once("close", () => { upstream.destroy(); finish(); });
    request.pipe(upstream);
  });
}
