import { gzipSync } from "node:zlib";
import { createHash } from "node:crypto";
import type { IncomingMessage, ServerResponse } from "node:http";
import { ApiError } from "../api/errors.js";
import type { ResourceDefinition, ResourceRegistry } from "../api/resources.js";
import { storageVersionHash } from "../api/storage-version-hash.js";
import { type KubernetesObject } from "../api/types.js";
import type { UserInfo } from "../auth/authentication.js";
import type { ServiceAccountTokenService } from "../auth/service-account-tokens.js";
import type { ObjectStore } from "../storage/object-store.js";
import type { ControlPlaneMetrics } from "../observability/metrics.js";
import type { OpenApiV3Service, OpenApiV3Payload } from "../api/openapi-v3.js";
import { encodeOpenApiV2 } from "../api/openapi-v2-protobuf.js";
import type { ApiServiceProxy } from "./api-service-proxy.js";
import { buildVersionInfo } from "../config/build-info.js";
import { aggregatedDiscoveryMediaType } from "./aggregated-discovery.js";

type JsonSender = (
  response: ServerResponse,
  statusCode: number,
  value: unknown,
  headers?: Record<string, string>,
) => void;

interface ApiDiscoveryHandlerOptions {
  registry: ResourceRegistry;
  store: ObjectStore;
  openApiV3: OpenApiV3Service;
  apiServiceProxy: ApiServiceProxy;
  serviceAccountTokens: ServiceAccountTokenService | undefined;
  metrics: ControlPlaneMetrics;
  isShuttingDown: () => boolean;
  activeRequests: () => number;
  sendJson: JsonSender;
  proxyApiServiceRequest: (
    request: IncomingMessage,
    response: ServerResponse,
    url: URL,
    user: UserInfo,
    apiService: KubernetesObject,
  ) => Promise<void>;
}

const openApiProtobufType = "application/com.github.proto-openapi.spec.v2@v1.0+protobuf";
const openApiProtobufResponseType = "application/com.github.proto-openapi.spec.v2.v1.0+protobuf";
const aggregatedDiscoveryType = aggregatedDiscoveryMediaType;
const storageReadinessTimeoutMs = 1_000;

function acceptsAggregatedDiscovery(accept: string | undefined): boolean {
  if (accept === undefined) return false;
  const formats = accept.split(",").map((entry, index) => {
    const [type, ...parts] = entry.trim().split(";");
    const parameters = new Map(parts.map((part) => {
      const [key = "", value = ""] = part.trim().split("=");
      return [key, value.replace(/^"|"$/g, "")];
    }));
    return { type: type?.toLowerCase(), parameters, index, quality: Number(parameters.get("q") ?? "1") };
  }).filter((entry) => entry.quality > 0).sort((a, b) => b.quality - a.quality || a.index - b.index);
  const first = formats.find((entry) => entry.type === "application/json" || entry.type === "application/vnd.kubernetes.protobuf" || entry.type === "*/*");
  return first?.type === "application/json" && first.parameters.get("g") === "apidiscovery.k8s.io" &&
    first.parameters.get("v") === "v2" && first.parameters.get("as") === "APIGroupDiscoveryList";
}

function aggregatedVersion(registry: ResourceRegistry, group: string, version: string, tokensEnabled: boolean): Record<string, unknown> {
  const list = apiResourceList(registry, group, version, tokensEnabled);
  const entries = Array.isArray(list.resources) ? list.resources as Array<Record<string, unknown>> : [];
  const resources = entries.filter((entry) => typeof entry.name === "string" && !entry.name.includes("/")).map((entry) => {
    const name = String(entry.name);
    const subresources = entries.filter((sub) => typeof sub.name === "string" && sub.name.startsWith(name + "/")).map((sub) => {
      const subresource = String(sub.name).slice(name.length + 1);
      return { subresource, responseKind: { group: sub.group ?? group, version: sub.version ?? version, kind: sub.kind }, verbs: sub.verbs };
    });
    return { resource: name, responseKind: { group, version, kind: entry.kind },
      scope: entry.namespaced ? "Namespaced" : "Cluster", singularResource: entry.singularName,
      verbs: entry.verbs, shortNames: entry.shortNames, categories: entry.categories,
      ...(subresources.length ? { subresources } : {}) };
  });
  return { version, resources, freshness: "Current" };
}

function aggregatedDiscovery(items: unknown[]): Record<string, unknown> {
  return { apiVersion: "apidiscovery.k8s.io/v2", kind: "APIGroupDiscoveryList", metadata: {}, items };
}

function acceptsOpenApiProtobuf(accept: string | undefined): boolean {
  if (accept === undefined) return false;
  const formats = accept.split(",").map((entry, index) => {
    const [type, ...parameters] = entry.trim().split(";");
    const quality = parameters.find((parameter) => parameter.trim().startsWith("q="));
    return { type: type?.trim(), quality: quality === undefined ? 1 : Number(quality.trim().slice(2)), index };
  }).filter((entry) => Number.isFinite(entry.quality) && entry.quality > 0)
    .sort((left, right) => right.quality - left.quality || left.index - right.index);
  const selected = formats.find((entry) => entry.type === openApiProtobufType ||
    entry.type === openApiProtobufResponseType || entry.type === "application/json")?.type;
  return selected === openApiProtobufType || selected === openApiProtobufResponseType;
}

const podOptionKinds: Readonly<Record<string, string>> = {
  attach: "PodAttachOptions", binding: "Binding", exec: "PodExecOptions", portforward: "PodPortForwardOptions",
};

/** The kind that a subresource reads or writes, with its group and version when they differ from the resource's. */
function subresourceType(resource: ResourceDefinition, subresource: string): { group?: string; version?: string; kind: string } {
  if (subresource === "eviction") return { group: "policy", version: "v1", kind: "Eviction" };
  if (subresource === "scale") return { group: "autoscaling", version: "v1", kind: "Scale" };
  if (subresource === "token") return { group: "authentication.k8s.io", version: "v1", kind: "TokenRequest" };
  if (subresource === "proxy") return { kind: resource.kind + "ProxyOptions" };
  return { kind: (resource.kind === "Pod" ? podOptionKinds[subresource] : undefined) ?? resource.kind };
}

function apiResourceList(
  registry: ResourceRegistry,
  group: string,
  version: string,
  serviceAccountTokensEnabled: boolean,
): Record<string, unknown> {
  // A custom resource has no storage version in discovery while that version is not served.
  const storageHash = (resource: ResourceDefinition): string | undefined =>
    registry.customStorageResource(resource)?.served === false ? undefined : storageVersionHash(resource);
  const resources = registry.list(group, version).flatMap((resource) => [
    {
      name: resource.plural,
      singularName: resource.singularName,
      namespaced: resource.namespaced,
      kind: resource.kind,
      verbs: resource.verbs,
      shortNames: resource.shortNames ?? [],
      categories: resource.categories ?? [],
      storageVersionHash: storageHash(resource),
    },
    ...(resource.implementedSubresources ?? [])
      .filter((subresource) => subresource !== "token" || serviceAccountTokensEnabled)
      .map((subresource) => ({
        name: resource.plural + "/" + subresource,
        singularName: "",
        namespaced: resource.namespaced,
        ...subresourceType(resource, subresource),
        verbs: subresource === "proxy" ? ["create", "delete", "get", "patch", "update"] :
          subresource === "log" ? ["get"] : ["exec", "attach", "portforward"].includes(subresource)
          ? ["get", "create"]
          : subresource === "binding" || subresource === "token" || subresource === "eviction"
            ? ["create"]
            : subresource === "finalize"
              ? ["update"]
              : ["get", "patch", "update"],
      })),
  ]);
  return {
    apiVersion: "v1",
    kind: "APIResourceList",
    groupVersion: group === "" ? version : group + "/" + version,
    resources,
  };
}

function acceptsJsonContent(accept: string | undefined): boolean {
  if (accept === undefined || accept.trim() === "") return true;
  return accept.split(",").some((entry) => {
    const [mediaType, ...parameters] = entry.trim().toLowerCase().split(";");
    const quality = parameters.find((parameter) => parameter.trim().startsWith("q="));
    if (quality !== undefined && Number(quality.trim().slice(2)) <= 0) return false;
    return mediaType === "application/json" || mediaType === "application/*" || mediaType === "*/*";
  });
}

function acceptsGzipEncoding(encoding: string | string[] | undefined): boolean {
  const header = Array.isArray(encoding) ? encoding.join(",") : encoding;
  if (header === undefined) return false;
  return header.split(",").some((entry) => {
    const [name, ...parameters] = entry.trim().toLowerCase().split(";");
    const quality = parameters.find((parameter) => parameter.trim().startsWith("q="));
    return (name === "gzip" || name === "*") && (quality === undefined || Number(quality.trim().slice(2)) > 0);
  });
}

function matchesEntityTag(header: string | string[] | undefined, entityTag: string): boolean {
  const value = Array.isArray(header) ? header.join(",") : header;
  if (value === undefined) return false;
  return value.split(",").some((candidate) => {
    const tag = candidate.trim();
    return tag === "*" || tag === entityTag || tag === "W/" + entityTag;
  });
}

export class ApiDiscoveryHandler {
  private readonly versionInfo = buildVersionInfo();
  private openApiV2Cache: { document: Record<string, unknown>; json: Buffer; etag: string; protobuf?: { bytes: Buffer; etag: string } } | undefined;

  constructor(private readonly options: ApiDiscoveryHandlerOptions) {}

  async handle(
    request: IncomingMessage,
    response: ServerResponse,
    segments: string[],
    user: UserInfo,
    url: URL,
  ): Promise<boolean> {
    if (segments[0] === "openapi" && segments[1] === "v3") {
      await this.handleOpenApiV3(request, response, segments, user, url);
      return true;
    }
    if (await this.handleRootDiscovery(request, response, segments, url)) return true;
    if (await this.handleGroupDiscovery(request, response, segments, user, url)) return true;
    return this.handleSupplementaryDiscovery(request, response, segments);
  }

  private rootPaths(): string[] {
    const paths = ["/api", "/api/v1", "/apis", "/healthz", "/healthz/ping", "/livez", "/livez/ping", "/metrics",
      "/openapi/v2", "/openapi/v3", "/readyz", "/readyz/etcd", "/readyz/ping", "/readyz/shutdown", "/version"];
    if (this.options.serviceAccountTokens !== undefined) paths.push("/.well-known/openid-configuration", "/openid/v1/jwks");
    for (const resource of this.options.registry.list()) {
      if (resource.group !== "") paths.push("/apis/" + resource.group, "/apis/" + resource.group + "/" + resource.version);
    }
    return [...new Set(paths)].sort();
  }

  private async checkStorage(): Promise<string | undefined> {
    const controller = new AbortController();
    let timeout: ReturnType<typeof setTimeout> | undefined;
    try {
      const deadline = new Promise<never>((_resolve, reject) => {
        timeout = setTimeout(() => {
          controller.abort();
          reject(new Error("storage readiness check timed out"));
        }, storageReadinessTimeoutMs);
      });
      await Promise.race([this.options.store.currentRevision(controller.signal), deadline]);
      return undefined;
    } catch {
      return "the storage backend is not ready";
    } finally {
      if (timeout !== undefined) clearTimeout(timeout);
    }
  }

  private async handleHealth(
    request: IncomingMessage, response: ServerResponse, endpoint: string, checkName: string | undefined, url: URL,
  ): Promise<void> {
    const checks = new Map<string, () => Promise<string | undefined>>([["ping", async () => undefined]]);
    if (endpoint === "readyz") {
      checks.set("shutdown", async () => this.options.isShuttingDown() ? "the API server is terminating" : undefined);
      checks.set("etcd", () => this.checkStorage());
    }
    if (checkName !== undefined && !checks.has(checkName)) throw new ApiError("NotFound", "health check not found");
    const excluded = new Set(url.searchParams.getAll("exclude"));
    const verbose = checkName === undefined && url.searchParams.has("verbose");
    const lines: string[] = [];
    let failure: string | undefined;
    for (const [name, check] of checks) {
      if (checkName !== undefined && name !== checkName) continue;
      if (checkName === undefined && excluded.delete(name)) {
        lines.push(`[+]${name} excluded: ok`);
        continue;
      }
      const error = await check();
      // Health endpoints can be public, so the listing never says why a check failed.
      lines.push(error === undefined ? `[+]${name} ok` : `[-]${name} failed: reason withheld`);
      failure ??= error;
      if (error !== undefined && !verbose) break;
    }
    if (failure !== undefined && !verbose) throw new ApiError("ServiceUnavailable", failure);
    if (checkName === undefined && excluded.size > 0) {
      lines.push("warn: some health checks cannot be excluded: no matches for " + [...excluded].sort().map((name) => JSON.stringify(name)).join(", "));
    }
    lines.push(`${endpoint} check ${failure === undefined ? "passed" : "failed"}`);
    response.statusCode = failure === undefined ? 200 : 503;
    response.setHeader("content-type", "text/plain; charset=utf-8");
    response.setHeader("x-content-type-options", "nosniff");
    response.end(request.method === "HEAD" ? undefined : verbose ? lines.join("\n") + "\n" : "ok\n");
  }

  private async handleRootDiscovery(
    request: IncomingMessage,
    response: ServerResponse,
    segments: string[],
    url: URL,
  ): Promise<boolean> {
    const { registry, serviceAccountTokens, sendJson, metrics } = this.options;
    if (segments.length === 1 && segments[0] === "version") {
      this.requireReadMethod(request);
      sendJson(response, 200, this.versionInfo);
      return true;
    }
    if (["healthz", "livez", "readyz"].includes(segments[0] ?? "") && segments.length <= 2) {
      this.requireReadMethod(request);
      await this.handleHealth(request, response, segments[0]!, segments[1], url);
      return true;
    }
    if (segments.length === 0) {
      this.requireReadMethod(request);
      sendJson(response, 200, { paths: this.rootPaths() });
      return true;
    }
    if (segments.length === 1 && segments[0] === "metrics") {
      this.requireReadMethod(request);
      response.statusCode = 200;
      response.setHeader("content-type", "text/plain; version=0.0.4; charset=utf-8");
      response.end(request.method === "HEAD" ? undefined : metrics.render(this.options.activeRequests()));
      return true;
    }
    if (segments.length === 1 && segments[0] === "api") {
      this.requireReadMethod(request);
      response.setHeader("vary", "Accept");
      if (acceptsAggregatedDiscovery(request.headers.accept)) {
        sendJson(response, 200, aggregatedDiscovery([{
          metadata: { name: "" }, versions: registry.versionsForGroup("").map((version) =>
            aggregatedVersion(registry, "", version, serviceAccountTokens !== undefined)),
        }]), { "content-type": aggregatedDiscoveryType });
        return true;
      }
      sendJson(response, 200, {
        apiVersion: "v1",
        kind: "APIVersions",
        versions: registry.versionsForGroup(""),
        serverAddressByClientCIDRs: [],
      });
      return true;
    }
    if (segments.length === 2 && segments[0] === "api" && segments[1] === "v1") {
      this.requireReadMethod(request);
      if (!registry.versionsForGroup("").includes("v1")) throw new ApiError("NotFound", "API version v1 is not served");
      sendJson(response, 200, apiResourceList(registry, "", "v1", serviceAccountTokens !== undefined));
      return true;
    }
    return false;
  }

  private async handleGroupDiscovery(
    request: IncomingMessage,
    response: ServerResponse,
    segments: string[],
    user: UserInfo,
    url: URL,
  ): Promise<boolean> {
    const { registry, apiServiceProxy, serviceAccountTokens, sendJson } = this.options;
    if (segments.length === 1 && segments[0] === "apis") {
      this.requireReadMethod(request);
      const discovered = await apiServiceProxy.groupsForDiscovery();
      response.setHeader("vary", "Accept");
      if (acceptsAggregatedDiscovery(request.headers.accept)) {
        const remoteVersions = discovered.flatMap((group) => group.versions
          .filter(({ version }) => !registry.versionsForGroup(group.name).includes(version))
          .map(({ version }) => ({ group: group.name, version })));
        const remote = new Map<string, Record<string, unknown>>();
        for (let index = 0; index < remoteVersions.length; index += 8) {
          await Promise.all(remoteVersions.slice(index, index + 8).map(async ({ group, version }) => {
            remote.set(group + "/" + version, await apiServiceProxy.aggregatedRemoteVersion(group, version));
          }));
        }
        const items = discovered.map((group) => ({ metadata: { name: group.name },
          versions: group.versions.map(({ version }) => registry.versionsForGroup(group.name).includes(version)
            ? aggregatedVersion(registry, group.name, version, serviceAccountTokens !== undefined)
            : remote.get(group.name + "/" + version) ?? { version, freshness: "Stale", resources: [] }),
        }));
        sendJson(response, 200, aggregatedDiscovery(items), { "content-type": aggregatedDiscoveryType });
        return true;
      }
      const groups = discovered.map((group) => {
        const versions = group.versions.map(({ groupVersion, version }) => ({ groupVersion, version }));
        const preferred = versions[0];
        return {
          name: group.name,
          versions,
          ...(preferred === undefined ? {} : { preferredVersion: preferred }),
          serverAddressByClientCIDRs: [],
        };
      });
      sendJson(response, 200, { apiVersion: "v1", kind: "APIGroupList", groups });
      return true;
    }
    if (segments[0] === "apis" && segments.length === 2) {
      this.requireReadMethod(request);
      const group = segments[1] ?? "";
      const groupInfo = (await apiServiceProxy.groupsForDiscovery()).find((entry) => entry.name === group);
      if (groupInfo === undefined) throw new ApiError("NotFound", "API group " + group + " is not served");
      const versions = groupInfo.versions.map(({ groupVersion, version }) => ({ groupVersion, version }));
      sendJson(response, 200, {
        apiVersion: "v1",
        kind: "APIGroup",
        name: group,
        versions,
        preferredVersion: versions[0],
        serverAddressByClientCIDRs: [],
      });
      return true;
    }
    if (segments[0] === "apis" && segments.length === 3) {
      this.requireReadMethod(request);
      const group = segments[1] ?? "";
      const version = segments[2] ?? "";
      if (!registry.versionsForGroup(group).includes(version)) {
        const apiService = await apiServiceProxy.forGroupVersion(group, version);
        if (apiService === undefined) throw new ApiError("NotFound", "API group version " + group + "/" + version + " is not served");
        await this.options.proxyApiServiceRequest(request, response, url, user, apiService);
        return true;
      }
      sendJson(response, 200, apiResourceList(registry, group, version, serviceAccountTokens !== undefined));
      return true;
    }
    if (segments[0] === "api" && segments[1] !== "v1") {
      throw new ApiError("NotFound", "API version " + segments[1] + " is not served");
    }
    return false;
  }

  private async handleSupplementaryDiscovery(
    request: IncomingMessage,
    response: ServerResponse,
    segments: string[],
  ): Promise<boolean> {
    const { serviceAccountTokens, apiServiceProxy, sendJson } = this.options;
    if (segments[0] === "openapi" && segments[1] === "v2" && segments.length === 2) {
      this.requireReadMethod(request);
      const document = await apiServiceProxy.openApiV2Document();
      response.setHeader("vary", "Accept");
      if (this.openApiV2Cache?.document !== document) {
        const json = Buffer.from(JSON.stringify(document));
        this.openApiV2Cache = { document, json, etag: '"' + createHash("sha256").update(json).digest("hex") + '"' };
      }
      const cached = this.openApiV2Cache;
      const protobuf = acceptsOpenApiProtobuf(request.headers.accept);
      if (protobuf && cached.protobuf === undefined) {
        const bytes = encodeOpenApiV2(document);
        cached.protobuf = { bytes, etag: '"' + createHash("sha256").update(bytes).digest("hex") + '"' };
      }
      const representation = protobuf ? cached.protobuf! : { bytes: cached.json, etag: cached.etag };
      response.setHeader("etag", representation.etag);
      response.setHeader("cache-control", "no-cache, private");
      if (matchesEntityTag(request.headers["if-none-match"], representation.etag)) {
        response.statusCode = 304;
        response.end();
        return true;
      }
      response.statusCode = 200;
      response.setHeader("content-type", protobuf ? openApiProtobufResponseType : "application/json; charset=utf-8");
      response.setHeader("content-length", representation.bytes.byteLength);
      response.end(request.method === "HEAD" ? undefined : representation.bytes);
      return true;
    }
    if (
      segments.length === 2 && segments[0] === ".well-known" && segments[1] === "openid-configuration" &&
      serviceAccountTokens?.openIdDiscoveryEnabled === true
    ) {
      this.requireReadMethod(request);
      sendJson(response, 200, serviceAccountTokens.openIdConfiguration(), { "cache-control": "public, max-age=3600" });
      return true;
    }
    if (segments.length === 3 && segments[0] === "openid" && segments[1] === "v1" && segments[2] === "jwks" &&
      serviceAccountTokens !== undefined) {
      this.requireReadMethod(request);
      sendJson(response, 200, serviceAccountTokens.jsonWebKeySet(), { "cache-control": "public, max-age=3600" });
      return true;
    }
    if (segments[0] === "openapi") throw new ApiError("NotFound", "OpenAPI document is not served");
    if (["version", "healthz", "livez", "readyz"].includes(segments[0] ?? "")) throw new ApiError("NotFound", "API path not found");
    return false;
  }

  private requireReadMethod(request: IncomingMessage): void {
    if (request.method !== "GET" && request.method !== "HEAD") {
      throw new ApiError("MethodNotAllowed", "method " + request.method + " is not allowed for this endpoint");
    }
  }

  private async handleOpenApiV3(
    request: IncomingMessage,
    response: ServerResponse,
    segments: string[],
    user: UserInfo,
    url: URL,
  ): Promise<void> {
    const method = request.method ?? "GET";
    if (method !== "GET" && method !== "HEAD") {
      throw new ApiError("MethodNotAllowed", "method " + method + " is not allowed for OpenAPI v3");
    }
    if (!acceptsJsonContent(request.headers.accept)) {
      response.statusCode = 406;
      response.setHeader("vary", "Accept, Accept-Encoding");
      response.end();
      return;
    }

    const path = segments.length === 2
      ? undefined
      : segments.length >= 3 && segments.length <= 5
        ? segments.slice(2).join("/")
        : undefined;
    if (path === undefined && segments.length !== 2) throw new ApiError("NotFound", "OpenAPI v3 path is not served");
    const { serviceAccountTokens, apiServiceProxy, openApiV3 } = this.options;
    if (path === ".well-known/openid-configuration" && serviceAccountTokens?.openIdDiscoveryEnabled !== true) {
      throw new ApiError("NotFound", "OpenID discovery is not enabled");
    }
    if (path === "openid/v1/jwks" && serviceAccountTokens === undefined) {
      throw new ApiError("NotFound", "ServiceAccount signing keys are not configured");
    }
    const additionalPaths = [
      ...(serviceAccountTokens?.openIdDiscoveryEnabled === true ? [".well-known/openid-configuration"] : []),
      ...(serviceAccountTokens === undefined ? [] : ["openid/v1/jwks"]),
    ];
    let document: OpenApiV3Payload | undefined;
    if (path === undefined) {
      const aggregated = await apiServiceProxy.openApiV3Discovery();
      document = openApiV3.discovery(additionalPaths, aggregated.paths);
    } else {
      document = openApiV3.document(path);
      if (document === undefined) {
        const aggregated = await apiServiceProxy.openApiV3Discovery();
        document = aggregated.documents.get(path);
        if (document === undefined) {
          const apiService = aggregated.routes.get(path);
          if (apiService !== undefined) {
            await this.options.proxyApiServiceRequest(request, response, url, user, apiService);
            return;
          }
        }
      }
    }
    if (document === undefined) throw new ApiError("NotFound", "OpenAPI v3 document is not served for " + path);

    const requestUrl = new URL(request.url ?? "/openapi/v3", "http://kubernetes.default");
    const requestedHash = requestUrl.searchParams.get("hash");
    const etag = "\"" + document.hash + "\"";
    response.setHeader("etag", etag);
    response.setHeader("content-type", "application/json; charset=utf-8");
    response.setHeader("vary", "Accept, Accept-Encoding");
    response.setHeader("cache-control", "no-cache, private");

    if (path !== undefined && requestedHash !== null && requestedHash !== "") {
      if (requestedHash !== document.hash) {
        response.statusCode = 301;
        response.setHeader("location", "/openapi/v3/" + path + "?hash=" + document.hash);
        response.end();
        return;
      }
      response.setHeader("cache-control", "public, immutable");
      const expires = new Date();
      expires.setUTCFullYear(expires.getUTCFullYear() + 1);
      response.setHeader("expires", expires.toUTCString());
    }

    if (matchesEntityTag(request.headers["if-none-match"], etag)) {
      response.statusCode = 304;
      response.end();
      return;
    }

    let body = Buffer.from(document.body, "utf8");
    if (acceptsGzipEncoding(request.headers["accept-encoding"])) {
      body = gzipSync(body);
      response.setHeader("content-encoding", "gzip");
    }
    response.statusCode = 200;
    response.setHeader("content-length", String(body.byteLength));
    response.end(method === "HEAD" ? undefined : body);
  }
}
