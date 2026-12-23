import { createHash } from "node:crypto";
import type { IncomingMessage, ServerResponse } from "node:http";
import { request as requestHttps } from "node:https";
import { apiGroupPriority } from "../api/api-group-priorities.js";
import { createOpenApiV3Payload, type OpenApiV3Payload } from "../api/openapi-v3.js";
import { convertOpenApiV2ToV3, filterOpenApiV2ForApiService, mergeOpenApiV2Documents } from "../api/openapi-v2-aggregation.js";
import type { ResourceRegistry } from "../api/resources.js";
import type { NamespaceRemoteResource, NamespaceResourceClient, NamespaceResourceDiscovery } from "../api/namespace-resources.js";
import type { DiscoveredApiResource, ScaleResourceClient } from "../api/scale-resources.js";
import { ApiError } from "../api/errors.js";
import { isRecord, type KubernetesObject } from "../api/types.js";
import type { UserInfo } from "../auth/authentication.js";
import type { ObjectStore } from "../storage/object-store.js";
import { aggregatedApiRequestHeaders, hopByHopHeaders } from "./aggregation-proxy.js";
import { aggregatedDiscoveryMediaType, legacyResourcesToDiscovery, remoteVersionDiscovery } from "./aggregated-discovery.js";

export interface ApiServiceBackendTarget {
  hostname: string;
  port: number;
  servername: string;
  host: string;
  ca?: Buffer;
  rejectUnauthorized: boolean;
}

export interface ApiServiceProbeResult {
  available: boolean;
  reason: string;
  message: string;
}

export interface ApiServiceOpenApiV3Discovery {
  paths: Record<string, { serverRelativeURL: string }>;
  routes: Map<string, KubernetesObject>;
  documents: Map<string, OpenApiV3Payload>;
}

interface ApiServiceBodyResponse {
  statusCode: number;
  body: Buffer;
  contentType?: string;
  etag?: string;
}

const namespaceControllerIdentity: UserInfo = {
  username: "system:serviceaccount:kube-system:namespace-controller",
  groups: ["system:serviceaccounts", "system:serviceaccounts:kube-system", "system:authenticated"],
};

const autoscalerIdentity: UserInfo = {
  username: "system:serviceaccount:kube-system:horizontal-pod-autoscaler",
  groups: ["system:serviceaccounts", "system:serviceaccounts:kube-system", "system:authenticated"],
};

function namespaceResourcePath(resource: Pick<NamespaceRemoteResource, "group" | "version" | "plural">, namespace: string, name?: string): string {
  const prefix = resource.group === ""
    ? "/api/" + encodeURIComponent(resource.version)
    : "/apis/" + encodeURIComponent(resource.group) + "/" + encodeURIComponent(resource.version);
  const path = prefix + "/namespaces/" + encodeURIComponent(namespace) + "/" + encodeURIComponent(resource.plural);
  return name === undefined ? path : path + "/" + encodeURIComponent(name);
}

interface CachedApiServiceOpenApiV2 {
  groupVersion: string;
  document: Record<string, unknown>;
  digest: string;
  sourceKey: string;
  etag?: string;
}

interface CachedApiServiceDiscovery {
  name: string;
  groupVersion: string;
  discovery: ApiServiceOpenApiV3Discovery;
}

function compareApiVersionNames(left: string, right: string): number {
  const parse = (value: string): { major: number; stage: number; minor: number } | undefined => {
    const match = /^v(\d+)(?:(alpha|beta)(\d+))?$/.exec(value);
    if (match === null) return undefined;
    return {
      major: Number(match[1]),
      stage: match[2] === undefined ? 3 : match[2] === "beta" ? 2 : 1,
      minor: Number(match[3] ?? "0"),
    };
  };
  const leftParts = parse(left);
  const rightParts = parse(right);
  if (leftParts === undefined || rightParts === undefined) return right.localeCompare(left);
  return rightParts.major - leftParts.major ||
    rightParts.stage - leftParts.stage ||
    rightParts.minor - leftParts.minor ||
    right.localeCompare(left);
}

export class ApiServiceProxy implements NamespaceResourceClient, ScaleResourceClient {
  private apiServiceListCache: { expiresAt: number; items: KubernetesObject[] } | undefined;
  private apiServiceListRequest: Promise<KubernetesObject[]> | undefined;
  private readonly remoteDiscovery = new Map<string, {
    revision: string;
    expiresAt: number;
    value: Record<string, unknown>;
  }>();
  private readonly remoteDiscoveryRequests = new Map<string, Promise<Record<string, unknown>>>();
  private apiServiceOpenApiV3Cache: {
    expiresAt: number;
    revision: string;
    value: ApiServiceOpenApiV3Discovery;
  } | undefined;
  private apiServiceOpenApiV3Request: {
    revision: string;
    request: Promise<ApiServiceOpenApiV3Discovery>;
  } | undefined;
  private readonly apiServiceOpenApiV3Documents = new Map<string, {
    groupVersion: string;
    discovery: ApiServiceOpenApiV3Discovery;
  }>();
  private readonly apiServiceOpenApiV2Documents = new Map<string, CachedApiServiceOpenApiV2>();
  private apiServiceOpenApiV2Cache: {
    expiresAt: number;
    revision: string;
    document: Record<string, unknown>;
  } | undefined;
  private apiServiceOpenApiV2Request: {
    revision: string;
    request: Promise<Record<string, unknown>>;
  } | undefined;
  constructor(
    private readonly store: ObjectStore,
    private readonly registry: ResourceRegistry,
    private clientCertificate?: Buffer,
    private clientKey?: Buffer,
    private readonly internalRegistry: ResourceRegistry = registry,
  ) {}

  setClientCredentials(certificate: Buffer, key: Buffer): void {
    this.clientCertificate = certificate;
    this.clientKey = key;
  }

  async backendTarget(apiService: KubernetesObject): Promise<ApiServiceBackendTarget> {
    const spec = isRecord(apiService.spec) ? apiService.spec : {};
    const serviceReference = isRecord(spec.service) ? spec.service : undefined;
    if (serviceReference === undefined || typeof serviceReference.name !== "string" || typeof serviceReference.namespace !== "string") {
      throw new Error("APIService has no valid Service reference");
    }
    const serviceResource = this.internalRegistry.getByPlural("services");
    if (serviceResource === undefined) throw new Error("the core Service API is not registered");
    const service = await this.store.get(serviceResource, serviceReference.namespace, serviceReference.name);
    if (service === undefined) throw new Error("APIService backing Service was not found");
    const serviceSpec = isRecord(service.spec) ? service.spec : {};
    const servicePortNumber = typeof serviceReference.port === "number" && Number.isSafeInteger(serviceReference.port)
      ? serviceReference.port
      : 443;
    const servicePorts = Array.isArray(serviceSpec.ports) ? serviceSpec.ports.filter(isRecord) : [];
    const servicePort = servicePorts.find((entry) => entry.port === servicePortNumber);
    if (servicePort === undefined) throw new Error("APIService backing Service port was not found");
    const targetPort = servicePort.targetPort ?? servicePort.port;
    const servicePortName = typeof servicePort.name === "string" ? servicePort.name : undefined;
    const endpointPortName = typeof targetPort === "string" ? targetPort : servicePortName;
    const endpointPortNumber = typeof targetPort === "number" ? targetPort : servicePortNumber;
    const servername = serviceReference.name + "." + serviceReference.namespace + ".svc";
    const caBundle = typeof spec.caBundle === "string" && spec.caBundle !== ""
      ? Buffer.from(spec.caBundle, "base64")
      : undefined;
    const targetBase = {
      servername,
      host: servername,
      rejectUnauthorized: spec.insecureSkipTLSVerify !== true,
      ...(caBundle === undefined ? {} : { ca: caBundle }),
    };

    const endpointSlices = this.internalRegistry.getByPlural("endpointslices", "discovery.k8s.io", "v1");
    if (endpointSlices !== undefined) {
      const snapshot = await this.store.list(endpointSlices, serviceReference.namespace);
      for (const slice of snapshot.items) {
        const labels = isRecord(slice.metadata.labels) ? slice.metadata.labels : {};
        if (labels["kubernetes.io/service-name"] !== serviceReference.name) continue;
        const ports = Array.isArray(slice.ports) ? slice.ports.filter(isRecord) : [];
        const endpointPort = ports.find((entry) => endpointPortName !== undefined
          ? entry.name === endpointPortName
          : entry.port === endpointPortNumber);
        const port = typeof endpointPort?.port === "number" ? endpointPort.port : endpointPortNumber;
        const endpoints = Array.isArray(slice.endpoints) ? slice.endpoints.filter(isRecord) : [];
        for (const endpoint of endpoints) {
          const conditions = isRecord(endpoint.conditions) ? endpoint.conditions : {};
          if (conditions.ready === false || conditions.terminating === true) continue;
          const addresses = Array.isArray(endpoint.addresses) ? endpoint.addresses : [];
          const hostname = addresses.find((address): address is string => typeof address === "string" && address !== "");
          if (hostname !== undefined) return { ...targetBase, hostname, port };
        }
      }
    }

    const endpointsResource = this.internalRegistry.getByPlural("endpoints");
    if (endpointsResource !== undefined) {
      const endpointObject = await this.store.get(endpointsResource, serviceReference.namespace, serviceReference.name);
      const subsets = Array.isArray(endpointObject?.subsets) ? endpointObject.subsets.filter(isRecord) : [];
      for (const subset of subsets) {
        const ports = Array.isArray(subset.ports) ? subset.ports.filter(isRecord) : [];
        const endpointPort = ports.find((entry) => endpointPortName !== undefined
          ? entry.name === endpointPortName
          : entry.port === endpointPortNumber);
        const port = typeof endpointPort?.port === "number" ? endpointPort.port : endpointPortNumber;
        const addresses = Array.isArray(subset.addresses) ? subset.addresses.filter(isRecord) : [];
        const address = addresses.find((entry) => typeof entry.ip === "string");
        if (typeof address?.ip === "string") return { ...targetBase, hostname: address.ip, port };
      }
    }
    throw new Error("APIService backing Service has no ready endpoints");
  }

  async requestBody(
    target: ApiServiceBackendTarget,
    path: string,
    maximumResponseBytes = 4 * 1024 * 1024,
    timeoutMs = 5_000,
    identity: UserInfo = { username: "system:kube-aggregator", groups: ["system:masters"] },
    accept = "application/json",
    ifNoneMatch?: string,
    method: "GET" | "DELETE" | "PUT" = "GET",
    body?: Buffer,
  ): Promise<ApiServiceBodyResponse> {
    const headers: Record<string, string | string[]> = {
      accept,
      host: target.host,
    };
    if (ifNoneMatch !== undefined) headers["if-none-match"] = ifNoneMatch;
    if (body !== undefined) {
      headers["content-type"] = "application/json";
      headers["content-length"] = String(body.byteLength);
    }
    if (this.clientCertificate !== undefined && this.clientKey !== undefined) {
      headers["x-remote-user"] = identity.username;
      headers["x-remote-group"] = identity.groups;
      if (identity.uid !== undefined) headers["x-remote-uid"] = identity.uid;
      for (const [key, values] of Object.entries(identity.extra ?? {})) {
        const encodedKey = encodeURIComponent(key);
        if (encodedKey !== "") headers["x-remote-extra-" + encodedKey] = values;
      }
    }

    return new Promise<ApiServiceBodyResponse>((resolve, reject) => {
      let settled = false;
      const finish = (error?: Error, result?: ApiServiceBodyResponse): void => {
        if (settled) return;
        settled = true;
        clearTimeout(timeout);
        if (error !== undefined) reject(error);
        else if (result !== undefined) resolve(result);
        else reject(new Error("APIService request completed without a response"));
      };
      const client = requestHttps({
        hostname: target.hostname,
        port: target.port,
        path,
        method,
        headers,
        servername: target.servername,
        rejectUnauthorized: target.rejectUnauthorized,
        ...(target.ca === undefined ? {} : { ca: target.ca }),
        ...(this.clientCertificate === undefined ? {} : { cert: this.clientCertificate }),
        ...(this.clientKey === undefined ? {} : { key: this.clientKey }),
      }, (upstream) => {
        const chunks: Buffer[] = [];
        let bodyBytes = 0;
        upstream.on("data", (chunk: Buffer | string) => {
          const bytes = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
          bodyBytes += bytes.byteLength;
          if (bodyBytes > maximumResponseBytes) {
            finish(new Error("APIService response exceeded " + maximumResponseBytes + " bytes"));
            client.destroy();
            return;
          }
          chunks.push(bytes);
        });
        upstream.once("end", () => finish(undefined, {
          statusCode: upstream.statusCode ?? 502,
          body: Buffer.concat(chunks),
          ...(upstream.headers["content-type"] === undefined ? {} : { contentType: upstream.headers["content-type"] }),
          ...(upstream.headers.etag === undefined ? {} : { etag: upstream.headers.etag }),
        }));
        upstream.once("error", (error) => finish(error));
        upstream.once("aborted", () => finish(new Error("APIService response was interrupted")));
      });
      client.once("error", (error) => finish(error));
      const timeout = setTimeout(() => client.destroy(new Error("APIService request timed out after " + timeoutMs + " ms")), timeoutMs);
      client.end(body);
    });
  }

  async checkApiService(apiService: KubernetesObject): Promise<ApiServiceProbeResult> {
    const spec = isRecord(apiService.spec) ? apiService.spec : {};
    const group = typeof spec.group === "string" ? spec.group : "";
    const version = typeof spec.version === "string" ? spec.version : "";
    if (version === "") {
      return { available: false, reason: "FailedDiscoveryCheck", message: "APIService must declare a version" };
    }
    if (spec.service === undefined || spec.service === null) {
      return { available: true, reason: "Local", message: "Local APIServices are always available" };
    }

    const groupVersion = group === "" ? version : group + "/" + version;
    const path = group === ""
      ? "/api/" + encodeURIComponent(version)
      : "/apis/" + encodeURIComponent(group) + "/" + encodeURIComponent(version);
    let target: ApiServiceBackendTarget;
    try {
      target = await this.backendTarget(apiService);
    } catch (error) {
      const message = error instanceof Error ? error.message : "APIService backing Service is unavailable";
      const reason = message.includes("Service port was not found")
        ? "ServicePortError"
        : message.includes("no ready endpoints")
          ? "MissingEndpoints"
          : message.includes("Service was not found") || message.includes("Service reference")
            ? "ServiceNotFound"
            : "FailedDiscoveryCheck";
      return { available: false, reason, message };
    }

    const discoveryUrl = "https://" + target.hostname + ":" + target.port + path;
    let discoveryResponse: { statusCode: number; body: Buffer };
    try {
      discoveryResponse = await this.requestBody(target, path);
    } catch (error) {
      return {
        available: false,
        reason: "FailedDiscoveryCheck",
        message: "failing or missing response from " + discoveryUrl + ": " +
          (error instanceof Error ? error.message : "APIService discovery request failed"),
      };
    }

    if (discoveryResponse.statusCode < 200 || discoveryResponse.statusCode >= 300) {
      return {
        available: false,
        reason: "FailedDiscoveryCheck",
        message: "bad status from " + discoveryUrl + ": " + discoveryResponse.statusCode,
      };
    }
    let discovery: unknown;
    try {
      discovery = JSON.parse(discoveryResponse.body.toString("utf8")) as unknown;
    } catch {
      return { available: false, reason: "FailedDiscoveryCheck", message: "GET " + path + " returned invalid JSON" };
    }
    if (!isRecord(discovery) || discovery.groupVersion !== groupVersion) {
      const actual = isRecord(discovery) && typeof discovery.groupVersion === "string"
        ? discovery.groupVersion
        : "missing";
      return {
        available: false,
        reason: "FailedDiscoveryCheck",
        message: "GET " + path + " returned groupVersion " + actual + "; expected " + groupVersion,
      };
    }
    return { available: true, reason: "Passed", message: "all checks passed" };
  }

  async proxyRequest(
    request: IncomingMessage,
    response: ServerResponse,
    fallbackPath: string,
    user: UserInfo,
    apiService: KubernetesObject,
    sendFailure: (response: ServerResponse, message: string) => void,
    onResponseStart?: () => void,
  ): Promise<void> {
    const conditions = Array.isArray(apiService.status?.conditions) ? apiService.status.conditions.filter(isRecord) : [];
    if (!conditions.some((condition) => condition.type === "Available" && condition.status === "True")) {
      sendFailure(response, "service unavailable");
      return;
    }
    let target: ApiServiceBackendTarget;
    try {
      target = await this.backendTarget(apiService);
    } catch (error) {
      sendFailure(response, error instanceof Error ? error.message : "APIService backing Service is unavailable");
      return;
    }

    const headers = aggregatedApiRequestHeaders(
      request.headers,
      target.host,
      user,
      this.clientCertificate !== undefined && this.clientKey !== undefined,
    );

    await new Promise<void>((resolve) => {
      let settled = false;
      const finish = (): void => {
        if (settled) return;
        settled = true;
        resolve();
      };
      const client = requestHttps({
        hostname: target.hostname,
        port: target.port,
        path: request.url ?? fallbackPath,
        method: request.method ?? "GET",
        headers,
        servername: target.servername,
        rejectUnauthorized: target.rejectUnauthorized,
        ...(target.ca === undefined ? {} : { ca: target.ca }),
        ...(this.clientCertificate === undefined ? {} : { cert: this.clientCertificate }),
        ...(this.clientKey === undefined ? {} : { key: this.clientKey }),
      }, (upstream) => {
        const responseConnectionHeaders = typeof upstream.headers.connection === "string"
          ? upstream.headers.connection.split(",").map((name) => name.trim().toLowerCase())
          : [];
        response.statusCode = upstream.statusCode ?? 502;
        for (const [name, value] of Object.entries(upstream.headers)) {
          const lowerName = name.toLowerCase();
          if (value === undefined || hopByHopHeaders.has(lowerName) || responseConnectionHeaders.includes(lowerName)) continue;
          response.setHeader(name, value);
        }
        onResponseStart?.();
        upstream.once("error", (error) => {
          if (!response.headersSent && !response.destroyed) {
            sendFailure(response, "the aggregated API server response could not be read");
          } else if (!response.destroyed) {
            response.destroy(error);
          }
          finish();
        });
        upstream.once("end", finish);
        upstream.pipe(response);
      });
      client.once("error", () => {
        if (!response.headersSent && !response.destroyed) {
          sendFailure(response, "the aggregated API server could not be reached");
        } else if (!response.destroyed) {
          response.destroy();
        }
        finish();
      });
      request.once("aborted", () => client.destroy());
      response.once("finish", finish);
      response.once("close", () => {
        if (!response.writableEnded) client.destroy();
        finish();
      });
      request.pipe(client);
    });
  }

  private async objects(): Promise<KubernetesObject[]> {
    const now = Date.now();
    if (this.apiServiceListCache !== undefined && this.apiServiceListCache.expiresAt > now) {
      return this.apiServiceListCache.items;
    }
    if (this.apiServiceListRequest !== undefined) return this.apiServiceListRequest;
    const resource = this.internalRegistry.getByPlural("apiservices", "apiregistration.k8s.io", "v1");
    if (resource === undefined) return [];
    const request = this.store.list(resource).then(({ items }) => {
      this.apiServiceListCache = { items, expiresAt: Date.now() + 1_000 };
      return items;
    });
    this.apiServiceListRequest = request;
    try {
      return await request;
    } finally {
      if (this.apiServiceListRequest === request) this.apiServiceListRequest = undefined;
    }
  }

  async forGroupVersion(group: string, version: string): Promise<KubernetesObject | undefined> {
    if (this.registry.versionsForGroup(group).includes(version)) return undefined;
    const services = await this.objects();
    return services.find((service) => {
      const spec = isRecord(service.spec) ? service.spec : {};
      return spec.group === group && spec.version === version;
    });
  }

  async aggregatedRemoteVersion(group: string, version: string): Promise<Record<string, unknown>> {
    const key = group + "/" + version;
    const service = await this.forGroupVersion(group, version);
    if (service === undefined) return { version, freshness: "Stale", resources: [] };
    const revision = `${service.metadata.uid ?? ""}/${service.metadata.resourceVersion ?? ""}`;
    const cached = this.remoteDiscovery.get(key);
    if (cached?.revision === revision && cached.expiresAt > Date.now()) return structuredClone(cached.value);
    const pending = this.remoteDiscoveryRequests.get(key);
    if (pending !== undefined) return structuredClone(await pending);
    const request = this.loadRemoteDiscovery(service, group, version).then((discovery) => {
      const value = discovery ?? { ...(cached?.value ?? { version, resources: [] }), freshness: "Stale" };
      this.remoteDiscovery.set(key, { revision, value, expiresAt: Date.now() + (discovery === undefined ? 5_000 : 60_000) });
      return value;
    });
    this.remoteDiscoveryRequests.set(key, request);
    try {
      return structuredClone(await request);
    } finally {
      if (this.remoteDiscoveryRequests.get(key) === request) this.remoteDiscoveryRequests.delete(key);
    }
  }

  private async loadRemoteDiscovery(service: KubernetesObject, group: string, version: string): Promise<Record<string, unknown> | undefined> {
    try {
      const target = await this.backendTarget(service);
      const identity = { username: "system:kube-aggregator", groups: ["system:masters"] };
      const aggregated = await this.requestBody(target, "/apis", 4 * 1024 * 1024, 5_000, identity, aggregatedDiscoveryMediaType);
      if (aggregated.statusCode === 503) return undefined;
      const contentType = aggregated.contentType ?? "";
      if (aggregated.statusCode === 200 && contentType.includes("g=apidiscovery.k8s.io") &&
          contentType.includes("v=v2") && contentType.includes("as=APIGroupDiscoveryList")) {
        return remoteVersionDiscovery(JSON.parse(aggregated.body.toString("utf8")) as unknown, group, version);
      }
      const legacy = await this.requestBody(target, "/apis/" + group + "/" + version);
      if (legacy.statusCode !== 200) return undefined;
      const document: unknown = JSON.parse(legacy.body.toString("utf8"));
      if (!isRecord(document) || document.groupVersion !== group + "/" + version) return undefined;
      const resources = legacyResourcesToDiscovery(document.resources);
      return resources === undefined ? undefined : { version, freshness: "Current", resources };
    } catch {
      return undefined;
    }
  }

  async discoverNamespacedResources(): Promise<NamespaceResourceDiscovery> {
    const result: NamespaceResourceDiscovery = { resources: [], discoveryErrors: [], parsingErrors: [] };
    const services = await this.objects();
    await Promise.all(services.map(async (service) => {
      const spec = isRecord(service.spec) ? service.spec : {};
      const group = typeof spec.group === "string" ? spec.group : "";
      const version = typeof spec.version === "string" ? spec.version : "";
      if (this.registry.versionsForGroup(group).includes(version)) return;
      const label = group === "" ? version : group + "/" + version;
      const dnsLabel = /^[a-z0-9](?:[-a-z0-9]*[a-z0-9])?$/;
      if (version.length === 0 || version.length > 63 || !dnsLabel.test(version) ||
          group.length > 253 || (group !== "" && !group.split(".").every((part) => dnsLabel.test(part)))) {
        result.parsingErrors.push("Invalid group version " + label);
        return;
      }
      try {
        const discovery = await this.aggregatedRemoteVersion(group, version);
        if (discovery.freshness != null && discovery.freshness !== "" && discovery.freshness !== "Current") {
          result.discoveryErrors.push("Discovery failed for " + label);
        }
        if (!Array.isArray(discovery.resources)) {
          result.parsingErrors.push("Invalid resource list for " + label);
          return;
        }
        for (const raw of discovery.resources) {
          if (!isRecord(raw) || typeof raw.resource !== "string" || !/^[a-z0-9][a-z0-9.-]*$/.test(raw.resource) ||
              (raw.scope !== "Namespaced" && raw.scope !== "Cluster") ||
              (raw.verbs != null && (!Array.isArray(raw.verbs) || raw.verbs.some((verb) => typeof verb !== "string")))) {
            result.parsingErrors.push("Invalid resource discovery for " + label);
            continue;
          }
          const verbs = (raw.verbs ?? []) as string[];
          if (raw.scope === "Namespaced" && verbs.includes("delete")) {
            result.resources.push({ group, version, plural: raw.resource, verbs });
          }
        }
      } catch (error) {
        result.discoveryErrors.push("Discovery failed for " + label + ": " + (error instanceof Error ? error.message : String(error)));
      }
    }));
    result.resources.sort((a, b) => (a.group + "/" + a.version + "/" + a.plural).localeCompare(b.group + "/" + b.version + "/" + b.plural));
    result.discoveryErrors.sort();
    result.parsingErrors.sort();
    return result;
  }

  private async resourceTarget(resource: Pick<NamespaceRemoteResource, "group" | "version">): Promise<ApiServiceBackendTarget> {
    const service = await this.forGroupVersion(resource.group, resource.version);
    if (service === undefined) throw new Error("APIService no longer serves " + resource.group + "/" + resource.version);
    return this.backendTarget(service);
  }

  async listNamespacedResource(resource: NamespaceRemoteResource, namespace: string): Promise<KubernetesObject[]> {
    if (!resource.verbs.includes("list")) return [];
    const target = await this.resourceTarget(resource);
    const path = namespaceResourcePath(resource, namespace);
    const items: KubernetesObject[] = [];
    const seenTokens = new Set<string>();
    let continuation: string | undefined;
    do {
      const query = new URLSearchParams({ limit: "500" });
      if (continuation !== undefined) query.set("continue", continuation);
      const response = await this.requestBody(target, path + "?" + query, 16 * 1024 * 1024, 5_000, namespaceControllerIdentity);
      if (response.statusCode === 404 || response.statusCode === 405) {
        if (continuation !== undefined) throw new Error("Resource list became unavailable");
        return [];
      }
      if (response.statusCode < 200 || response.statusCode >= 300) throw new Error("List returned HTTP " + response.statusCode);
      const document: unknown = JSON.parse(response.body.toString("utf8"));
      if (!isRecord(document) || !Array.isArray(document.items)) throw new Error("Invalid resource list");
      for (const item of document.items) {
        if (!isRecord(item) || !isRecord(item.metadata) || typeof item.metadata.name !== "string" ||
            item.metadata.name === "" || item.metadata.name === "." || item.metadata.name === ".." ||
            item.metadata.name.includes("/") || (item.metadata.namespace !== undefined && item.metadata.namespace !== namespace)) {
          throw new Error("Invalid resource metadata");
        }
        const metadata = item.metadata;
        items.push({
          apiVersion: resource.group === "" ? resource.version : resource.group + "/" + resource.version,
          kind: typeof item.kind === "string" ? item.kind : resource.plural,
          metadata: {
            name: metadata.name as string,
            namespace,
            ...(typeof metadata.uid === "string" ? { uid: metadata.uid } : {}),
            ...(Array.isArray(metadata.finalizers) ? { finalizers: metadata.finalizers.filter((value): value is string => typeof value === "string") } : {}),
          },
        });
      }
      const metadata = isRecord(document.metadata) ? document.metadata : {};
      continuation = typeof metadata.continue === "string" && metadata.continue !== "" ? metadata.continue : undefined;
      if (continuation !== undefined && seenTokens.has(continuation)) throw new Error("Repeated resource list continuation");
      if (continuation !== undefined) seenTokens.add(continuation);
    } while (continuation !== undefined);
    return items;
  }

  async deleteNamespacedCollection(resource: NamespaceRemoteResource, namespace: string): Promise<boolean> {
    if (!resource.verbs.includes("deletecollection")) return false;
    const target = await this.resourceTarget(resource);
    const body = Buffer.from(JSON.stringify({ apiVersion: "v1", kind: "DeleteOptions", propagationPolicy: "Background" }));
    const response = await this.requestBody(target, namespaceResourcePath(resource, namespace), 4 * 1024 * 1024,
      5_000, namespaceControllerIdentity, "application/json", undefined, "DELETE", body);
    if (response.statusCode === 404 || response.statusCode === 405) return false;
    if (response.statusCode < 200 || response.statusCode >= 300) throw new Error("Collection deletion returned HTTP " + response.statusCode);
    return true;
  }

  async deleteNamespacedResource(resource: NamespaceRemoteResource, namespace: string, object: KubernetesObject): Promise<void> {
    const name = object.metadata.name;
    if (typeof name !== "string") throw new Error("Resource name is required");
    const target = await this.resourceTarget(resource);
    const body = Buffer.from(JSON.stringify({
      apiVersion: "v1", kind: "DeleteOptions", propagationPolicy: "Background",
      ...(typeof object.metadata.uid === "string" ? { preconditions: { uid: object.metadata.uid } } : {}),
    }));
    const response = await this.requestBody(target, namespaceResourcePath(resource, namespace, name), 4 * 1024 * 1024,
      5_000, namespaceControllerIdentity, "application/json", undefined, "DELETE", body);
    if (response.statusCode !== 404 && (response.statusCode < 200 || response.statusCode >= 300)) {
      throw new Error("Resource deletion returned HTTP " + response.statusCode);
    }
  }

  async resolveScaleResource(reference: Record<string, unknown>): Promise<DiscoveredApiResource | undefined> {
    return this.resolveAutoscalerResource(reference, true);
  }

  async resolveMetricResource(reference: Record<string, unknown>): Promise<DiscoveredApiResource | undefined> {
    return this.resolveAutoscalerResource(reference, false);
  }

  private async resolveAutoscalerResource(reference: Record<string, unknown>, requireScale: boolean): Promise<DiscoveredApiResource | undefined> {
    const apiVersion = typeof reference.apiVersion === "string" ? reference.apiVersion : "";
    const kind = typeof reference.kind === "string" ? reference.kind : "";
    const parts = apiVersion.split("/");
    if (parts.length !== 2 || !parts[0] || !parts[1] || kind === "") return undefined;
    const group = parts[0];
    const groups = await this.groupsForDiscovery();
    const discovered = groups.find((entry) => entry.name === group);
    if (discovered === undefined) return undefined;
    let discoveryFailed = false;
    for (const { version } of discovered.versions) {
      if (this.registry.versionsForGroup(group).includes(version)) continue;
      const discovery = await this.aggregatedRemoteVersion(group, version);
      if (discovery.freshness === "Stale") {
        discoveryFailed = true;
        continue;
      }
      if (!Array.isArray(discovery.resources)) continue;
      for (const raw of discovery.resources) {
        if (!isRecord(raw) || (raw.scope !== "Namespaced" && (requireScale || raw.scope !== "Cluster")) || typeof raw.resource !== "string" ||
            !/^[a-z0-9][a-z0-9.-]*$/.test(raw.resource) || !isRecord(raw.responseKind) || raw.responseKind.kind !== kind) continue;
        if (requireScale) {
          const scale = Array.isArray(raw.subresources) ? raw.subresources.find((entry) => isRecord(entry) && entry.subresource === "scale") : undefined;
          if (!isRecord(scale) || !Array.isArray(scale.verbs) || !scale.verbs.includes("get") || !scale.verbs.includes("update")) continue;
        }
        return { group, version, plural: raw.resource, kind };
      }
    }
    if (discoveryFailed) throw new Error("Discovery failed for autoscaler resource group " + group);
    return undefined;
  }

  async getScale(resource: DiscoveredApiResource, namespace: string, name: string): Promise<KubernetesObject | undefined> {
    if (name === "" || name === "." || name === ".." || name.includes("/")) throw new Error("Invalid scale target name");
    const target = await this.resourceTarget(resource);
    const response = await this.requestBody(target, namespaceResourcePath(resource, namespace, name) + "/scale",
      4 * 1024 * 1024, 5_000, autoscalerIdentity);
    if (response.statusCode === 404) return undefined;
    if (response.statusCode < 200 || response.statusCode >= 300) throw new Error("Scale read returned HTTP " + response.statusCode);
    const value: unknown = JSON.parse(response.body.toString("utf8"));
    if (!isRecord(value) || !isRecord(value.metadata) || !isRecord(value.spec) || !isRecord(value.status) ||
        (value.metadata.name !== undefined && value.metadata.name !== name) ||
        (value.metadata.namespace !== undefined && value.metadata.namespace !== namespace)) throw new Error("Invalid scale response");
    return {
      apiVersion: typeof value.apiVersion === "string" ? value.apiVersion : "autoscaling/v1",
      kind: "Scale",
      metadata: { ...value.metadata, name, namespace },
      spec: value.spec,
      status: value.status,
    };
  }

  async updateScale(resource: DiscoveredApiResource, namespace: string, name: string, scale: KubernetesObject): Promise<void> {
    if (name === "" || name === "." || name === ".." || name.includes("/")) throw new Error("Invalid scale target name");
    const target = await this.resourceTarget(resource);
    const response = await this.requestBody(target, namespaceResourcePath(resource, namespace, name) + "/scale",
      4 * 1024 * 1024, 5_000, autoscalerIdentity, "application/json", undefined, "PUT", Buffer.from(JSON.stringify(scale)));
    if (response.statusCode === 409) throw new ApiError("Conflict", "Scale resource changed");
    if (response.statusCode < 200 || response.statusCode >= 300) throw new Error("Scale update returned HTTP " + response.statusCode);
  }

  async fetchAutoscalingMetric(group: string, pathSuffix: string): Promise<unknown> {
    if (group !== "custom.metrics.k8s.io" && group !== "external.metrics.k8s.io") {
      throw new Error("unsupported autoscaling metrics API group " + group);
    }
    if (!pathSuffix.startsWith("/") || pathSuffix.startsWith("//") || /[\\#]/.test(pathSuffix) ||
      pathSuffix.split(/[/?]/).some((segment) => segment === "..")) {
      throw new Error("autoscaling metrics API path is invalid");
    }
    const supported = group === "custom.metrics.k8s.io" ? new Set(["v1beta2", "v1beta1"]) : new Set(["v1beta1"]);
    const discovery = (await this.groupsForDiscovery()).find((entry) => entry.name === group);
    const version = discovery?.versions.find((entry) => supported.has(entry.version))?.version;
    const apiService = version === undefined ? undefined : await this.forGroupVersion(group, version);
    if (apiService === undefined || version === undefined) {
      throw new Error("APIService for " + group + " is not configured");
    }
    const target = await this.backendTarget(apiService);
    const response = await this.requestBody(
      target,
      "/apis/" + group + "/" + version + pathSuffix,
      4 * 1024 * 1024,
      5_000,
      autoscalerIdentity,
    );
    if (response.statusCode < 200 || response.statusCode >= 300) {
      throw new Error("GET " + group + pathSuffix + " returned status " + response.statusCode);
    }
    try {
      return JSON.parse(response.body.toString("utf8")) as unknown;
    } catch {
      throw new Error("GET " + group + pathSuffix + " returned invalid JSON");
    }
  }

  async openApiV3Discovery(): Promise<ApiServiceOpenApiV3Discovery> {
    const apiServices = await this.objects();
    const revision = createHash("sha256")
      .update(apiServices.map((apiService) => JSON.stringify([apiService.metadata.name, apiService.spec])).sort().join("\n"))
      .digest("hex");
    if (this.apiServiceOpenApiV3Cache?.revision === revision && this.apiServiceOpenApiV3Cache.expiresAt > Date.now()) {
      return this.apiServiceOpenApiV3Cache.value;
    }
    if (this.apiServiceOpenApiV3Request?.revision === revision) return this.apiServiceOpenApiV3Request.request;

    const request = this.loadOpenApiV3Discovery(apiServices);
    this.apiServiceOpenApiV3Request = { revision, request };
    try {
      const value = await request;
      if (this.apiServiceOpenApiV3Request?.request === request) {
        this.apiServiceOpenApiV3Cache = { revision, expiresAt: Date.now() + 15_000, value };
      }
      return value;
    } finally {
      if (this.apiServiceOpenApiV3Request?.request === request) this.apiServiceOpenApiV3Request = undefined;
    }
  }

  private async loadOpenApiV3Discovery(
    apiServices: KubernetesObject[],
  ): Promise<ApiServiceOpenApiV3Discovery> {
    const candidates = this.openApiV3Candidates(apiServices);
    this.removeStaleOpenApiV3Documents(candidates);
    await this.refreshOpenApiV3Documents(candidates);
    return this.aggregateOpenApiV3Documents(candidates);
  }

  private openApiV3Candidates(apiServices: KubernetesObject[]): KubernetesObject[] {
    return apiServices.filter((apiService) => {
      const spec = isRecord(apiService.spec) ? apiService.spec : {};
      const group = typeof spec.group === "string" ? spec.group : "";
      const version = typeof spec.version === "string" ? spec.version : "";
      return group !== "" && version !== "" && spec.service !== undefined && spec.service !== null &&
        !this.registry.versionsForGroup(group).includes(version);
    }).sort((left, right) => {
      const leftSpec = isRecord(left.spec) ? left.spec : {};
      const rightSpec = isRecord(right.spec) ? right.spec : {};
      const leftGroupPriority = typeof leftSpec.groupPriorityMinimum === "number" ? leftSpec.groupPriorityMinimum : 0;
      const rightGroupPriority = typeof rightSpec.groupPriorityMinimum === "number" ? rightSpec.groupPriorityMinimum : 0;
      const leftVersionPriority = typeof leftSpec.versionPriority === "number" ? leftSpec.versionPriority : 0;
      const rightVersionPriority = typeof rightSpec.versionPriority === "number" ? rightSpec.versionPriority : 0;
      return rightGroupPriority - leftGroupPriority || rightVersionPriority - leftVersionPriority ||
        (left.metadata.name ?? "").localeCompare(right.metadata.name ?? "");
    });
  }

  private removeStaleOpenApiV3Documents(candidates: KubernetesObject[]): void {
    const currentGroupVersions = new Map(candidates.flatMap((apiService) => {
      const name = apiService.metadata.name;
      const spec = isRecord(apiService.spec) ? apiService.spec : {};
      const group = typeof spec.group === "string" ? spec.group : "";
      const version = typeof spec.version === "string" ? spec.version : "";
      return typeof name === "string" && name !== "" ? [[name, group + "/" + version] as const] : [];
    }));
    for (const [name, cached] of this.apiServiceOpenApiV3Documents) {
      if (currentGroupVersions.get(name) !== cached.groupVersion) this.apiServiceOpenApiV3Documents.delete(name);
    }
  }

  private async refreshOpenApiV3Documents(candidates: KubernetesObject[]): Promise<void> {
    for (let offset = 0; offset < candidates.length; offset += 8) {
      const fetched = await Promise.all(candidates.slice(offset, offset + 8).map((service) => this.fetchOpenApiV3Document(service)));
      for (const service of fetched) {
        if (service !== undefined) this.apiServiceOpenApiV3Documents.set(service.name, {
          groupVersion: service.groupVersion,
          discovery: service.discovery,
        });
      }
    }
  }

  private async fetchOpenApiV3Document(apiService: KubernetesObject): Promise<CachedApiServiceDiscovery | undefined> {
    try {
      const spec = isRecord(apiService.spec) ? apiService.spec : {};
      const group = typeof spec.group === "string" ? spec.group : "";
      const version = typeof spec.version === "string" ? spec.version : "";
      const name = apiService.metadata.name;
      if (typeof name !== "string" || name === "" || group === "" || version === "") return undefined;
      const target = await this.backendTarget(apiService);
      const response = await this.requestBody(target, "/openapi/v3");
      if (response.statusCode === 404) return this.openApiV3FromV2(name, group, version);
      if (response.statusCode < 200 || response.statusCode >= 300) return undefined;
      const parsed = JSON.parse(response.body.toString("utf8")) as unknown;
      const remotePaths = isRecord(parsed) && isRecord(parsed.paths) ? parsed.paths : undefined;
      if (remotePaths === undefined) return undefined;
      const discovery: ApiServiceOpenApiV3Discovery = { paths: {}, routes: new Map(), documents: new Map() };
      for (const [rawPath, rawEntry] of Object.entries(remotePaths)) {
        if (!isRecord(rawEntry) || typeof rawEntry.serverRelativeURL !== "string") continue;
        const path = rawPath.replace(/^\/+/, "");
        const segments = path.split("/");
        if ((segments.length !== 2 && segments.length !== 3) || segments[0] !== "apis" ||
          segments.some((segment) => segment === "" || segment === "." || segment === ".." || /[?#\\]/.test(segment))) continue;
        const remoteGroup = segments[1] ?? "";
        const remoteVersion = segments[2] ?? "";
        if ((segments.length === 2 && this.registry.groupNames().includes(remoteGroup)) ||
          (segments.length === 3 && this.registry.versionsForGroup(remoteGroup).includes(remoteVersion))) continue;
        let remoteUrl: URL;
        try {
          remoteUrl = new URL(rawEntry.serverRelativeURL, "https://" + target.host);
        } catch {
          continue;
        }
        const remoteHash = remoteUrl.searchParams.get("hash");
        const hashQuery = remoteHash !== null && /^[a-zA-Z0-9._~-]{1,256}$/.test(remoteHash)
          ? "?hash=" + encodeURIComponent(remoteHash)
          : "";
        discovery.paths[path] = { serverRelativeURL: "/openapi/v3/" + path + hashQuery };
        discovery.routes.set(path, apiService);
      }
      return { name, groupVersion: group + "/" + version, discovery };
    } catch {
      return undefined;
    }
  }

  private async openApiV3FromV2(name: string, group: string, version: string): Promise<CachedApiServiceDiscovery | undefined> {
    await this.openApiV2Document();
    const cached = this.apiServiceOpenApiV2Documents.get(name);
    const filtered = cached?.groupVersion === group + "/" + version ? cached.document : undefined;
    const converted = filtered === undefined ? undefined : convertOpenApiV2ToV3(filtered);
    if (converted === undefined) return undefined;
    const path = "apis/" + group + "/" + version;
    const document = createOpenApiV3Payload(converted);
    const discovery: ApiServiceOpenApiV3Discovery = {
      paths: { [path]: { serverRelativeURL: "/openapi/v3/" + path + "?hash=" + document.hash } },
      routes: new Map(),
      documents: new Map([[path, document]]),
    };
    return { name, groupVersion: group + "/" + version, discovery };
  }

  private aggregateOpenApiV3Documents(candidates: KubernetesObject[]): ApiServiceOpenApiV3Discovery {
    const aggregate: ApiServiceOpenApiV3Discovery = {
      paths: {},
      routes: new Map(),
      documents: new Map(),
    };
    for (const apiService of candidates) {
      const name = apiService.metadata.name;
      if (typeof name !== "string") continue;
      const service = this.apiServiceOpenApiV3Documents.get(name);
      if (service === undefined) continue;
      for (const [path, entry] of Object.entries(service.discovery.paths)) {
        if (aggregate.paths[path] !== undefined) continue;
        aggregate.paths[path] = entry;
        const route = service.discovery.routes.get(path);
        if (route !== undefined) aggregate.routes.set(path, route);
        const document = service.discovery.documents.get(path);
        if (document !== undefined) aggregate.documents.set(path, document);
      }
    }
    return aggregate;
  }

  async openApiV2Document(): Promise<Record<string, unknown>> {
    const apiServices = await this.objects();
    const revision = createHash("sha256")
      .update(String(this.registry.openApiV3Revision) + "\n" +
        apiServices.map((apiService) => JSON.stringify([apiService.metadata.name, apiService.spec])).sort().join("\n"))
      .digest("hex");
    if (this.apiServiceOpenApiV2Cache?.revision === revision && this.apiServiceOpenApiV2Cache.expiresAt > Date.now()) {
      return this.apiServiceOpenApiV2Cache.document;
    }
    if (this.apiServiceOpenApiV2Request?.revision === revision) {
      return this.apiServiceOpenApiV2Request.request;
    }

    const request = this.loadOpenApiV2Document(apiServices, revision);
    this.apiServiceOpenApiV2Request = { revision, request };
    try {
      const document = await request;
      if (this.apiServiceOpenApiV2Request?.request === request) {
        const hasRemoteServices = apiServices.some((service) => isRecord(service.spec) && service.spec.service != null);
        this.apiServiceOpenApiV2Cache = { revision, expiresAt: hasRemoteServices ? Date.now() + 15_000 : Infinity, document };
      }
      return document;
    } finally {
      if (this.apiServiceOpenApiV2Request?.request === request) this.apiServiceOpenApiV2Request = undefined;
    }
  }

  private async loadOpenApiV2Document(apiServices: KubernetesObject[], revision: string): Promise<Record<string, unknown>> {
    const remoteServices: Array<{
      apiService: KubernetesObject;
      name: string;
      group: string;
      version: string;
      groupVersion: string;
    }> = [];
    for (const apiService of apiServices) {
      const name = apiService.metadata.name;
      const spec = isRecord(apiService.spec) ? apiService.spec : {};
      const group = typeof spec.group === "string" ? spec.group : "";
      const version = typeof spec.version === "string" ? spec.version : "";
      if (typeof name !== "string" || name === "" || group === "" || version === "" ||
        spec.service === undefined || spec.service === null || this.registry.versionsForGroup(group).includes(version)) continue;
      remoteServices.push({ apiService, name, group, version, groupVersion: group + "/" + version });
    }

    const previous = new Map(this.apiServiceOpenApiV2Documents);
    const documents = new Map<string, CachedApiServiceOpenApiV2>();
    for (const service of remoteServices) {
      const cached = previous.get(service.name);
      if (cached?.groupVersion === service.groupVersion) documents.set(service.name, cached);
    }

    for (let offset = 0; offset < remoteServices.length; offset += 8) {
      const fetched = await Promise.all(remoteServices.slice(offset, offset + 8).map(async (service) => {
        try {
          const cached = documents.get(service.name);
          const spec = isRecord(service.apiService.spec) ? service.apiService.spec : {};
          const sourceKey = JSON.stringify([spec.service, spec.caBundle, spec.insecureSkipTLSVerify]);
          const etag = cached?.sourceKey === sourceKey ? cached.etag : undefined;
          const target = await this.backendTarget(service.apiService);
          const response = await this.requestBody(target, "/openapi/v2", 32 * 1024 * 1024, 60_000, undefined, undefined, etag);
          if (response.statusCode === 304) return undefined;
          if (response.statusCode < 200 || response.statusCode >= 300) return undefined;
          const digest = createHash("sha256").update(response.body).digest("hex");
          const nextEtag = response.etag !== undefined && /^(?:W\/)?"[\x21\x23-\x7e\x80-\xff]*"$/.test(response.etag)
            ? response.etag : undefined;
          if (cached?.digest === digest) {
            return { name: service.name, cached: { ...cached, sourceKey, etag: nextEtag } };
          }
          const parsed = JSON.parse(response.body.toString("utf8")) as unknown;
          if (!isRecord(parsed) || parsed.swagger !== "2.0") return undefined;
          const document = filterOpenApiV2ForApiService(parsed, service.group, service.version);
          return document === undefined ? undefined : {
            name: service.name,
            cached: { groupVersion: service.groupVersion, document, digest, sourceKey, etag: nextEtag },
          };
        } catch {
          return undefined;
        }
      }));
      for (const result of fetched) {
        if (result === undefined) continue;
        documents.set(result.name, result.cached);
      }
    }

    if (this.apiServiceOpenApiV2Request?.revision === revision) {
      this.apiServiceOpenApiV2Documents.clear();
      for (const [name, cached] of documents) this.apiServiceOpenApiV2Documents.set(name, cached);
    }
    const previousAggregate = this.apiServiceOpenApiV2Cache;
    if (previousAggregate?.revision === revision && previous.size === documents.size &&
      [...documents].every(([name, cached]) => previous.get(name)?.document === cached.document)) {
      return previousAggregate.document;
    }

    const ordered = [...remoteServices].sort((left, right) => {
      const leftSpec = isRecord(left.apiService.spec) ? left.apiService.spec : {};
      const rightSpec = isRecord(right.apiService.spec) ? right.apiService.spec : {};
      const leftGroupPriority = typeof leftSpec.groupPriorityMinimum === "number" ? leftSpec.groupPriorityMinimum : 0;
      const rightGroupPriority = typeof rightSpec.groupPriorityMinimum === "number" ? rightSpec.groupPriorityMinimum : 0;
      const leftVersionPriority = typeof leftSpec.versionPriority === "number" ? leftSpec.versionPriority : 0;
      const rightVersionPriority = typeof rightSpec.versionPriority === "number" ? rightSpec.versionPriority : 0;
      return rightGroupPriority - leftGroupPriority || rightVersionPriority - leftVersionPriority || left.name.localeCompare(right.name);
    });
    const orderedDocuments = ordered.flatMap((service) => {
      const cached = documents.get(service.name);
      return cached?.groupVersion === service.groupVersion ? [cached.document] : [];
    });
    return mergeOpenApiV2Documents(this.registry.openApiV2(), orderedDocuments);
  }

  async groupsForDiscovery(): Promise<Array<{
    name: string;
    priority: number;
    versions: Array<{ groupVersion: string; version: string; priority: number }>;
  }>> {
    const groups = new Map<string, {
      name: string;
      priority: number;
      versions: Map<string, { groupVersion: string; version: string; priority: number }>;
    }>();
    for (const name of this.registry.groupNames()) {
      const group = { name, priority: apiGroupPriority(name), versions: new Map<string, { groupVersion: string; version: string; priority: number }>() };
      for (const version of this.registry.versionsForGroup(name)) {
        group.versions.set(version, { groupVersion: name + "/" + version, version, priority: 0 });
      }
      groups.set(name, group);
    }
    for (const apiService of await this.objects()) {
      const spec = isRecord(apiService.spec) ? apiService.spec : {};
      const name = typeof spec.group === "string" ? spec.group : undefined;
      const version = typeof spec.version === "string" ? spec.version : undefined;
      if (name === undefined || name === "" || version === undefined || version === "" ||
        this.registry.versionsForGroup(name).includes(version)) continue;
      const priority = typeof spec.groupPriorityMinimum === "number" && Number.isSafeInteger(spec.groupPriorityMinimum)
        ? spec.groupPriorityMinimum
        : 0;
      const versionPriority = typeof spec.versionPriority === "number" && Number.isSafeInteger(spec.versionPriority)
        ? spec.versionPriority
        : 0;
      const group = groups.get(name) ?? { name, priority, versions: new Map<string, { groupVersion: string; version: string; priority: number }>() };
      group.priority = Math.max(group.priority, priority);
      group.versions.set(version, {
        groupVersion: name + "/" + version,
        version,
        priority: versionPriority,
      });
      groups.set(name, group);
    }
    return [...groups.values()]
      .map((group) => ({
        name: group.name,
        priority: group.priority,
        versions: [...group.versions.values()]
          .sort((left, right) => right.priority - left.priority || compareApiVersionNames(left.version, right.version)),
      }))
      .sort((left, right) => right.priority - left.priority || left.name.localeCompare(right.name));
  }
}
