import { request as requestHttp, type IncomingMessage, type ServerResponse } from "node:http";
import { request as requestHttps } from "node:https";
import { ApiError, notFound } from "../api/errors.js";
import { matchesFields, matchesLabels, parseFieldSelector, parseLabelSelector } from "../api/selectors.js";
import { isRecord, type KubernetesObject } from "../api/types.js";
import type { ObjectStore } from "../storage/object-store.js";
import { ResourceRegistry, type ResourceDefinition } from "../api/resources.js";
import { podUsageKey, ResourceUsageSamples, usageWindow, type ResourceUsageSample, type ResourceUsageSnapshot } from "./resource-usage-samples.js";

const maximumBodyBytes = 16 * 1024 * 1024;

interface MetricsRoute {
  namespace?: string;
  name?: string;
  subresource?: string;
}

type SendJson = (response: ServerResponse, statusCode: number, value: unknown, headers?: Record<string, string>) => void;

export interface ResourceMetricsHandlerOptions {
  store: ObjectStore;
  registry: ResourceRegistry;
  nodeStreamScheme: "http" | "https";
  nodeStreamPort?: number;
  nodeStreamPreferredAddressTypes: string[];
  nodeStreamBearerToken?: string;
  nodeStreamTlsCa?: Buffer;
  sendJson: SendJson;
}

function isTruthy(value: string | null): boolean {
  return value === "1" || value === "true";
}

function selected(
  object: KubernetesObject,
  labels: ReturnType<typeof parseLabelSelector>,
  fields: ReturnType<typeof parseFieldSelector>,
): boolean {
  return matchesLabels(object, labels) && matchesFields(object, fields);
}

export class ResourceMetricsHandler {
  private readonly nodeStatsCache = new Map<string, { observedAt: number; value: ResourceUsageSnapshot }>();
  private readonly nodeStatsRequests = new Map<string, Promise<ResourceUsageSnapshot>>();
  private readonly samples = new ResourceUsageSamples();
  private nextCachePrune = 0;
  private readonly store: ObjectStore;
  private readonly registry: ResourceRegistry;
  private readonly nodeStreamScheme: "http" | "https";
  private readonly nodeStreamPort: number | undefined;
  private readonly nodeStreamPreferredAddressTypes: string[];
  private readonly nodeStreamBearerToken: string | undefined;
  private readonly nodeStreamTlsCa: Buffer | undefined;
  private readonly sendJson: SendJson;

  constructor(options: ResourceMetricsHandlerOptions) {
    this.store = options.store;
    this.registry = options.registry;
    this.nodeStreamScheme = options.nodeStreamScheme;
    this.nodeStreamPort = options.nodeStreamPort;
    this.nodeStreamPreferredAddressTypes = options.nodeStreamPreferredAddressTypes;
    this.nodeStreamBearerToken = options.nodeStreamBearerToken;
    this.nodeStreamTlsCa = options.nodeStreamTlsCa;
    this.sendJson = options.sendJson;
  }

  private async nodeStatsSummaryFor(node: KubernetesObject): Promise<ResourceUsageSnapshot> {
    const nodeName = typeof node.metadata.name === "string" ? node.metadata.name : "";
    if (nodeName === "") throw new ApiError("ServiceUnavailable", "node metrics require a named Node");
    const now = Date.now();
    if (now >= this.nextCachePrune) {
      this.nextCachePrune = now + 60_000;
      for (const [key, entry] of this.nodeStatsCache) {
        if (now - entry.observedAt < 300_000) continue;
        this.nodeStatsCache.delete(key);
        this.samples.forget(key);
      }
    }
    const key = JSON.stringify([nodeName, node.metadata.uid ?? ""]);
    const cached = this.nodeStatsCache.get(key);
    if (cached !== undefined && now - cached.observedAt < 5_000) return cached.value;
    const inFlight = this.nodeStatsRequests.get(key);
    if (inFlight !== undefined) return inFlight;

    const request = this.fetchNodeStatsSummary(node).then((summary) => {
      const value = this.samples.observe(key, summary);
      this.nodeStatsCache.set(key, { observedAt: Date.now(), value });
      return value;
    }).finally(() => this.nodeStatsRequests.delete(key));
    this.nodeStatsRequests.set(key, request);
    return request;
  }

  async podMetricsFor(pods: KubernetesObject[]): Promise<Map<string, KubernetesObject>> {
    const metricsResource = this.registry.getByPlural("pods", "metrics.k8s.io", "v1beta1");
    const nodesResource = this.registry.getByPlural("nodes");
    if (metricsResource === undefined || nodesResource === undefined) {
      throw new ApiError("ServiceUnavailable", "resource metrics are not configured");
    }
    const nodeNames = new Set(pods.flatMap((pod) => {
      const nodeName = isRecord(pod.spec) ? pod.spec.nodeName : undefined;
      return typeof nodeName === "string" && nodeName !== "" ? [nodeName] : [];
    }));
    const nodeByName = new Map<string, KubernetesObject>();
    await Promise.all([...nodeNames].map(async (name) => {
      const node = await this.store.get(nodesResource, undefined, name);
      if (node !== undefined) nodeByName.set(name, node);
    }));
    const summaries = new Map<string, ResourceUsageSnapshot>();
    await Promise.all([...nodeByName].map(async ([name, node]) => {
      try {
        summaries.set(name, await this.nodeStatsSummaryFor(node));
      } catch {
        return;
      }
    }));
    const result = new Map<string, KubernetesObject>();
    for (const pod of pods) {
      const spec = isRecord(pod.spec) ? pod.spec : {};
      const nodeName = typeof spec.nodeName === "string" ? spec.nodeName : undefined;
      if (nodeName === undefined) continue;
      const summary = summaries.get(nodeName);
      if (summary === undefined) continue;
      const metric = this.podMetricsObject(metricsResource, pod, summary);
      if (metric === undefined) continue;
      const namespace = typeof pod.metadata.namespace === "string" ? pod.metadata.namespace : "";
      const name = typeof pod.metadata.name === "string" ? pod.metadata.name : "";
      if (namespace !== "" && name !== "") result.set(namespace + "/" + name, metric);
    }
    return result;
  }

  private async fetchNodeStatsSummary(node: KubernetesObject): Promise<Record<string, unknown>> {
    const nodeName = typeof node.metadata.name === "string" ? node.metadata.name : "";
    const status = isRecord(node.status) ? node.status : {};
    const addresses = Array.isArray(status.addresses) ? status.addresses.filter(isRecord) : [];
    const address = this.nodeStreamPreferredAddressTypes
      .map((type) => addresses.find((entry) => entry.type === type)?.address)
      .find((value): value is string => typeof value === "string" && value !== "");
    if (address === undefined) throw new ApiError("ServiceUnavailable", "Node " + nodeName + " has no usable address for metrics");
    const daemonEndpoints = isRecord(status.daemonEndpoints) ? status.daemonEndpoints : {};
    const kubeletEndpoint = isRecord(daemonEndpoints.kubeletEndpoint) ? daemonEndpoints.kubeletEndpoint : {};
    const advertisedPort = kubeletEndpoint.Port ?? kubeletEndpoint.port;
    const validAdvertisedPort = typeof advertisedPort === "number" && Number.isSafeInteger(advertisedPort) &&
      advertisedPort > 0 && advertisedPort <= 65_535;
    const port = this.nodeStreamPort ?? (validAdvertisedPort ? advertisedPort : 10_250);
    const headers = this.nodeStreamBearerToken === undefined
      ? undefined
      : { authorization: "Bearer " + this.nodeStreamBearerToken };
    const options = {
      hostname: address.replace(/^\[|\]$/g, ""),
      port,
      path: "/stats/summary?only_cpu_and_memory=true",
      method: "GET",
      ...(headers === undefined ? {} : { headers }),
    };
    return new Promise((resolve, reject) => {
      const onResponse = (response: IncomingMessage): void => {
        const chunks: Buffer[] = [];
        let length = 0;
        response.on("data", (chunk: Buffer | string) => {
          const buffer = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
          length += buffer.byteLength;
          if (length > maximumBodyBytes) {
            response.destroy(new Error("node stats response exceeds the 16 MiB limit"));
            return;
          }
          chunks.push(buffer);
        });
        response.on("end", () => {
          if (response.statusCode !== 200) {
            reject(new ApiError("ServiceUnavailable", "node " + nodeName + " returned HTTP " + response.statusCode + " for metrics"));
            return;
          }
          try {
            const value: unknown = JSON.parse(Buffer.concat(chunks).toString("utf8"));
            if (!isRecord(value)) throw new Error("node stats response must be a JSON object");
            resolve(value);
          } catch {
            reject(new ApiError("ServiceUnavailable", "node " + nodeName + " returned invalid metrics data", {}, 503));
          }
        });
        response.on("error", reject);
      };
      const outgoing = this.nodeStreamScheme === "https"
        ? requestHttps({ ...options, ...(this.nodeStreamTlsCa === undefined ? {} : { ca: this.nodeStreamTlsCa }) }, onResponse)
        : requestHttp(options, onResponse);
      outgoing.setTimeout(5_000, () => outgoing.destroy(new Error("node metrics request timed out")));
      outgoing.on("error", (error) => reject(new ApiError("ServiceUnavailable", "node " + nodeName + " metrics are unavailable: " + error.message)));
      outgoing.end();
    });
  }

  private nodeMetricsObject(resource: ResourceDefinition, node: KubernetesObject, snapshot: ResourceUsageSnapshot): KubernetesObject | undefined {
    const sample = snapshot.node;
    if (sample === undefined) return undefined;
    const metadata: Record<string, unknown> = { name: node.metadata.name };
    if (isRecord(node.metadata.labels)) metadata.labels = structuredClone(node.metadata.labels);
    return {
      apiVersion: resource.apiVersion,
      kind: resource.kind,
      metadata,
      timestamp: new Date(sample.timestamp).toISOString(),
      window: usageWindow(sample.windowMs),
      usage: sample.usage,
    };
  }

  private podMetricsObject(resource: ResourceDefinition, pod: KubernetesObject, snapshot: ResourceUsageSnapshot): KubernetesObject | undefined {
    const metadata = pod.metadata;
    const key = podUsageKey(metadata.uid, metadata.namespace, metadata.name);
    const samples = key === undefined ? undefined : snapshot.pods.get(key);
    if (samples === undefined) return undefined;
    const status = isRecord(pod.status) ? pod.status : {};
    const containerStatuses = [
      ...(Array.isArray(status.initContainerStatuses) ? status.initContainerStatuses : []),
      ...(Array.isArray(status.containerStatuses) ? status.containerStatuses : []),
      ...(Array.isArray(status.ephemeralContainerStatuses) ? status.ephemeralContainerStatuses : []),
    ].filter(isRecord);
    const statusesByName = new Map(containerStatuses.flatMap((entry) =>
      typeof entry.name === "string" ? [[entry.name, entry] as const] : [],
    ));
    const containers: Record<string, unknown>[] = [];
    let earliest: ResourceUsageSample | undefined;
    for (const [name, sample] of samples) {
      const containerStatus = statusesByName.get(name);
      const state = isRecord(containerStatus?.state) ? containerStatus.state : {};
      if (state.terminated !== undefined || state.waiting !== undefined) continue;
      containers.push({ name, usage: sample.usage });
      if (earliest === undefined || sample.timestamp < earliest.timestamp) earliest = sample;
    }
    if (earliest === undefined) return undefined;
    const metricMetadata: Record<string, unknown> = {
      name: metadata.name,
      namespace: metadata.namespace,
    };
    for (const field of ["uid", "creationTimestamp"] as const) {
      if (metadata[field] !== undefined) metricMetadata[field] = structuredClone(metadata[field]);
    }
    if (isRecord(metadata.labels)) metricMetadata.labels = structuredClone(metadata.labels);
    return {
      apiVersion: resource.apiVersion,
      kind: resource.kind,
      metadata: metricMetadata,
      timestamp: new Date(earliest.timestamp).toISOString(),
      window: usageWindow(earliest.windowMs),
      containers,
    };
  }

  async handleMetricsResource(
    response: ServerResponse,
    url: URL,
    route: MetricsRoute,
    resource: ResourceDefinition,
    method: string,
  ): Promise<void> {
    if (method !== "GET" && method !== "HEAD") {
      throw new ApiError("MethodNotAllowed", "metrics resources are read-only");
    }
    if (route.subresource !== undefined || isTruthy(url.searchParams.get("watch"))) {
      throw new ApiError("BadRequest", "metrics resources do not support subresources or watch requests");
    }
    const baseResource = resource.plural === "pods"
      ? this.registry.getByPlural("pods")
      : this.registry.getByPlural("nodes");
    if (baseResource === undefined) throw new ApiError("ServiceUnavailable", "the metrics source resource is unavailable");
    const labels = parseLabelSelector(url.searchParams.get("labelSelector"));
    const fields = parseFieldSelector(url.searchParams.get("fieldSelector"), baseResource);
    const baseItems = route.name === undefined
      ? (await this.store.list(baseResource, route.namespace)).items
      : await this.store.get(baseResource, route.namespace, route.name).then((object) => object === undefined ? [] : [object]);
    const selectedItems = baseItems.filter((object) => selected(object, labels, fields));
    const nodesResource = this.registry.getByPlural("nodes");
    if (nodesResource === undefined) throw new ApiError("ServiceUnavailable", "Node discovery is unavailable");
    const nodeByName = new Map<string, KubernetesObject>();
    if (resource.plural === "nodes") {
      for (const node of selectedItems) {
        if (typeof node.metadata.name === "string") nodeByName.set(node.metadata.name, node);
      }
    } else {
      const names = new Set(selectedItems.flatMap((pod) => {
        const nodeName = isRecord(pod.spec) ? pod.spec.nodeName : undefined;
        return typeof nodeName === "string" && nodeName !== "" ? [nodeName] : [];
      }));
      await Promise.all([...names].map(async (name) => {
        const node = await this.store.get(nodesResource, undefined, name);
        if (node !== undefined) nodeByName.set(name, node);
      }));
    }
    const summaries = new Map<string, ResourceUsageSnapshot>();
    await Promise.all([...nodeByName].map(async ([name, node]) => {
      try {
        summaries.set(name, await this.nodeStatsSummaryFor(node));
      } catch {
        return;
      }
    }));
    const items = selectedItems.flatMap((object) => {
      let nodeName: string | undefined;
      if (resource.plural === "nodes") {
        nodeName = typeof object.metadata.name === "string" ? object.metadata.name : undefined;
      } else {
        const spec = isRecord(object.spec) ? object.spec : {};
        nodeName = typeof spec.nodeName === "string" ? spec.nodeName : undefined;
      }
      if (nodeName === undefined) return [];
      const summary = summaries.get(nodeName);
      if (summary === undefined) return [];
      const metric = resource.plural === "nodes"
        ? this.nodeMetricsObject(resource, object, summary)
        : this.podMetricsObject(resource, object, summary);
      return metric === undefined ? [] : [metric];
    });
    if (route.name !== undefined) {
      const metric = items[0];
      if (metric === undefined) throw notFound(resource.kind, route.name, route.namespace);
      this.sendJson(response, 200, metric);
      return;
    }
    const list = {
      apiVersion: resource.apiVersion,
      kind: resource.listKind ?? resource.kind + "List",
      metadata: { resourceVersion: await this.store.currentRevision(), continue: "" },
      items,
    };
    this.sendJson(response, 200, list);
  }
}
