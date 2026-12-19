import { isIP } from "node:net";
import { request as requestHttps } from "node:https";
import type { ResourceRegistry } from "../api/resources.js";
import { isRecord } from "../api/types.js";
import type { ObjectStore } from "../storage/object-store.js";

const maximumBodyBytes = 16 * 1024 * 1024;

interface ConversionWebhookTarget {
  hostname: string;
  port: number;
  path: string;
  servername?: string;
  host?: string;
  ca?: Buffer;
}

export interface WebhookClientConfig {
  url?: string;
  caBundle?: string;
  service?: { namespace: string; name: string; path?: string; port?: number };
}

export class WebhookClient {
  constructor(private readonly store: ObjectStore, private readonly registry: ResourceRegistry) {}

  async target(clientConfig: WebhookClientConfig): Promise<ConversionWebhookTarget> {
    const ca = typeof clientConfig.caBundle === "string" && clientConfig.caBundle !== ""
      ? Buffer.from(clientConfig.caBundle, "base64")
      : undefined;
    if (typeof clientConfig.url === "string") {
      const url = new URL(clientConfig.url);
      if (url.protocol !== "https:" || url.username !== "" || url.password !== "" || url.search !== "" || url.hash !== "") {
        throw new Error("webhook URL must use HTTPS without credentials, query parameters, or a fragment");
      }
      const hostname = url.hostname;
      return {
        hostname,
        port: url.port === "" ? 443 : Number(url.port),
        path: url.pathname || "/",
        ...(isIP(hostname) === 0 ? { servername: hostname } : {}),
        ...(ca === undefined ? {} : { ca }),
      };
    }

    const service = clientConfig.service;
    if (service === undefined) throw new Error("webhook Service is not configured");
    const services = this.registry.getByPlural("services");
    if (services === undefined) throw new Error("the core Service API is not registered");
    const serviceObject = await this.store.get(services, service.namespace, service.name);
    if (serviceObject === undefined) throw new Error("webhook Service was not found");
    const serviceSpec = isRecord(serviceObject.spec) ? serviceObject.spec : {};
    const servicePorts = Array.isArray(serviceSpec.ports) ? serviceSpec.ports.filter(isRecord) : [];
    const servicePortNumber = service.port ?? 443;
    const servicePort = servicePorts.find((port) => port.port === servicePortNumber);
    if (servicePort === undefined) throw new Error("webhook Service port was not found");
    const targetPort = servicePort.targetPort ?? servicePort.port;
    const servicePortName = typeof servicePort.name === "string" ? servicePort.name : undefined;
    const endpointPortName = typeof targetPort === "string" ? targetPort : servicePortName;
    const endpointPortNumber = typeof targetPort === "number" ? targetPort : servicePortNumber;

    const endpointSlices = this.registry.getByPlural("endpointslices", "discovery.k8s.io", "v1");
    if (endpointSlices !== undefined) {
      const snapshot = await this.store.list(endpointSlices, service.namespace);
      for (const slice of snapshot.items) {
        const labels = isRecord(slice.metadata.labels) ? slice.metadata.labels : {};
        if (labels["kubernetes.io/service-name"] !== service.name) continue;
        const ports = Array.isArray(slice.ports) ? slice.ports.filter(isRecord) : [];
        const port = ports.find((entry) => endpointPortName !== undefined
          ? entry.name === endpointPortName
          : entry.port === endpointPortNumber);
        const resolvedPort = typeof port?.port === "number" ? port.port : endpointPortNumber;
        const endpoints = Array.isArray(slice.endpoints) ? slice.endpoints.filter(isRecord) : [];
        for (const endpoint of endpoints) {
          if (isRecord(endpoint.conditions) && endpoint.conditions.ready === false) continue;
          const addresses = Array.isArray(endpoint.addresses) ? endpoint.addresses : [];
          const address = addresses.find((value): value is string => typeof value === "string" && value !== "");
          if (address === undefined) continue;
          const servername = service.name + "." + service.namespace + ".svc";
          return {
            hostname: address,
            port: resolvedPort,
            path: service.path ?? "/",
            servername,
            host: servername,
            ...(ca === undefined ? {} : { ca }),
          };
        }
      }
    }

    const endpoints = this.registry.getByPlural("endpoints");
    if (endpoints !== undefined) {
      const endpointObject = await this.store.get(endpoints, service.namespace, service.name);
      const subsets = Array.isArray(endpointObject?.subsets) ? endpointObject.subsets.filter(isRecord) : [];
      for (const subset of subsets) {
        const ports = Array.isArray(subset.ports) ? subset.ports.filter(isRecord) : [];
        const port = ports.find((entry) => endpointPortName !== undefined
          ? entry.name === endpointPortName
          : entry.port === endpointPortNumber);
        const resolvedPort = typeof port?.port === "number" ? port.port : endpointPortNumber;
        const addresses = Array.isArray(subset.addresses) ? subset.addresses.filter(isRecord) : [];
        const address = addresses.find((entry) => typeof entry.ip === "string");
        if (typeof address?.ip !== "string") continue;
        const servername = service.name + "." + service.namespace + ".svc";
        return {
          hostname: address.ip,
          port: resolvedPort,
          path: service.path ?? "/",
          servername,
          host: servername,
          ...(ca === undefined ? {} : { ca }),
        };
      }
    }
    throw new Error("webhook Service has no ready endpoints");
  }

  async postReview(
    target: ConversionWebhookTarget,
    review: Record<string, unknown>,
    timeoutSeconds = 30,
  ): Promise<unknown> {
    const body = Buffer.from(JSON.stringify(review));
    if (body.byteLength > maximumBodyBytes) throw new Error("webhook request exceeds the 16 MiB limit");
    const path = target.path + (target.path.includes("?") ? "&" : "?") + "timeout=" + timeoutSeconds + "s";
    return new Promise((resolve, reject) => {
      const request = requestHttps({
        hostname: target.hostname,
        port: target.port,
        path,
        method: "POST",
        headers: {
          "content-type": "application/json",
          accept: "application/json",
          "content-length": body.byteLength,
          ...(target.host === undefined ? {} : { host: target.host }),
        },
        ...(target.servername === undefined ? {} : { servername: target.servername }),
        ...(target.ca === undefined ? {} : { ca: target.ca }),
      }, (response) => {
        const chunks: Buffer[] = [];
        let length = 0;
        response.on("data", (chunk: Buffer | string) => {
          const buffer = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
          length += buffer.byteLength;
          if (length > maximumBodyBytes) {
            response.destroy(new Error("webhook response exceeds the 16 MiB limit"));
            return;
          }
          chunks.push(buffer);
        });
        response.on("error", reject);
        response.on("end", () => {
          if (response.statusCode !== 200) {
            reject(new Error("webhook returned HTTP " + response.statusCode));
            return;
          }
          try {
            resolve(JSON.parse(Buffer.concat(chunks).toString("utf8")) as unknown);
          } catch {
            reject(new Error("webhook returned invalid JSON"));
          }
        });
      });
      const timeout = setTimeout(() => {
        const host = target.host ?? target.hostname;
        request.destroy(new Error(`Post "https://${host}${path}": context deadline exceeded`));
      }, timeoutSeconds * 1000);
      timeout.unref();
      request.once("close", () => clearTimeout(timeout));
      request.on("error", reject);
      request.end(body);
    });
  }

}
