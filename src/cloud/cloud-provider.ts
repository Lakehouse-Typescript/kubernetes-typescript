import { request } from "node:http";
import { isAbsolute } from "node:path";
import { record } from "../api/json.js";
import type { KubernetesObject } from "../api/types.js";
import type { CloudNodeAddress } from "./node-addresses.js";

export interface InstanceMetadata {
  providerID: string;
  instanceType?: string;
  nodeAddresses?: CloudNodeAddress[];
  zone?: string;
  region?: string;
  additionalLabels?: Record<string, string>;
}

export interface CloudRoute {
  name: string;
  targetNode: string;
  destinationCIDR: string;
  enableNodeAddresses?: boolean;
  targetNodeAddresses?: CloudNodeAddress[];
  blackhole?: boolean;
}

export interface CloudProvider {
  name: string;
  instances?: {
    metadata(node: KubernetesObject, signal: AbortSignal): Promise<InstanceMetadata>;
    exists(node: KubernetesObject, signal: AbortSignal): Promise<boolean>;
    shutdown(node: KubernetesObject, signal: AbortSignal): Promise<boolean>;
  };
  loadBalancer?: {
    get(cluster: string, service: KubernetesObject, signal: AbortSignal): Promise<boolean>;
    ensure(cluster: string, service: KubernetesObject, nodes: KubernetesObject[], signal: AbortSignal): Promise<Record<string, unknown>>;
    update?(cluster: string, service: KubernetesObject, nodes: KubernetesObject[], signal: AbortSignal): Promise<void>;
    delete(cluster: string, service: KubernetesObject, signal: AbortSignal): Promise<void>;
  };
  routes?: {
    list(cluster: string, signal: AbortSignal): Promise<CloudRoute[]>;
    create(cluster: string, route: CloudRoute, signal: AbortSignal): Promise<void>;
    delete(cluster: string, route: CloudRoute, signal: AbortSignal): Promise<void>;
  };
}

export class CloudProviderError extends Error {
  constructor(readonly code: string, message: string) {
    super(message);
  }
}

export class UnixCloudProvider {
  constructor(private readonly socket: string, private readonly timeoutMs = 30_000) {
    if (!isAbsolute(socket) || !Number.isSafeInteger(timeoutMs) || timeoutMs <= 0) {
      throw new Error("cloud provider requires an absolute Unix socket path and a positive timeout");
    }
  }

  async connect(signal: AbortSignal): Promise<CloudProvider> {
    const description = record(await this.call("describe", {}, signal));
    const name = description?.name;
    if (typeof name !== "string" || name === "") throw new Error("cloud provider returned an invalid name");
    const capabilities = record(description?.capabilities) ?? {};
    const call = (method: string, body: Record<string, unknown>, requestSignal: AbortSignal): Promise<unknown> =>
      this.call(method, body, requestSignal);
    const booleanResult = (value: unknown): boolean => {
      if (typeof value !== "boolean") throw new Error("cloud provider returned an invalid boolean");
      return value;
    };
    const objectResult = (value: unknown): Record<string, unknown> => {
      const object = record(value);
      if (object === undefined) throw new Error("cloud provider returned an invalid object");
      return object;
    };
    return {
      name,
      ...(capabilities.instances === true ? { instances: {
        metadata: async (node: KubernetesObject, s: AbortSignal) => {
          const result = objectResult(await call("instances/metadata", { node }, s));
          if (typeof result.providerID !== "string" || result.providerID === "") throw new Error("cloud provider returned an invalid providerID");
          return result as unknown as InstanceMetadata;
        },
        exists: async (node: KubernetesObject, s: AbortSignal) => booleanResult(await call("instances/exists", { node }, s)),
        shutdown: async (node: KubernetesObject, s: AbortSignal) => booleanResult(await call("instances/shutdown", { node }, s)),
      } } : {}),
      ...(capabilities.loadBalancer === true ? { loadBalancer: {
        get: async (cluster: string, service: KubernetesObject, s: AbortSignal) =>
          booleanResult(await call("loadBalancer/get", { cluster, service }, s)),
        ensure: async (cluster: string, service: KubernetesObject, nodes: KubernetesObject[], s: AbortSignal) =>
          objectResult(await call("loadBalancer/ensure", { cluster, service, nodes }, s)),
        ...(capabilities.loadBalancerUpdate === true ? {
          update: async (cluster: string, service: KubernetesObject, nodes: KubernetesObject[], s: AbortSignal) => {
            await call("loadBalancer/update", { cluster, service, nodes }, s);
          },
        } : {}),
        delete: async (cluster: string, service: KubernetesObject, s: AbortSignal) => {
          await call("loadBalancer/delete", { cluster, service }, s);
        },
      } } : {}),
      ...(capabilities.routes === true ? { routes: {
        list: async (cluster: string, s: AbortSignal) => {
          const result = await call("routes/list", { cluster }, s);
          if (!Array.isArray(result)) throw new Error("cloud provider returned an invalid route list");
          return result as CloudRoute[];
        },
        create: async (cluster: string, route: CloudRoute, s: AbortSignal) => { await call("routes/create", { cluster, route }, s); },
        delete: async (cluster: string, route: CloudRoute, s: AbortSignal) => { await call("routes/delete", { cluster, route }, s); },
      } } : {}),
    };
  }

  private call(method: string, body: Record<string, unknown>, signal: AbortSignal): Promise<unknown> {
    const payload = JSON.stringify(body);
    return new Promise((resolve, reject) => {
      const req = request({
        socketPath: this.socket, path: "/v1/" + method, method: "POST", signal,
        headers: { "content-type": "application/json", "content-length": Buffer.byteLength(payload) },
      }, (response) => {
        const chunks: Buffer[] = [];
        let size = 0;
        response.on("data", (chunk: Buffer) => {
          size += chunk.length;
          if (size > 8 * 1024 * 1024) {
            response.destroy(new Error("cloud provider response exceeds the size limit"));
            return;
          }
          chunks.push(chunk);
        });
        response.on("error", reject);
        response.on("end", () => {
          try {
            const envelope = record(JSON.parse(Buffer.concat(chunks).toString("utf8")) as unknown);
            const error = record(envelope?.error);
            if (error !== undefined) throw new CloudProviderError(
              typeof error.code === "string" ? error.code : "Unknown",
              typeof error.message === "string" ? error.message : "cloud provider request failed",
            );
            if (response.statusCode !== 200 || envelope === undefined || !Object.hasOwn(envelope, "result")) {
              throw new Error("cloud provider returned an invalid response");
            }
            resolve(envelope.result);
          } catch (error) { reject(error); }
        });
      });
      req.setTimeout(this.timeoutMs, () => req.destroy(new Error("cloud provider request timed out")));
      req.on("error", reject);
      req.end(payload);
    });
  }
}
