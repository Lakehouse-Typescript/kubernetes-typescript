import { createHash, randomUUID } from "node:crypto";
import { isIP } from "node:net";
import { isDeepStrictEqual } from "node:util";
import { ApiError } from "../api/errors.js";
import { record } from "../api/json.js";
import type { ResourceDefinition, ResourceRegistry } from "../api/resources.js";
import type { KubernetesObject } from "../api/types.js";
import type { ObjectStore } from "../storage/object-store.js";
import { withAbortSignal } from "../storage/abortable.js";

const leaseResource: ResourceDefinition = {
  apiVersion: "internal.kubernetes.typescript/v1",
  group: "internal.kubernetes.typescript",
  version: "v1",
  plural: "apiserverendpoints",
  singularName: "apiserverendpoint",
  kind: "ApiServerEndpoint",
  namespaced: false,
  verbs: ["get", "list", "create", "update", "delete"],
};
const manager = "kube-apiserver";
const managerLabel = "endpointslice.kubernetes.io/managed-by";
const serviceLabel = "kubernetes.io/service-name";
const leaseDurationMs = 30_000;

interface Endpoint {
  address: string;
  port: number;
}

function isConflict(error: unknown): boolean {
  return error instanceof ApiError && ["Conflict", "AlreadyExists", "NotFound"].includes(error.reason);
}

export class KubernetesServiceEndpoints {
  private readonly id = randomUUID();
  private timer: NodeJS.Timeout | undefined;
  private refreshPromise: Promise<void> | undefined;
  private readonly refreshAbort = new AbortController();
  private stopped = false;

  constructor(
    private readonly store: ObjectStore,
    private readonly registry: ResourceRegistry,
    private readonly address: string,
    private readonly port: number,
  ) {
    if (isIP(address) === 0 || address === "0.0.0.0" || address === "::") {
      throw new Error("API advertise address must be a concrete IP address");
    }
    if (!Number.isSafeInteger(port) || port < 1 || port > 65535) throw new Error("API advertise port is invalid");
  }

  async start(): Promise<void> {
    await this.refresh();
    if (this.stopped) return;
    this.timer = setInterval(() => {
      void this.refresh().catch((error: unknown) => {
        if (!this.stopped) console.error("API service endpoint reconciliation failed", error);
      });
    }, leaseDurationMs / 3);
    this.timer.unref();
  }

  async close(signal = AbortSignal.timeout(1_000)): Promise<void> {
    this.stopped = true;
    clearInterval(this.timer);
    this.refreshAbort.abort();
    try {
      if (this.refreshPromise !== undefined) await withAbortSignal(this.refreshPromise.catch(() => undefined), signal);
      const lease = await this.during(signal, () => this.store.get(leaseResource, undefined, this.id, { signal }));
      if (lease !== undefined) {
        try { await this.during(signal, () => this.store.delete(leaseResource, undefined, this.id, lease.metadata.resourceVersion)); }
        catch (error) { if (!isConflict(error)) throw error; }
      }
      await this.reconcile(signal);
    } catch (error) {
      // The lease expires automatically if storage is unavailable during shutdown.
      if (!signal.aborted) throw error;
    }
  }

  private during<T>(signal: AbortSignal, operation: () => Promise<T>): Promise<T> {
    signal.throwIfAborted();
    return withAbortSignal(operation(), signal);
  }

  private async refresh(): Promise<void> {
    if (this.stopped) return;
    if (this.refreshPromise !== undefined) return this.refreshPromise;
    this.refreshPromise = (async () => {
      const signal = this.refreshAbort.signal;
      const current = await this.during(signal, () => this.store.get(leaseResource, undefined, this.id, { signal }));
      const lease: KubernetesObject = {
        apiVersion: leaseResource.apiVersion, kind: leaseResource.kind,
        metadata: current?.metadata ?? { name: this.id, uid: this.id, creationTimestamp: new Date().toISOString() },
        spec: { address: this.address, port: this.port, expiresAt: Date.now() + leaseDurationMs },
      };
      if (current === undefined) await this.during(signal, () => this.store.create(leaseResource, lease));
      else await this.during(signal, () => this.store.update(leaseResource, lease, current.metadata.resourceVersion));
      await this.reconcile(signal);
    })().finally(() => { this.refreshPromise = undefined; });
    return this.refreshPromise;
  }

  private async reconcile(signal: AbortSignal): Promise<void> {
    const serviceResource = this.registry.getByPlural("services");
    const endpointsResource = this.registry.getByPlural("endpoints");
    const sliceResource = this.registry.getByPlural("endpointslices", "discovery.k8s.io", "v1");
    if (serviceResource === undefined || endpointsResource === undefined) return;
    const service = await this.during(signal, () => this.store.get(serviceResource, "default", "kubernetes", { signal }));
    if (service === undefined) return;
    const endpoints = new Map<string, Endpoint>();
    for (const lease of (await this.during(signal, () => this.store.list(leaseResource, undefined, undefined, { signal }))).items) {
      const spec = record(lease.spec);
      const name = lease.metadata.name;
      if (typeof spec?.expiresAt !== "number" || spec.expiresAt <= Date.now()) {
        if (name !== undefined) {
          try { await this.during(signal, () => this.store.delete(leaseResource, undefined, name, lease.metadata.resourceVersion)); }
          catch (error) { if (!isConflict(error)) throw error; }
        }
        continue;
      }
      if (typeof spec.address !== "string" || isIP(spec.address) === 0 ||
          typeof spec.port !== "number" || !Number.isSafeInteger(spec.port) || spec.port < 1 || spec.port > 65535) continue;
      endpoints.set(spec.address + "/" + spec.port, { address: spec.address, port: spec.port });
    }
    const groups = new Map<number, string[]>();
    for (const endpoint of [...endpoints.values()].sort((a, b) => a.address.localeCompare(b.address) || a.port - b.port)) {
      const addresses = groups.get(endpoint.port) ?? [];
      addresses.push(endpoint.address);
      groups.set(endpoint.port, addresses);
    }
    const subsets = [...groups].map(([port, addresses]) => ({
      addresses: addresses.map((ip) => ({ ip })), ports: [{ name: "https", port, protocol: "TCP" }],
    }));
    await this.upsert(endpointsResource, {
      apiVersion: "v1", kind: "Endpoints", metadata: {
        name: "kubernetes", namespace: "default",
        // The slices below are written here, so the mirroring controller must not add another one.
        labels: { "endpoints.kubernetes.io/managed-by": manager, "endpointslice.kubernetes.io/skip-mirror": "true" },
      }, subsets,
    }, "subsets", signal);
    if (sliceResource === undefined) return;
    const slices = new Map<string, { family: "IPv4" | "IPv6"; port: number; addresses: string[] }>();
    for (const endpoint of endpoints.values()) {
      const family = isIP(endpoint.address) === 4 ? "IPv4" : "IPv6";
      const key = family + "/" + endpoint.port;
      const slice = slices.get(key) ?? { family, port: endpoint.port, addresses: [] };
      slice.addresses.push(endpoint.address);
      slices.set(key, slice);
    }
    const desired = new Set<string>();
    for (const [key, slice] of [...slices].sort(([a], [b]) => a.localeCompare(b))) {
      const name = slices.size === 1 ? "kubernetes" : "kubernetes-" + createHash("sha256").update(key).digest("hex").slice(0, 10);
      desired.add(name);
      await this.upsert(sliceResource, {
        apiVersion: "discovery.k8s.io/v1", kind: "EndpointSlice",
        metadata: { name, namespace: "default", labels: { [serviceLabel]: "kubernetes", [managerLabel]: manager },
          ...(service.metadata.uid === undefined ? {} : { ownerReferences: [{ apiVersion: "v1", kind: "Service",
            name: "kubernetes", uid: service.metadata.uid, controller: true, blockOwnerDeletion: true }] }) },
        addressType: slice.family, ports: [{ name: "https", protocol: "TCP", port: slice.port }],
        endpoints: slice.addresses.sort().map((address) => ({ addresses: [address], conditions: { ready: true } })),
      }, "slice", signal);
    }
    for (const slice of (await this.during(signal, () => this.store.list(sliceResource, "default", undefined, { signal }))).items) {
      const name = slice.metadata.name;
      if (name !== undefined && slice.metadata.labels?.[managerLabel] === manager &&
          slice.metadata.labels?.[serviceLabel] === "kubernetes" && !desired.has(name)) {
        try { await this.during(signal, () => this.store.delete(sliceResource, "default", name, slice.metadata.resourceVersion)); }
        catch (error) { if (!isConflict(error)) throw error; }
      }
    }
  }

  private async upsert(resource: ResourceDefinition, desired: KubernetesObject, projection: "subsets" | "slice", signal: AbortSignal): Promise<void> {
    const name = desired.metadata.name as string;
    const current = await this.during(signal, () => this.store.get(resource, "default", name, { signal }));
    if (current === undefined) {
      desired.metadata.uid = randomUUID();
      desired.metadata.creationTimestamp = new Date().toISOString();
      try { await this.during(signal, () => this.store.create(resource, desired)); }
      catch (error) { if (!isConflict(error)) throw error; }
      return;
    }
    const fields = projection === "subsets" ? ["subsets"] : ["addressType", "ports", "endpoints"];
    if (fields.every((field) => isDeepStrictEqual(current[field], desired[field])) &&
        isDeepStrictEqual(current.metadata.labels, desired.metadata.labels) &&
        (projection !== "slice" || isDeepStrictEqual(current.metadata.ownerReferences, desired.metadata.ownerReferences))) return;
    try {
      await this.during(signal, () => this.store.update(resource, { ...current, ...desired, metadata: { ...current.metadata, ...desired.metadata } },
        current.metadata.resourceVersion));
    } catch (error) { if (!isConflict(error)) throw error; }
  }
}
