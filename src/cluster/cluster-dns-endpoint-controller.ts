import { record, records } from "../api/json.js";
import { randomUUID } from "node:crypto";
import { isIP } from "node:net";
import { isDeepStrictEqual } from "node:util";
import { ApiError } from "../api/errors.js";
import type { ResourceDefinition, ResourceRegistry } from "../api/resources.js";
import type { KubernetesObject } from "../api/types.js";
import type { ObjectStore } from "../storage/object-store.js";
import { runWatchLoop, waitForAbort } from "../storage/watch-loop.js";

const DNS_SERVICE_NAME = "kube-dns";
const DNS_SLICE_MANAGER = "kubernetes-typescript-dns-controller";
const DNS_SERVICE_LABEL = "kubernetes.io/service-name";
const DNS_MANAGER_LABEL = "endpointslice.kubernetes.io/managed-by";
const MAX_ENDPOINTS_PER_SLICE = 100;

type AddressType = "IPv4" | "IPv6";


function stringValue(value: unknown): string | undefined {
  return typeof value === "string" ? value : undefined;
}

function addressFamilies(service: KubernetesObject): AddressType[] {
  const configured = Array.isArray(record(service.spec)?.ipFamilies)
    ? (record(service.spec)?.ipFamilies as unknown[]).filter((family): family is AddressType => family === "IPv4" || family === "IPv6")
    : [];
  if (configured.length > 0) return [...new Set(configured)];
  const spec = record(service.spec) ?? {};
  const ips = [stringValue(spec.clusterIP), ...(Array.isArray(spec.clusterIPs)
    ? spec.clusterIPs.filter((value): value is string => typeof value === "string")
    : [])];
  return [...new Set(ips.flatMap((ip) => isIP(ip ?? "") === 4 ? ["IPv4" as const] : isIP(ip ?? "") === 6 ? ["IPv6" as const] : []))];
}

function nodeReady(node: KubernetesObject): boolean {
  return records(record(node.status)?.conditions).some((condition) => condition.type === "Ready" && condition.status === "True");
}

function nodeAddresses(node: KubernetesObject, family: AddressType): string[] {
  return records(record(node.status)?.addresses).flatMap((address) => {
    if (address.type !== "InternalIP" || typeof address.address !== "string") return [];
    const version = isIP(address.address.split("%")[0] ?? "");
    return version === (family === "IPv4" ? 4 : 6) ? [address.address.split("%")[0] ?? address.address] : [];
  });
}

function objectName(object: KubernetesObject): string | undefined {
  return stringValue(object.metadata.name);
}

function objectNamespace(object: KubernetesObject): string | undefined {
  return stringValue(object.metadata.namespace);
}

function sliceProjection(object: KubernetesObject): Record<string, unknown> {
  return {
    addressType: object.addressType,
    ports: object.ports,
    endpoints: object.endpoints,
    labels: object.metadata.labels,
    ownerReferences: object.metadata.ownerReferences,
  };
}

export class ClusterDnsEndpointController {
  private reconcilePromise: Promise<void> | undefined;
  private dirty = false;

  constructor(
    private readonly store: ObjectStore,
    private readonly registry: ResourceRegistry,
    private readonly port = 53,
    private readonly onError: (error: unknown) => void = (error) => console.error("cluster DNS endpoint reconciliation failed", error),
  ) {
    if (!Number.isSafeInteger(port) || port < 1 || port > 65_535) throw new Error("cluster DNS endpoint port must be an integer from 1 to 65535");
  }

  async run(signal: AbortSignal): Promise<void> {
    const nodeResource = this.registry.getByPlural("nodes");
    const serviceResource = this.registry.getByPlural("services");
    if (nodeResource === undefined || serviceResource === undefined ||
      this.registry.getByPlural("endpointslices", "discovery.k8s.io", "v1") === undefined) return;
    await this.requestReconcile(signal);
    await Promise.all([
      this.watchResource(nodeResource, signal),
      this.watchResource(serviceResource, signal),
    ]);
  }

  private async watchResource(resource: ResourceDefinition, signal: AbortSignal): Promise<void> {
    await runWatchLoop(this.store, {
      resource,
      ...(resource.plural === "services" ? { namespace: "kube-system" } : {}),
      includeInitialState: true,
    }, signal, {
      onInitial: (changes) => changes.length > 0 ? this.requestReconcile(signal) : undefined,
      onChange: () => this.requestReconcile(signal),
      onReconnect: () => this.requestReconcile(signal),
      onError: this.onError,
    });
  }

  private requestReconcile(signal: AbortSignal): Promise<void> {
    this.dirty = true;
    if (this.reconcilePromise !== undefined) return this.reconcilePromise;
    this.reconcilePromise = (async () => {
      let retryDelayMs = 250;
      while (this.dirty && !signal.aborted) {
        this.dirty = false;
        try {
          await this.reconcile(signal);
          retryDelayMs = 250;
        } catch (error) {
          this.dirty = true;
          this.onError(error);
          await waitForAbort(signal, retryDelayMs);
          retryDelayMs = Math.min(retryDelayMs * 2, 5_000);
        }
      }
    })().finally(() => {
      this.reconcilePromise = undefined;
      if (this.dirty && !signal.aborted) void this.requestReconcile(signal);
    });
    return this.reconcilePromise;
  }

  private async reconcile(signal: AbortSignal): Promise<void> {
    const nodeResource = this.registry.getByPlural("nodes");
    const serviceResource = this.registry.getByPlural("services");
    const sliceResource = this.registry.getByPlural("endpointslices", "discovery.k8s.io", "v1");
    if (nodeResource === undefined || serviceResource === undefined || sliceResource === undefined) return;
    const [nodeSnapshot, service] = await Promise.all([
      this.store.list(nodeResource),
      this.store.get(serviceResource, "kube-system", DNS_SERVICE_NAME),
    ]);
    if (signal.aborted || service === undefined || service.metadata.deletionTimestamp !== undefined) return;
    const families = addressFamilies(service);
    const serviceUid = stringValue(service.metadata.uid);
    if (families.length === 0 || serviceUid === undefined) return;
    const readyNodes = nodeSnapshot.items.filter(nodeReady);
    const desiredNames = new Set<string>();
    for (const family of families) {
      const endpoints = readyNodes.flatMap((node) => {
        const nodeName = objectName(node);
        const uid = stringValue(node.metadata.uid);
        if (nodeName === undefined || uid === undefined) return [];
        return [...new Set(nodeAddresses(node, family))].map((address) => ({
          addresses: [address],
          conditions: { ready: true, serving: true, terminating: false },
          nodeName,
          targetRef: { apiVersion: "v1", kind: "Node", name: nodeName, uid },
        }));
      });
      const endpointGroups = endpoints.length === 0
        ? [[]]
        : Array.from({ length: Math.ceil(endpoints.length / MAX_ENDPOINTS_PER_SLICE) }, (_, index) =>
          endpoints.slice(index * MAX_ENDPOINTS_PER_SLICE, (index + 1) * MAX_ENDPOINTS_PER_SLICE));
      for (let index = 0; index < endpointGroups.length; index += 1) {
        const name = `kube-dns-${family.toLowerCase()}${index === 0 ? "" : `-${index}`}`;
        desiredNames.add(name);
        const desired: KubernetesObject = {
          apiVersion: "discovery.k8s.io/v1",
          kind: "EndpointSlice",
          metadata: {
            name,
            namespace: "kube-system",
            labels: {
              [DNS_SERVICE_LABEL]: DNS_SERVICE_NAME,
              [DNS_MANAGER_LABEL]: DNS_SLICE_MANAGER,
            },
            ownerReferences: [{
              apiVersion: "v1",
              kind: "Service",
              name: DNS_SERVICE_NAME,
              uid: serviceUid,
              controller: true,
              blockOwnerDeletion: true,
            }],
          },
          addressType: family,
          ports: [
            { name: "dns-udp", protocol: "UDP", port: this.port },
            { name: "dns-tcp", protocol: "TCP", port: this.port },
          ],
          endpoints: endpointGroups[index] ?? [],
        };
        await this.reconcileObject(sliceResource, desired);
      }
    }

    const existingSlices = (await this.store.list(sliceResource, "kube-system")).items;
    for (const slice of existingSlices) {
      const labels = record(slice.metadata.labels) ?? {};
      if (labels[DNS_MANAGER_LABEL] !== DNS_SLICE_MANAGER) continue;
      const name = objectName(slice);
      if (name !== undefined && !desiredNames.has(name)) await this.deleteObject(sliceResource, slice);
    }
  }

  private async reconcileObject(resource: ResourceDefinition, desired: KubernetesObject): Promise<void> {
    const namespace = resource.namespaced ? objectNamespace(desired) : undefined;
    const name = objectName(desired);
    if (name === undefined) return;
    const current = await this.store.get(resource, namespace, name);
    if (current === undefined) {
      const created = structuredClone(desired);
      created.metadata.uid = randomUUID();
      created.metadata.creationTimestamp = new Date().toISOString();
      await this.store.create(resource, created);
      return;
    }
    if (isDeepStrictEqual(sliceProjection(current), sliceProjection(desired))) return;
    const updated: KubernetesObject = {
      ...structuredClone(current),
      ...structuredClone(desired),
      metadata: {
        ...structuredClone(current.metadata),
        ...structuredClone(desired.metadata),
        uid: current.metadata.uid,
        creationTimestamp: current.metadata.creationTimestamp,
        resourceVersion: current.metadata.resourceVersion,
      },
    };
    await this.store.update(resource, updated, current.metadata.resourceVersion);
  }

  private async deleteObject(resource: ResourceDefinition, object: KubernetesObject): Promise<void> {
    const name = objectName(object);
    if (name === undefined) return;
    try {
      await this.store.delete(resource, resource.namespaced ? objectNamespace(object) : undefined, name, object.metadata.resourceVersion);
    } catch (error) {
      if (error instanceof ApiError && error.reason === "NotFound") return;
      throw error;
    }
  }
}
