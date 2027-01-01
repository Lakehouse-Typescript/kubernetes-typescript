import { isDeepStrictEqual } from "node:util";
import { records } from "../api/json.js";
import type { ResourceRegistry } from "../api/resources.js";
import type { KubernetesObject } from "../api/types.js";
import type { ObjectStore } from "../storage/object-store.js";
import { runWatchLoop, waitForAbort } from "../storage/watch-loop.js";
import { containsNetwork, parseIpNetwork } from "../cluster/ip-cidr.js";
import { CloudProviderError, type CloudProvider, type CloudRoute, type InstanceMetadata } from "./cloud-provider.js";
import { cloudNodeAddresses, type CloudNodeAddress } from "./node-addresses.js";

export const externalCloudTaint = "node.cloudprovider.kubernetes.io/uninitialized";
const shutdownTaint = "node.cloudprovider.kubernetes.io/shutdown";
const lbFinalizer = "service.kubernetes.io/load-balancer-cleanup";

function strings(value: unknown): string[] {
  return Array.isArray(value) ? value.filter((item): item is string => typeof item === "string") : [];
}

function ready(node: KubernetesObject): boolean {
  return records(node.status?.conditions).some((condition) => condition.type === "Ready" && condition.status === "True");
}

function taint(node: KubernetesObject, key: string, add: boolean): void {
  const spec = node.spec ??= {};
  const existing = records(spec.taints);
  const filtered = existing.filter((entry) => entry.key !== key);
  const desired = key === externalCloudTaint ? { key, value: "true", effect: "NoSchedule" } : { key, effect: "NoSchedule" };
  const next = add ? [...filtered, desired] : filtered;
  if (next.length === 0) delete spec.taints;
  else spec.taints = next;
}

function hasTaint(node: KubernetesObject, key: string): boolean {
  return records(node.spec?.taints).some((entry) => entry.key === key);
}

function applyMetadata(node: KubernetesObject, metadata: InstanceMetadata): void {
  if (typeof metadata.providerID !== "string" || metadata.providerID === "") throw new Error("cloud providerID is required");
  const spec = node.spec ??= {};
  if (typeof spec.providerID === "string" && spec.providerID !== "" && spec.providerID !== metadata.providerID) {
    throw new Error("cloud providerID cannot change after initialization");
  }
  spec.providerID = metadata.providerID;
  const labels = { ...node.metadata.labels };
  for (const [key, value] of Object.entries(metadata.additionalLabels ?? {})) {
    if (typeof value === "string") labels[key] = value;
  }
  for (const [value, keys] of [
    [metadata.instanceType, ["node.kubernetes.io/instance-type", "beta.kubernetes.io/instance-type"]],
    [metadata.zone, ["topology.kubernetes.io/zone", "failure-domain.beta.kubernetes.io/zone"]],
    [metadata.region, ["topology.kubernetes.io/region", "failure-domain.beta.kubernetes.io/region"]],
  ] as const) {
    if (typeof value === "string" && value !== "") for (const key of keys) labels[key] = value;
  }
  node.metadata.labels = labels;
  const addresses = cloudNodeAddresses(node, metadata.nodeAddresses);
  if (addresses !== undefined) node.status = { ...node.status, addresses };
  taint(node, externalCloudTaint, false);
}

function contains(parent: string, child: string): boolean {
  const a = parseIpNetwork(parent), b = parseIpNetwork(child);
  return a !== undefined && b !== undefined && containsNetwork(a, b);
}

function routeKey(route: CloudRoute): string {
  return route.targetNode + "\0" + route.destinationCIDR;
}

function routeNodeAddresses(node: KubernetesObject): CloudNodeAddress[] {
  return records(node.status?.addresses).flatMap((entry) =>
    typeof entry.type === "string" && typeof entry.address === "string" ? [{ type: entry.type, address: entry.address }] : []);
}

function sameRouteNodeAddresses(left: CloudNodeAddress[], right: CloudNodeAddress[] | undefined): boolean {
  const keys = (addresses: CloudNodeAddress[]): string[] => addresses.map((entry) => JSON.stringify([entry.type, entry.address])).sort();
  return isDeepStrictEqual(keys(left), keys(right ?? []));
}

function podCidrs(node: KubernetesObject): string[] {
  const spec = node.spec ?? {};
  const configured = strings(spec.podCIDRs);
  return configured.length > 0 ? configured : typeof spec.podCIDR === "string" ? [spec.podCIDR] : [];
}

function nodeIncluded(node: KubernetesObject): boolean {
  const labels = node.metadata.labels ?? {};
  const excludeKey = "node.kubernetes.io/exclude-from-external-load-balancers";
  return !Object.hasOwn(labels, excludeKey) || ["0", "f", "F", "false", "False", "FALSE"].includes(labels[excludeKey] ?? "");
}

function eligibleNode(node: KubernetesObject): boolean {
  return node.metadata.deletionTimestamp === undefined && nodeIncluded(node) &&
    !records(node.spec?.taints).some((entry) => entry.key === "ToBeDeletedByClusterAutoscaler");
}

function fingerprint(object: KubernetesObject): string {
  return JSON.stringify([object.metadata.uid, object.metadata.labels, object.metadata.annotations, object.spec,
    object.metadata.deletionTimestamp, object.metadata.finalizers]);
}

export interface CloudControllerOptions {
  clusterName: string;
  clusterCidrs?: string[];
  loadBalancerClass?: string;
  resyncMs?: number;
  onError?: (error: unknown) => void;
  finalize: (resource: NonNullable<ReturnType<ResourceRegistry["getByPlural"]>>, object: KubernetesObject) => Promise<void>;
  deleteNode: (resource: NonNullable<ReturnType<ResourceRegistry["getByPlural"]>>, object: KubernetesObject) => Promise<void>;
}

export class CloudController {
  private readonly signatures = new Map<string, string>();
  private readonly serviceSignatures = new Map<string, { service: string; nodes: string }>();
  private routeSignature: string | undefined;
  private readonly onError: (error: unknown) => void;
  private readonly interval: number;

  constructor(
    private readonly store: ObjectStore,
    private readonly registry: ResourceRegistry,
    private readonly provider: CloudProvider,
    private readonly options: CloudControllerOptions,
  ) {
    this.interval = options.resyncMs ?? 30_000;
    this.onError = options.onError ?? ((error) => console.error("cloud controller reconciliation failed", error));
    if (options.clusterName.trim() === "" || !Number.isSafeInteger(this.interval) || this.interval < 1 ||
      options.clusterCidrs?.some((value) => parseIpNetwork(value) === undefined)) {
      throw new Error("cloud controller requires a cluster name, valid CIDRs and a positive resync interval");
    }
  }

  async run(signal: AbortSignal): Promise<void> {
    const nodes = this.registry.getByPlural("nodes"), services = this.registry.getByPlural("services");
    if (nodes === undefined || services === undefined) throw new Error("cloud controller requires Nodes and Services");
    // Nodes, routes and load balancers have a loop each, so a slow cloud call in one does not hold up the others.
    const loops = [this.reconcileNodes, this.reconcileRoutes, this.reconcileServices].map((reconcile) =>
      this.startLoop(signal, (force) => reconcile.call(this, signal, force)));
    const request = (resource: typeof nodes, resync = false): void => {
      for (const loop of resource === nodes ? loops : loops.slice(2)) loop.request(resync);
    };
    request(nodes);
    const watch = (resource: typeof nodes): Promise<void> => runWatchLoop(this.store, {
      resource, includeInitialState: true,
    }, signal, {
      onInitial: () => request(resource), onChange: (change) => {
        const projection = (object: KubernetesObject | undefined): unknown => object === undefined ? undefined :
          [fingerprint(object), object.status?.addresses, ready(object), object.status?.loadBalancer];
        if (change.type !== "MODIFIED" || !isDeepStrictEqual(projection(change.previous), projection(change.object))) request(resource);
      }, onReconnect: () => request(resource), onError: this.onError,
    });
    try {
      await Promise.all([watch(nodes), watch(services), (async () => {
        while (!signal.aborted) {
          await waitForAbort(signal, this.interval);
          if (!signal.aborted) request(nodes, true);
        }
      })()]);
    } finally { await Promise.all(loops.map((loop) => loop.settled())); }
  }

  private startLoop(signal: AbortSignal, reconcile: (force: boolean) => Promise<void>): {
    request: (resync: boolean) => void; settled: () => Promise<void> | undefined;
  } {
    let dirty = false, force = true, running: Promise<void> | undefined;
    const request = (resync: boolean): void => {
      dirty = true;
      force ||= resync;
      if (running !== undefined) return;
      running = (async () => {
        while (dirty && !signal.aborted) {
          dirty = false;
          const currentForce = force;
          force = false;
          try { await reconcile(currentForce); } catch (error) { if (!signal.aborted) this.onError(error); }
        }
      })().finally(() => {
        running = undefined;
        if (dirty && !signal.aborted) request(false);
      });
    };
    return { request, settled: () => running };
  }

  async reconcile(signal: AbortSignal, force = true): Promise<void> {
    await this.reconcileNodes(signal, force);
    await this.reconcileRoutes(signal, force);
    await this.reconcileServices(signal, force);
  }

  private async reconcileNodes(signal: AbortSignal, force: boolean): Promise<void> {
    const nodeResource = this.registry.getByPlural("nodes");
    if (nodeResource === undefined || signal.aborted) return;
    const nodeList = await this.store.list(nodeResource);
    const liveKeys = new Set<string>();
    for (const node of nodeList.items) {
      if (signal.aborted) return;
      const key = "node/" + (node.metadata.uid ?? node.metadata.name ?? "");
      liveKeys.add(key);
      const signature = JSON.stringify([fingerprint(node), node.status?.addresses, ready(node), hasTaint(node, shutdownTaint)]);
      if (!force && this.signatures.get(key) === signature) continue;
      try {
        if (this.provider.instances !== undefined) {
          let current = node;
          let initialized = false;
          if (!current.spec?.providerID || hasTaint(current, externalCloudTaint)) {
            const metadata = await this.provider.instances.metadata(current, signal);
            const updated = structuredClone(current);
            applyMetadata(updated, metadata);
            if (!isDeepStrictEqual(current, updated)) current = await this.store.update(nodeResource, updated, current.metadata.resourceVersion);
            initialized = true;
          }
          if (ready(current)) {
            if (hasTaint(current, shutdownTaint)) {
              const updated = structuredClone(current); taint(updated, shutdownTaint, false);
              current = await this.store.update(nodeResource, updated, current.metadata.resourceVersion);
            }
          } else if (current.spec?.providerID && !hasTaint(current, externalCloudTaint)) {
            if (!await this.provider.instances.exists(current, signal)) {
              await this.options.deleteNode(nodeResource, current);
              this.signatures.delete(key);
              continue;
            }
            const shutdown = await this.provider.instances.shutdown(current, signal);
            if (shutdown !== hasTaint(current, shutdownTaint)) {
              const updated = structuredClone(current); taint(updated, shutdownTaint, shutdown);
              current = await this.store.update(nodeResource, updated, current.metadata.resourceVersion);
            }
          }
          if (force && !initialized) {
            try {
              const metadata = await this.provider.instances.metadata(current, signal);
              const updated = structuredClone(current);
              applyMetadata(updated, metadata);
              if (!isDeepStrictEqual(current, updated)) current = await this.store.update(nodeResource, updated, current.metadata.resourceVersion);
            } catch (error) { if (!signal.aborted) this.onError(error); }
          }
          this.signatures.set(key, JSON.stringify([fingerprint(current), current.status?.addresses, ready(current), hasTaint(current, shutdownTaint)]));
        }
      } catch (error) { if (!signal.aborted) this.onError(error); }
    }
    for (const key of this.signatures.keys()) if (!liveKeys.has(key)) this.signatures.delete(key);
  }

  private async reconcileRoutes(signal: AbortSignal, force: boolean): Promise<void> {
    const nodeResource = this.registry.getByPlural("nodes");
    if (nodeResource === undefined || signal.aborted || this.provider.routes === undefined ||
      (this.options.clusterCidrs?.length ?? 0) === 0) return;
    const nodes = (await this.store.list(nodeResource)).items;
    const signature = JSON.stringify(nodes.map((node) => JSON.stringify([
      node.metadata.name, podCidrs(node), node.status?.addresses, node.metadata.deletionTimestamp,
    ])).sort());
    if (!force && signature === this.routeSignature) return;
    try {
      await this.syncRoutes(nodes, signal);
      this.routeSignature = signature;
    } catch (error) { if (!signal.aborted) this.onError(error); }
  }

  private async reconcileServices(signal: AbortSignal, force: boolean): Promise<void> {
    const nodeResource = this.registry.getByPlural("nodes"), serviceResource = this.registry.getByPlural("services");
    if (nodeResource === undefined || serviceResource === undefined || signal.aborted) return;
    const [{ items: nodes }, serviceList] = await Promise.all([this.store.list(nodeResource), this.store.list(serviceResource)]);
    const liveKeys = new Set<string>();
    const targets = nodes.filter(eligibleNode);
    const nodeSignature = JSON.stringify(nodes.map((node) => JSON.stringify([
      node.metadata.uid, node.metadata.name, eligibleNode(node), node.spec?.providerID,
    ])).sort());
    for (const service of serviceList.items) {
      if (signal.aborted) return;
      const key = "service/" + (service.metadata.uid ?? service.metadata.name ?? "");
      liveKeys.add(key);
      const signature = JSON.stringify([fingerprint(service), service.status?.loadBalancer]);
      const previous = this.serviceSignatures.get(key);
      if (!force && previous?.service === signature && previous.nodes === nodeSignature) continue;
      try {
        if (this.provider.loadBalancer !== undefined) {
          const balancer = this.provider.loadBalancer;
          const wantsUpdate = previous?.service === signature && previous.nodes !== nodeSignature &&
            service.spec?.type === "LoadBalancer" && service.spec.loadBalancerClass === this.options.loadBalancerClass &&
            service.metadata.deletionTimestamp === undefined && service.metadata.finalizers?.includes(lbFinalizer) === true;
          if (wantsUpdate && balancer.update !== undefined && await balancer.get(this.options.clusterName, service, signal)) {
            try { await balancer.update(this.options.clusterName, service, targets, signal); }
            catch (error) {
              if (!(error instanceof CloudProviderError && error.code === "ImplementedElsewhere")) throw error;
            }
            this.serviceSignatures.set(key, { service: signature, nodes: nodeSignature });
            continue;
          }
          const current = await this.reconcileService(service, targets, signal);
          if (current !== undefined) this.serviceSignatures.set(key, {
            service: JSON.stringify([fingerprint(current), current.status?.loadBalancer]), nodes: nodeSignature,
          });
          else this.serviceSignatures.delete(key);
        }
      } catch (error) { if (!signal.aborted) this.onError(error); }
    }
    for (const key of this.serviceSignatures.keys()) if (!liveKeys.has(key)) this.serviceSignatures.delete(key);
  }

  private async reconcileService(service: KubernetesObject, nodes: KubernetesObject[], signal: AbortSignal): Promise<KubernetesObject | undefined> {
    const resource = this.registry.getByPlural("services"), balancer = this.provider.loadBalancer;
    if (resource === undefined || balancer === undefined) return service;
    const spec = service.spec ?? {};
    const owns = spec.loadBalancerClass === this.options.loadBalancerClass;
    if (spec.type === "LoadBalancer" && !owns) return service;
    const wants = spec.type === "LoadBalancer" && service.metadata.deletionTimestamp === undefined;
    const hasFinalizer = service.metadata.finalizers?.includes(lbFinalizer) === true;
    if (!wants) {
      if (!hasFinalizer) return service;
      if (await balancer.get(this.options.clusterName, service, signal)) {
        try { await balancer.delete(this.options.clusterName, service, signal); } catch (error) {
          if (!(error instanceof CloudProviderError && error.code === "ImplementedElsewhere")) throw error;
        }
      }
      const updated = structuredClone(service);
      if (updated.status?.loadBalancer !== undefined) {
        updated.status = { ...updated.status, loadBalancer: {} };
        service = await this.store.update(resource, updated, service.metadata.resourceVersion);
      }
      const finalized = structuredClone(service);
      finalized.metadata.finalizers = (finalized.metadata.finalizers ?? []).filter((value) => value !== lbFinalizer);
      await this.options.finalize(resource, finalized);
      return undefined;
    }
    if (!hasFinalizer) {
      const updated = structuredClone(service);
      updated.metadata.finalizers = [...(updated.metadata.finalizers ?? []), lbFinalizer];
      service = await this.store.update(resource, updated, service.metadata.resourceVersion);
    }
    let status: Record<string, unknown>;
    try { status = await balancer.ensure(this.options.clusterName, service, nodes, signal); } catch (error) {
      if (error instanceof CloudProviderError && error.code === "ImplementedElsewhere") return service;
      throw error;
    }
    if (!isDeepStrictEqual(service.status?.loadBalancer, status)) {
      const updated = structuredClone(service);
      updated.status = { ...updated.status, loadBalancer: status };
      service = await this.store.update(resource, updated, service.metadata.resourceVersion);
    }
    return service;
  }

  private async syncRoutes(nodes: KubernetesObject[], signal: AbortSignal): Promise<void> {
    const routes = this.provider.routes, resource = this.registry.getByPlural("nodes");
    if (routes === undefined || resource === undefined) return;
    const ranges = this.options.clusterCidrs ?? [];
    const managed = (value: string): boolean => ranges.some((range) => contains(range, value));
    const desired = new Map<string, CloudRoute>();
    for (const node of nodes) {
      const name = node.metadata.name;
      if (name === undefined || node.metadata.deletionTimestamp !== undefined) continue;
      for (const destinationCIDR of podCidrs(node)) {
        if (!managed(destinationCIDR)) continue;
        const route: CloudRoute = { name: name + "-" + destinationCIDR.replace(/[^a-zA-Z0-9]/g, "-"),
          targetNode: name, destinationCIDR, targetNodeAddresses: routeNodeAddresses(node) };
        desired.set(routeKey(route), route);
      }
    }
    const existing = await routes.list(this.options.clusterName, signal);
    const present = new Set<string>();
    const blocked = new Set<string>();
    const errors: unknown[] = [];
    for (const route of existing) {
      if (typeof route.destinationCIDR !== "string" || !managed(route.destinationCIDR)) continue;
      const key = routeKey(route);
      const expected = desired.get(key);
      if (expected === undefined || route.blackhole === true || (route.enableNodeAddresses === true &&
        !sameRouteNodeAddresses(expected.targetNodeAddresses ?? [], route.targetNodeAddresses))) {
        try { await routes.delete(this.options.clusterName, route, signal); }
        catch (error) { errors.push(error); blocked.add(key); }
      } else present.add(key);
    }
    for (const [key, route] of desired) {
      if (present.has(key) || blocked.has(key)) continue;
      try { await routes.create(this.options.clusterName, route, signal); present.add(key); }
      catch (error) { errors.push(error); }
    }
    for (const node of nodes) {
      const rangesForNode = podCidrs(node);
      if (node.metadata.deletionTimestamp !== undefined || rangesForNode.length === 0 || !rangesForNode.every(managed)) continue;
      const created = rangesForNode.every((cidr) => present.has((node.metadata.name ?? "") + "\0" + cidr));
      const updated = structuredClone(node);
      const conditions = records(updated.status?.conditions);
      const old = conditions.find((condition) => condition.type === "NetworkUnavailable");
      const status = created ? "False" : "True", reason = created ? "RouteCreated" : "NoRouteCreated";
      if (old?.status === status && old.reason === reason) continue;
      const condition = { type: "NetworkUnavailable", status, reason,
        message: created ? "RouteController created a route" : "RouteController failed to create a route",
        lastTransitionTime: new Date().toISOString() };
      updated.status = { ...updated.status, conditions: [...conditions.filter((entry) => entry.type !== "NetworkUnavailable"), condition] };
      try { await this.store.update(resource, updated, node.metadata.resourceVersion); }
      catch (error) { errors.push(error); }
    }
    if (errors.length > 0) throw new AggregateError(errors, "cloud route reconciliation failed");
  }
}
