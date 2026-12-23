import { isIP } from "node:net";
import { isDeepStrictEqual } from "node:util";
import { ApiError } from "../api/errors.js";
import { containsAddress, type IpNetwork } from "../api/ip-network.js";
import {
  canonicalIPAddress, ipAddressFamilyLabel, ipAddressManagedByLabel, ipAllocatorName,
  referencesService, serviceCIDRNetworks, serviceClusterIPValues, serviceIPAddress,
} from "../api/service-cidr.js";
import type { ResourceDefinition, ResourceRegistry } from "../api/resources.js";
import { isRecord, type KubernetesObject } from "../api/types.js";
import type { ObjectStore, StoreChange } from "../storage/object-store.js";
import { runWatchLoop } from "../storage/watch-loop.js";
import { withAbortSignal } from "../storage/abortable.js";
import { ControllerEventRecorder } from "./controller-event-recorder.js";
import { NamespacedReconcileQueue } from "./namespaced-reconcile-queue.js";

const orphanGraceMs = 60_000;
const referenceGraceMs = 5_000;

function serviceIPs(service: KubernetesObject): string[] {
  if (service.spec?.type === "ExternalName") return [];
  return serviceClusterIPValues(service).flatMap((value) => {
    const ip = canonicalIPAddress(value);
    return ip === undefined ? [] : [ip];
  });
}

function managed(address: KubernetesObject): boolean {
  return address.metadata.labels?.[ipAddressManagedByLabel] === ipAllocatorName;
}

function correctLabels(address: KubernetesObject, ip: string): boolean {
  return managed(address) && address.metadata.labels?.[ipAddressFamilyLabel] === "IPv" + isIP(ip);
}

function serviceKey(namespace: string, name: string): string {
  return "service:" + namespace + "/" + name;
}

function addressKey(ip: string): string {
  return "address:" + ip;
}

function parentService(address: KubernetesObject): { namespace: string; name: string } | undefined {
  const ref = address.spec?.parentRef;
  if (!isRecord(ref) || (ref.group ?? "") !== "" || ref.resource !== "services" ||
    typeof ref.namespace !== "string" || ref.namespace === "" || typeof ref.name !== "string" || ref.name === "") return undefined;
  return { namespace: ref.namespace, name: ref.name };
}

export class ServiceIPRepair {
  private readonly services: ResourceDefinition;
  private readonly addresses: ResourceDefinition;
  private readonly cidrs: ResourceDefinition;
  private readonly recorder: ControllerEventRecorder;
  private queue: NamespacedReconcileQueue | undefined;
  private readonly timers = new Map<string, { due: number; timer: NodeJS.Timeout }>();
  private readonly firstSeen = new Map<string, number>();

  constructor(private readonly store: ObjectStore, registry: ResourceRegistry,
    private readonly onError: (error: unknown) => void = (error) => console.error("Service IP repair failed", error)) {
    const services = registry.getByPlural("services");
    const addresses = registry.getByPlural("ipaddresses", "networking.k8s.io");
    const cidrs = registry.getByPlural("servicecidrs", "networking.k8s.io");
    if (services === undefined || addresses === undefined || cidrs === undefined) {
      throw new Error("Service, ServiceCIDR and IPAddress APIs are required");
    }
    this.services = services;
    this.addresses = addresses;
    this.cidrs = cidrs;
    this.recorder = new ControllerEventRecorder(store, registry.getByPlural("events"), "ipallocator");
  }

  async reconcileAll(): Promise<void> {
    const [services, addresses, cidrs] = await Promise.all([
      this.store.list(this.services), this.store.list(this.addresses), this.store.list(this.cidrs),
    ]);
    const networks = cidrs.items.flatMap(serviceCIDRNetworks);
    // One object that cannot be repaired is reported after the pass and must not keep the others broken.
    let failure: { error: unknown } | undefined;
    const attempt = async (operation: () => Promise<void>): Promise<void> => {
      try { await this.ignoreRaces(operation); } catch (error) { failure ??= { error }; }
    };
    const byAddress = new Map(addresses.items.map((address) => [address.metadata.name, address]));
    const byService = new Map(services.items.map((service) =>
      [serviceKey(service.metadata.namespace ?? "", service.metadata.name ?? ""), service]));
    for (const service of services.items) {
      const { namespace, name } = service.metadata;
      if (!namespace || !name) continue;
      const needsRepair = serviceIPs(service).some((ip) => {
        const address = byAddress.get(ip);
        return !networks.some((network) => containsAddress(network, ip)) ||
          address === undefined || !referencesService(address, service) || !correctLabels(address, ip);
      });
      if (needsRepair) await attempt(() => this.syncService(namespace, name, networks));
    }
    for (const address of addresses.items) {
      const ip = address.metadata.name;
      if (!ip || !managed(address)) continue;
      const parent = parentService(address);
      const service = parent === undefined ? undefined : byService.get(serviceKey(parent.namespace, parent.name));
      if (service === undefined || !serviceIPs(service).includes(ip)) {
        await attempt(() => this.syncAddress(ip));
      }
    }
    if (failure !== undefined) throw (failure as { error: unknown }).error;
  }

  async run(signal: AbortSignal): Promise<void> {
    const queue = new NamespacedReconcileQueue(signal, (key) => this.syncKey(key), this.onError);
    this.queue = queue;
    const initial = (): void => { void queue.request(); };
    const serviceChange = (change: StoreChange): void => {
      const current = change.object;
      if (change.type === "MODIFIED" && change.previous !== undefined &&
        current.spec?.type === change.previous.spec?.type &&
        isDeepStrictEqual(serviceClusterIPValues(current), serviceClusterIPValues(change.previous))) return;
      this.enqueueService(current);
      for (const service of [current, change.previous]) {
        if (service === undefined) continue;
        for (const ip of serviceIPs(service)) void queue.request(addressKey(ip));
      }
    };
    const addressChange = (change: StoreChange): void => {
      const ip = change.object.metadata.name;
      if (ip) void queue.request(addressKey(ip));
      for (const address of [change.object, change.previous]) {
        if (address === undefined) continue;
        const parent = parentService(address);
        if (parent !== undefined) void queue.request(serviceKey(parent.namespace, parent.name));
      }
    };
    try {
      await Promise.all([
        runWatchLoop(this.store, { resource: this.services, includeInitialState: true }, signal, {
          onInitial: initial, onChange: serviceChange, onReconnect: initial, onError: this.onError,
        }),
        runWatchLoop(this.store, { resource: this.addresses, includeInitialState: true }, signal, {
          onInitial: initial, onChange: addressChange, onReconnect: initial, onError: this.onError,
        }),
        runWatchLoop(this.store, { resource: this.cidrs, includeInitialState: true }, signal, {
          onInitial: initial, onChange: initial, onReconnect: initial, onError: this.onError,
        }),
      ]);
      try { await withAbortSignal(queue.settled(), signal); }
      catch (error) { if (!signal.aborted) throw error; }
    } finally {
      this.queue = undefined;
      for (const { timer } of this.timers.values()) clearTimeout(timer);
      this.timers.clear();
      this.firstSeen.clear();
    }
  }

  private async syncKey(key: string | undefined): Promise<void> {
    if (key === undefined) return this.reconcileAll();
    if (key.startsWith("address:")) return this.syncAddress(key.slice(8));
    if (key.startsWith("service:")) {
      const [namespace, name] = key.slice(8).split("/");
      if (namespace && name) await this.syncService(namespace, name);
    }
  }

  private enqueueService(service: KubernetesObject): void {
    const { namespace, name } = service.metadata;
    if (namespace && name) void this.queue?.request(serviceKey(namespace, name));
  }

  private async syncService(namespace: string, name: string, knownNetworks?: IpNetwork[]): Promise<void> {
    const service = await this.store.get(this.services, namespace, name);
    if (service === undefined) return;
    const ips = serviceIPs(service);
    if (ips.length === 0) return;
    const networks = knownNetworks ?? (await this.store.list(this.cidrs)).items.flatMap(serviceCIDRNetworks);
    for (const ip of ips) {
      if (!networks.some((network) => containsAddress(network, ip))) {
        await this.warn(service, "ClusterIPOutOfRange", "Cluster IP " + ip + " is outside the ServiceCIDRs");
        continue;
      }
      const address = await this.store.get(this.addresses, undefined, ip);
      if (address === undefined) {
        await this.store.create(this.addresses, serviceIPAddress(ip, service));
        await this.warn(service, "ClusterIPNotAllocated", "Repaired the allocation of Cluster IP " + ip);
        continue;
      }
      if (referencesService(address, service)) {
        if (!correctLabels(address, ip) && address.metadata.deletionTimestamp === undefined) {
          const updated = structuredClone(address);
          updated.metadata.labels = {
            ...updated.metadata.labels, [ipAddressFamilyLabel]: "IPv" + isIP(ip), [ipAddressManagedByLabel]: ipAllocatorName,
          };
          await this.store.update(this.addresses, updated, address.metadata.resourceVersion);
        }
        continue;
      }
      const parent = parentService(address);
      const owner = parent === undefined ? undefined : await this.store.get(this.services, parent.namespace, parent.name);
      if (owner !== undefined && serviceIPs(owner).includes(ip)) {
        await this.warn(service, "ClusterIPAlreadyAllocated", "Cluster IP " + ip + " is also assigned to another Service");
        continue;
      }
      const ref = address.spec?.parentRef;
      const serviceReference = isRecord(ref) && (ref.group ?? "") === "" && ref.resource === "services";
      const grace = !serviceReference ? 0 : owner === undefined || owner.spec?.type === "ExternalName"
        ? orphanGraceMs : this.createdAfter(address, owner) ? referenceGraceMs : 0;
      const remaining = grace - this.age(address);
      if (remaining > 0) {
        this.schedule(serviceKey(namespace, name), remaining);
        continue;
      }
      if (await this.release(address)) {
        const current = await this.store.get(this.services, namespace, name);
        if (current !== undefined && serviceIPs(current).includes(ip)) {
          await this.store.create(this.addresses, serviceIPAddress(ip, current));
          await this.warn(current, "ClusterIPNotAllocated", "Repaired the reference for Cluster IP " + ip);
        }
      }
    }
  }

  private async syncAddress(ip: string): Promise<void> {
    const address = await this.store.get(this.addresses, undefined, ip);
    if (address === undefined || !managed(address)) return;
    const parent = parentService(address);
    const ref = address.spec?.parentRef;
    if (parent === undefined && isRecord(ref) && ((ref.group ?? "") !== "" || ref.resource !== "services")) {
      await this.release(address);
      return;
    }
    const service = parent === undefined ? undefined : await this.store.get(this.services, parent.namespace, parent.name);
    if (service !== undefined && serviceIPs(service).includes(ip)) {
      if (!correctLabels(address, ip)) this.enqueueService(service);
      return;
    }
    const grace = service === undefined || service.spec?.type === "ExternalName"
      ? orphanGraceMs : this.createdAfter(address, service) ? referenceGraceMs : 0;
    const remaining = grace - this.age(address);
    if (remaining > 0) {
      this.schedule(addressKey(ip), remaining);
      return;
    }
    await this.release(address);
  }

  private async release(address: KubernetesObject): Promise<boolean> {
    const name = address.metadata.name;
    if (!name) return false;
    if ((address.metadata.finalizers?.length ?? 0) > 0) {
      if (address.metadata.deletionTimestamp === undefined) {
        const updated = structuredClone(address);
        updated.metadata.deletionTimestamp = new Date().toISOString();
        updated.metadata.deletionGracePeriodSeconds = 0;
        await this.store.update(this.addresses, updated, address.metadata.resourceVersion);
      }
      return false;
    }
    await this.store.delete(this.addresses, undefined, name, address.metadata.resourceVersion);
    this.firstSeen.delete(address.metadata.uid ?? name);
    return true;
  }

  private age(address: KubernetesObject): number {
    const created = Date.parse(address.metadata.creationTimestamp ?? "");
    if (Number.isFinite(created)) return Math.max(0, Date.now() - created);
    const key = address.metadata.uid ?? address.metadata.name ?? "";
    const first = this.firstSeen.get(key) ?? Date.now();
    this.firstSeen.set(key, first);
    return Math.max(0, Date.now() - first);
  }

  private createdAfter(address: KubernetesObject, service: KubernetesObject): boolean {
    return Date.parse(address.metadata.creationTimestamp ?? "") > Date.parse(service.metadata.creationTimestamp ?? "");
  }

  private schedule(key: string, delay: number): void {
    if (this.queue === undefined) return;
    const due = Date.now() + delay;
    const previous = this.timers.get(key);
    if (previous !== undefined && previous.due <= due) return;
    if (previous !== undefined) clearTimeout(previous.timer);
    const timer = setTimeout(() => {
      this.timers.delete(key);
      void this.queue?.request(key);
    }, delay);
    timer.unref();
    this.timers.set(key, { due, timer });
  }

  private async warn(service: KubernetesObject, reason: string, message: string): Promise<void> {
    try {
      await this.recorder.record(service, "Warning", reason, message);
    } catch (error) {
      this.onError(error);
    }
  }

  private async ignoreRaces(operation: () => Promise<void>): Promise<void> {
    try {
      await operation();
    } catch (error) {
      if (error instanceof ApiError && ["AlreadyExists", "Conflict", "NotFound"].includes(error.reason)) return;
      throw error;
    }
  }
}
