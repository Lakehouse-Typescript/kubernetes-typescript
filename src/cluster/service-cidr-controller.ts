import { containsAddress } from "../api/ip-network.js";
import { records } from "../api/json.js";
import { ipAddressManagedByLabel, ipAllocatorName, serviceCIDRFinalizer, serviceCIDRNetworks, serviceCIDRReady } from "../api/service-cidr.js";
import type { ResourceDefinition, ResourceRegistry } from "../api/resources.js";
import type { KubernetesObject } from "../api/types.js";
import type { ObjectStore, StoreChange } from "../storage/object-store.js";
import { runWatchLoop, waitForAbort } from "../storage/watch-loop.js";
import { NamespacedReconcileQueue } from "./namespaced-reconcile-queue.js";
import { ObjectReconciler } from "./reconcile-each.js";

const deletionGraceMs = 10_000;

function managedAddress(object: KubernetesObject | undefined): boolean {
  return object?.metadata.labels?.[ipAddressManagedByLabel] === ipAllocatorName;
}

function readyCondition(object: KubernetesObject, status: "True" | "False"): KubernetesObject | undefined {
  const reason = status === "True" ? "" : "Terminating";
  const message = status === "True" ? "Kubernetes Service CIDR is ready" :
    "There are still IPAddresses referencing the ServiceCIDR, please remove them or create a new ServiceCIDR";
  const conditions = records(object.status?.conditions);
  const index = conditions.findIndex((condition) => condition.type === "Ready");
  const previous = conditions[index];
  if (previous?.status === status && (previous.reason ?? "") === reason && previous.message === message) return undefined;
  const condition = {
    type: "Ready", status, reason, message,
    lastTransitionTime: previous?.status === status && typeof previous.lastTransitionTime === "string"
      ? previous.lastTransitionTime : new Date().toISOString(),
  };
  if (index < 0) conditions.push(condition);
  else conditions[index] = condition;
  return { ...structuredClone(object), status: { ...object.status, conditions } };
}

export class ServiceCIDRController {
  private deleting = false;
  private readonly objects = new ObjectReconciler((error) => this.onError(error));

  constructor(private readonly store: ObjectStore, private readonly registry: ResourceRegistry,
    private readonly updateMetadata: (resource: ResourceDefinition, object: KubernetesObject) => Promise<void>,
    private readonly onError: (error: unknown) => void = (error) => console.error("ServiceCIDR reconciliation failed", error)) {}

  async run(signal: AbortSignal): Promise<void> {
    const cidrs = this.registry.getByPlural("servicecidrs", "networking.k8s.io", "v1");
    const addresses = this.registry.getByPlural("ipaddresses", "networking.k8s.io", "v1");
    if (cidrs === undefined || addresses === undefined) throw new Error("ServiceCIDR and IPAddress APIs are required");
    this.deleting = false;
    const queue = new NamespacedReconcileQueue(signal, () => this.reconcile(cidrs, addresses, signal), this.onError);
    this.objects.queue = queue;
    const addressChange = (change: StoreChange): void => {
      if (this.deleting && (managedAddress(change.object) || managedAddress(change.previous))) void queue.request();
    };
    const watches = [
      runWatchLoop(this.store, { resource: cidrs, includeInitialState: true }, signal, {
        onInitial: () => { void queue.request(); },
        onChange: () => { void queue.request(); },
        onReconnect: () => { void queue.request(); }, onError: this.onError,
      }),
      runWatchLoop(this.store, { resource: addresses, includeInitialState: true }, signal, {
        onChange: addressChange, onReconnect: () => { void queue.request(); }, onError: this.onError,
      }),
    ];
    const resync = async (): Promise<void> => {
      while (!signal.aborted) {
        await waitForAbort(signal, deletionGraceMs);
        if (!signal.aborted && this.deleting) void queue.request();
      }
    };
    await Promise.all([...watches, resync()]);
    await queue.settled();
  }

  private async reconcile(cidrs: ResourceDefinition, addresses: ResourceDefinition, signal: AbortSignal): Promise<void> {
    const ranges = (await this.store.list(cidrs)).items;
    this.deleting = ranges.some((range) => range.metadata.deletionTimestamp !== undefined &&
      (range.metadata.finalizers ?? []).includes(serviceCIDRFinalizer));
    const activeNetworks = ranges.filter(serviceCIDRReady).flatMap((range) =>
      serviceCIDRNetworks(range).map((network) => ({ name: range.metadata.name, network })));
    const allocated = this.deleting ? (await this.store.list(addresses)).items.filter(managedAddress) : [];
    await this.objects.each(ranges, (range) => range, async (range) => {
      if (signal.aborted) return;
      const finalizers = range.metadata.finalizers ?? [];
      const protectedRange = finalizers.includes(serviceCIDRFinalizer);
      if (range.metadata.deletionTimestamp === undefined) {
        if (!protectedRange) {
          const updated = structuredClone(range);
          updated.metadata.finalizers = [...finalizers, serviceCIDRFinalizer];
          await this.updateMetadata(cidrs, updated);
          return;
        }
        const updated = readyCondition(range, "True");
        if (updated !== undefined) await this.store.update(cidrs, updated, range.metadata.resourceVersion, { subresource: "status" });
        return;
      }
      if (!protectedRange) return;
      const networks = serviceCIDRNetworks(range);
      const blocked = allocated.some((address) => {
        const ip = address.metadata.name;
        return ip !== undefined && networks.some((network) => containsAddress(network, ip)) &&
          !activeNetworks.some((entry) => entry.name !== range.metadata.name && containsAddress(entry.network, ip));
      });
      if (blocked) {
        const updated = readyCondition(range, "False");
        if (updated !== undefined) await this.store.update(cidrs, updated, range.metadata.resourceVersion, { subresource: "status" });
        return;
      }
      const deletedAt = Date.parse(range.metadata.deletionTimestamp);
      if (!Number.isFinite(deletedAt) || Date.now() - deletedAt < deletionGraceMs) return;
      const updated = structuredClone(range);
      const remaining = finalizers.filter((value) => value !== serviceCIDRFinalizer);
      if (remaining.length) updated.metadata.finalizers = remaining;
      else delete updated.metadata.finalizers;
      await this.updateMetadata(cidrs, updated);
    });
  }
}
