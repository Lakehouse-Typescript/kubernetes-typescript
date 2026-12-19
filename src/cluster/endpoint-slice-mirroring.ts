import { randomUUID } from "node:crypto";
import { performance } from "node:perf_hooks";
import { isDeepStrictEqual } from "node:util";
import { ApiError } from "../api/errors.js";
import { record, records } from "../api/json.js";
import type { ResourceDefinition, ResourceRegistry } from "../api/resources.js";
import type { KubernetesObject, OwnerReference } from "../api/types.js";
import { ipAddressNumber } from "../node/ip-address.js";
import type { ObjectStore, StoreChange } from "../storage/object-store.js";
import { runWatchLoop } from "../storage/watch-loop.js";
import { formatIpNetwork } from "./ip-cidr.js";
import { ControllerEventRecorder } from "./controller-event-recorder.js";
import { NamespacedReconcileQueue } from "./namespaced-reconcile-queue.js";

const serviceLabel = "kubernetes.io/service-name";
const managedLabel = "endpointslice.kubernetes.io/managed-by";
const skipLabel = "endpointslice.kubernetes.io/skip-mirror";
const manager = "endpointslicemirroring-controller.k8s.io";
const leaderAnnotation = "control-plane.alpha.kubernetes.io/leader";
const ignoredAnnotations = new Set([
  "endpoints.kubernetes.io/last-change-trigger-time",
  "kubectl.kubernetes.io/last-applied-configuration",
]);
const maxAddressesPerSubset = 1_000;
type AddressType = "IPv4" | "IPv6";
type Value = Record<string, unknown>;
interface Address { value: Value; ready: boolean }
interface PortGroup { port?: Value; addresses: Map<string, Address> }
interface Subset { ports: Value[]; addresses: Address[] }
interface DesiredSlice { addressType: AddressType; ports: Value[]; endpoints: Value[] }
interface Efficiency { endpoints: number; slices: number; desiredSlices: number }

function portKey(port: Value): string {
  return JSON.stringify([port.name ?? "", port.protocol ?? "TCP", port.port ?? null, port.appProtocol ?? null]);
}

function portsKey(ports: Value[]): string {
  return JSON.stringify(ports.map(portKey).sort());
}

function endpointKey(endpoint: Value): string {
  const target = record(endpoint.targetRef);
  const addresses = Array.isArray(endpoint.addresses) ? [...endpoint.addresses].sort() : [];
  return JSON.stringify([addresses, endpoint.hostname ?? "", target?.namespace ?? "", target?.name ?? ""]);
}

function addressKey(address: Value): string {
  return JSON.stringify([address.ip ?? "", record(address.targetRef)?.uid ?? ""]);
}

function endpointPort(port: Value): Value {
  return {
    name: typeof port.name === "string" ? port.name : "",
    protocol: typeof port.protocol === "string" && port.protocol !== "" ? port.protocol : "TCP",
    ...(typeof port.port === "number" ? { port: port.port } : {}),
    ...(typeof port.appProtocol === "string" ? { appProtocol: port.appProtocol } : {}),
  };
}

// Repack ports that offer the same set of addresses, preserving readiness.
function repackSubsets(raw: unknown): Subset[] {
  const ports = new Map<string, PortGroup>();
  const addresses = new Map<string, Value>();
  for (const subset of records(raw)) {
    const subsetPorts = records(subset.ports).map(endpointPort);
    const entries: Array<Value | undefined> = subsetPorts.length === 0 ? [undefined] : subsetPorts;
    for (const port of entries) {
      const key = port === undefined ? "" : portKey(port);
      const group = ports.get(key) ?? { ...(port === undefined ? {} : { port }), addresses: new Map<string, Address>() };
      ports.set(key, group);
      for (const [field, ready] of [["addresses", true], ["notReadyAddresses", false]] as const) {
        for (const address of records(subset[field])) {
          const id = addressKey(address);
          const value = addresses.get(id) ?? address;
          addresses.set(id, value);
          const previous = group.addresses.get(id);
          if (previous === undefined || previous.ready) group.addresses.set(id, { value, ready });
        }
      }
    }
  }
  const subsets = new Map<string, Subset>();
  for (const group of ports.values()) {
    if (group.addresses.size === 0) continue;
    const ordered = [...group.addresses.entries()].sort(([a], [b]) => a.localeCompare(b));
    const key = JSON.stringify(ordered.map(([id, address]) => [id, address.ready]));
    const subset = subsets.get(key) ?? { ports: [], addresses: ordered.map(([, address]) => address) };
    if (group.port !== undefined && typeof group.port.port === "number" && group.port.port > 0) subset.ports.push(group.port);
    subsets.set(key, subset);
  }
  return [...subsets.entries()].sort(([a], [b]) => a.localeCompare(b)).map(([, subset]) => {
    subset.ports.sort((a, b) => portKey(a).localeCompare(portKey(b)));
    subset.addresses.sort((a, b) => Number(b.ready) - Number(a.ready) || addressKey(a.value).localeCompare(addressKey(b.value)));
    return subset;
  });
}

function canonicalIp(input: unknown): { type: AddressType; ip: string } | undefined {
  if (typeof input !== "string" || input.includes("%")) return undefined;
  let value = input;
  if (value.includes(".")) {
    const colon = value.lastIndexOf(":");
    const tail = value.slice(colon + 1);
    const parts = tail.split(".");
    if (parts.length !== 4 || parts.some((part) => !/^\d{1,3}$/.test(part) || Number(part) > 255)) return undefined;
    value = value.slice(0, colon + 1) + parts.map(Number).join(".");
  }
  const parsed = ipAddressNumber(value);
  if (parsed === undefined) return undefined;
  if (parsed.family === 4 || parsed.value >> 32n === 0xffffn) {
    const address = parsed.value & 0xffffffffn;
    return { type: "IPv4", ip: formatIpNetwork({ family: 4, bits: 32, prefix: 32, network: address }).split("/")[0]! };
  }
  return { type: "IPv6", ip: formatIpNetwork({ family: 6, bits: 128, prefix: 128, network: parsed.value }).split("/")[0]! };
}

function desiredSlices(endpoints: KubernetesObject): { slices: DesiredSlice[]; invalid: number; skipped: number } {
  const groups = new Map<string, { addressType: AddressType; ports: Value[]; endpoints: Map<string, Value> }>();
  let invalid = 0, skipped = 0;
  for (const subset of repackSubsets(endpoints.subsets)) {
    let added = 0;
    for (const address of subset.addresses) {
      if (added >= maxAddressesPerSubset) { skipped++; continue; }
      const parsed = canonicalIp(address.value.ip);
      if (parsed === undefined) { invalid++; skipped++; continue; }
      added++;
      const key = JSON.stringify([parsed.type, portsKey(subset.ports)]);
      const slice = groups.get(key) ?? { addressType: parsed.type, ports: subset.ports, endpoints: new Map<string, Value>() };
      groups.set(key, slice);
      const value = address.value;
      const endpoint: Value = {
        addresses: [parsed.ip], conditions: { ready: address.ready },
        ...(record(value.targetRef) === undefined ? {} : { targetRef: structuredClone(value.targetRef) }),
        ...(typeof value.nodeName === "string" ? { nodeName: value.nodeName } : {}),
        ...(typeof value.hostname === "string" && value.hostname !== "" ? { hostname: value.hostname } : {}),
      };
      slice.endpoints.set(endpointKey(endpoint), endpoint);
    }
  }
  const slices = [...groups.values()].map((group) => ({
    ...group, endpoints: [...group.endpoints.values()].sort((a, b) => endpointKey(a).localeCompare(endpointKey(b))),
  }));
  return { slices, invalid, skipped };
}

function mirrorMetadata(endpoints: KubernetesObject): { labels: Record<string, string>; annotations: Record<string, string>; owners: OwnerReference[] } {
  const name = endpoints.metadata.name!, uid = endpoints.metadata.uid!;
  const labels = { ...endpoints.metadata.labels, [serviceLabel]: name, [managedLabel]: manager };
  const annotations = Object.fromEntries(Object.entries(endpoints.metadata.annotations ?? {})
    .filter(([key]) => !ignoredAnnotations.has(key)));
  return { labels, annotations, owners: [{ apiVersion: "v1", kind: "Endpoints", name, uid, controller: true, blockOwnerDeletion: true }] };
}

function generatedName(name: string): string {
  return name.slice(0, 240).replace(/[-.]+$/, "") + "-" + randomUUID().slice(0, 10);
}

function selectorless(service: KubernetesObject): boolean {
  const selector = record(service.spec?.selector);
  return selector === undefined || Object.keys(selector).length === 0;
}

function mirrorable(endpoints: KubernetesObject): boolean {
  return endpoints.metadata.labels?.[skipLabel] !== "true" &&
    !Object.hasOwn(endpoints.metadata.annotations ?? {}, leaderAnnotation);
}

function shouldMirror(endpoints: KubernetesObject, service: KubernetesObject | undefined): boolean {
  return service !== undefined && selectorless(service) && mirrorable(endpoints);
}

class Histogram {
  private readonly counts: number[];
  private count = 0;
  private sum = 0;

  constructor(private readonly bounds: number[]) {
    this.counts = bounds.map(() => 0);
  }

  observe(value: number): void {
    this.count++;
    this.sum += value;
    for (let index = 0; index < this.bounds.length; index++) {
      if (value <= this.bounds[index]!) this.counts[index]!++;
    }
  }

  lines(name: string, help: string): string[] {
    return [
      "# HELP " + name + " " + help,
      "# TYPE " + name + " histogram",
      ...this.bounds.map((bound, index) => name + '_bucket{le="' + bound + '"} ' + this.counts[index]),
      name + '_bucket{le="+Inf"} ' + this.count,
      name + "_sum " + this.sum, name + "_count " + this.count,
    ];
  }
}

function exponentialBounds(start: number): number[] {
  return Array.from({ length: 15 }, (_, index) => start * 2 ** index);
}

function sliceKey(addressType: unknown, ports: Value[]): string {
  return JSON.stringify([addressType, portsKey(ports)]);
}

function endpointChanges(desired: DesiredSlice[], existing: KubernetesObject[]): { added: number; updated: number; removed: number } {
  const byKey = new Map<string, KubernetesObject[]>();
  for (const slice of existing) {
    const key = sliceKey(slice.addressType, records(slice.ports));
    const group = byKey.get(key) ?? [];
    group.push(slice);
    byKey.set(key, group);
  }
  let added = 0, updated = 0, removed = 0;
  for (const slice of desired) {
    const key = sliceKey(slice.addressType, slice.ports);
    const current = byKey.get(key) ?? [];
    byKey.delete(key);
    const wanted = new Map(slice.endpoints.map((endpoint) => [endpointKey(endpoint), endpoint]));
    for (const endpoint of records(current[0]?.endpoints)) {
      const id = endpointKey(endpoint);
      const match = wanted.get(id);
      if (match === undefined) removed++;
      else {
        if (!isDeepStrictEqual(match, endpoint)) updated++;
        wanted.delete(id);
      }
    }
    added += wanted.size;
    for (const duplicate of current.slice(1)) removed += records(duplicate.endpoints).length;
  }
  for (const group of byKey.values()) for (const slice of group) removed += records(slice.endpoints).length;
  return { added, updated, removed };
}

export class EndpointSliceMirroringController {
  private readonly onError: (error: unknown) => void;
  private readonly recorder: ControllerEventRecorder;
  private readonly changes = new Map<string, number>();
  private readonly efficiency = new Map<string, Efficiency>();
  private readonly histograms = {
    added: new Histogram(exponentialBounds(2)),
    updated: new Histogram(exponentialBounds(2)),
    removed: new Histogram(exponentialBounds(2)),
    skipped: new Histogram(exponentialBounds(2)),
    duration: new Histogram(exponentialBounds(0.001)),
  };

  constructor(private readonly store: ObjectStore, private readonly registry: ResourceRegistry,
    private readonly deleteSlice: (resource: ResourceDefinition, slice: KubernetesObject) => Promise<void>,
    onError?: (error: unknown) => void) {
    this.onError = onError ?? ((error) => console.error("EndpointSlice mirroring failed", error));
    this.recorder = new ControllerEventRecorder(store, registry.getByPlural("events"), "endpoint-slice-mirroring-controller");
  }

  metrics(): string {
    const totals = [...this.efficiency.values()].reduce((sum, item) => ({
      endpoints: sum.endpoints + item.endpoints,
      slices: sum.slices + item.slices,
      desiredSlices: sum.desiredSlices + item.desiredSlices,
    }), { endpoints: 0, slices: 0, desiredSlices: 0 });
    const prefix = "endpoint_slice_mirroring_controller_";
    const lines = [
      "# HELP endpoint_slice_mirroring_controller_changes Number of EndpointSlice changes.",
      "# TYPE endpoint_slice_mirroring_controller_changes counter",
    ];
    for (const operation of ["create", "update", "delete"]) {
      if (this.changes.has(operation)) lines.push('endpoint_slice_mirroring_controller_changes{operation="' + operation + '"} ' + this.changes.get(operation));
    }
    for (const [name, help, value] of [
      ["endpoints_desired", "Number of endpoints desired", totals.endpoints],
      ["num_endpoint_slices", "Number of EndpointSlices", totals.slices],
      ["desired_endpoint_slices", "Number of EndpointSlices that would exist with perfect endpoint allocation", totals.desiredSlices],
    ] as const) lines.push("# HELP " + prefix + name + " " + help, "# TYPE " + prefix + name + " gauge", prefix + name + " " + value);
    for (const [name, help, histogram] of [
      ["endpoints_added_per_sync", "Number of endpoints added on each Endpoints sync", this.histograms.added],
      ["endpoints_updated_per_sync", "Number of endpoints updated on each Endpoints sync", this.histograms.updated],
      ["endpoints_removed_per_sync", "Number of endpoints removed on each Endpoints sync", this.histograms.removed],
      ["addresses_skipped_per_sync", "Number of addresses skipped on each Endpoints sync due to invalid or excess addresses", this.histograms.skipped],
      ["endpoints_sync_duration", "Duration of syncEndpoints() in seconds", this.histograms.duration],
    ] as const) lines.push(...histogram.lines(prefix + name, help));
    return lines.join("\n") + "\n";
  }

  private change(operation: string): void {
    this.changes.set(operation, (this.changes.get(operation) ?? 0) + 1);
  }

  async run(signal: AbortSignal): Promise<void> {
    const endpoints = this.registry.getByPlural("endpoints");
    const services = this.registry.getByPlural("services");
    const slices = this.registry.getByPlural("endpointslices", "discovery.k8s.io", "v1");
    if (endpoints === undefined || services === undefined || slices === undefined) {
      throw new Error("EndpointSlice mirroring requires Endpoints, Services, and EndpointSlices");
    }
    const queue = new NamespacedReconcileQueue(signal, async (key) => {
      if (key === undefined) return;
      const separator = key.indexOf("/");
      if (separator < 1) return;
      await this.reconcile(endpoints, services, slices, key.slice(0, separator), key.slice(separator + 1), signal);
    }, this.onError);
    const enqueue = (object: KubernetesObject, name = object.metadata.name): void => {
      const namespace = object.metadata.namespace;
      if (namespace && name) void queue.request(namespace + "/" + name);
    };
    const observe = (resource: ResourceDefinition, change: StoreChange): void => {
      if (resource === endpoints || resource === services) {
        const relevant = resource === endpoints ? mirrorable : selectorless;
        if ([change.previous, change.object].some((object) => object !== undefined && relevant(object))) enqueue(change.object);
        return;
      }
      for (const object of [change.previous, change.object]) {
        if (object?.metadata.labels?.[managedLabel] === manager) enqueue(object, object.metadata.labels[serviceLabel]);
      }
    };
    const watches = [endpoints, services, slices].map((resource) =>
      runWatchLoop(this.store, { resource, includeInitialState: true }, signal, {
        onInitial: (changes) => { for (const change of changes) observe(resource, change); },
        onChange: (change) => observe(resource, change), onError: this.onError,
      }));
    await Promise.all(watches);
    await queue.settled();
  }

  private async reconcile(endpointsResource: ResourceDefinition, serviceResource: ResourceDefinition,
    sliceResource: ResourceDefinition, namespace: string, name: string, signal: AbortSignal): Promise<void> {
    const start = performance.now();
    const key = namespace + "/" + name;
    try {
      const [endpoints, service, allSlices] = await Promise.all([
        this.store.get(endpointsResource, namespace, name), this.store.get(serviceResource, namespace, name),
        this.store.list(sliceResource, namespace),
      ]);
      if (signal.aborted) return;
      const existing = allSlices.items.filter((slice) => slice.metadata.labels?.[managedLabel] === manager &&
        slice.metadata.labels?.[serviceLabel] === name);
      if (endpoints === undefined || !shouldMirror(endpoints, service) || endpoints.metadata.uid === undefined) {
        this.efficiency.delete(key);
        for (const slice of existing) { await this.deleteSlice(sliceResource, slice); this.change("delete"); }
        return;
      }
      const desired = desiredSlices(endpoints);
      const delta = endpointChanges(desired.slices, existing);
      this.histograms.added.observe(delta.added);
      this.histograms.updated.observe(delta.updated);
      this.histograms.removed.observe(delta.removed);
      this.histograms.skipped.observe(desired.skipped);
      this.efficiency.set(key, {
        endpoints: desired.slices.reduce((total, slice) => total + slice.endpoints.length, 0),
        slices: desired.slices.length,
        desiredSlices: desired.slices.reduce((total, slice) => total + Math.ceil(slice.endpoints.length / maxAddressesPerSubset), 0),
      });
      const warn = async (reason: string, message: string): Promise<void> => {
        try { await this.recorder.record(endpoints, "Warning", reason, message); }
        catch (error) { this.onError(error); }
      };
      if (desired.invalid > 0) {
        await warn("InvalidIPAddress", "Skipped " + desired.invalid + " invalid IP addresses when mirroring to EndpointSlices");
      }
      if (desired.skipped > desired.invalid) {
        await warn("TooManyAddressesToMirror", "A max of " + maxAddressesPerSubset +
          " addresses can be mirrored to EndpointSlices per Endpoints subset. " + desired.skipped + " addresses were skipped");
      }
      const metadata = mirrorMetadata(endpoints);
      const unused = new Set(existing);
      const assignments = desired.slices.map((slice) => ({ slice, current: undefined as KubernetesObject | undefined }));
      for (const assignment of assignments) {
        const { slice } = assignment;
        const current = [...unused].find((item) => item.addressType === slice.addressType && portsKey(records(item.ports)) === portsKey(slice.ports));
        assignment.current = current;
        if (current !== undefined) unused.delete(current);
      }
      for (const assignment of assignments) {
        if (assignment.current !== undefined) continue;
        const current = [...unused].find((item) => item.addressType === assignment.slice.addressType);
        assignment.current = current;
        if (current !== undefined) unused.delete(current);
      }
      for (const { slice, current } of assignments) {
        if (signal.aborted) return;
        if (current === undefined) {
          if (endpoints.metadata.deletionTimestamp !== undefined) continue;
          try {
            await this.store.create(sliceResource, {
              apiVersion: "discovery.k8s.io/v1", kind: "EndpointSlice",
              metadata: { name: generatedName(name), namespace, uid: randomUUID(), creationTimestamp: new Date().toISOString(),
                labels: metadata.labels, ...(Object.keys(metadata.annotations).length ? { annotations: metadata.annotations } : {}),
                ownerReferences: metadata.owners },
              addressType: slice.addressType, ports: slice.ports, endpoints: slice.endpoints,
            });
          } catch (error) {
            const namespaces = this.registry.getByPlural("namespaces");
            if (error instanceof ApiError && error.reason === "Forbidden" && namespaces !== undefined) {
              const currentNamespace = await this.store.get(namespaces, undefined, namespace);
              if (currentNamespace?.metadata.deletionTimestamp !== undefined || currentNamespace?.status?.phase === "Terminating") return;
            }
            throw error;
          }
          this.change("create");
          continue;
        }
        const updated = structuredClone(current);
        updated.metadata.labels = metadata.labels;
        if (Object.keys(metadata.annotations).length) updated.metadata.annotations = metadata.annotations;
        else delete updated.metadata.annotations;
        updated.metadata.ownerReferences = metadata.owners;
        updated.ports = slice.ports;
        updated.endpoints = slice.endpoints;
        const normalizedCurrent = structuredClone(current);
        normalizedCurrent.ports = records(current.ports).sort((a, b) => portKey(a).localeCompare(portKey(b)));
        normalizedCurrent.endpoints = records(current.endpoints).sort((a, b) => endpointKey(a).localeCompare(endpointKey(b)));
        if (isDeepStrictEqual(normalizedCurrent, updated)) continue;
        await this.store.update(sliceResource, updated, current.metadata.resourceVersion);
        this.change("update");
      }
      for (const slice of unused) { await this.deleteSlice(sliceResource, slice); this.change("delete"); }
    } finally {
      this.histograms.duration.observe((performance.now() - start) / 1000);
    }
  }
}
