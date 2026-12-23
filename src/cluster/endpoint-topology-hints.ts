import { record, records } from "../api/json.js";
import type { KubernetesObject } from "../api/types.js";
import { parseResourceQuantity } from "../scheduler/quantities.js";
import type { EndpointSlicePlan } from "./endpoint-slice-plan.js";

const ZONE_LABEL = "topology.kubernetes.io/zone";
const TOPOLOGY_MODE_ANNOTATION = "service.kubernetes.io/topology-mode";
const TOPOLOGY_HINTS_ANNOTATION = "service.kubernetes.io/topology-aware-hints";
const EXCLUDED_NODE_LABELS = ["node-role.kubernetes.io/control-plane", "node-role.kubernetes.io/master"];
// The share of extra traffic an endpoint may receive before its Service is overloaded.
const OVERLOAD_THRESHOLD = 0.2;

type Endpoint = Record<string, unknown>;
type ZoneCounts = Map<string, number>;
interface Allocation { minimum: number; maximum: number; desired: number }
export interface TopologyHintEvent { type: "Normal" | "Warning"; reason: string; message: string }

export function topologyHintsEnabled(service: KubernetesObject): boolean {
  const annotations = service.metadata.annotations;
  const mode = annotations?.[TOPOLOGY_HINTS_ANNOTATION] ?? annotations?.[TOPOLOGY_MODE_ANNOTATION];
  return mode === "Auto" || mode === "auto";
}

export function nodeZone(node: KubernetesObject | undefined): string | undefined {
  const zone = record(node?.metadata.labels)?.[ZONE_LABEL];
  return typeof zone === "string" ? zone : undefined;
}

export function nodeReady(node: KubernetesObject | undefined): boolean {
  return records(record(node?.status)?.conditions).find((condition) => condition.type === "Ready")?.status === "True";
}

function endpointReady(endpoint: Endpoint): boolean {
  return record(endpoint.conditions)?.ready === true;
}

function add(counts: ZoneCounts, zone: string, amount: number): void {
  counts.set(zone, (counts.get(zone) ?? 0) + amount);
}

// Take one from a count and drop the zone once nothing is left.
function take(counts: ZoneCounts, zone: string): void {
  const count = counts.get(zone) ?? 0;
  if (count <= 1) counts.delete(zone);
  else counts.set(zone, count - 1);
}

// Share of the allocatable CPU per zone, unless a node lacks the information or there is a single zone.
function cpuRatios(nodes: Iterable<KubernetesObject>): ZoneCounts | undefined {
  const cpuByZone: ZoneCounts = new Map();
  let total = 0;
  for (const node of nodes) {
    const labels = node.metadata.labels ?? {};
    if (EXCLUDED_NODE_LABELS.some((label) => Object.hasOwn(labels, label)) || !nodeReady(node)) continue;
    const zone = nodeZone(node);
    const cpu = Number(parseResourceQuantity(record(record(node.status)?.allocatable)?.cpu, "cpu") ?? 0n);
    if (zone === undefined || zone === "" || cpu === 0) return undefined;
    add(cpuByZone, zone, cpu);
    total += cpu;
  }
  if (cpuByZone.size < 2) return undefined;
  return new Map([...cpuByZone].map(([zone, cpu]) => [zone, cpu / total]));
}

// Endpoints each zone should receive, or the reason why no allocation is possible.
function allocate(ratios: ZoneCounts | undefined, count: number): Map<string, Allocation> | string {
  if (ratios === undefined) {
    return "Insufficient Node information: allocatable CPU or zone not specified on one or more nodes";
  }
  const sizes = ` (${count} endpoints, ${ratios.size} zones)`;
  if (ratios.size > count) return "Insufficient number of endpoints" + sizes;
  let spare = count;
  const allocations = new Map<string, Allocation>();
  for (const [zone, ratio] of ratios) {
    const desired = ratio * count;
    const minimum = Math.ceil(desired * (1 / (1 + OVERLOAD_THRESHOLD)));
    allocations.set(zone, { minimum, maximum: minimum, desired: Math.max(desired, minimum) });
    spare -= minimum;
  }
  if (spare < 0) {
    return "Unable to allocate minimum required endpoints to each zone without exceeding overload threshold" + sizes;
  }
  for (const allocation of allocations.values()) allocation.maximum += spare;
  return allocations;
}

// Count a slice's hints per zone. Returns undefined when the slice needs new hints.
function hintsByZone(slice: KubernetesObject, allocated: ZoneCounts, allocations: Map<string, Allocation>): ZoneCounts | undefined {
  const counts: ZoneCounts = new Map();
  for (const endpoint of records(slice.endpoints)) {
    if (!endpointReady(endpoint)) continue;
    const zones = records(record(endpoint.hints)?.forZones);
    if (zones.length === 0) return undefined;
    for (const { name } of zones) {
      if (typeof name !== "string" || !allocations.has(name)) return undefined;
      add(counts, name, 1);
    }
  }
  for (const [zone, count] of counts) {
    if (count + (allocated.get(zone) ?? 0) > allocations.get(zone)!.maximum) return undefined;
  }
  return counts;
}

function most(counts: ZoneCounts): [string | undefined, number] {
  let zone: string | undefined, count = 0;
  for (const [name, value] of counts) if (value > count) { zone = name; count = value; }
  return [zone, count];
}

// Work out how many endpoints zones with too many hints give to zones with too few.
function transfers(allocations: Map<string, Allocation>, allocated: ZoneCounts): { giving: ZoneCounts; receiving: ZoneCounts } {
  const surplus: ZoneCounts = new Map(), shortage: ZoneCounts = new Map();
  for (const [zone, { desired }] of allocations) {
    const difference = (allocated.get(zone) ?? 0) - desired;
    if (difference > 0) surplus.set(zone, difference);
    else if (difference < 0) shortage.set(zone, -difference);
  }
  const giving: ZoneCounts = new Map(), receiving: ZoneCounts = new Map();
  for (;;) {
    const [from, give] = most(surplus), [to, receive] = most(shortage);
    if (from === undefined || to === undefined || (give < 1 && receive < 1) || give < 0.5 || receive < 0.5) break;
    add(giving, from, 1);
    add(surplus, from, -1);
    add(receiving, to, 1);
    add(shortage, to, -1);
  }
  return { giving, receiving };
}

function overloaded(allocated: ZoneCounts, ratios: ZoneCounts | undefined): boolean {
  if (allocated.size === 0) return false;
  if (ratios === undefined) return true;
  let total = 0;
  for (const count of allocated.values()) total += count;
  for (const [zone, ratio] of ratios) {
    const count = allocated.get(zone);
    if (count === undefined || count < Math.ceil(total * ratio * (1 / (1 + OVERLOAD_THRESHOLD)))) return true;
  }
  return false;
}

// Move unchanged slices that need different hints to the updates. The originals belong to the watch index.
function updateUnchanged(plan: EndpointSlicePlan, needsUpdate: (slice: KubernetesObject) => boolean): void {
  plan.unchanged = plan.unchanged.filter((slice) => {
    if (!needsUpdate(slice)) return true;
    plan.update.push({ ...slice, metadata: { ...slice.metadata }, endpoints: records(slice.endpoints).map((endpoint) => ({ ...endpoint })) });
    return false;
  });
}

function removeHints(plan: EndpointSlicePlan): void {
  updateUnchanged(plan, (slice) => records(slice.endpoints).some((endpoint) => endpoint.hints !== undefined));
  for (const slice of [...plan.create, ...plan.update]) for (const endpoint of records(slice.endpoints)) delete endpoint.hints;
}

// Spread zone hints over a Service's ready endpoints in proportion to the CPU of each zone.
export class EndpointTopologyHints {
  private readonly services = new Map<string, Map<string, ZoneCounts>>();
  private readonly populated = new Set<string>();
  private ratios: ZoneCounts | undefined;
  private nodesChanged = true;

  invalidateNodes(): void { this.nodesChanged = true; }

  // Services whose current hints no longer fit the nodes.
  overloadedServices(nodes: Iterable<KubernetesObject>): string[] {
    if (this.services.size === 0) return [];
    const ratios = this.currentRatios(nodes);
    return [...this.services].filter(([, families]) => [...families.values()].some((allocated) => overloaded(allocated, ratios)))
      .map(([service]) => service);
  }

  assign(service: string, addressType: string, plan: EndpointSlicePlan, nodes: Iterable<KubernetesObject>): TopologyHintEvent | undefined {
    const disable = (message: string): TopologyHintEvent => {
      removeHints(plan);
      this.remove(service, addressType);
      return { type: "Warning", reason: "TopologyAwareHintsDisabled", message: `${message}, addressType: ${addressType}` };
    };
    const count = [...plan.create, ...plan.update, ...plan.unchanged]
      .reduce((total, slice) => total + records(slice.endpoints).filter(endpointReady).length, 0);
    const allocations = allocate(this.currentRatios(nodes), count);
    if (typeof allocations === "string") return disable(allocations);

    const allocated: ZoneCounts = new Map();
    updateUnchanged(plan, (slice) => {
      const counts = hintsByZone(slice, allocated, allocations);
      for (const [zone, value] of counts ?? []) add(allocated, zone, value);
      return counts === undefined;
    });
    const endpoints = [...plan.create, ...plan.update].flatMap((slice) => records(slice.endpoints)).filter(endpointReady);
    for (const endpoint of endpoints) {
      if (typeof endpoint.zone !== "string" || endpoint.zone === "") return disable("One or more endpoints do not have a zone specified");
      endpoint.hints = { forZones: [{ name: endpoint.zone }] };
      add(allocated, endpoint.zone, 1);
    }

    const { giving, receiving } = transfers(allocations, allocated);
    for (const endpoint of endpoints) {
      const from = String(endpoint.zone), to = receiving.keys().next().value;
      if (giving.size === 0 || to === undefined) break;
      if (!giving.has(from)) continue;
      endpoint.hints = { forZones: [{ name: to }] };
      take(giving, from);
      take(receiving, to);
      add(allocated, from, -1);
      add(allocated, to, 1);
    }

    let families = this.services.get(service);
    if (families === undefined) { families = new Map(); this.services.set(service, families); }
    families.set(addressType, allocated);
    if (this.populated.has(service)) return undefined;
    this.populated.add(service);
    return { type: "Normal", reason: "TopologyAwareHintsEnabled",
      message: `Topology Aware Hints has been enabled, addressType: ${addressType}` };
  }

  // Forget the hints of one address type. Returns an event when the Service had hints before.
  remove(service: string, addressType: string): TopologyHintEvent | undefined {
    const families = this.services.get(service);
    families?.delete(addressType);
    if (families?.size === 0) this.services.delete(service);
    return this.populated.delete(service) ? { type: "Warning", reason: "TopologyAwareHintsDisabled",
      message: `Topology Aware Hints has been disabled, addressType: ${addressType}` } : undefined;
  }

  delete(service: string): void {
    this.services.delete(service);
    this.populated.delete(service);
  }

  private currentRatios(nodes: Iterable<KubernetesObject>): ZoneCounts | undefined {
    if (this.nodesChanged) {
      this.ratios = cpuRatios(nodes);
      this.nodesChanged = false;
    }
    return this.ratios;
  }
}
