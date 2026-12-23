import { record } from "../api/json.js";
import type { KubernetesObject } from "../api/types.js";
import type { ResourceVector } from "./quantities.js";

/** The int64 that Gt and Lt compare; other values never match. */
export function selectorInteger(value: string | undefined): bigint | undefined {
  if (value === undefined || !/^[+-]?[0-9]+$/.test(value)) return undefined;
  const parsed = BigInt(value);
  return parsed >= -(1n << 63n) && parsed < 1n << 63n ? parsed : undefined;
}

export function feasibleNodeLimit(total: number, percentage: number, hasScoring: boolean): number {
  if (total <= 0) return 0;
  if (!hasScoring) return 1;
  if (total < 100) return total;
  const effective = percentage === 0 ? Math.max(5, 50 - Math.floor(total / 125)) : percentage;
  return Math.min(total, Math.max(100, Math.floor(total * effective / 100)));
}

export function nodesInZoneOrder(nodes: KubernetesObject[]): KubernetesObject[] {
  const zones = new Map<string, KubernetesObject[]>();
  for (const node of nodes) {
    const labels = record(node.metadata.labels) ?? {};
    // Like GetZoneKey, the deprecated labels take precedence.
    const key = JSON.stringify([
      labels["failure-domain.beta.kubernetes.io/region"] ?? labels["topology.kubernetes.io/region"] ?? "",
      labels["failure-domain.beta.kubernetes.io/zone"] ?? labels["topology.kubernetes.io/zone"] ?? "",
    ]);
    const zone = zones.get(key) ?? [];
    zone.push(node);
    zones.set(key, zone);
  }
  const ordered: KubernetesObject[] = [];
  let groups = [...zones.values()].map((zone) => ({ zone, index: 0 }));
  while (groups.length > 0) {
    const remaining: typeof groups = [];
    for (const group of groups) {
      const node = group.zone[group.index];
      if (node !== undefined) ordered.push(node);
      if (group.index + 1 < group.zone.length) remaining.push({ zone: group.zone, index: group.index + 1 });
    }
    groups = remaining;
  }
  return ordered;
}

function balance(fractions: number[]): number {
  if (fractions.length === 2) {
    const deviation = Math.abs(((fractions[0] ?? 0) - (fractions[1] ?? 0)) / 2);
    return Math.trunc((1 - deviation) * 100);
  }
  const mean = fractions.reduce((sum, fraction) => sum + fraction, 0) / fractions.length;
  const deviation = Math.sqrt(fractions.reduce((sum, fraction) => sum + (fraction - mean) ** 2, 0) / fractions.length);
  return Math.trunc((1 - deviation) * 100);
}

export function balancedAllocationScore(
  used: ResourceVector,
  requested: ResourceVector,
  capacity: ResourceVector,
  resources: Array<{ name: string; weight: number }> = [{ name: "cpu", weight: 1 }, { name: "memory", weight: 1 }],
): number {
  const before: number[] = [];
  const after: number[] = [];
  let hasRequest = false;
  for (const { name } of resources) {
    const request = requested.get(name) ?? 0n;
    if (request > 0n) hasRequest = true;
    const maximum = capacity.get(name);
    if (maximum === undefined || maximum <= 0n || name === "pods" ||
        (name !== "cpu" && name !== "memory" && name !== "ephemeral-storage" && request === 0n)) continue;
    const allocated = used.get(name) ?? 0n;
    before.push(Math.min(Number(allocated) / Number(maximum), 1));
    after.push(Math.min(Number(allocated + request) / Number(maximum), 1));
  }
  if (!hasRequest || before.length === 0) return 0;
  return 50 + Math.trunc((50 + balance(after) - balance(before)) / 2);
}

function normalizedImage(name: string): string {
  return name.lastIndexOf(":") <= name.lastIndexOf("/") ? name + ":latest" : name;
}

// The size of each image on each node. A node counts an image once, however often it lists it.
const imageInventories = new WeakMap<KubernetesObject[], Map<string, Map<string, number>>>();

function imageInventory(nodes: KubernetesObject[]): Map<string, Map<string, number>> {
  let inventory = imageInventories.get(nodes);
  if (inventory !== undefined) return inventory;
  inventory = new Map();
  for (const node of nodes) {
    const entries = record(node.status)?.images, nodeName = node.metadata.name;
    if (!Array.isArray(entries) || nodeName === undefined) continue;
    for (const raw of entries) {
      const entry = record(raw);
      if (entry === undefined || !Array.isArray(entry.names) || typeof entry.sizeBytes !== "number" ||
          !Number.isFinite(entry.sizeBytes) || entry.sizeBytes < 0) continue;
      for (const name of entry.names) {
        if (typeof name !== "string") continue;
        const sizes = inventory.get(name);
        if (sizes === undefined) inventory.set(name, new Map([[nodeName, entry.sizeBytes]]));
        else if (!sizes.has(nodeName)) sizes.set(nodeName, entry.sizeBytes);
      }
    }
  }
  imageInventories.set(nodes, inventory);
  return inventory;
}

/** The scores of the nodes that hold an image of the Pod. Every other node scores 0. */
export function imageLocalityScores(pod: KubernetesObject, nodes: KubernetesObject[]): Map<string, number> {
  const spec = record(pod.spec) ?? {};
  const images: string[] = [];
  for (const field of ["initContainers", "containers"]) {
    if (!Array.isArray(spec[field])) continue;
    for (const container of spec[field]) {
      const image = record(container)?.image;
      images.push(typeof image === "string" ? normalizedImage(image) : "");
    }
  }
  if (Array.isArray(spec.volumes)) for (const volume of spec.volumes) {
    const image = record(record(volume)?.image);
    if (image !== undefined) images.push(typeof image.reference === "string" ? normalizedImage(image.reference) : "");
  }
  const scores = new Map<string, number>();
  if (images.length === 0 || nodes.length === 0) return scores;
  const inventory = imageInventory(nodes);
  const minimum = 23 * 1024 * 1024;
  const maximum = 1_000 * 1024 * 1024 * images.length;
  const totals = new Map<string, number>();
  for (const image of images) {
    const sizes = inventory.get(image);
    if (sizes === undefined) continue;
    for (const [node, size] of sizes) totals.set(node, (totals.get(node) ?? 0) + Math.trunc(size * sizes.size / nodes.length));
  }
  for (const [node, total] of totals) {
    const bounded = Math.max(minimum, Math.min(total, maximum));
    scores.set(node, Math.floor(100 * (bounded - minimum) / (maximum - minimum)));
  }
  return scores;
}
