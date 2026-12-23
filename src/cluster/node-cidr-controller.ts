import { randomUUID } from "node:crypto";
import { isDeepStrictEqual } from "node:util";
import { ApiError } from "../api/errors.js";
import type { ResourceDefinition, ResourceRegistry } from "../api/resources.js";
import type { KubernetesObject } from "../api/types.js";
import type { ObjectStore } from "../storage/object-store.js";
import { runWatchLoop } from "../storage/watch-loop.js";
import { NamespacedReconcileQueue } from "./namespaced-reconcile-queue.js";
import { containsNetwork, formatIpNetwork, parseIpNetwork, type IpNetwork } from "./ip-cidr.js";

const lockName = "kube-node-cidr-allocation";
const lockNamespace = "kube-system";
const lockAnnotation = "kubernetes-typescript.io/node-cidr-allocator";

interface Range {
  network: IpNetwork; mask: number; count: bigint; used: Array<{ first: bigint; last: bigint }>;
  // The lowest index that may be free, and the first sorted reservation that was not compared with it.
  next: bigint; position: number;
}

function overlaps(a: IpNetwork, b: IpNetwork): boolean {
  return containsNetwork(a, b) || containsNetwork(b, a);
}

function hasOverlap(networks: IpNetwork[]): boolean {
  const sorted = [...networks].sort((a, b) => a.family - b.family || (a.network < b.network ? -1 : a.network > b.network ? 1 : a.prefix - b.prefix));
  // A network that overlaps a later one also overlaps its direct successor.
  return sorted.some((network, index) => index > 0 && overlaps(sorted[index - 1]!, network));
}

function reserve(range: Range, network: IpNetwork): void {
  if (!overlaps(range.network, network)) return;
  const shift = BigInt(range.network.bits - range.mask);
  const first = network.network > range.network.network ? (network.network - range.network.network) >> shift : 0n;
  const end = network.network + (1n << BigInt(network.bits - network.prefix)) - 1n;
  const rangeEnd = range.network.network + (1n << BigInt(range.network.bits - range.network.prefix)) - 1n;
  const last = end >= rangeEnd ? range.count - 1n : (end - range.network.network) >> shift;
  range.used.push({ first, last });
}

function startAllocation(range: Range): void {
  range.used.sort((a, b) => a.first < b.first ? -1 : a.first > b.first ? 1 : 0);
  range.next = 0n;
  range.position = 0;
}

function allocate(range: Range): string {
  for (let used = range.used[range.position]; used !== undefined && used.first <= range.next; used = range.used[++range.position]) {
    if (used.last >= range.next) range.next = used.last + 1n;
  }
  if (range.next >= range.count) throw new Error("no Node CIDRs remain in " + formatIpNetwork(range.network));
  const index = range.next++;
  return formatIpNetwork({ ...range.network, prefix: range.mask,
    network: range.network.network + (index << BigInt(range.network.bits - range.mask)) });
}

export interface NodeCidrOptions {
  clusterCidrs: string[];
  serviceCidrs?: string[];
  ipv4Mask?: number;
  ipv6Mask?: number;
  onError?: (error: unknown) => void;
}

export class NodeCidrController {
  private readonly ranges: Range[];
  private readonly serviceRanges: IpNetwork[];
  private readonly onError: (error: unknown) => void;

  constructor(private readonly store: ObjectStore, private readonly registry: ResourceRegistry, options: NodeCidrOptions) {
    this.onError = options.onError ?? ((error) => console.error("Node CIDR allocation failed", error));
    const families = new Set<number>();
    this.ranges = options.clusterCidrs.map((value) => {
      const network = parseIpNetwork(value);
      if (network === undefined || families.has(network.family)) throw new Error("Node CIDR ranges must contain one valid CIDR per address family");
      families.add(network.family);
      const mask = network.family === 4 ? options.ipv4Mask ?? 24 : options.ipv6Mask ?? 64;
      if (!Number.isSafeInteger(mask) || mask < network.prefix || mask > network.bits ||
        (network.family === 6 && mask - network.prefix > 16)) {
        throw new Error("invalid Node CIDR mask for " + value);
      }
      return { network, mask, count: 1n << BigInt(mask - network.prefix), used: [], next: 0n, position: 0 };
    });
    if (this.ranges.length === 0) throw new Error("Node CIDR allocation requires a cluster CIDR");
    this.serviceRanges = (options.serviceCidrs ?? []).map((value) => {
      const network = parseIpNetwork(value);
      if (network === undefined) throw new Error("invalid Service CIDR " + value);
      return network;
    });
  }

  async run(signal: AbortSignal): Promise<void> {
    const nodes = this.registry.getByPlural("nodes");
    if (nodes === undefined) throw new Error("Node CIDR allocation requires the Node API");
    const queue = new NamespacedReconcileQueue(signal, () => this.reconcile(signal), this.onError);
    await queue.request();
    await runWatchLoop(this.store, { resource: nodes, includeInitialState: true }, signal, {
      onInitial: () => { void queue.request(); },
      onChange: (change) => {
        const before = change.previous?.spec, after = change.object.spec;
        if (change.type !== "MODIFIED" || !isDeepStrictEqual(before?.podCIDRs, after?.podCIDRs) ||
          !isDeepStrictEqual(before?.podCIDR, after?.podCIDR) ||
          change.previous?.metadata.deletionTimestamp !== change.object.metadata.deletionTimestamp) void queue.request();
      },
      onReconnect: () => { void queue.request(); },
      onError: this.onError,
    });
    await queue.settled();
  }

  async reconcile(signal: AbortSignal): Promise<void> {
    const nodes = this.registry.getByPlural("nodes"), maps = this.registry.getByPlural("configmaps");
    if (nodes === undefined || maps === undefined || signal.aborted) return;
    let lock: KubernetesObject | undefined = await this.store.get(maps, lockNamespace, lockName);
    if (lock === undefined) {
      const now = new Date().toISOString();
      lock = await this.store.create(maps, { apiVersion: "v1", kind: "ConfigMap",
        metadata: { name: lockName, namespace: lockNamespace, uid: randomUUID(), creationTimestamp: now,
          annotations: { [lockAnnotation]: "v1" } }, data: { revision: "0" } });
    }
    if (lock.metadata.annotations?.[lockAnnotation] !== "v1" || !/^\d+$/.test(String(lock.data?.revision ?? ""))) {
      throw new Error("Node CIDR allocation coordination record has an unexpected format");
    }
    const list = (await this.store.list(nodes)).items;
    for (const range of this.ranges) {
      range.used = [];
      for (const service of this.serviceRanges) reserve(range, service);
    }
    const assigned: IpNetwork[] = [];
    const pending: KubernetesObject[] = [];
    // A Node with an unusable assignment is reported, but the others still get their ranges.
    let invalid: Error | undefined;
    for (const node of list) {
      const spec = node.spec ?? {};
      const values = Array.isArray(spec.podCIDRs) && spec.podCIDRs.length > 0 ? spec.podCIDRs :
        typeof spec.podCIDR === "string" && spec.podCIDR !== "" ? [spec.podCIDR] : [];
      if (values.length === 0) {
        if (node.metadata.deletionTimestamp === undefined) pending.push(node);
        continue;
      }
      if (values.length > this.ranges.length) invalid ??= new Error("Node has more Pod CIDRs than cluster ranges");
      for (let index = 0; index < values.length; index++) {
        const value = values[index], range = this.ranges[index];
        const network = typeof value === "string" ? parseIpNetwork(value) : undefined;
        if (network === undefined || range === undefined || !containsNetwork(range.network, network)) {
          invalid ??= new Error("Node " + (node.metadata.name ?? "") + " has a Pod CIDR outside its cluster range");
          if (network !== undefined) for (const other of this.ranges) reserve(other, network);
          continue;
        }
        assigned.push(network);
        reserve(range, network);
      }
    }
    if (hasOverlap(assigned)) invalid ??= new Error("Node Pod CIDRs overlap");
    this.ranges.forEach(startAllocation);
    for (const node of pending) {
      if (signal.aborted) return;
      lock = await this.assign(maps, nodes, lock, node, this.ranges.map(allocate));
    }
    if (invalid !== undefined) throw invalid;
  }

  private async assign(
    maps: ResourceDefinition, nodes: ResourceDefinition, lock: KubernetesObject, pending: KubernetesObject, podCIDRs: string[],
  ): Promise<KubernetesObject> {
    let node = pending;
    for (let attempt = 0; ; attempt++) {
      const updated = structuredClone(node);
      updated.spec = { ...updated.spec, podCIDR: podCIDRs[0], podCIDRs };
      const guard: KubernetesObject = structuredClone(lock);
      guard.data = { ...guard.data, revision: (BigInt(String(lock.data?.revision)) + 1n).toString() };
      try {
        const result = await this.store.transact([
          { type: "update", resource: maps, object: guard, expectedResourceVersion: lock.metadata.resourceVersion ?? "" },
          { type: "update", resource: nodes, object: updated, expectedResourceVersion: node.metadata.resourceVersion ?? "" },
        ]);
        return result[0] ?? guard;
      } catch (error) {
        if (!(error instanceof ApiError) || error.reason !== "Conflict" || attempt === 4) throw error;
        // A Node that reported its status meanwhile keeps its range while no other allocator was active.
        const [currentLock, currentNode] = await Promise.all([
          this.store.get(maps, lockNamespace, lockName), this.store.get(nodes, undefined, node.metadata.name ?? ""),
        ]);
        if (currentLock?.metadata.resourceVersion !== lock.metadata.resourceVersion) throw error;
        if (currentNode === undefined || currentNode.metadata.uid !== node.metadata.uid ||
          currentNode.metadata.deletionTimestamp !== undefined) return lock;
        if (currentNode.spec?.podCIDR || (Array.isArray(currentNode.spec?.podCIDRs) && currentNode.spec.podCIDRs.length > 0)) throw error;
        node = currentNode;
      }
    }
  }
}
