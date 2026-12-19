import { randomUUID } from "node:crypto";
import { isDeepStrictEqual } from "node:util";
import { ApiError } from "../api/errors.js";
import type { ResourceRegistry } from "../api/resources.js";
import type { KubernetesObject } from "../api/types.js";
import type { ObjectStore } from "../storage/object-store.js";
import { runWatchLoop } from "../storage/watch-loop.js";
import { NamespacedReconcileQueue } from "./namespaced-reconcile-queue.js";
import { containsNetwork, formatIpNetwork, parseIpNetwork, type IpNetwork } from "./ip-cidr.js";

const lockName = "kube-node-cidr-allocation";
const lockNamespace = "kube-system";
const lockAnnotation = "kubernetes-typescript.io/node-cidr-allocator";

interface Range { network: IpNetwork; mask: number; count: bigint; used: Array<{ first: bigint; last: bigint }> }

function overlaps(a: IpNetwork, b: IpNetwork): boolean {
  return containsNetwork(a, b) || containsNetwork(b, a);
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

function allocate(range: Range): string {
  let index = 0n;
  for (const used of [...range.used].sort((a, b) => a.first < b.first ? -1 : a.first > b.first ? 1 : 0)) {
    if (used.first > index) break;
    if (used.last >= index) index = used.last + 1n;
  }
  if (index >= range.count) throw new Error("no Node CIDRs remain in " + formatIpNetwork(range.network));
  range.used.push({ first: index, last: index });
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
      return { network, mask, count: 1n << BigInt(mask - network.prefix), used: [] };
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
    for (const node of list) {
      const spec = node.spec ?? {};
      const values = Array.isArray(spec.podCIDRs) && spec.podCIDRs.length > 0 ? spec.podCIDRs :
        typeof spec.podCIDR === "string" && spec.podCIDR !== "" ? [spec.podCIDR] : [];
      if (values.length === 0) {
        if (node.metadata.deletionTimestamp === undefined) pending.push(node);
        continue;
      }
      if (values.length > this.ranges.length) throw new Error("Node has more Pod CIDRs than cluster ranges");
      for (let index = 0; index < values.length; index++) {
        const value = values[index], range = this.ranges[index];
        const network = typeof value === "string" ? parseIpNetwork(value) : undefined;
        if (network === undefined || range === undefined || !containsNetwork(range.network, network)) {
          throw new Error("Node " + (node.metadata.name ?? "") + " has a Pod CIDR outside its cluster range");
        }
        if (assigned.some((other) => overlaps(other, network))) throw new Error("Node Pod CIDRs overlap");
        assigned.push(network);
        reserve(range, network);
      }
    }
    for (const node of pending) {
      if (signal.aborted) return;
      const podCIDRs = this.ranges.map(allocate);
      const updated = structuredClone(node);
      updated.spec = { ...updated.spec, podCIDR: podCIDRs[0], podCIDRs };
      const guard: KubernetesObject = structuredClone(lock);
      guard.data = { ...guard.data, revision: (BigInt(String(lock.data?.revision)) + 1n).toString() };
      try {
        const result = await this.store.transact([
          { type: "update", resource: maps, object: guard, expectedResourceVersion: lock.metadata.resourceVersion ?? "" },
          { type: "update", resource: nodes, object: updated, expectedResourceVersion: node.metadata.resourceVersion ?? "" },
        ]);
        lock = result[0] ?? guard;
      } catch (error) {
        if (error instanceof ApiError && error.reason === "Conflict") throw new Error("Node CIDR allocation changed concurrently", { cause: error });
        throw error;
      }
    }
  }
}
