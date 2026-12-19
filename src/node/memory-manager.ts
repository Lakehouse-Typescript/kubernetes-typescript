import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { record, records } from "../api/json.js";
import { getPodQosClass, type PodQosOptions } from "../api/pod-qos.js";
import type { KubernetesObject } from "../api/types.js";
import { parseQuantityRatio } from "../scheduler/quantities.js";
import { discoverNumaMemory, memoryQuantity, memoryResource, type MemoryReservation, type NumaMemory } from "./numa-memory.js";
import { formatCpuSet } from "./cpu-topology.js";
import { checkpointDigest, writeResourceCheckpoint } from "./resource-checkpoint.js";
import { numaMasks, type TopologyHint, type TopologyManager } from "./topology-manager.js";

export interface MemoryManagerConfiguration {
  policy?: "None" | "Static";
  reservedMemory?: MemoryReservation[];
  podLevelResourceManagers?: boolean;
}

type Amounts = Map<string, bigint>;
type EncodedAmounts = Record<string, string>;

interface MemoryBlock {
  nodes: number[];
  resources: EncodedAmounts;
}

interface MemoryAssignment {
  containers: Record<string, MemoryBlock>;
  pod?: MemoryBlock;
  charges: Record<string, EncodedAmounts>;
}

export interface NodeMemoryBlock {
  memory_type: string;
  size: string;
  topology: { nodes: Array<{ ID: number }> };
}

function reportBlocks(block: MemoryBlock | undefined): NodeMemoryBlock[] {
  if (block === undefined) return [];
  return Object.entries(block.resources).filter(([, size]) => BigInt(size) > 0n).map(([name, size]) => ({
    memory_type: name, size, topology: { nodes: block.nodes.map((ID) => ({ ID })) },
  }));
}

interface MemoryNode {
  capacity: Amounts;
  free: Amounts;
  group?: readonly number[];
}

type Machine = Map<number, MemoryNode>;

export class MemoryManagerAdmissionError extends Error {
  constructor(message: string, readonly reason = "UnexpectedAdmissionError") {
    super(message);
    this.name = "MemoryManagerAdmissionError";
  }
}

function amounts(value: unknown): Amounts {
  const result: Amounts = new Map();
  for (const [name, quantity] of Object.entries(record(value) ?? {})) {
    if (!memoryResource(name)) continue;
    const bytes = memoryQuantity(quantity);
    if (bytes === undefined) throw new MemoryManagerAdmissionError("Invalid memory request for " + name);
    if (bytes > 0n) result.set(name, bytes);
  }
  return result;
}

function encode(values: Amounts): EncodedAmounts {
  return Object.fromEntries([...values].filter(([, value]) => value > 0n).map(([name, value]) => [name, value.toString()]));
}

function add(target: Amounts, values: Amounts): void {
  for (const [name, value] of values) target.set(name, (target.get(name) ?? 0n) + value);
}

function sameNodes(a: readonly number[], b: readonly number[]): boolean {
  return a.length === b.length && a.every((node, index) => node === b[index]);
}

function podLevelResources(spec: Record<string, unknown>, options: PodQosOptions): boolean {
  const resources = record(spec.resources);
  return options.podLevelResources !== false && resources !== undefined &&
    [resources.requests, resources.limits].some((values) => Object.keys(record(values) ?? {})
      .some((name) => name === "cpu" || memoryResource(name)));
}

function equivalentGuaranteed(container: Record<string, unknown>): boolean {
  const resources = record(container.resources) ?? {};
  const requests = record(resources.requests) ?? {};
  const limits = record(resources.limits) ?? {};
  return ["cpu", "memory"].every((name) => {
    const request = parseQuantityRatio(requests[name]);
    const limit = parseQuantityRatio(limits[name]);
    return request !== undefined && limit !== undefined && request.numerator > 0n &&
      request.numerator * limit.denominator === limit.numerator * request.denominator;
  });
}

function emptyAssignment(): MemoryAssignment {
  return { containers: Object.create(null) as Record<string, MemoryBlock>, charges: Object.create(null) as Record<string, EncodedAmounts> };
}

function groupCompatible(machine: Machine, nodes: readonly number[]): boolean {
  return nodes.length > 0 && nodes.every((id) => {
    const node = machine.get(id);
    return node !== undefined && (node.group === undefined || sameNodes(node.group, nodes));
  });
}

function markGroup(machine: Machine, nodes: readonly number[]): void {
  if (!groupCompatible(machine, nodes)) throw new MemoryManagerAdmissionError("NUMA memory group conflicts with an existing allocation");
  for (const id of nodes) {
    const node = machine.get(id);
    if (node !== undefined) node.group = nodes;
  }
}

function machineFor(capacities: NumaMemory, assignments: ReadonlyMap<string, MemoryAssignment>): Machine {
  const machine: Machine = new Map([...capacities].map(([id, capacity]) =>
    [id, { capacity, free: new Map(capacity) }]));
  for (const assignment of assignments.values()) {
    const blocks = assignment.pod === undefined ? Object.values(assignment.containers) : [assignment.pod];
    for (const block of blocks) if (Object.keys(block.resources).length > 0) markGroup(machine, block.nodes);
    for (const [key, charges] of Object.entries(assignment.charges)) {
      const node = machine.get(Number(key));
      if (node === undefined) throw new Error("Memory Manager checkpoint references an unknown NUMA node");
      for (const [name, bytes] of Object.entries(charges)) {
        const value = BigInt(bytes);
        const free = node.free.get(name);
        if (free === undefined || value < 0n || value > free) throw new Error("Memory Manager checkpoint exceeds node capacity");
        node.free.set(name, free - value);
      }
    }
  }
  return machine;
}

function enough(machine: Machine, nodes: readonly number[], requested: Amounts, reusable: Amounts, allocatable: boolean): boolean {
  for (const [name, size] of requested) {
    let available = allocatable ? 0n : (reusable.get(name) ?? 0n);
    for (const id of nodes) available += (allocatable ? machine.get(id)?.capacity : machine.get(id)?.free)?.get(name) ?? 0n;
    if (available < size) return false;
  }
  return true;
}

function capacityKey(capacities: NumaMemory): string {
  return JSON.stringify([...capacities].map(([id, values]) => [id,
    [...values].sort(([a], [b]) => a.localeCompare(b)).map(([name, size]) => [name, size.toString()])]));
}

function decodeAmounts(value: unknown): EncodedAmounts {
  const values = record(value);
  if (values === undefined) throw new Error("Invalid Memory Manager checkpoint resources");
  const result: EncodedAmounts = Object.create(null) as EncodedAmounts;
  for (const [name, size] of Object.entries(values)) {
    if (!memoryResource(name) || typeof size !== "string" || !/^[1-9]\d*$/.test(size)) {
      throw new Error("Invalid Memory Manager checkpoint resource");
    }
    result[name] = size;
  }
  return result;
}

function decodeBlock(value: unknown, capacities: NumaMemory): MemoryBlock {
  const block = record(value);
  const nodes = block?.nodes;
  if (!Array.isArray(nodes) || nodes.length === 0 || nodes.some((id: unknown) =>
    typeof id !== "number" || !Number.isSafeInteger(id) || !capacities.has(id)) ||
    nodes.some((id: number, index: number) => index > 0 && id <= (nodes[index - 1] as number))) {
    throw new Error("Invalid Memory Manager checkpoint affinity");
  }
  const resources = decodeAmounts(block?.resources);
  for (const name of Object.keys(resources)) {
    if (!nodes.some((id: number) => capacities.get(id)?.has(name))) throw new Error("Unknown Memory Manager checkpoint resource");
  }
  return { nodes: nodes as number[], resources };
}

function decodeAssignment(value: unknown, capacities: NumaMemory): MemoryAssignment {
  const entry = record(value);
  const containers = record(entry?.containers);
  const charges = record(entry?.charges);
  if (entry === undefined || containers === undefined || charges === undefined) throw new Error("Invalid Memory Manager checkpoint assignment");
  const result = emptyAssignment();
  for (const [name, block] of Object.entries(containers)) result.containers[name] = decodeBlock(block, capacities);
  if (entry.pod !== undefined) result.pod = decodeBlock(entry.pod, capacities);
  for (const [id, values] of Object.entries(charges)) {
    if (!/^(0|[1-9]\d*)$/.test(id) || !capacities.has(Number(id))) throw new Error("Invalid Memory Manager checkpoint node");
    result.charges[id] = decodeAmounts(values);
  }
  const requested: Amounts = new Map();
  for (const block of result.pod === undefined ? Object.values(result.containers) : [result.pod]) {
    add(requested, new Map(Object.entries(block.resources).map(([name, size]) => [name, BigInt(size)])));
  }
  const charged: Amounts = new Map();
  for (const values of Object.values(result.charges)) {
    add(charged, new Map(Object.entries(values).map(([name, size]) => [name, BigInt(size)])));
  }
  for (const [name, size] of charged) {
    if (size > (requested.get(name) ?? 0n)) throw new Error("Invalid Memory Manager checkpoint charge");
  }
  return result;
}

export class MemoryPlan {
  readonly podLevel: boolean;
  readonly needsAllocation: boolean;
  private readonly spec: Record<string, unknown>;
  private readonly machine: Machine;
  private readonly assignment = emptyAssignment();
  private readonly reusable = new Map<string, Amounts>();
  private readonly regularInit = new Set<string>();

  constructor(capacities: NumaMemory, assignments: ReadonlyMap<string, MemoryAssignment>,
    private readonly existing: MemoryAssignment | undefined, pod: KubernetesObject, qos: PodQosOptions,
    private readonly topology: TopologyManager, private readonly save: (entry: MemoryAssignment) => Promise<void>) {
    this.spec = record(pod.spec) ?? {};
    this.podLevel = podLevelResources(this.spec, qos);
    this.needsAllocation = existing === undefined;
    this.machine = machineFor(capacities, assignments);
    for (const container of records(this.spec.initContainers)) {
      if (typeof container.name === "string" && container.restartPolicy !== "Always") this.regularInit.add(container.name);
    }
  }

  private containerRequests(container: Record<string, unknown>): Amounts {
    if (this.podLevel && !equivalentGuaranteed(container)) return new Map();
    return amounts(record(container.resources)?.requests);
  }

  private podRequests(): Amounts {
    if (this.podLevel) return amounts(record(this.spec.resources)?.requests);
    const sidecars: Amounts = new Map();
    const peak: Amounts = new Map();
    for (const container of records(this.spec.initContainers)) {
      const requested = this.containerRequests(container);
      if (container.restartPolicy === "Always") add(sidecars, requested);
      else {
        const current = new Map(sidecars);
        add(current, requested);
        for (const [name, size] of current) if (size > (peak.get(name) ?? 0n)) peak.set(name, size);
      }
    }
    const running = new Map(sidecars);
    for (const container of records(this.spec.containers)) add(running, this.containerRequests(container));
    for (const [name, size] of running) if (size > (peak.get(name) ?? 0n)) peak.set(name, size);
    return peak;
  }

  private hintsFor(requested: Amounts): readonly TopologyHint[] | undefined {
    if (requested.size === 0) return undefined;
    const nodes = [...this.machine.keys()];
    let minimum = nodes.length;
    const possible: number[][] = [];
    numaMasks(nodes, (mask) => {
      if (!enough(this.machine, mask, requested, new Map(), true)) return;
      minimum = Math.min(minimum, mask.length);
      if (!groupCompatible(this.machine, mask)) return;
      const reused = this.reusable.get(mask.join(",")) ?? new Map();
      if (enough(this.machine, mask, requested, reused, false)) possible.push(mask);
    });
    return possible.map((nodes) => ({ nodes, preferred: nodes.length === minimum }));
  }

  hints(container?: Record<string, unknown>): readonly TopologyHint[] | undefined {
    if (this.existing !== undefined) {
      if (container !== undefined) {
        const block = typeof container.name === "string" ? this.existing.containers[container.name] : undefined;
        return block === undefined ? undefined : [{ nodes: block.nodes, preferred: true }];
      }
      const blocks = this.existing.pod === undefined ? Object.values(this.existing.containers) : [this.existing.pod];
      const nodes = [...new Set(blocks.flatMap((block) => block.nodes))].sort((a, b) => a - b);
      return nodes.length === 0 ? undefined : [{ nodes, preferred: true }];
    }
    return this.hintsFor(container === undefined ? this.podRequests() : this.containerRequests(container));
  }

  private choose(requested: Amounts, affinity: readonly number[] | undefined): number[] {
    const hints = this.hintsFor(requested) ?? [];
    const candidates = hints.filter((hint) => hint.nodes !== undefined &&
      (affinity === undefined || affinity.every((id) => hint.nodes?.includes(id))));
    const best = candidates.find((hint) => hint.preferred) ?? candidates[0];
    if (best?.nodes === undefined) throw new MemoryManagerAdmissionError("No NUMA memory group can satisfy the request");
    return [...best.nodes];
  }

  private charge(nodes: number[], requested: Amounts, regularInit: boolean): void {
    markGroup(this.machine, nodes);
    const key = nodes.join(",");
    const reused = this.reusable.get(key) ?? new Map<string, bigint>();
    this.reusable.set(key, reused);
    for (const [name, size] of requested) {
      const reusable = reused.get(name) ?? 0n;
      let remaining = size > reusable ? size - reusable : 0n;
      for (const id of nodes) {
        if (remaining === 0n) break;
        const node = this.machine.get(id);
        const free = node?.free.get(name) ?? 0n;
        const used = remaining < free ? remaining : free;
        if (used === 0n || node === undefined) continue;
        node.free.set(name, free - used);
        remaining -= used;
        const charges = this.assignment.charges[String(id)] ?? (this.assignment.charges[String(id)] = Object.create(null) as EncodedAmounts);
        charges[name] = ((BigInt(charges[name] ?? "0")) + used).toString();
      }
      if (remaining !== 0n) throw new MemoryManagerAdmissionError("Insufficient NUMA memory for " + name);
      reused.set(name, regularInit ? (size > reusable ? size : reusable) : (reusable > size ? reusable - size : 0n));
    }
  }

  allocateContainer(container: Record<string, unknown>, affinity?: readonly number[]): void {
    if (!this.needsAllocation || typeof container.name !== "string") return;
    const requested = this.containerRequests(container);
    if (requested.size === 0) return;
    const nodes = this.choose(requested, affinity);
    this.charge(nodes, requested, this.regularInit.has(container.name));
    this.assignment.containers[container.name] = { nodes, resources: encode(requested) };
  }

  private validatePodBudget(budget: Amounts): void {
    const sidecars: Amounts = new Map();
    let shared = false;
    const fail = (): never => {
      throw new MemoryManagerAdmissionError("Pod memory budget leaves no memory for shared containers", "EmptyPodSharedPool");
    };
    const fits = (requested: Amounts, used: Amounts): void => {
      for (const [name, size] of requested) if (size + (used.get(name) ?? 0n) > (budget.get(name) ?? 0n)) fail();
    };
    for (const container of records(this.spec.initContainers)) {
      const requested = this.containerRequests(container);
      fits(requested, sidecars);
      if (container.restartPolicy === "Always") {
        if (requested.size === 0) shared = true;
        add(sidecars, requested);
      } else if (requested.size === 0) {
        for (const [name, size] of budget) if ((sidecars.get(name) ?? 0n) >= size) fail();
      }
    }
    const running = new Map(sidecars);
    for (const container of records(this.spec.containers)) {
      const requested = this.containerRequests(container);
      if (requested.size === 0) shared = true;
      add(running, requested);
    }
    fits(running, new Map());
    if (shared) for (const [name, size] of budget) if ((running.get(name) ?? 0n) >= size) fail();
  }

  allocatePod(affinity?: readonly number[]): void {
    if (!this.needsAllocation || !this.podLevel) return;
    const requested = this.podRequests();
    if (requested.size === 0) return;
    this.validatePodBudget(requested);
    const nodes = this.choose(requested, affinity);
    this.charge(nodes, requested, false);
    this.assignment.pod = { nodes, resources: encode(requested) };
    for (const container of [...records(this.spec.initContainers), ...records(this.spec.containers)]) {
      if (typeof container.name === "string") {
        this.assignment.containers[container.name] = { nodes, resources: encode(this.containerRequests(container)) };
      }
    }
  }

  allocateWithoutCpu(): void {
    if (!this.needsAllocation) return;
    const containers = [...records(this.spec.initContainers), ...records(this.spec.containers)];
    if (this.topology.scope === "pod") {
      const affinity = this.topology.merge([this.hints()]);
      if (this.podLevel) this.allocatePod(affinity);
      else for (const container of containers) this.allocateContainer(container, affinity);
    } else {
      for (const container of containers) this.allocateContainer(container, this.topology.merge([this.hints(container)]));
    }
  }

  async commit(): Promise<void> {
    if (this.needsAllocation && (this.assignment.pod !== undefined || Object.keys(this.assignment.containers).length > 0)) {
      await this.save(this.assignment);
    }
  }
}

export class MemoryManager {
  private entries = new Map<string, MemoryAssignment>();

  private constructor(private readonly capacities: NumaMemory, private readonly statePath: string,
    private readonly config: MemoryManagerConfiguration, private readonly qos: PodQosOptions,
    private readonly topology: TopologyManager) {}

  static async create(config: MemoryManagerConfiguration, expectedMemory: bigint, directory: string,
    qos: PodQosOptions, topology: TopologyManager): Promise<MemoryManager | undefined> {
    const path = join(directory, "memory_manager_state");
    let checkpoint: string | undefined;
    try { checkpoint = await readFile(path, "utf8"); }
    catch (error) {
      if (!(error instanceof Error && "code" in error && error.code === "ENOENT")) throw error;
    }
    if ((config.policy ?? "None") === "None") {
      if (checkpoint !== undefined) throw new Error("Memory Manager policy differs from the checkpoint; drain the node and archive the checkpoint");
      return undefined;
    }
    const capacities = await discoverNumaMemory(config.reservedMemory ?? [], expectedMemory, topology.maxNodes);
    const manager = new MemoryManager(capacities, path, config, qos, topology);
    if (checkpoint === undefined) await manager.persist(manager.entries);
    else manager.restore(checkpoint);
    return manager;
  }

  private restore(checkpoint: string): void {
    const envelope = record(JSON.parse(checkpoint) as unknown);
    const data = record(envelope?.data);
    const entries = record(data?.entries);
    if (data === undefined || data.version !== 1 || data.policy !== "Static" || entries === undefined ||
      data.capacity !== capacityKey(this.capacities) || envelope?.checksum !== checkpointDigest(data)) {
      throw new Error("Memory Manager checkpoint or topology differs; drain the node and archive the checkpoint");
    }
    const restored = new Map<string, MemoryAssignment>();
    for (const [uid, entry] of Object.entries(entries)) restored.set(uid, decodeAssignment(entry, this.capacities));
    machineFor(this.capacities, restored);
    this.entries = restored;
  }

  private async persist(entries: ReadonlyMap<string, MemoryAssignment>): Promise<void> {
    await writeResourceCheckpoint(this.statePath, {
      version: 1, policy: "Static", capacity: capacityKey(this.capacities), entries: Object.fromEntries(entries),
    });
  }

  plan(pod: KubernetesObject): MemoryPlan | undefined {
    const uid = pod.metadata.uid;
    if (uid === undefined || getPodQosClass(pod, this.qos) !== "Guaranteed" ||
      (podLevelResources(record(pod.spec) ?? {}, this.qos) && !this.config.podLevelResourceManagers)) return undefined;
    const baseline = this.entries;
    return new MemoryPlan(this.capacities, baseline, baseline.get(uid), pod, this.qos, this.topology, async (entry) => {
      if (this.entries !== baseline) throw new Error("Memory Manager state changed during allocation");
      const next = new Map(baseline);
      next.set(uid, entry);
      await this.persist(next);
      this.entries = next;
    });
  }

  affinity(uid: string, container: string): string | undefined {
    const block = this.entries.get(uid)?.containers[container];
    return block === undefined ? undefined : formatCpuSet(block.nodes);
  }

  containerMemory(uid: string, container: string): NodeMemoryBlock[] {
    return reportBlocks(this.entries.get(uid)?.containers[container]);
  }

  podMemory(uid: string): NodeMemoryBlock[] {
    return reportBlocks(this.entries.get(uid)?.pod);
  }

  allocatableMemory(): NodeMemoryBlock[] {
    const blocks: NodeMemoryBlock[] = [];
    for (const [node, resources] of this.capacities) {
      blocks.push(...reportBlocks({ nodes: [node], resources: Object.fromEntries(
        [...resources].map(([name, size]) => [name, size.toString()]),
      ) }));
    }
    return blocks;
  }

  async removePod(uid: string): Promise<void> {
    if (!this.entries.has(uid)) return;
    const next = new Map(this.entries);
    next.delete(uid);
    await this.persist(next);
    this.entries = next;
  }

  async prune(active: ReadonlySet<string>): Promise<void> {
    const next = new Map([...this.entries].filter(([uid]) => active.has(uid)));
    if (next.size === this.entries.size) return;
    await this.persist(next);
    this.entries = next;
  }
}
