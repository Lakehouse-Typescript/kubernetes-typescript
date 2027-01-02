import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { parseCpuSet, type CpuInfo } from "./cpu-topology.js";

export type TopologyPolicy = "none" | "best-effort" | "restricted" | "single-numa-node";
export type TopologyScope = "container" | "pod";

export interface TopologyManagerConfiguration {
  policy?: TopologyPolicy;
  scope?: TopologyScope;
  policyOptions?: Record<string, string>;
}

export interface TopologyHint {
  nodes?: readonly number[];
  preferred: boolean;
}

export class TopologyAffinityError extends Error {
  readonly reason = "TopologyAffinityError";
  constructor(scope: TopologyScope) {
    super(scope === "pod" ? "Pod Scope Resources cannot be allocated with Topology locality" :
      "Resources cannot be allocated with Topology locality");
    this.name = "TopologyAffinityError";
  }
}

function optionBoolean(value: string): boolean {
  if (["1", "t", "T", "TRUE", "true", "True"].includes(value)) return true;
  if (["0", "f", "F", "FALSE", "false", "False"].includes(value)) return false;
  throw new Error("Topology Manager option must be a boolean: " + value);
}

function narrower(a: readonly number[], b: readonly number[]): boolean {
  if (a.length !== b.length) return a.length < b.length;
  for (let i = a.length - 1; i >= 0; i--) {
    if (a[i] !== b[i]) return (a[i] as number) < (b[i] as number);
  }
  return false;
}

function masks(nodes: readonly number[], visit: (mask: number[]) => void): void {
  const selected: number[] = [];
  const choose = (start: number, remaining: number): void => {
    if (remaining === 0) { visit([...selected]); return; }
    for (let i = start; i <= nodes.length - remaining; i++) {
      selected.push(nodes[i] as number);
      choose(i + 1, remaining - 1);
      selected.pop();
    }
  };
  for (let size = 1; size <= nodes.length; size++) choose(0, size);
}

export async function numaNodeIds(): Promise<number[]> {
  try {
    const nodes = [...parseCpuSet(await readFile("/sys/devices/system/node/online", "utf8"))].sort((a, b) => a - b);
    return nodes.length === 0 ? [0] : nodes;
  } catch (error) {
    if (error instanceof Error && "code" in error && error.code === "ENOENT") return [0];
    throw error;
  }
}

export function numaMasks(nodes: readonly number[], visit: (mask: number[]) => void): void {
  masks(nodes, visit);
}

export class TopologyManager {
  readonly policy: TopologyPolicy;
  readonly scope: TopologyScope;

  get nodeIds(): readonly number[] { return this.nodes; }

  private constructor(policy: TopologyPolicy, scope: TopologyScope, private readonly nodes: number[],
    private readonly distances: Map<number, Map<number, number>>, private readonly preferClosest: boolean,
    readonly maxNodes: number) {
    this.policy = policy;
    this.scope = policy === "none" ? "container" : scope;
  }

  static async create(config: TopologyManagerConfiguration): Promise<TopologyManager> {
    const policy = config.policy ?? "none";
    const scope = config.scope ?? "container";
    let preferClosest = false;
    let maxNodes = 8;
    for (const [name, value] of Object.entries(config.policyOptions ?? {})) {
      if (name === "prefer-closest-numa-nodes") preferClosest = optionBoolean(value);
      else if (name === "max-allowable-numa-nodes") {
        if (!/^\d+$/.test(value) || !Number.isSafeInteger(Number(value)) || Number(value) < 8) {
          throw new Error("max-allowable-numa-nodes must be an integer of at least 8");
        }
        maxNodes = Number(value);
      } else throw new Error("Unknown Topology Manager option: " + name);
    }
    if (policy === "none") return new TopologyManager(policy, scope, [0], new Map(), preferClosest, maxNodes);
    const root = "/sys/devices/system/node";
    const nodes = await numaNodeIds();
    if (nodes.length > maxNodes) throw new Error("Topology Manager supports at most " + maxNodes + " NUMA nodes");
    const distances = new Map<number, Map<number, number>>();
    // With one possible node there is no distance tie to break. The fallback
    // node on systems without NUMA sysfs has no distance file either.
    if (preferClosest && nodes.length > 1) {
      for (const node of nodes) {
        const values = (await readFile(join(root, "node" + node, "distance"), "utf8")).trim().split(/\s+/).map(Number);
        if (values.length !== nodes.length || values.some((value) => !Number.isFinite(value) || value <= 0)) {
          throw new Error("NUMA distances are unavailable for node " + node);
        }
        distances.set(node, new Map(nodes.map((id, index) => [id, values[index] as number])));
      }
    }
    return new TopologyManager(policy, scope, nodes, distances, preferClosest, maxNodes);
  }

  private fitter(a: readonly number[], b: readonly number[]): boolean {
    if (a.length !== b.length || !this.preferClosest || this.policy === "single-numa-node") return narrower(a, b);
    const distance = (nodes: readonly number[]): number => {
      let sum = 0;
      for (const from of nodes) for (const to of nodes) sum += this.distances.get(from)?.get(to) ?? 0;
      return nodes.length === 0 ? 0 : sum / (nodes.length ** 2);
    };
    const da = distance(a);
    const db = distance(b);
    return da === db ? narrower(a, b) : da < db;
  }

  merge(resources: ReadonlyArray<readonly TopologyHint[] | undefined>): readonly number[] | undefined {
    if (this.policy === "none") return undefined;
    const hints = resources.map((resource) => resource === undefined ? [{ preferred: true } as TopologyHint] :
      resource.length === 0 ? [{ preferred: false } as TopologyHint] : [...resource]);
    const minCount = Math.max(0, ...hints.map((resource) =>
      Math.min(...resource.flatMap((hint) => hint.nodes === undefined ? [] : [hint.nodes.length]), Infinity))
      .map((count) => Number.isFinite(count) ? count : 0));
    const filtered = this.policy === "single-numa-node" ?
      hints.map((resource) => resource.filter((hint) => hint.preferred && (hint.nodes === undefined || hint.nodes.length === 1))) : hints;
    let best: { nodes: number[]; preferred: boolean } | undefined;
    const consider = (nodes: number[], preferred: boolean): void => {
      if (best === undefined || (preferred && !best.preferred)) { best = { nodes, preferred }; return; }
      if (preferred && best.preferred) {
        if (this.fitter(nodes, best.nodes)) best = { nodes, preferred };
        return;
      }
      const current = best.nodes.length;
      const candidate = nodes.length;
      if (current > minCount || (current === minCount && candidate === minCount)) {
        if (this.fitter(nodes, best.nodes)) best = { nodes, preferred };
      } else if (current < minCount && candidate <= minCount &&
        (candidate > current || (candidate === current && this.fitter(nodes, best.nodes)))) {
        best = { nodes, preferred };
      }
    };
    const merge = (index: number, nodes: number[], preferred: boolean, previous?: readonly number[]): void => {
      // Further intersections cannot restore nodes or turn a nonpreferred
      // combination into a preferred one.
      if (nodes.length === 0 || (!preferred && best?.preferred)) return;
      if (index === filtered.length) { consider(nodes, preferred); return; }
      for (const hint of filtered[index] ?? []) {
        const next = hint.nodes === undefined ? nodes : nodes.filter((node) => hint.nodes?.includes(node));
        const same = hint.nodes === undefined || previous === undefined ||
          (hint.nodes.length === previous.length && hint.nodes.every((node) => previous.includes(node)));
        merge(index + 1, next, preferred && hint.preferred && same, previous ?? hint.nodes);
      }
    };
    merge(0, [...this.nodes], true);
    const selected = best as { nodes: number[]; preferred: boolean } | undefined;
    if ((this.policy === "restricted" || this.policy === "single-numa-node") && !selected?.preferred) {
      throw new TopologyAffinityError(this.scope);
    }
    return selected?.nodes ?? [...this.nodes];
  }

  cpuHints(cpus: ReadonlyMap<number, CpuInfo>, available: ReadonlySet<number>, reusable: ReadonlySet<number>,
    request: number, alignBySocket: boolean): readonly TopologyHint[] | undefined {
    if (this.policy === "none" || request === 0) return undefined;
    const nodes = [...new Set([...cpus.values()].map((cpu) => cpu.numa))].sort((a, b) => a - b);
    const total = new Map<number, number>();
    const free = new Map<number, number>();
    const sockets = new Map<number, Set<number>>();
    for (const cpu of cpus.values()) {
      total.set(cpu.numa, (total.get(cpu.numa) ?? 0) + 1);
      const group = sockets.get(cpu.numa) ?? new Set<number>();
      group.add(cpu.socket);
      sockets.set(cpu.numa, group);
    }
    for (const id of available) {
      const node = cpus.get(id)?.numa;
      if (node !== undefined) free.set(node, (free.get(node) ?? 0) + 1);
    }
    const reusedNodes = new Set<number>();
    for (const id of reusable) {
      const node = cpus.get(id)?.numa;
      if (node !== undefined) {
        reusedNodes.add(node);
        free.set(node, (free.get(node) ?? 0) + 1);
      }
    }
    let minimum = nodes.length;
    const possible: number[][] = [];
    masks(nodes, (mask) => {
      if (mask.reduce((sum, node) => sum + (total.get(node) ?? 0), 0) >= request) minimum = Math.min(minimum, mask.length);
      if ([...reusedNodes].every((node) => mask.includes(node)) &&
        mask.reduce((sum, node) => sum + (free.get(node) ?? 0), 0) >= request) possible.push(mask);
    });
    const nodesPerSocket = Math.floor(nodes.length / new Set([...cpus.values()].map((cpu) => cpu.socket)).size);
    const minSockets = nodesPerSocket > 0 ? Math.ceil(minimum / nodesPerSocket) : 0;
    return possible.map((mask): TopologyHint => ({
      nodes: mask,
      preferred: mask.length === minimum || (alignBySocket && minSockets > 0 &&
        new Set(mask.flatMap((node) => [...(sockets.get(node) ?? [])])).size === minSockets),
    }));
  }
}

export function isTopologyAffinityError(error: unknown): error is TopologyAffinityError {
  return error instanceof TopologyAffinityError;
}
