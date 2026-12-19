import { execFile } from "node:child_process";
import { access, mkdir, mkdtemp, readFile, rmdir, statfs } from "node:fs/promises";
import { release } from "node:os";
import { join } from "node:path";
import { promisify } from "node:util";
import { record } from "../api/json.js";
import type { PodQosClass } from "../api/pod-qos.js";
import type { KubernetesObject } from "../api/types.js";
import type { LinuxContainerResources } from "../runtime/generated/runtime/v1/LinuxContainerResources.js";
import { parseQuantityRatio, parseResourceQuantity } from "../scheduler/quantities.js";
import type { NodeMemoryStats } from "./node-memory-stats.js";

const execute = promisify(execFile);

export type SwapBehavior = "NoSwap" | "LimitedSwap";

export interface MemorySwapConfiguration {
  swapBehavior?: SwapBehavior;
}

export interface NodeSwapConfiguration {
  failSwapOn?: boolean;
  memorySwap?: MemorySwapConfiguration;
}

async function exists(path: string): Promise<boolean> {
  try {
    await access(path);
    return true;
  } catch {
    return false;
  }
}

async function supportsTmpfsNoSwap(root: string): Promise<boolean> {
  if (process.platform !== "linux") return false;
  const mapping = await readFile("/proc/self/uid_map", "utf8").catch(() => undefined);
  if (mapping === undefined || !/^\s*0\s+0\s+4294967295\s*$/.test(mapping)) return false;
  const version = /^(\d+)\.(\d+)/.exec(release());
  if (version === null) return false;
  const major = Number(version[1]);
  const minor = Number(version[2]);
  if (major > 6 || (major === 6 && minor >= 4)) return true;

  await mkdir(root, { recursive: true });
  const path = await mkdtemp(join(root, "tmpfs-noswap-test-"));
  let mounted = false;
  try {
    await execute("mount", ["-t", "tmpfs", "-o", "noswap", "tmpfs", path], { timeout: 15_000 });
    mounted = true;
  } catch {
    return false;
  } finally {
    if (mounted) {
      try {
        await execute("umount", [path], { timeout: 15_000 });
        mounted = false;
      } catch (error) {
        console.error("Could not unmount the tmpfs swap probe", error);
      }
    }
    if (!mounted) await rmdir(path).catch(() => {});
  }
  return true;
}

async function swapController(): Promise<{ version: 1 | 2; available: boolean }> {
  const unified = await statfs("/sys/fs/cgroup").then((stats) => Number(stats.type) === 0x63677270, () => false);
  if (!unified) {
    return { version: 1, available: await exists("/sys/fs/cgroup/memory/memory.memsw.limit_in_bytes") };
  }
  const membership = await readFile("/proc/self/cgroup", "utf8").catch(() => "");
  const path = membership.split("\n").find((line) => line.startsWith("0::"))?.slice(3);
  if (path === undefined || !path.startsWith("/") || path.split("/").includes("..")) return { version: 2, available: false };
  return { version: 2, available: await exists(join("/sys/fs/cgroup", path, "memory.swap.max")) };
}

function criticalPod(pod: KubernetesObject): boolean {
  const annotations = record(pod.metadata.annotations) ?? {};
  const source = annotations["kubernetes.io/config.source"];
  const priority = record(pod.spec)?.priority;
  return (typeof source === "string" && source !== "apiserver") ||
    Object.hasOwn(annotations, "kubernetes.io/config.mirror") ||
    (typeof priority === "number" && priority >= 2_000_000_000);
}

export class NodeSwap {
  private constructor(
    private readonly behavior: SwapBehavior,
    private readonly controller: { version: 1 | 2; available: boolean },
    private readonly memoryBytes: bigint,
    private readonly swapBytes: bigint,
    readonly tmpfsNoSwap: boolean,
    readonly warnAboutVolumes: boolean,
  ) {}

  static async create(config: NodeSwapConfiguration, memory: NodeMemoryStats, root: string): Promise<NodeSwap> {
    if (process.platform !== "linux") {
      return new NodeSwap("NoSwap", { version: 1, available: false }, memory.capacityBytes, 0n, false, false);
    }
    let swaps: string;
    try {
      swaps = await readFile("/proc/swaps", "utf8");
    } catch (error) {
      throw new Error("Failed to determine whether node swap is active", { cause: error });
    }
    const active = swaps.trim().split("\n").length > 1;
    if (active && (config.failSwapOn ?? true)) {
      throw new Error("Node swap is active; set failSwapOn to false to allow it");
    }
    const controller = await swapController();
    const behavior = config.memorySwap?.swapBehavior ?? "NoSwap";
    if (behavior === "LimitedSwap" && controller.version !== 2) {
      throw new Error("LimitedSwap requires cgroup v2");
    }
    const tmpfsNoSwap = await supportsTmpfsNoSwap(root);
    const swapBytes = (memory.swap?.availableBytes ?? 0n) + (memory.swap?.usageBytes ?? 0n);
    return new NodeSwap(behavior, controller, memory.capacityBytes, swapBytes, tmpfsNoSwap, active && !tmpfsNoSwap);
  }

  containerResources(
    pod: KubernetesObject, container: Record<string, unknown>, qos: PodQosClass, resources: LinuxContainerResources,
  ): LinuxContainerResources {
    if (!this.controller.available) return resources;
    if (this.controller.version === 1) {
      return { ...resources, memory_swap_limit_in_bytes: resources.memory_limit_in_bytes ?? "0" };
    }
    let limit = 0n;
    if (this.behavior === "LimitedSwap" && qos === "Burstable" && !criticalPod(pod)) {
      const requirements = record(container.resources) ?? {};
      const requestValue = record(requirements.requests)?.memory;
      const limitValue = record(requirements.limits)?.memory;
      const request = parseQuantityRatio(requestValue) ?? { numerator: 0n, denominator: 1n };
      const memoryLimit = parseQuantityRatio(limitValue) ?? { numerator: 0n, denominator: 1n };
      const equal = request.numerator * memoryLimit.denominator === memoryLimit.numerator * request.denominator;
      const bytes = parseResourceQuantity(requestValue, "memory") ?? 0n;
      if (!equal && this.memoryBytes > 0n && bytes <= this.memoryBytes) limit = bytes * this.swapBytes / this.memoryBytes;
    }
    return { ...resources, unified: { ...resources.unified, "memory.swap.max": limit.toString() } };
  }
}
