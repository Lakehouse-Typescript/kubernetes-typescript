import { execFile } from "node:child_process";
import { readFile, statfs } from "node:fs/promises";
import { promisify } from "node:util";
import { record, records } from "../api/json.js";
import type { KubernetesObject } from "../api/types.js";
import { parseResourceQuantity } from "../scheduler/quantities.js";

const execute = promisify(execFile);

interface HugePageMountOperations {
  mountInfo(): Promise<string>;
  pageSize(path: string): Promise<bigint>;
  mount(path: string, size: bigint): Promise<void>;
}

const linuxMountOperations: HugePageMountOperations = {
  mountInfo: () => readFile("/proc/self/mountinfo", "utf8"),
  pageSize: async (path) => (await statfs(path, { bigint: true })).bsize,
  mount: async (path, size) => {
    await execute("mount", ["-t", "hugetlbfs", "-o", `pagesize=${size}`, "nodev", path], { timeout: 15_000 });
  },
};

export async function ensureHugePageVolume(
  path: string, size: bigint, operations: HugePageMountOperations = linuxMountOperations,
): Promise<void> {
  const info = await operations.mountInfo();
  const existing = info.split("\n").find((line) => {
    const mountPath = line.split(" - ")[0]?.split(" ")[4];
    return mountPath?.replace(/\\([0-7]{3})/g, (_, octal: string) => String.fromCharCode(parseInt(octal, 8))) === path;
  });
  if (existing !== undefined) {
    if (existing.split(" - ")[1]?.split(" ")[0] !== "hugetlbfs" || await operations.pageSize(path) !== size) {
      throw new Error(`emptyDir path ${path} is mounted with a different filesystem or huge page size`);
    }
    return;
  }
  await operations.mount(path, size);
}

export function hugePageVolumeSize(medium: string, pod: KubernetesObject): bigint {
  const spec = record(pod.spec) ?? {};
  const requests = [record(record(spec.resources)?.requests),
    ...[...records(spec.containers), ...records(spec.initContainers)].map((container) => record(record(container.resources)?.requests))];
  const sizes = new Set<bigint>();
  for (const request of requests) {
    for (const name of Object.keys(request ?? {})) {
      if (!name.startsWith("hugepages-")) continue;
      const size = parseResourceQuantity(name.slice("hugepages-".length), "memory");
      if (size === undefined || size <= 0n) throw new Error(`Invalid huge page resource ${name}`);
      sizes.add(size);
    }
  }
  if (medium === "HugePages") {
    if (sizes.size > 1) throw new Error("HugePages cannot be used when the Pod requests multiple huge page sizes");
    const size = sizes.values().next().value;
    if (size !== undefined) return size;
  } else if (medium.startsWith("HugePages-")) {
    const size = parseResourceQuantity(medium.slice("HugePages-".length), "memory");
    if (size === undefined || size <= 0n) throw new Error(`Invalid huge page medium ${medium}`);
    if (sizes.has(size)) return size;
  } else {
    throw new Error(`Invalid huge page medium ${medium}`);
  }
  throw new Error(`Medium ${medium} requires a matching huge page resource request`);
}
