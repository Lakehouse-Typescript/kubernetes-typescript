import { readFileSync, readdirSync } from "node:fs";
import { freemem, totalmem } from "node:os";

export interface NodeHugePages {
  capacity: Record<string, string>;
  totalBytes: bigint;
}

export interface NodeMemoryStats {
  capacityBytes: bigint;
  usageBytes: bigint;
  workingSetBytes: bigint;
  availableBytes: bigint;
  swap?: { availableBytes: bigint; usageBytes: bigint };
}

export function hugePageResourceName(sizeKiB: bigint): string {
  if (sizeKiB % 1_048_576n === 0n) return `hugepages-${sizeKiB / 1_048_576n}Gi`;
  if (sizeKiB % 1_024n === 0n) return `hugepages-${sizeKiB / 1_024n}Mi`;
  return `hugepages-${sizeKiB}Ki`;
}

export function readNodeHugePages(): NodeHugePages | undefined {
  const directory = "/sys/kernel/mm/hugepages";
  try {
    const capacity: Record<string, string> = {};
    let totalBytes = 0n;
    for (const entry of readdirSync(directory)) {
      const match = /^hugepages-([1-9]\d*)kB$/.exec(entry);
      if (match?.[1] === undefined) continue;
      const count = readFileSync(`${directory}/${entry}/nr_hugepages`, "utf8").trim();
      if (!/^\d+$/.test(count)) return undefined;
      const sizeKiB = BigInt(match[1]);
      const bytes = sizeKiB * 1024n * BigInt(count);
      capacity[hugePageResourceName(sizeKiB)] = bytes.toString();
      totalBytes += bytes;
    }
    return { capacity, totalBytes };
  } catch {
    return undefined;
  }
}

export function readNodeMemoryStats(hugepageAwareEviction: boolean): NodeMemoryStats {
  let info: string | undefined;
  try {
    info = readFileSync("/proc/meminfo", "utf8");
  } catch {
    // Node's OS measurements provide a fallback when procfs is unavailable.
  }
  const kilobytes = (name: string): bigint | undefined => {
    const line = info?.split("\n").find((entry) => entry.startsWith(`${name}:`));
    const value = line === undefined ? undefined : /^\s*(\d+)\s+kB\s*$/.exec(line.slice(name.length + 1))?.[1];
    return value === undefined ? undefined : BigInt(value);
  };
  const capacityBytes = (kilobytes("MemTotal") ?? BigInt(Math.max(0, Math.floor(totalmem() / 1024)))) * 1024n;
  const free = (kilobytes("MemFree") ?? BigInt(Math.max(0, Math.floor(freemem() / 1024)))) * 1024n;
  const usageBytes = capacityBytes > free ? capacityBytes - free : 0n;
  const inactiveFile = kilobytes("Inactive(file)");
  const availableEstimate = (kilobytes("MemAvailable") ?? free / 1024n) * 1024n;
  const workingSetBytes = inactiveFile === undefined
    ? (capacityBytes > availableEstimate ? capacityBytes - availableEstimate : 0n)
    : (usageBytes > inactiveFile * 1024n ? usageBytes - inactiveFile * 1024n : 0n);
  const unadjustedAvailable = capacityBytes > workingSetBytes ? capacityBytes - workingSetBytes : 0n;
  const hugePageBytes = hugepageAwareEviction
    ? (readNodeHugePages()?.totalBytes ?? (kilobytes("Hugetlb") ?? 0n) * 1024n)
    : 0n;
  const availableBytes = unadjustedAvailable > hugePageBytes ? unadjustedAvailable - hugePageBytes : 0n;
  const swapTotal = kilobytes("SwapTotal");
  const swapFree = kilobytes("SwapFree");
  let swap: NodeMemoryStats["swap"];
  if (swapTotal !== undefined && swapFree !== undefined) {
    const freeBytes = (swapFree > swapTotal ? swapTotal : swapFree) * 1024n;
    swap = { availableBytes: freeBytes, usageBytes: swapTotal * 1024n - freeBytes };
  }
  return { capacityBytes, usageBytes, workingSetBytes, availableBytes, swap };
}
