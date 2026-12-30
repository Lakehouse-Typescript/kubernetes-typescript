import assert from "node:assert/strict";
import test from "node:test";
import { createRequire, syncBuiltinESMExports } from "node:module";

const require = createRequire(import.meta.url);
const fileSystem = require("node:fs") as typeof import("node:fs");
const operatingSystem = require("node:os") as typeof import("node:os");

async function withHostStats<T>(
  options: {
    meminfo?: string;
    failMeminfo?: boolean;
    hugepages?: string[];
    hugepageCounts?: Record<string, string>;
    failHugepageDirectory?: boolean;
    totalMemoryBytes?: number;
    freeMemoryBytes?: number;
  },
  run: (module: typeof import("../../src/node/node-memory-stats.js")) => T | Promise<T>,
): Promise<T> {
  const originalReadFileSync = fileSystem.readFileSync;
  const originalReaddirSync = fileSystem.readdirSync;
  const originalTotalmem = operatingSystem.totalmem;
  const originalFreemem = operatingSystem.freemem;
  fileSystem.readFileSync = ((path: import("node:fs").PathOrFileDescriptor, ...args: unknown[]) => {
    if (path === "/proc/meminfo") {
      if (options.failMeminfo) throw new Error("procfs unavailable");
      return options.meminfo ?? "";
    }
    if (typeof path === "string" && path.startsWith("/sys/kernel/mm/hugepages/") && path.endsWith("/nr_hugepages")) {
      const directory = path.slice("/sys/kernel/mm/hugepages/".length, -"/nr_hugepages".length);
      const count = options.hugepageCounts?.[directory];
      if (count === undefined) throw new Error("hugepage count unavailable");
      return count;
    }
    return Reflect.apply(originalReadFileSync, fileSystem, [path, ...args]);
  }) as typeof fileSystem.readFileSync;
  fileSystem.readdirSync = ((path: import("node:fs").PathLike, ...args: unknown[]) => {
    if (path === "/sys/kernel/mm/hugepages") {
      if (options.failHugepageDirectory) throw new Error("hugepage directory unavailable");
      return options.hugepages ?? [];
    }
    return Reflect.apply(originalReaddirSync, fileSystem, [path, ...args]);
  }) as typeof fileSystem.readdirSync;
  operatingSystem.totalmem = () => options.totalMemoryBytes ?? 1024 * 1024;
  operatingSystem.freemem = () => options.freeMemoryBytes ?? 256 * 1024;
  syncBuiltinESMExports();
  try {
    return await run(await import("../../src/node/node-memory-stats.js"));
  } finally {
    fileSystem.readFileSync = originalReadFileSync;
    fileSystem.readdirSync = originalReaddirSync;
    operatingSystem.totalmem = originalTotalmem;
    operatingSystem.freemem = originalFreemem;
    syncBuiltinESMExports();
  }
}

test("huge page sizes and host capacities support each unit and malformed host data", async () => {
  await withHostStats({
    hugepages: ["hugepages-1048576kB", "hugepages-2048kB", "hugepages-0kB", "notes"],
    hugepageCounts: { "hugepages-1048576kB": "2", "hugepages-2048kB": "3" },
  }, ({ hugePageResourceName, readNodeHugePages }) => {
    assert.equal(hugePageResourceName(1_048_576n), "hugepages-1Gi");
    assert.equal(hugePageResourceName(2_048n), "hugepages-2Mi");
    assert.equal(hugePageResourceName(1_000n), "hugepages-1000Ki");
    assert.deepEqual(readNodeHugePages(), {
      capacity: { "hugepages-1Gi": "2147483648", "hugepages-2Mi": "6291456" },
      totalBytes: 2_153_775_104n,
    });
  });

  await withHostStats({ hugepages: ["hugepages-2048kB"], hugepageCounts: { "hugepages-2048kB": "invalid" } },
    ({ readNodeHugePages }) => assert.equal(readNodeHugePages(), undefined));
  await withHostStats({ failHugepageDirectory: true },
    ({ readNodeHugePages }) => assert.equal(readNodeHugePages(), undefined));
});

test("memory stats use OS fallbacks and clamp invalid or oversized host counters", async () => {
  await withHostStats({ failMeminfo: true, totalMemoryBytes: 1024 * 1024, freeMemoryBytes: 2 * 1024 * 1024 },
    ({ readNodeMemoryStats }) => {
      assert.deepEqual(readNodeMemoryStats(false), {
        capacityBytes: 1024n * 1024n,
        usageBytes: 0n,
        workingSetBytes: 0n,
        availableBytes: 1024n * 1024n,
        swap: undefined,
      });
    });

  await withHostStats({ meminfo: [
    "MemTotal: 1000 kB", "MemFree: 100 kB", "Inactive(file): 900 kB", "SwapTotal: 10 kB", "SwapFree: 20 kB",
  ].join("\n") }, ({ readNodeMemoryStats }) => {
    assert.deepEqual(readNodeMemoryStats(false), {
      capacityBytes: 1_024_000n,
      usageBytes: 921_600n,
      workingSetBytes: 0n,
      availableBytes: 1_024_000n,
      swap: { availableBytes: 10_240n, usageBytes: 0n },
    });
  });

  await withHostStats({ meminfo: [
    "MemTotal: 1000 kB", "MemFree: 0 kB", "MemAvailable: 0 kB", "SwapTotal: 20 kB", "SwapFree: 10 kB",
  ].join("\n") }, ({ readNodeMemoryStats }) => {
    assert.deepEqual(readNodeMemoryStats(false), {
      capacityBytes: 1_024_000n,
      usageBytes: 1_024_000n,
      workingSetBytes: 1_024_000n,
      availableBytes: 0n,
      swap: { availableBytes: 10_240n, usageBytes: 10_240n },
    });
  });

  await withHostStats({
    meminfo: ["MemTotal: 1000 kB", "MemFree: 100 kB", "MemAvailable: 400 kB", "Inactive(file): 0 kB", "Hugetlb: 2000 kB"].join("\n"),
    failHugepageDirectory: true,
  }, ({ readNodeMemoryStats }) => {
    assert.deepEqual(readNodeMemoryStats(true), {
      capacityBytes: 1_024_000n,
      usageBytes: 921_600n,
      workingSetBytes: 921_600n,
      availableBytes: 0n,
      swap: undefined,
    });
  });

  await withHostStats({
    meminfo: ["MemTotal: 1000 kB", "MemFree: 100 kB", "MemAvailable: 400 kB", "Inactive(file): 0 kB"].join("\n"),
    failHugepageDirectory: true,
  }, ({ readNodeMemoryStats }) => assert.equal(readNodeMemoryStats(true).availableBytes, 100n * 1024n));

  await withHostStats({
    meminfo: ["MemTotal: 1000 kB", "MemFree: 100 kB", "MemAvailable: 400 kB", "Inactive(file): 0 kB"].join("\n"),
    hugepages: ["hugepages-2048kB"],
    hugepageCounts: { "hugepages-2048kB": "1" },
  }, ({ readNodeMemoryStats }) => assert.equal(readNodeMemoryStats(true).availableBytes, 0n));
});
