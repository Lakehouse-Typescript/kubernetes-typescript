import assert from "node:assert/strict";
import fs from "node:fs/promises";
import { syncBuiltinESMExports } from "node:module";
import test from "node:test";
import { discoverNumaMemory, memoryQuantity, memoryResource } from "../../../src/node/numa-memory.js";

test("NUMA memory quantities accept whole bytes and supported huge page sizes", () => {
  assert.equal(memoryQuantity("1Gi"), 1_073_741_824n);
  assert.equal(memoryQuantity("1.5"), undefined);
  assert.equal(memoryQuantity("9223372036854775808"), undefined);
  assert.equal(memoryResource("memory"), true);
  assert.equal(memoryResource("hugepages-2Mi"), true);
  assert.equal(memoryResource("hugepages-0"), false);
  assert.equal(memoryResource("cpu"), false);
});

test("NUMA memory discovery accounts for reserved memory and huge pages", { skip: process.platform !== "linux" }, async () => {
  const files = new Map<string, string>([
    ["/sys/devices/system/node/online", "0-1"],
    ["/sys/devices/system/node/node0/meminfo", "Node 0 MemTotal: 8192 kB\n"],
    ["/sys/devices/system/node/node1/meminfo", "Node 1 MemTotal: 16384 kB\n"],
    ["/sys/devices/system/node/node0/hugepages/hugepages-2048kB/nr_hugepages", "1"],
    ["/sys/devices/system/node/node1/hugepages/hugepages-2048kB/nr_hugepages", "2"],
  ]);
  const directories = new Map<string, string[]>([
    ["/sys/devices/system/node/node0/hugepages", ["hugepages-2048kB", "other"]],
    ["/sys/devices/system/node/node1/hugepages", ["hugepages-2048kB"]],
  ]);
  const originalRead = fs.readFile, originalDirectory = fs.readdir;
  const missing = () => Object.assign(new Error("file not found"), { code: "ENOENT" });
  Object.assign(fs, {
    readFile: async (path: unknown, ...args: unknown[]) => {
      if (typeof path !== "string" || !path.startsWith("/sys/") && path !== "/proc/meminfo") return Reflect.apply(originalRead, fs, [path, ...args]);
      const value = files.get(path);
      if (value === undefined) throw missing();
      return value;
    },
    readdir: async (path: unknown, ...args: unknown[]) => {
      if (typeof path !== "string" || !path.startsWith("/sys/")) return Reflect.apply(originalDirectory, fs, [path, ...args]);
      const value = directories.get(path);
      if (value === undefined) throw missing();
      return value;
    },
  });
  syncBuiltinESMExports();
  try {
    const reservations = [{ numaNode: 0, limits: { memory: "1Mi" } }, { numaNode: 1, limits: { memory: "1Mi" } }];
    const memory = await discoverNumaMemory(reservations, 2_097_152n, 8);
    assert.deepEqual(memory.get(0), new Map([["memory", 5_242_880n], ["hugepages-2Mi", 2_097_152n]]));
    assert.deepEqual(memory.get(1), new Map([["memory", 11_534_336n], ["hugepages-2Mi", 4_194_304n]]));
    await assert.rejects(discoverNumaMemory(reservations, 2_097_152n, 1), /at most/);
    await assert.rejects(discoverNumaMemory([...reservations, reservations[0]!], 2_097_152n, 8), /duplicate/);
    await assert.rejects(discoverNumaMemory([{ numaNode: 0, limits: { cpu: "1" } }], 1n, 8), /Invalid reservedMemory resource/);
    await assert.rejects(discoverNumaMemory(reservations, 1n, 8), /must equal/);
    await assert.rejects(discoverNumaMemory([{ numaNode: 0, limits: { memory: "1Mi", "hugepages-2Mi": "2Mi" } }], 1_048_576n, 8),
      /Unexpected reservedMemory resource/);
    files.set("/sys/devices/system/node/node0/hugepages/hugepages-2048kB/nr_hugepages", "invalid");
    await assert.rejects(discoverNumaMemory(reservations, 2_097_152n, 8), /Invalid huge page count/);
    files.delete("/sys/devices/system/node/node0/meminfo");
    await assert.rejects(discoverNumaMemory(reservations, 2_097_152n, 8), /Memory capacity is unavailable/);
    files.set("/sys/devices/system/node/online", "0");
    files.set("/proc/meminfo", "MemTotal: 8192 kB\n");
    directories.delete("/sys/devices/system/node/node0/hugepages");
    directories.set("/sys/kernel/mm/hugepages", ["hugepages-2048kB"]);
    files.set("/sys/kernel/mm/hugepages/hugepages-2048kB/nr_hugepages", "1");
    const fallback = await discoverNumaMemory([reservations[0]!], 1_048_576n, 8);
    assert.equal(fallback.get(0)?.get("memory"), 5_242_880n);
    await assert.rejects(discoverNumaMemory([{ numaNode: 0, limits: { memory: "20Mi" } }], 20_971_520n, 8), /exceeds NUMA node capacity/);
  } finally {
    Object.assign(fs, { readFile: originalRead, readdir: originalDirectory });
    syncBuiltinESMExports();
  }
});
