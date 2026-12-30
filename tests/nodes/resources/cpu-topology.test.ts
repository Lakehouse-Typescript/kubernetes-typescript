import assert from "node:assert/strict";
import fs from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { syncBuiltinESMExports } from "node:module";
import { CpuTopology, formatCpuSet, parseCpuSet, type CpuInfo, type CpuPolicyOptions } from "../../../src/node/cpu-topology.js";

const defaults: CpuPolicyOptions = {
  fullPhysicalCpusOnly: false, distributeAcrossNuma: false, alignBySocket: false,
  distributeAcrossCores: false, strictReservation: false, preferUncoreCache: false,
};

function topology(crossSocketNuma = false): CpuTopology {
  const cpus: CpuInfo[] = Array.from({ length: 8 }, (_, id) => {
    const core = id % 4;
    const socket = Math.floor(core / 2);
    return { id, socket, numa: crossSocketNuma ? core % 2 : socket, core: String(core), cache: String(socket) };
  });
  return Reflect.construct(CpuTopology, [cpus]) as CpuTopology;
}

test("CPU lists round-trip and reject invalid ranges", () => {
  assert.deepEqual([...parseCpuSet(" 0-2,2,4,6-7 ")], [0, 1, 2, 4, 6, 7]);
  assert.equal(formatCpuSet([7, 0, 1, 2, 2, 4, 6]), "0-2,4,6-7");
  assert.equal(formatCpuSet(parseCpuSet("")), "");
  for (const value of ["1-0", "0,,2", "-1", "1-2-3", "a", "1048576"]) {
    assert.throws(() => parseCpuSet(value), Error, value);
  }
});

test("CPU allocation preserves physical cores and rejects incomplete SMT capacity", () => {
  const machine = topology();
  const all = new Set(machine.cpus.keys());
  assert.equal(machine.cpusPerCore, 2);
  assert.deepEqual([...machine.take(all, 0, defaults)], []);
  assert.deepEqual([...machine.take(all, 2, { ...defaults, fullPhysicalCpusOnly: true })], [0, 4]);
  assert.throws(() => machine.take(all, 1, { ...defaults, fullPhysicalCpusOnly: true }), /SMT Alignment/);
  assert.throws(() => machine.take(new Set([0, 1, 2]), 2, { ...defaults, fullPhysicalCpusOnly: true }), /SMT Alignment/);
  assert.throws(() => machine.take(all, 9, defaults), /Not enough CPUs/);
  assert.throws(() => machine.take(all, -1, defaults), /Invalid CPU request/);
  assert.throws(() => machine.take(all, 1.5, defaults), /Invalid CPU request/);
});

test("CPU allocation respects NUMA, cache and core distribution policies", () => {
  for (const machine of [topology(), topology(true)]) {
    const all = new Set(machine.cpus.keys());
    for (const options of [
      { ...defaults, distributeAcrossNuma: true },
      { ...defaults, distributeAcrossNuma: true, alignBySocket: true },
      { ...defaults, distributeAcrossNuma: true, fullPhysicalCpusOnly: true },
      { ...defaults, distributeAcrossCores: true },
      { ...defaults, preferUncoreCache: true },
    ]) {
      const selected = machine.take(all, 6, options);
      assert.equal(selected.size, 6);
      assert.ok([...selected].every((id) => all.has(id)));
      if (options.distributeAcrossNuma) {
        const byNuma = new Map<number, number>();
        for (const id of selected) {
          const numa = machine.cpus.get(id)?.numa as number;
          byNuma.set(numa, (byNuma.get(numa) ?? 0) + 1);
        }
        assert.deepEqual([...byNuma.values()].sort(), options.fullPhysicalCpusOnly ? [2, 4] : [3, 3]);
      }
    }
    const selected = machine.take(new Set([0, 1, 2, 3, 4, 5, 6, 99]), 3, { ...defaults, preferUncoreCache: true });
    assert.equal(selected.size, 3);
    assert.ok(!selected.has(99));
  }
});

test("CPU topology discovery reads sysfs topology, NUMA nodes and shared caches", async (context) => {
  const directory = await fs.mkdtemp(join(tmpdir(), "cpu-topology-"));
  const base = "/sys/devices/system";
  const write = async (path: string, value: string) => {
    const full = join(directory, path);
    await fs.mkdir(join(full, ".."), { recursive: true });
    await fs.writeFile(full, value);
  };
  try {
    await write("cpu/online", "0-3\n");
    await write("node/node0/cpulist", "0,2");
    await write("node/node1/cpulist", "1,3");
    for (let id = 0; id < 4; id++) {
      await write(`cpu/cpu${id}/topology/physical_package_id`, String(id % 2));
      await write(`cpu/cpu${id}/topology/core_id`, "0");
      await write(`cpu/cpu${id}/topology/thread_siblings_list`, `${id % 2},${id % 2 + 2}`);
      await write(`cpu/cpu${id}/cache/index3/level`, "3");
      await write(`cpu/cpu${id}/cache/index3/type`, "Unified");
      await write(`cpu/cpu${id}/cache/index3/shared_cpu_list`, `${id % 2},${id % 2 + 2}`);
    }
    const readFile = fs.readFile.bind(fs), readdir = fs.readdir.bind(fs);
    const local = (path: string) => path.startsWith(base) ? join(directory, path.slice(base.length)) : path;
    context.mock.method(fs, "readFile", (path: string, encoding: BufferEncoding) => readFile(local(path), encoding));
    context.mock.method(fs, "readdir", (path: string) => readdir(local(path)));
    syncBuiltinESMExports();
    const machine = await CpuTopology.discover();
    assert.equal(machine.cpusPerCore, 2);
    assert.deepEqual(machine.cpus.get(3), { id: 3, socket: 1, numa: 1, core: "1,3", cache: "1,3" });
    await fs.writeFile(join(directory, "cpu/online"), "");
    await assert.rejects(CpuTopology.discover(), /no online CPUs/);
    await fs.writeFile(join(directory, "cpu/online"), "4");
    await assert.rejects(CpuTopology.discover(), /Physical topology is unavailable/);
  } finally {
    context.mock.restoreAll();
    syncBuiltinESMExports();
    await fs.rm(directory, { recursive: true, force: true });
  }
});

test("CPU topology discovery falls back when NUMA, sibling and cache files are absent", async (context) => {
  const missing = () => Object.assign(new Error("missing"), { code: "ENOENT" });
  context.mock.method(fs, "readFile", async (path: string, encoding: BufferEncoding) => {
    assert.equal(encoding, "utf8");
    if (path.endsWith("/cpu/online")) return "0";
    if (path.endsWith("/physical_package_id") || path.endsWith("/core_id")) return "2";
    throw missing();
  });
  context.mock.method(fs, "readdir", async (path: string) => {
    if (path.endsWith("/node") || path.endsWith("/cache")) throw missing();
    return [];
  });
  syncBuiltinESMExports();
  try {
    const machine = await CpuTopology.discover();
    assert.deepEqual(machine.cpus.get(0), { id: 0, socket: 2, numa: 0, core: "2/2", cache: "socket/2" });
  } finally {
    context.mock.restoreAll();
    syncBuiltinESMExports();
  }
});

test("CPU topology discovery propagates unexpected sysfs listing and file errors", async (context) => {
  const failure = () => Object.assign(new Error("permission denied"), { code: "EACCES" });
  let listingFailure: "nodes" | "cache" = "nodes";
  context.mock.method(fs, "readFile", async (path: string, encoding: BufferEncoding) => {
    assert.equal(encoding, "utf8");
    if (path.endsWith("/cpu/online")) return "0";
    if (path.endsWith("/physical_package_id") || path.endsWith("/core_id")) return "0";
    if (path.endsWith("/thread_siblings_list")) return "0";
    throw failure();
  });
  context.mock.method(fs, "readdir", async (path: string) => {
    if (listingFailure === "nodes" && path.endsWith("/node")) throw failure();
    if (listingFailure === "cache" && path.endsWith("/cache")) throw failure();
    return [];
  });
  syncBuiltinESMExports();
  try {
    await assert.rejects(CpuTopology.discover(), /permission denied/);
    listingFailure = "cache";
    await assert.rejects(CpuTopology.discover(), /permission denied/);
    listingFailure = "nodes";
    await assert.rejects(CpuTopology.discover(), /permission denied/);
  } finally {
    context.mock.restoreAll();
    syncBuiltinESMExports();
  }
});
