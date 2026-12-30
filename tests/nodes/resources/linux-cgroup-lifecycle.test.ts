import assert from "node:assert/strict";
import fs from "node:fs/promises";
import { mkdir, mkdtemp, readFile, rm, symlink, writeFile } from "node:fs/promises";
import { syncBuiltinESMExports } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { expandedPodCgroupResources, LinuxPodCgroups } from "../../../src/node/linux-pod-cgroups.js";

const node = { cpuMilli: 4000n, memoryBytes: 1000n, podPidsLimit: 32 };
const resources = { cpuRequestMilli: 500n, cpuLimitMilli: 1n, memoryLimitBytes: 300n, hugePages: new Map<bigint, bigint>() };
const construct = (driver: "systemd" | "cgroupfs", mounts: { unified?: string; legacy: Map<string, string> }) =>
  Reflect.construct(LinuxPodCgroups, [driver, mounts, node]) as LinuxPodCgroups;

test("cgroup discovery handles escaped mounts and hybrid controller layouts", async (context) => {
  const root = await mkdtemp(join(tmpdir(), "kts-cgroup-discovery-"));
  const unified = join(root, "unified mount"), cpu = join(root, "cpu"), memory = join(root, "memory");
  const escaped = (path: string) => path.replaceAll(" ", "\\040");
  let mountInfo = `1 0 0:1 / ${escaped(unified)} rw - cgroup2 cgroup rw\n`;
  const originalRead = fs.readFile;
  context.mock.method(fs, "readFile", (path: string, encoding: BufferEncoding) => path === "/proc/self/mountinfo"
    ? Promise.resolve(mountInfo) : originalRead(path, encoding));
  syncBuiltinESMExports();
  try {
    for (const group of ["", "kubepods", "kubepods/burstable", "kubepods/besteffort"]) {
      await mkdir(join(unified, group), { recursive: true });
      await writeFile(join(unified, group, "cgroup.controllers"), "cpu memory pids");
      await writeFile(join(unified, group, "cgroup.subtree_control"), "");
    }
    const signal = new AbortController().signal;
    const v2 = await LinuxPodCgroups.create("cgroupfs", node, signal);
    assert.equal(v2.unified, true);
    assert.equal(await originalRead(join(unified, "kubepods/cpu.max"), "utf8"), "max 100000");
    await writeFile(join(unified, "cgroup.controllers"), "pids");
    mountInfo += `2 0 0:2 / ${cpu} rw - cgroup cgroup rw,cpu,cpuacct\n` +
      `3 0 0:3 / ${memory} rw - cgroup cgroup rw,memory\n`;
    const hybrid = await LinuxPodCgroups.create("cgroupfs", node, signal);
    assert.equal(hybrid.unified, false);
    assert.equal(await originalRead(join(cpu, "kubepods/cpu.shares"), "utf8"), "4096");
    assert.equal(await originalRead(join(memory, "kubepods/memory.limit_in_bytes"), "utf8"), "1000");
    mountInfo = "";
    await assert.rejects(LinuxPodCgroups.create("cgroupfs", node, signal), /CPU and memory cgroup mounts/);
  } finally {
    context.mock.restoreAll();
    syncBuiltinESMExports();
    await rm(root, { recursive: true, force: true });
  }
});

test("legacy cgroups apply controller limits and report memory and CPU samples", async (context) => {
  const root = await mkdtemp(join(tmpdir(), "kts-legacy-cgroups-"));
  const controllers = ["cpu", "cpuacct", "memory", "pids", "hugetlb", "cpuset"];
  const mounts = new Map(controllers.map((controller) => [controller, join(root, controller)]));
  const group = "kubepods/burstable/podexample";
  const cpuset = mounts.get("cpuset")!;
  const write = async (path: string, value: string) => writeFile(path, value);
  const read = async (path: string) => (await readFile(path, "utf8")).trim();
  try {
    for (const mount of mounts.values()) await mkdir(join(mount, group), { recursive: true });
    for (const path of ["", "kubepods", "kubepods/burstable", group]) {
      await write(join(cpuset, path, "cpuset.mems"), path === "" ? "0" : "");
      await write(join(cpuset, path, "cpuset.cpus"), path === "" ? "0-3" : "");
    }
    const manager = construct("cgroupfs", { legacy: mounts });
    await manager.configureMemoryQoS(true);
    await manager.ensurePod("example", "Burstable", { ...resources, hugePages: new Map([[2_097_152n, 10n]]) });
    assert.equal(await read(join(mounts.get("cpu")!, group, "cpu.cfs_quota_us")), "1000");
    assert.equal(await read(join(mounts.get("memory")!, group, "memory.limit_in_bytes")), "300");
    assert.equal(await read(join(mounts.get("pids")!, group, "pids.max")), "32");
    assert.equal(await read(join(mounts.get("hugetlb")!, group, "hugetlb.2MB.limit_in_bytes")), "10");
    assert.equal(await read(join(cpuset, group, "cpuset.cpus")), "0-3");
    await write(join(mounts.get("memory")!, "kubepods/memory.usage_in_bytes"), "500");
    await write(join(mounts.get("memory")!, "kubepods/memory.stat"), "total_inactive_file 100\ntotal_rss 200\ntotal_pgfault 4\ntotal_pgmajfault 1\n");
    await write(join(mounts.get("cpuacct")!, "kubepods/cpuacct.usage"), "10000");
    await write(join(mounts.get("memory")!, group, "memory.usage_in_bytes"), "42");
    let now = 1000;
    context.mock.method(Date, "now", () => now);
    const first = await manager.podStats();
    assert.equal(first?.memory.workingSetBytes, 400n);
    assert.equal(first?.memory.rssBytes, 200n);
    assert.equal(first?.cpu?.usageCoreNanoSeconds, 10_000n);
    assert.equal(first?.cpu?.usageNanoCores, undefined);
    now += 10;
    await write(join(mounts.get("cpuacct")!, "kubepods/cpuacct.usage"), "20000");
    assert.equal((await manager.podStats())?.cpu?.usageNanoCores, 1_000_000n);
    assert.equal(await manager.podMemoryUsage("example", "Burstable"), 42n);
    await write(join(mounts.get("memory")!, group, "memory.usage_in_bytes"), "invalid");
    assert.equal(await manager.podMemoryUsage("example", "Burstable"), undefined);
    await write(join(mounts.get("memory")!, "kubepods/memory.usage_in_bytes"), "invalid");
    assert.equal(await manager.podStats(), undefined);
    await manager.applyHostReservations([{ cgroup: "/kubepods", resources: { cpu: "500m", memory: "100", pid: "8" }, compressible: false }],
      new AbortController().signal);
    assert.equal(await read(join(mounts.get("cpu")!, "kubepods/cpu.shares")), "512");
    assert.equal(await read(join(mounts.get("memory")!, "kubepods/memory.limit_in_bytes")), "100");
    assert.equal(await read(join(mounts.get("pids")!, "kubepods/pids.max")), "8");
    const noPids = construct("cgroupfs", { legacy: new Map([["memory", mounts.get("memory")!]]) });
    await assert.rejects(noPids.applyHostReservations([{ cgroup: "/kubepods", resources: { pid: "1" }, compressible: false }],
      new AbortController().signal), /pids controller is unavailable/);
  } finally { await rm(root, { recursive: true, force: true }); }
});

test("unified cgroups recover after missing controllers and validate reserved paths", async () => {
  const root = await mkdtemp(join(tmpdir(), "kts-unified-cgroups-"));
  const manager = construct("cgroupfs", { unified: root, legacy: new Map() });
  const signal = new AbortController().signal;
  try {
    await writeFile(join(root, "cgroup.controllers"), "memory");
    await writeFile(join(root, "cgroup.subtree_control"), "");
    await assert.rejects(manager.ensurePod("example", "Guaranteed", resources), /CPU and memory controllers/);
    await writeFile(join(root, "cgroup.controllers"), "cpu memory pids");
    for (const path of ["kubepods", "kubepods/burstable", "kubepods/podexample"]) {
      await mkdir(join(root, path), { recursive: true });
      await writeFile(join(root, path, "cgroup.controllers"), "cpu memory pids");
      await writeFile(join(root, path, "cgroup.subtree_control"), "");
    }
    await manager.ensurePod("example", "Guaranteed", resources);
    await manager.ensurePod("example", "Guaranteed", resources);
    assert.equal(await readFile(join(root, "kubepods/podexample/cpu.max"), "utf8"), "1000 100000");
    await assert.rejects(manager.ensurePod("huge", "Guaranteed", { ...resources, hugePages: new Map([[2_097_152n, 1n]]) }), /Huge page controller/);
    await assert.rejects(manager.applyHostReservations([{ cgroup: "/../bad", resources: {}, compressible: false }], signal), /Invalid reserved cgroup/);
    await symlink(join(root, "kubepods"), join(root, "alias"));
    await assert.rejects(manager.applyHostReservations([{ cgroup: "/alias", resources: {}, compressible: false }], signal), /Invalid reserved cgroup/);
    const systemd = construct("systemd", { unified: root, legacy: new Map() });
    await assert.rejects(systemd.applyHostReservations([{ cgroup: "/a--b.slice", resources: {}, compressible: false }], signal), /Invalid reserved slice/);
    await assert.rejects(systemd.applyHostReservations([{ cgroup: "/wrong/a-b.slice", resources: {}, compressible: false }], signal), /Invalid reserved slice path/);
  } finally { await rm(root, { recursive: true, force: true }); }
});

test("systemd cgroups update existing units and release Pod protection", async () => {
  const root = await mkdtemp(join(tmpdir(), "kts-systemd-cgroups-"));
  const bin = join(root, "bin"), log = join(root, "commands"), mount = join(root, "mount");
  const oldPath = process.env.PATH, oldLog = process.env.KTS_CGROUP_LOG;
  const signal = new AbortController().signal;
  try {
    await mkdir(bin);
    await mkdir(join(mount, "system.slice"), { recursive: true });
    await writeFile(join(bin, "busctl"), `#!/bin/sh
printf '%s\\n' "busctl $*" >> "$KTS_CGROUP_LOG"
if [ "$6" = StartTransientUnit ]; then printf 'Unit already exists' >&2; exit 1; fi
`, { mode: 0o755 });
    await writeFile(join(bin, "systemctl"), `#!/bin/sh
printf '%s\\n' "systemctl $*" >> "$KTS_CGROUP_LOG"
if [ "$1" = show ]; then printf '/system.slice\\n'; fi
`, { mode: 0o755 });
    process.env.PATH = bin;
    process.env.KTS_CGROUP_LOG = log;
    const manager = construct("systemd", { unified: mount, legacy: new Map() });
    await manager.configureMemoryQoS(true, signal);
    await manager.ensurePod("example", "Burstable", { ...resources, memoryLowBytes: 20n }, signal);
    await manager.applyHostReservations([{ cgroup: "/system.slice", resources: { cpu: "500m", memory: "100", pid: "8" }, compressible: false }], signal);
    await manager.removePod("example", signal);
    const commands = await readFile(log, "utf8");
    assert.match(commands, /StartTransientUnit/);
    assert.match(commands, /SetUnitProperties/);
    assert.match(commands, /systemctl start kubepods-burstable-podexample.slice/);
    assert.match(commands, /systemctl stop kubepods-burstable-podexample.slice/);
    assert.match(commands, /MemoryLow=20/);
    assert.match(commands, /TasksMax t 8/);
  } finally {
    if (oldPath === undefined) delete process.env.PATH; else process.env.PATH = oldPath;
    if (oldLog === undefined) delete process.env.KTS_CGROUP_LOG; else process.env.KTS_CGROUP_LOG = oldLog;
    await rm(root, { recursive: true, force: true });
  }
});

test("expanding resources retains unlimited values and never shrinks protection", () => {
  const result = expandedPodCgroupResources({ cpuRequestMilli: 1000n, memoryMinBytes: 50n, memoryLowBytes: 30n,
    hugePages: new Map([[1024n, 8n]]) }, { cpuRequestMilli: 500n, cpuLimitMilli: 1000n, memoryLimitBytes: 100n,
    memoryMinBytes: 10n, memoryLowBytes: 20n, memoryHighBytes: 80n, hugePages: new Map([[1024n, 4n]]) });
  assert.equal(result.cpuLimitMilli, undefined);
  assert.equal(result.memoryLimitBytes, undefined);
  assert.equal(result.memoryHighBytes, undefined);
  assert.equal(result.memoryMinBytes, 50n);
  assert.equal(result.memoryLowBytes, 30n);
  assert.equal(result.hugePages.get(1024n), 8n);
});
