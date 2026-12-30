import assert from "node:assert/strict";
import { mkdir, mkdtemp, readFile, readdir, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { expandedPodCgroupResources, LinuxPodCgroups } from "../../../src/node/linux-pod-cgroups.js";

test("cgroup v2 applies Pod resources, memory protection and host reservations", async () => {
  const mount = await mkdtemp(join(tmpdir(), "kubernetes-cgroups-"));
  const groups = ["", "kubepods", "kubepods/burstable", "kubepods/besteffort", "kubepods/podguaranteed", "kubepods/burstable/podburst"];
  const read = async (path: string): Promise<string> => (await readFile(join(mount, path), "utf8")).trim();
  try {
    for (const group of groups) {
      const path = join(mount, group);
      await mkdir(path, { recursive: true });
      await writeFile(join(path, "cgroup.controllers"), "cpu memory pids cpuset hugetlb");
      await writeFile(join(path, "cgroup.subtree_control"), "cpu memory");
    }
    const manager = Reflect.construct(LinuxPodCgroups, ["cgroupfs", { unified: mount, legacy: new Map() }, {
      cpuMilli: 4000n, memoryBytes: 1000n, podPidsLimit: 64,
    }]) as LinuxPodCgroups;
    await manager.configureMemoryQoS(true);
    await manager.ensurePod("guaranteed", "Guaranteed", { cpuRequestMilli: 1000n, cpuLimitMilli: 1000n,
      memoryLimitBytes: 200n, memoryMinBytes: 10n, hugePages: new Map([[2_097_152n, 4_194_304n]]) });
    assert.equal(await read("cgroup.subtree_control"), "+pids +cpuset +hugetlb");
    await manager.ensurePod("burst", "Burstable", { cpuRequestMilli: 500n, memoryLowBytes: 20n,
      memoryHighBytes: 100n, hugePages: new Map() });
    assert.equal(await read("kubepods/podguaranteed/cpu.max"), "100000 100000");
    assert.equal(await read("kubepods/podguaranteed/hugetlb.2MB.max"), "4194304");
    assert.equal(await read("kubepods/podguaranteed/pids.max"), "64");
    assert.equal(await read("kubepods/burstable/podburst/memory.high"), "100");
    assert.equal(await read("kubepods/memory.min"), "30");
    assert.equal(await read("kubepods/memory.low"), "20");
    assert.equal(await read("kubepods/burstable/memory.low"), "20");

    await writeFile(join(mount, "kubepods/memory.current"), "500");
    await writeFile(join(mount, "kubepods/memory.stat"), "inactive_file 100\nanon 250\npgfault 12\npgmajfault 2\n");
    await writeFile(join(mount, "kubepods/cpu.stat"), "usage_usec 100\n");
    const stats = await manager.podStats();
    assert.equal(stats?.memory.workingSetBytes, 400n);
    assert.equal(stats?.memory.availableBytes, 600n);
    assert.equal(stats?.cpu?.usageCoreNanoSeconds, 100_000n);
    await writeFile(join(mount, "kubepods/podguaranteed/memory.current"), "123");
    assert.equal(await manager.podMemoryUsage("guaranteed", "Guaranteed"), 123n);

    const host = join(mount, "system");
    await mkdir(host);
    await manager.applyHostReservations([{ cgroup: "/system", resources: { cpu: "500m", memory: "100", pid: "12" }, compressible: false }],
      new AbortController().signal);
    assert.equal(await read("system/memory.max"), "100");
    assert.equal(await read("system/pids.max"), "12");
    await assert.rejects(manager.applyHostReservations([{ cgroup: "../system", resources: {}, compressible: false }],
      new AbortController().signal), /Invalid reserved cgroup/);

    for (const file of await readdir(join(mount, "kubepods/burstable/podburst"))) {
      await rm(join(mount, "kubepods/burstable/podburst", file));
    }
    await manager.removePod("burst");
    assert.equal(await read("kubepods/memory.min"), "10");
    assert.equal(await read("kubepods/burstable/memory.low"), "0");
  } finally { await rm(mount, { recursive: true, force: true }); }
});

test("expanding cgroup resources preserves existing limits and huge pages", () => {
  const result = expandedPodCgroupResources({ cpuRequestMilli: 500n, cpuLimitMilli: 1000n, memoryLimitBytes: 100n,
    memoryMinBytes: 10n, hugePages: new Map([[2_097_152n, 4n]]) }, {
    cpuRequestMilli: 250n, cpuLimitMilli: 2000n, memoryLimitBytes: 80n, memoryMinBytes: 20n,
    hugePages: new Map([[2_097_152n, 2n], [1_073_741_824n, 8n]]),
  });
  assert.equal(result.cpuRequestMilli, 500n);
  assert.equal(result.cpuLimitMilli, 2000n);
  assert.equal(result.memoryLimitBytes, 100n);
  assert.equal(result.memoryMinBytes, 20n);
  assert.deepEqual([...result.hugePages], [[2_097_152n, 4n], [1_073_741_824n, 8n]]);
});
