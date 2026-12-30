import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { access, readFile } from "node:fs/promises";
import { join } from "node:path";
import test from "node:test";
import { promisify } from "node:util";
import { LinuxPodCgroups } from "../../../src/node/linux-pod-cgroups.js";
import { podCgroupParent } from "../../../src/node/node-cgroups.js";

const execute = promisify(execFile);

test("systemd applies and releases tiered Pod memory protection", {
  skip: process.env.KUBERNETES_TEST_SYSTEMD_CGROUPS !== "disposable-vm", timeout: 120_000,
}, async () => {
  assert.equal(process.getuid?.(), 0, "Run in a disposable Linux VM as root");
  await execute("systemd-detect-virt", ["--vm", "--quiet"]);
  const units = await execute("systemctl", ["list-units", "--all", "--plain", "--no-legend", "kubepods*"]);
  assert.equal(units.stdout.trim(), "", "The VM must have no existing Kubernetes slices");
  await assert.rejects(access("/sys/fs/cgroup/kubepods.slice"), { code: "ENOENT" });

  const signal = new AbortController().signal;
  const read = async (group: string, file: string) => (await readFile(join("/sys/fs/cgroup", group, file), "utf8")).trim();
  const root = "/kubepods.slice";
  const burstable = "/kubepods.slice/kubepods-burstable.slice";
  try {
    const groups = await LinuxPodCgroups.create("systemd", {
      cpuMilli: 1000n, memoryBytes: 536_870_912n, podPidsLimit: 128,
    }, signal);
    await groups.configureMemoryQoS(true, signal);
    await groups.ensurePod("memory-guaranteed", "Guaranteed", {
      cpuRequestMilli: 100n, memoryMinBytes: 33_554_432n, hugePages: new Map(),
    }, signal);
    await groups.ensurePod("memory-burstable", "Burstable", {
      cpuRequestMilli: 100n, memoryLowBytes: 67_108_864n, memoryHighBytes: 100_663_296n, hugePages: new Map(),
    }, signal);
    assert.equal(await read(root, "memory.min"), "100663296");
    assert.equal(await read(root, "memory.low"), "67108864");
    assert.equal(await read(burstable, "memory.low"), "67108864");
    const pod = podCgroupParent("systemd", "Burstable", "memory-burstable");
    assert.equal(await read(pod, "memory.low"), "67108864");
    assert.equal(await read(pod, "memory.high"), "100663296");
    await groups.removePod("memory-burstable", signal);
    await groups.removePod("memory-guaranteed", signal);
    assert.equal(await read(root, "memory.min"), "0");
    assert.equal(await read(root, "memory.low"), "0");
  } finally {
    for (const unit of ["kubepods-burstable.slice", "kubepods-besteffort.slice", "kubepods.slice"]) {
      await execute("systemctl", ["stop", unit]).catch(() => {});
    }
  }
});
