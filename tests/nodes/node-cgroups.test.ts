import assert from "node:assert/strict";
import { status } from "@grpc/grpc-js";
import test from "node:test";
import { parseCgroupDriver, podCgroupParent, resolveCgroupDriver } from "../../src/node/node-cgroups.js";
import type { CriV1Client } from "../../src/runtime/cri-client.js";

test("CRI cgroup driver lookup uses the configured fallback when unsupported", async () => {
  const unimplemented = Object.assign(new Error("runtime config is unsupported"), { code: status.UNIMPLEMENTED });
  const cri = { async runtimeConfig() { throw unimplemented; } } as unknown as CriV1Client;
  assert.equal(await resolveCgroupDriver(cri, "cgroupfs", new AbortController().signal), "cgroupfs");
  assert.equal(parseCgroupDriver("systemd", "runtime"), "systemd");
  assert.equal(parseCgroupDriver("", "runtime"), undefined);
  assert.throws(() => parseCgroupDriver("unknown", "runtime"), /must be systemd or cgroupfs/);
});

test("CRI cgroup driver lookup handles absent Linux settings and cgroup parent variants", async () => {
  for (const linux of [undefined, null]) {
    const cri = { async runtimeConfig() { return { linux }; } } as unknown as CriV1Client;
    assert.equal(await resolveCgroupDriver(cri, "systemd", new AbortController().signal), "systemd");
  }
  const cgroupfs = { async runtimeConfig() { return { linux: { cgroup_driver: "CGROUPFS" } }; } } as unknown as CriV1Client;
  assert.equal(await resolveCgroupDriver(cgroupfs, "systemd", new AbortController().signal), "cgroupfs");
  const unknownSignal = new AbortController();
  const unknown = { async runtimeConfig() {
    unknownSignal.abort();
    return { linux: { cgroup_driver: "UNKNOWN" } };
  } } as unknown as CriV1Client;
  await assert.rejects(resolveCgroupDriver(unknown, "systemd", unknownSignal.signal), /unknown cgroup driver UNKNOWN/);

  assert.equal(podCgroupParent("cgroupfs", "Guaranteed", "pod-1"), "/kubepods/podpod-1");
  assert.equal(podCgroupParent("cgroupfs", "BestEffort", "pod-1"), "/kubepods/besteffort/podpod-1");
  assert.equal(podCgroupParent("systemd", "Guaranteed", "pod-1"), "/kubepods.slice/kubepods-podpod_1.slice");
  assert.equal(podCgroupParent("systemd", "Burstable", "pod-1"),
    "/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-podpod_1.slice");
  assert.throws(() => podCgroupParent("systemd", "Guaranteed", "bad_uid"), /Pod UID is invalid/);
});

test("CRI cgroup driver lookup retries a temporary runtime config failure", async () => {
  let calls = 0;
  const cri = { async runtimeConfig() {
    calls += 1;
    if (calls === 1) throw new Error("runtime config unavailable");
    return { linux: { cgroup_driver: "SYSTEMD" } };
  } } as unknown as CriV1Client;

  assert.equal(await resolveCgroupDriver(cri, "cgroupfs", new AbortController().signal), "systemd");
  assert.equal(calls, 2);
});

test("CRI cgroup driver lookup stops retrying after cancellation", async () => {
  const controller = new AbortController();
  const cri = { async runtimeConfig() {
    controller.abort();
    throw new Error("runtime config interrupted");
  } } as unknown as CriV1Client;

  await assert.rejects(resolveCgroupDriver(cri, "cgroupfs", controller.signal), /runtime config interrupted/);
});
