import assert from "node:assert/strict";
import { status } from "@grpc/grpc-js";
import test from "node:test";
import { parseCgroupDriver, resolveCgroupDriver } from "../src/node/node-cgroups.js";
import type { CriV1Client } from "../src/runtime/cri-client.js";

test("CRI cgroup driver lookup uses the configured fallback when unsupported", async () => {
  const unimplemented = Object.assign(new Error("runtime config is unsupported"), { code: status.UNIMPLEMENTED });
  const cri = { async runtimeConfig() { throw unimplemented; } } as unknown as CriV1Client;
  assert.equal(await resolveCgroupDriver(cri, "cgroupfs", new AbortController().signal), "cgroupfs");
  assert.equal(parseCgroupDriver("systemd", "runtime"), "systemd");
  assert.equal(parseCgroupDriver("", "runtime"), undefined);
  assert.throws(() => parseCgroupDriver("unknown", "runtime"), /must be systemd or cgroupfs/);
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
