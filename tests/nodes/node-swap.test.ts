import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { release, tmpdir } from "node:os";
import test from "node:test";
import type { KubernetesObject } from "../../src/api/types.js";
import { NodeSwap } from "../../src/node/node-swap.js";

const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "web" }, spec: {} };
const container = { resources: { requests: { memory: "256Mi" }, limits: { memory: "512Mi" } } };
const resources = { memory_limit_in_bytes: "536870912", unified: { "memory.high": "123" } };

function swap(behavior: "NoSwap" | "LimitedSwap", version: 1 | 2, available = true,
  memoryBytes = 1_073_741_824n, swapBytes = 536_870_912n): NodeSwap {
  return Object.assign(Object.create(NodeSwap.prototype) as object, {
    behavior, controller: { version, available }, memoryBytes, swapBytes,
  }) as unknown as NodeSwap;
}

test("node swap settings respect cgroup version, QoS and critical Pods", () => {
  assert.equal(swap("NoSwap", 2, false).containerResources(pod, container, "Burstable", resources), resources);
  assert.deepEqual(swap("NoSwap", 1).containerResources(pod, container, "Burstable", resources), {
    ...resources, memory_swap_limit_in_bytes: "536870912",
  });
  assert.equal(swap("NoSwap", 2).containerResources(pod, container, "Burstable", resources).unified?.["memory.swap.max"], "0");
  const limited = swap("LimitedSwap", 2);
  assert.deepEqual(limited.containerResources(pod, container, "Burstable", resources).unified, {
    "memory.high": "123", "memory.swap.max": "134217728",
  });
  for (const qos of ["BestEffort", "Guaranteed"] as const) {
    assert.equal(limited.containerResources(pod, container, qos, resources).unified?.["memory.swap.max"], "0");
  }
  for (const critical of [
    { ...pod, metadata: { ...pod.metadata, annotations: { "kubernetes.io/config.source": "file" } } },
    { ...pod, spec: { priority: 2_000_000_000 } },
  ]) assert.equal(limited.containerResources(critical, container, "Burstable", resources).unified?.["memory.swap.max"], "0");
  assert.equal(limited.containerResources(pod, { resources: { requests: { memory: "256Mi" }, limits: { memory: "256Mi" } } },
    "Burstable", resources).unified?.["memory.swap.max"], "0");
  assert.equal(limited.containerResources({ ...pod, metadata: { ...pod.metadata,
    annotations: { "kubernetes.io/config.mirror": "mirror-hash" } } }, container, "Burstable", resources)
    .unified?.["memory.swap.max"], "0");
  assert.equal(limited.containerResources({ ...pod, metadata: { ...pod.metadata,
    annotations: { "kubernetes.io/config.source": "apiserver" } } }, container, "Burstable", resources)
    .unified?.["memory.swap.max"], "134217728");
  assert.equal(swap("NoSwap", 1).containerResources(pod, container, "Burstable", {}).memory_swap_limit_in_bytes, "0");
  assert.equal(limited.containerResources(pod, {}, "Burstable", {}).unified?.["memory.swap.max"], "0");
  assert.equal(limited.containerResources(pod, { resources: { requests: { memory: "invalid" }, limits: { memory: "512Mi" } } },
    "Burstable", {}).unified?.["memory.swap.max"], "0");
  assert.equal(limited.containerResources(pod, { resources: { requests: { memory: "256Mi" }, limits: { memory: "invalid" } } },
    "Burstable", {}).unified?.["memory.swap.max"], "134217728");
  assert.equal(limited.containerResources(pod, { resources: { requests: { memory: "2Gi" }, limits: { memory: "4Gi" } } },
    "Burstable", {}).unified?.["memory.swap.max"], "0");
  assert.equal(swap("LimitedSwap", 2, true, 0n, 536_870_912n).containerResources(pod, container, "Burstable", {})
    .unified?.["memory.swap.max"], "0");
});

test("node swap discovers the host configuration without changing it", async (context) => {
  if (process.platform !== "linux") return;
  const version = /^(\d+)\.(\d+)/.exec(release());
  if (version === null || Number(version[1]) < 6 || (Number(version[1]) === 6 && Number(version[2]) < 4)) {
    context.skip("host kernel requires a mounted tmpfs probe");
    return;
  }
  let swaps: string;
  try { swaps = await readFile("/proc/swaps", "utf8"); }
  catch { context.skip("procfs is unavailable"); return; }
  const memory = { capacityBytes: 1_073_741_824n, usageBytes: 0n, workingSetBytes: 0n, availableBytes: 1_073_741_824n };
  const active = swaps.trim().split("\n").length > 1;
  if (active) await assert.rejects(NodeSwap.create({}, memory, tmpdir()), /swap is active/);
  const configuration = await NodeSwap.create({ failSwapOn: false }, memory, tmpdir());
  assert.equal(configuration.warnAboutVolumes, active && !configuration.tmpfsNoSwap);
});
