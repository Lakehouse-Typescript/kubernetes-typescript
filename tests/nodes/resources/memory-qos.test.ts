import assert from "node:assert/strict";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { resolveFeatureGates } from "../../../src/config/feature-gates.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { LinuxPodCgroups } from "../../../src/node/linux-pod-cgroups.js";
import { containerMemoryQoS, memoryHigh, podMemoryQoS, systemPageSize, type MemoryQoSContext } from "../../../src/node/memory-qos.js";
import { parseNodeKubeletConfiguration } from "../../../src/node/node-allocatable.js";

const context: MemoryQoSContext = {
  enabled: true, unified: true, podLevelResources: true, reservationPolicy: "TieredReservation",
  throttlingFactor: 0.9, allocatableBytes: 1_073_741_824n, pageSize: 4096n,
};

function pod(): KubernetesObject {
  return {
    apiVersion: "v1", kind: "Pod", metadata: { name: "p", uid: "p" },
    spec: { resources: { requests: { memory: "128Mi" }, limits: { memory: "256Mi" } },
      containers: [{ name: "app", resources: { requests: { memory: "128Mi" }, limits: { memory: "256Mi" } } }] },
  };
}

test("MemoryQoS defaults and node settings follow the selected version", () => {
  assert.ok(systemPageSize() > 0n);
  assert.equal(resolveFeatureGates({}, "1.36").MemoryQoS, false);
  assert.equal(resolveFeatureGates({}, "1.37").MemoryQoS, true);
  const config = (fields: string) => `apiVersion: kubelet.config.k8s.io/v1beta1\nkind: KubeletConfiguration\n${fields}`;
  const parsed = parseNodeKubeletConfiguration(config("memoryThrottlingFactor: 0.9\nmemoryReservationPolicy: TieredReservation"));
  assert.equal(parsed.memoryThrottlingFactor, 0.9);
  assert.equal(parsed.memoryReservationPolicy, "TieredReservation");
  assert.throws(() => parseNodeKubeletConfiguration(config("memoryThrottlingFactor: 0")), /memoryThrottlingFactor/);
  assert.throws(() => parseNodeKubeletConfiguration(config("memoryReservationPolicy: Other")), /memoryReservationPolicy/);
});

test("memory throttling and reservations follow the Pod and container limits", () => {
  const p = pod(), container = (p.spec?.containers as Array<Record<string, unknown>>)[0]!;
  const high = memoryHigh(134_217_728n, 268_435_456n, 0.9, 4096n);
  assert.equal(high, 255_012_864n);
  assert.equal(memoryHigh(4096n, 4096n, 0.9, 4096n), undefined);
  assert.deepEqual(containerMemoryQoS(p, container, "Burstable", context), {
    "memory.low": "134217728", "memory.high": String(high),
  });
  assert.deepEqual(podMemoryQoS(p, "Guaranteed", context), { memoryMinBytes: 134_217_728n, memoryHighBytes: high });
  assert.deepEqual(containerMemoryQoS(p, container, "Burstable", { ...context, enabled: false }), {
    "memory.min": "0", "memory.low": "0", "memory.high": "max",
  });
  assert.deepEqual(containerMemoryQoS(p, { resources: {} }, "Burstable", context), {
    "memory.min": "0", "memory.low": "0",
  });
  assert.deepEqual(containerMemoryQoS(p, container, "Burstable", { ...context, unified: false }), {});
});

test("memory throttling handles unlimited containers, Pod limits and page alignment", () => {
  const p = pod(), unlimited = { resources: { requests: { memory: "128Mi" } } };
  assert.deepEqual(containerMemoryQoS(p, unlimited, "Burstable", context), { "memory.low": "134217728" });
  const noPodLimit = { ...p, spec: { ...p.spec, resources: { requests: { cpu: "1" } } } };
  assert.equal(containerMemoryQoS(noPodLimit, unlimited, "Burstable", context)["memory.high"],
    String(memoryHigh(134_217_728n, context.allocatableBytes, 0.9, 4096n)));
  assert.deepEqual(containerMemoryQoS(p, { resources: {
    requests: { memory: "128Mi" }, limits: { memory: "128Mi" },
  } }, "Guaranteed", context), { "memory.min": "134217728" });
  assert.deepEqual(containerMemoryQoS(p, unlimited, "Burstable", {
    ...context, reservationPolicy: "None", throttlingFactor: undefined,
  }), { "memory.min": "0", "memory.low": "0" });
  assert.equal(memoryHigh(1n, 65_537n, 1, 65_536n), 65_536n);
  assert.equal(memoryHigh(4095n, 4096n, 0.5, 4096n), undefined);
  assert.deepEqual(podMemoryQoS(noPodLimit, "Burstable", context), { memoryLowBytes: 134_217_728n, memoryHighBytes: 255_012_864n });
  const unlimitedPod = { ...p, spec: { ...p.spec, resources: {}, containers: [unlimited] } };
  assert.deepEqual(podMemoryQoS(unlimitedPod, "Burstable", context), { memoryLowBytes: 134_217_728n });
});

test("managed cgroups aggregate tiered memory protection and update Pod controls", async () => {
  const directory = await mkdtemp(join(tmpdir(), "memory-qos-"));
  try {
    for (const group of ["", "kubepods", "kubepods/burstable", "kubepods/burstable/podp"]) {
      const path = join(directory, group);
      await mkdir(path, { recursive: true });
      await writeFile(join(path, "cgroup.controllers"), "cpu memory pids cpuset");
      await writeFile(join(path, "cgroup.subtree_control"), "cpu memory pids cpuset");
    }
    const Cgroups = LinuxPodCgroups as unknown as new (
      driver: "cgroupfs", mounts: { unified: string; legacy: Map<string, string> },
      node: { cpuMilli: bigint; memoryBytes: bigint; podPidsLimit: number },
    ) => LinuxPodCgroups;
    const cgroups = new Cgroups("cgroupfs", { unified: directory, legacy: new Map() },
      { cpuMilli: 1000n, memoryBytes: 1_073_741_824n, podPidsLimit: -1 });
    await cgroups.configureMemoryQoS(true);
    await cgroups.ensurePod("p", "Burstable", {
      cpuRequestMilli: 100n, memoryLowBytes: 134_217_728n, memoryHighBytes: 255_012_864n, hugePages: new Map(),
    });
    const read = (path: string) => readFile(join(directory, path), "utf8");
    assert.equal(await read("kubepods/memory.min"), "134217728");
    assert.equal(await read("kubepods/memory.low"), "134217728");
    assert.equal(await read("kubepods/burstable/memory.low"), "134217728");
    assert.equal(await read("kubepods/burstable/podp/memory.high"), "255012864");
    await cgroups.ensurePod("p", "Burstable", { cpuRequestMilli: 100n, hugePages: new Map() });
    assert.equal(await read("kubepods/memory.min"), "0");
    assert.equal(await read("kubepods/burstable/podp/memory.high"), "max");
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});
