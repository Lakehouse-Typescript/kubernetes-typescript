import assert from "node:assert/strict";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { allocatableAmount, nodeReservedAmount, parseNodeKubeletConfiguration, readNodeKubeletConfiguration } from "../../src/node/node-allocatable.js";

const base = { apiVersion: "kubelet.config.k8s.io/v1beta1", kind: "KubeletConfiguration" };
const parse = (fields: Record<string, unknown>) => parseNodeKubeletConfiguration(JSON.stringify({ ...base, ...fields }));

test("node configuration reads reservations and manager policies from a file", async () => {
  const directory = await mkdtemp(join(tmpdir(), "node-config-"));
  const fields = { systemReserved: { cpu: "500m", memory: "1Gi" }, kubeReserved: { cpu: "1", memory: "512Mi" },
    cgroupDriver: "systemd", cpuManagerPolicy: "static", cpuManagerPolicyOptions: { "full-pcpus-only": "true" },
    cpuManagerReconcilePeriod: "2m", reservedSystemCPUs: "0-1", topologyManagerPolicy: "restricted",
    topologyManagerScope: "pod", topologyManagerPolicyOptions: { "prefer-closest-numa-nodes": "true" },
    memoryManagerPolicy: "Static", reservedMemory: [{ numaNode: 0, limits: { memory: "1536Mi", "hugepages-2Mi": "2Mi" } }],
    enforceNodeAllocatable: ["pods"], podPidsLimit: 1024, maxPods: 50, evictionHard: { "memory.available": "100Mi" },
    mergeDefaultEvictionSettings: true, failSwapOn: false, memorySwap: { swapBehavior: "LimitedSwap" },
    userNamespaces: { idsPerPod: 65536 }, enableDebuggingHandlers: false };
  try {
    const path = join(directory, "config.json");
    await writeFile(path, JSON.stringify({ ...base, ...fields }));
    const result = readNodeKubeletConfiguration(path);
    assert.equal(result.cgroupDriver, "systemd");
    assert.equal(result.cpuManager?.reconcilePeriodMs, 120_000);
    assert.equal(result.cpuManager?.reservedSystemCpus, "0-1");
    assert.equal(result.topologyManager?.scope, "pod");
    assert.deepEqual(result.memoryManager?.reservedMemory, fields.reservedMemory);
    assert.equal(result.enforcePodAllocatable, true);
    assert.deepEqual(result.memorySwap, { swapBehavior: "LimitedSwap" });
    assert.deepEqual(readNodeKubeletConfiguration(undefined), {});
    assert.equal(nodeReservedAmount("cpu", result.systemReserved, result.kubeReserved), 1500n);
    assert.equal(nodeReservedAmount("memory", result.systemReserved, result.kubeReserved), 1_610_612_736n);
    assert.equal(allocatableAmount("cpu", 4000n, 1500n, 100n), 2400n);
    assert.equal(allocatableAmount("memory", 100n, 90n, 20n), 0n);
    assert.throws(() => allocatableAmount("cpu", 10n, 11n), /exceeds capacity/);
    assert.throws(() => nodeReservedAmount("cpu", { cpu: "invalid" }), /invalid node reservation/);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test("reserved host cgroups require matching resource reservations", () => {
  const result = parse({ systemReserved: { cpu: "500m" }, kubeReserved: { memory: "1Gi" },
    systemReservedCgroup: "system.slice", kubeReservedCgroup: "kube.slice",
    enforceNodeAllocatable: ["pods", "system-reserved", "kube-reserved-compressible"] });
  assert.deepEqual(result.hostCgroupReservations, [
    { cgroup: "system.slice", resources: { cpu: "500m" }, compressible: false },
    { cgroup: "kube.slice", resources: { memory: "1Gi" }, compressible: true },
  ]);
  assert.throws(() => parse({ reservedSystemCPUs: "0", systemReservedCgroup: "system.slice" }), /cannot be combined/);
  assert.throws(() => parse({ enforceNodeAllocatable: ["system-reserved"] }), /requires a cgroup/);
  assert.throws(() => parse({ enforceNodeAllocatable: ["none", "pods"] }), /conflicting/);
});

test("node configuration reports invalid values for independent settings", () => {
  const cases: Array<[Record<string, unknown>, RegExp]> = [
    [{ unknown: true }, /unsupported/], [{ systemReserved: { network: "1" } }, /cannot reserve/],
    [{ kubeReserved: { cpu: "-1" } }, /nonnegative/], [{ cpuManagerPolicy: "other" }, /cpuManagerPolicy/],
    [{ cpuManagerPolicyOptions: { option: true } }, /cpuManagerPolicyOptions/],
    [{ topologyManagerPolicy: "other" }, /topologyManagerPolicy/], [{ topologyManagerScope: "other" }, /topologyManagerScope/],
    [{ topologyManagerPolicyOptions: [] }, /topologyManagerPolicyOptions/], [{ memoryManagerPolicy: "other" }, /memoryManagerPolicy/],
    [{ reservedMemory: [{ numaNode: 0, limits: { cpu: "1" } }] }, /reservedMemory resource/],
    [{ reservedMemory: [{ numaNode: 0, limits: { memory: "1Gi" } }, { numaNode: 0, limits: { memory: "1Gi" } }] }, /reservedMemory entry/],
    [{ memorySwap: { swapBehavior: "other" } }, /memorySwap/], [{ userNamespaces: { extra: true } }, /userNamespaces/],
    [{ podPidsLimit: -2 }, /podPidsLimit/], [{ evictionHard: { memory: 1 } }, /evictionHard/],
    [{ mergeDefaultEvictionSettings: "yes" }, /mergeDefaultEvictionSettings/], [{ maxPods: -1 }, /maxPods/],
  ];
  for (const [fields, message] of cases) assert.throws(() => parse(fields), message);
  assert.throws(() => parseNodeKubeletConfiguration("kind: ["), /invalid kubelet configuration/);
  assert.throws(() => parseNodeKubeletConfiguration("kind: Other"), /KubeletConfiguration/);
});
