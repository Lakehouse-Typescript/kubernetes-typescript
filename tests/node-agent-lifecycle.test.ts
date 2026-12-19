import assert from "node:assert/strict";
import { tmpdir } from "node:os";
import test from "node:test";
import { CpuManager } from "../src/node/cpu-manager.js";
import { DeviceManager } from "../src/node/device-manager.js";
import { KubernetesApiError } from "../src/node/kubernetes-api-client.js";
import { LinuxPodCgroups } from "../src/node/linux-pod-cgroups.js";
import { MemoryManager } from "../src/node/memory-manager.js";
import { NodeAgent } from "../src/node/node-agent.js";
import { NodeSwap } from "../src/node/node-swap.js";
import { PodResourcesServer } from "../src/node/pod-resources-server.js";
import { TopologyManager } from "../src/node/topology-manager.js";

test("node startup initializes resource managers before starting watches", async (context) => {
  const calls: string[] = [];
  const controller = new AbortController();
  const topology = await TopologyManager.create({});
  context.mock.method(NodeSwap, "create", async () => ({ warnAboutVolumes: false }) as NodeSwap);
  context.mock.method(TopologyManager, "create", async () => topology);
  context.mock.method(MemoryManager, "create", async () => undefined);
  context.mock.method(CpuManager, "create", async () => undefined);
  const deviceManager = { async start() { calls.push("devices"); } } as unknown as DeviceManager;
  context.mock.method(DeviceManager, "create", async () => deviceManager);
  const cgroups = { unified: true, async applyHostReservations() { calls.push("reservations"); },
    async configureMemoryQoS() { calls.push("memory-qos"); } } as unknown as LinuxPodCgroups;
  context.mock.method(LinuxPodCgroups, "create", async () => cgroups);
  context.mock.method(PodResourcesServer.prototype, "start", async () => {});
  const noop = async () => {};
  const instance = Object.assign(Object.create(NodeAgent.prototype) as object, {
    swapConfig: {}, nodeDataRoot: tmpdir(), cgroupDriver: "cgroupfs", topologyManagerConfig: {},
    cpuManagerStateDirectory: tmpdir(), reserved: { cpu: 0n, memory: 0n, pid: 0n }, evictionHard: {},
    podQosOptions: {}, memoryManagerConfig: {}, cpuManagerConfig: {}, devicePluginDirectory: "unused",
    devicePluginRegistry: "unused", resourceHealthOptions: {}, enforcePodAllocatable: true, podPidsLimit: -1,
    hostCgroupReservations: [], memoryQoS: { enabled: false }, podWork: new Set(), bundledDns: false,
    cri: { async runtimeConfig() { return { linux: { cgroup_driver: "CGROUPFS" } }; } },
    podRuntime: { async initializeUserNamespaces() { calls.push("user-namespaces"); }, configureResourceHealth() {}, configureSwap() {},
      configureCpuManager() {}, configureMemoryManager() {}, configureDeviceManager() {}, configureCgroups() {}, configureMemoryQoS() {} },
    async initializeClusterDns() { calls.push("dns"); }, networkPolicies: { async initialize() { calls.push("network"); }, run: noop },
    staticPods: { async sync() { calls.push("static"); }, run: noop }, async bootstrapNode() { calls.push("bootstrap"); },
    csiPlugins: { async start() { calls.push("csi"); } }, draPlugins: { async start() { calls.push("dra"); } },
    podResourcesDirectory: tmpdir(), podResourcesOptions: {}, statsServer: { async listen() { calls.push("stats"); } },
    runPodWatch: noop, runLeaseLoop: noop, runNodeStatusLoop: noop, runProbeLoop: noop, runActiveDeadlineLoop: noop,
    runPodResyncLoop: noop, runCsiVolumeReportLoop: noop, runStorageLimitLoop: noop, runImageGarbageCollectionLoop: noop,
    runContainerLogRotationLoop: noop, clusterDns: { runServiceCache: noop }, gracefulNodeShutdown: { async run() { controller.abort(); } },
  }) as unknown as NodeAgent;
  await instance.run(controller.signal);
  assert.deepEqual(calls, ["user-namespaces", "reservations", "memory-qos", "dns", "network", "static", "bootstrap", "csi", "dra", "devices", "stats"]);
});

test("node Lease renewal creates missing leases and tolerates a concurrent creator", async () => {
  const signal = new AbortController().signal;
  const calls: Array<{ method: string; body: unknown }> = [];
  let exists = false;
  const instance = Object.assign(Object.create(NodeAgent.prototype) as object, {
    nodeName: "node-1", leaseDurationSeconds: 40,
    api: {
      async get() { if (!exists) throw new KubernetesApiError(404, "NotFound", "missing");
        return { metadata: { resourceVersion: "12" }, spec: { acquireTime: "2024-01-01T00:00:00Z", leaseTransitions: 2 } }; },
      async create(_path: string, body: unknown) { calls.push({ method: "create", body }); throw new KubernetesApiError(409, "Conflict", "exists"); },
      async patch(_path: string, body: unknown) { calls.push({ method: "patch", body }); },
    },
  }) as unknown as { renewLease(signal: AbortSignal): Promise<void> };
  await instance.renewLease(signal);
  exists = true;
  await instance.renewLease(signal);
  assert.deepEqual(calls.map((call) => call.method), ["create", "patch"]);
  const patch = calls[1]?.body as { metadata: { resourceVersion: string }; spec: { acquireTime: string; leaseTransitions: number } };
  assert.equal(patch.metadata.resourceVersion, "12");
  assert.equal(patch.spec.acquireTime, "2024-01-01T00:00:00Z");
  assert.equal(patch.spec.leaseTransitions, 2);
});

test("node pressure prioritizes memory and filesystem thresholds", { skip: process.platform !== "linux" }, async () => {
  const thresholds: Record<string, string> = { "memory.available": "0%", "nodefs.available": "0%", "imagefs.available": "100%" };
  const instance = Object.assign(Object.create(NodeAgent.prototype) as object, {
    evictionHard: thresholds, hugepageAwareEviction: false, enforcePodAllocatable: false,
    cri: { async imageFsInfo() { return { image_filesystems: [{ fs_id: { mountpoint: tmpdir() } }] }; } },
  }) as unknown as { resourcePressure(signal?: AbortSignal): Promise<{ memory: { active: boolean }; disk: { active: boolean }; evictionResource?: string }> };
  let pressure = await instance.resourcePressure();
  assert.equal(pressure.memory.active, false);
  assert.equal(pressure.disk.active, true);
  assert.equal(pressure.evictionResource, "imagefs");
  thresholds["nodefs.available"] = "100%";
  pressure = await instance.resourcePressure();
  assert.equal(pressure.evictionResource, "nodefs");
  thresholds["memory.available"] = "100%";
  pressure = await instance.resourcePressure();
  assert.equal(pressure.evictionResource, "memory");
});

test("node statistics include runtime filesystems and cumulative CPU samples", async () => {
  const instance = Object.assign(Object.create(NodeAgent.prototype) as object, {
    nodeStartTime: "2024-01-01T00:00:00Z", hugepageAwareEviction: false,
    podRuntime: { async nodeStatsSummary() { return { node: { nodeName: "node-1" }, pods: [] }; } },
    podCgroups: { async podStats() { return { memory: { workingSetBytes: 10n } }; } },
    cri: { async imageFsInfo() { return { image_filesystems: [{ fs_id: { mountpoint: tmpdir() }, used_bytes: { value: "42" } }] }; } },
  }) as unknown as { nodeStatsSummary(): Promise<{ node: { cpu: { usageCoreNanoSeconds: bigint }; memory: { capacityBytes: bigint };
    fs: { capacityBytes: bigint }; runtime: { imageFs: { usedBytes: bigint } }; systemContainers: unknown[] } }> };
  const first = await instance.nodeStatsSummary();
  const second = await instance.nodeStatsSummary();
  assert.ok(first.node.memory.capacityBytes > 0n);
  assert.ok(first.node.fs.capacityBytes > 0n);
  assert.equal(first.node.runtime.imageFs.usedBytes, 42n);
  assert.equal(first.node.systemContainers.length, 1);
  assert.ok(second.node.cpu.usageCoreNanoSeconds >= first.node.cpu.usageCoreNanoSeconds);
});
