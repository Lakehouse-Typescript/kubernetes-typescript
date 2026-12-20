import assert from "node:assert/strict";
import { tmpdir } from "node:os";
import test from "node:test";
import type { KubernetesObject } from "../src/api/types.js";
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

test("Pod memory allocation and a separate container filesystem contribute pressure signals", { skip: process.platform !== "linux" }, async () => {
  const agent = Object.assign(Object.create(NodeAgent.prototype) as object, {
    evictionHard: { "memory.available": "100%", "imagefs.available": "100%" },
    hugepageAwareEviction: false, enforcePodAllocatable: true,
    podCgroups: { async podStats() { return { memory: { availableBytes: 0n, workingSetBytes: 1n } }; } },
    cri: { async imageFsInfo() { return {
      image_filesystems: [{ fs_id: { mountpoint: "/" } }],
      container_filesystems: [{ fs_id: { mountpoint: tmpdir() } }],
    }; } },
  }) as unknown as { resourcePressure(): Promise<{
    memory: { message: string }; containerFs?: { mountpoint: string }; disk: { status: string };
  }> };
  const pressure = await agent.resourcePressure();
  assert.match(pressure.memory.message, /Allocatable Pod memory is below/);
  assert.equal(pressure.containerFs?.mountpoint, tmpdir());
  assert.ok(["True", "False"].includes(pressure.disk.status));
});

test("PID pressure reports available process capacity and yields to memory pressure", { skip: process.platform !== "linux" }, async () => {
  const thresholds: Record<string, string> = { "pid.available": "0%", "memory.available": "0%" };
  const agent = Object.assign(Object.create(NodeAgent.prototype) as object, {
    evictionHard: thresholds, hugepageAwareEviction: false, enforcePodAllocatable: false,
    cri: { async imageFsInfo() { return {}; } },
  }) as unknown as { resourcePressure(): Promise<{ pid: { active: boolean; reason: string }; evictionResource?: string }> };
  const available = await agent.resourcePressure();
  assert.equal(available.pid.active, false);
  assert.equal(available.pid.reason, "KubeletHasSufficientPID");
  thresholds["pid.available"] = "100%";
  const pressure = await agent.resourcePressure();
  assert.equal(pressure.pid.reason, "KubeletHasPIDPressure");
  assert.equal(pressure.evictionResource, "pid");
  thresholds["memory.available"] = "100%";
  assert.equal((await agent.resourcePressure()).evictionResource, "memory");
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

test("resource health updates coalesce and retry after a failed refresh", async (context) => {
  const stop = new AbortController();
  const errors: unknown[][] = [];
  context.mock.method(console, "error", (...args: unknown[]) => { errors.push(args); });
  let calls = 0, rejectFirst!: (error: Error) => void;
  const first = new Promise<void>((_resolve, reject) => { rejectFirst = reject; });
  const agent = Object.assign(Object.create(NodeAgent.prototype) as object, {
    runSignal: stop.signal, resourceHealthOptions: { enabled: true }, resourceHealthDirty: false,
    podRuntime: { async refreshResourceHealth() { calls += 1; if (calls === 1) await first; } },
  }) as unknown as { scheduleResourceHealthUpdate(): void; resourceHealthRefresh?: Promise<void> };
  const waitFor = async (check: () => boolean) => {
    const deadline = Date.now() + 5_000;
    while (!check()) {
      if (Date.now() > deadline) assert.fail("resource health refresh did not finish");
      await new Promise<void>((resolve) => setTimeout(resolve, 10));
    }
  };
  try {
    agent.scheduleResourceHealthUpdate();
    agent.scheduleResourceHealthUpdate();
    await waitFor(() => calls === 1);
    agent.scheduleResourceHealthUpdate();
    agent.scheduleResourceHealthUpdate();
    rejectFirst(new Error("temporarily unavailable"));
    await waitFor(() => calls === 2 && agent.resourceHealthRefresh === undefined);
    assert.equal(errors.length, 1);
    stop.abort();
    agent.scheduleResourceHealthUpdate();
    assert.equal(calls, 2);
  } finally { stop.abort(); }
});

test("assigned Pod reconciliation ignores older resource versions", async () => {
  const seen: string[] = [];
  const agent = Object.assign(Object.create(NodeAgent.prototype) as object, {
    podVersions: new Map(), podRuntime: { async reconcile(pod: KubernetesObject) { seen.push(pod.metadata.resourceVersion ?? "none"); } },
  }) as unknown as { reconcileAssignedPod(pod: KubernetesObject, signal: AbortSignal): Promise<void> };
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "ns", uid: "uid" } };
  const signal = new AbortController().signal;
  for (const version of ["10000000000000000001", "10000000000000000000", "10000000000000000001", "10000000000000000002"]) {
    await agent.reconcileAssignedPod({ ...pod, metadata: { ...pod.metadata, resourceVersion: version } }, signal);
  }
  await agent.reconcileAssignedPod(pod, signal);
  assert.deepEqual(seen, ["10000000000000000001", "10000000000000000001", "10000000000000000002", "none"]);
});
