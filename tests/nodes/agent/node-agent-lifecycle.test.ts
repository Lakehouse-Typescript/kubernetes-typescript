import assert from "node:assert/strict";
import fs from "node:fs";
import fsPromises from "node:fs/promises";
import { syncBuiltinESMExports } from "node:module";
import { tmpdir } from "node:os";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import { CpuManager } from "../../../src/node/cpu-manager.js";
import { DeviceManager } from "../../../src/node/device-manager.js";
import { KubernetesApiError } from "../../../src/node/kubernetes-api-client.js";
import { LinuxPodCgroups } from "../../../src/node/linux-pod-cgroups.js";
import { MemoryManager } from "../../../src/node/memory-manager.js";
import { NodeAgent } from "../../../src/node/node-agent.js";
import { NodeSwap } from "../../../src/node/node-swap.js";
import { PodResourcesServer } from "../../../src/node/pod-resources-server.js";
import { TopologyManager } from "../../../src/node/topology-manager.js";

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
    podRuntime: { async initializeUserNamespaces() { calls.push("user-namespaces"); }, configureVolumesInUse() {}, configureResourceHealth() {}, configureSwap() {},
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

test("node startup schedules CPU reconciliation and bundled DNS work", { skip: process.platform !== "linux" }, async (context) => {
  const calls: string[] = [];
  const topology = await TopologyManager.create({});
  context.mock.method(NodeSwap, "create", async () => ({ warnAboutVolumes: true }) as NodeSwap);
  context.mock.method(TopologyManager, "create", async () => topology);
  context.mock.method(MemoryManager, "create", async () => undefined);
  const cpuManager = {} as CpuManager;
  context.mock.method(CpuManager, "create", async () => cpuManager);
  const deviceManager = { async start() { calls.push("devices"); } } as unknown as DeviceManager;
  context.mock.method(DeviceManager, "create", async () => deviceManager);
  const cgroups = { unified: true, async applyHostReservations() {}, async configureMemoryQoS(tiered: boolean) {
    calls.push(tiered ? "tiered-memory-qos" : "memory-qos");
  } } as unknown as LinuxPodCgroups;
  context.mock.method(LinuxPodCgroups, "create", async () => cgroups);
  context.mock.method(PodResourcesServer.prototype, "start", async () => {});
  const noop = async () => {};
  const instance = Object.assign(Object.create(NodeAgent.prototype) as object, {
    swapConfig: {}, nodeDataRoot: tmpdir(), cgroupDriver: "cgroupfs", topologyManagerConfig: {},
    cpuManagerStateDirectory: tmpdir(), reserved: { cpu: 0n, memory: 0n, pid: 0n }, evictionHard: { "memory.available": "10%" },
    podQosOptions: {}, memoryManagerConfig: {}, cpuManagerConfig: { reconcilePeriodMs: 25 }, devicePluginDirectory: "unused",
    devicePluginRegistry: "unused", resourceHealthOptions: {}, enforcePodAllocatable: true, podPidsLimit: -1,
    hostCgroupReservations: [], memoryQoS: { enabled: true, reservationPolicy: "TieredReservation", throttlingFactor: 0.9 },
    podWork: new Set(), bundledDns: true,
    cri: { async runtimeConfig() { return { linux: { cgroup_driver: "CGROUPFS" } }; } },
    podRuntime: {
      async initializeUserNamespaces() {}, configureVolumesInUse() {}, configureResourceHealth() {}, configureSwap() {}, configureCpuManager() {},
      configureMemoryManager() {}, configureDeviceManager() {}, configureCgroups() {}, configureMemoryQoS() {},
      async reconcileCpuSets() { calls.push("cpu-reconcile"); },
    },
    async initializeClusterDns() {}, networkPolicies: { async initialize() {}, run: noop },
    staticPods: { async sync() {}, run: noop }, async bootstrapNode() {}, async recordSwapVolumeWarning() { calls.push("swap-warning"); },
    csiPlugins: { async start() {} }, draPlugins: { async start() {} },
    podResourcesDirectory: tmpdir(), podResourcesOptions: {}, statsServer: { async listen() {} },
    runPodWatch: noop, runLeaseLoop: noop, runNodeStatusLoop: noop, runProbeLoop: noop, runActiveDeadlineLoop: noop,
    runPodResyncLoop: noop, runCsiVolumeReportLoop: noop, runStorageLimitLoop: noop, runImageGarbageCollectionLoop: noop,
    runContainerLogRotationLoop: noop,
    async runPeriodic(_signal: AbortSignal, intervalMs: number, label: string, action: () => Promise<void>) {
      assert.equal(intervalMs, 25);
      calls.push(label);
      await action();
    },
    clusterDns: { async run() { calls.push("dns-run"); } }, gracefulNodeShutdown: { async run() {} },
  }) as unknown as NodeAgent;

  await instance.run(new AbortController().signal);

  assert.ok(calls.includes("tiered-memory-qos"));
  assert.ok(calls.includes("swap-warning"));
  assert.ok(calls.includes("CPU Manager"));
  assert.ok(calls.includes("cpu-reconcile"));
  assert.ok(calls.includes("dns-run"));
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

test("node Lease renewal fills absent stored lease fields and reports create failures", async () => {
  const calls: Array<{ method: string; body: unknown }> = [];
  let exists = false;
  const agent = Object.assign(Object.create(NodeAgent.prototype) as object, {
    nodeName: "node-2", leaseDurationSeconds: 40,
    api: {
      async get() {
        if (!exists) throw new KubernetesApiError(404, "NotFound", "missing");
        return { metadata: { resourceVersion: "3" }, spec: {} };
      },
      async create(_path: string, body: unknown) { calls.push({ method: "create", body }); exists = true; },
      async patch(_path: string, body: unknown) { calls.push({ method: "patch", body }); },
    },
  }) as unknown as { renewLease(signal: AbortSignal): Promise<void> };
  const signal = new AbortController().signal;

  await agent.renewLease(signal);
  await agent.renewLease(signal);

  assert.deepEqual(calls.map((call) => call.method), ["create", "patch"]);
  const created = calls[0]?.body as { spec: { holderIdentity: string; leaseTransitions: number } };
  assert.equal(created.spec.holderIdentity, "node-2");
  assert.equal(created.spec.leaseTransitions, 0);
  const patched = calls[1]?.body as { metadata: { resourceVersion: string }; spec: { acquireTime: string; leaseTransitions: number } };
  assert.equal(patched.metadata.resourceVersion, "3");
  assert.match(patched.spec.acquireTime, /^\d{4}-\d{2}-\d{2}T/);
  assert.equal(patched.spec.leaseTransitions, 0);

  const unavailable = Object.assign(Object.create(NodeAgent.prototype) as object, {
    nodeName: "node-2", leaseDurationSeconds: 40,
    api: { async get() { throw new KubernetesApiError(403, "Forbidden", "denied"); } },
  }) as unknown as { renewLease(signal: AbortSignal): Promise<void> };
  await assert.rejects(unavailable.renewLease(signal), /denied/);
});

test("node DNS initialization discovers, filters, and deduplicates service addresses", async () => {
  const calls: Array<{ method: string; addresses?: string[] }> = [];
  const agent = Object.assign(Object.create(NodeAgent.prototype) as object, {
    configuredClusterDns: undefined,
    bundledDns: true,
    api: {
      async get(path: string) {
        assert.equal(path, "/api/v1/namespaces/kube-system/services/kube-dns");
        return { spec: { clusterIP: "10.96.0.10", clusterIPs: ["10.96.0.10", "2001:db8::10", "None", "invalid", 7] } };
      },
    },
    podRuntime: { configureClusterDns(addresses: string[]) { calls.push({ method: "configure", addresses }); } },
    clusterDns: { async listen() { calls.push({ method: "listen" }); }, async initializeServiceCache() { calls.push({ method: "cache" }); } },
  }) as unknown as { initializeClusterDns(signal: AbortSignal): Promise<void> };

  await agent.initializeClusterDns(new AbortController().signal);

  assert.deepEqual(calls, [
    { method: "configure", addresses: ["10.96.0.10", "2001:db8::10"] },
    { method: "listen" },
  ]);
});

test("node DNS initialization uses configured addresses and rejects an unallocated bundled service", async () => {
  const calls: Array<{ method: string; addresses?: string[] }> = [];
  const configured = Object.assign(Object.create(NodeAgent.prototype) as object, {
    configuredClusterDns: ["2001:db8::53"], bundledDns: false,
    api: { async get() { assert.fail("configured DNS should not query the service"); } },
    podRuntime: { configureClusterDns(addresses: string[]) { calls.push({ method: "configure", addresses }); } },
    clusterDns: { async listen() { calls.push({ method: "listen" }); }, async initializeServiceCache() { calls.push({ method: "cache" }); } },
  }) as unknown as { initializeClusterDns(signal: AbortSignal): Promise<void> };

  await configured.initializeClusterDns(new AbortController().signal);
  assert.deepEqual(calls, [
    { method: "configure", addresses: ["2001:db8::53"] },
    { method: "cache" },
  ]);

  const missing = Object.assign(Object.create(NodeAgent.prototype) as object, {
    configuredClusterDns: undefined, bundledDns: true,
    api: { async get() { return { spec: { clusterIP: "None", clusterIPs: ["bad-address"] } }; } },
    podRuntime: { configureClusterDns() { assert.fail("DNS configuration should not proceed without a service IP"); } },
    clusterDns: { async listen() { assert.fail("DNS server should not start without a service IP"); }, async initializeServiceCache() {} },
  }) as unknown as { initializeClusterDns(signal: AbortSignal): Promise<void> };

  await assert.rejects(missing.initializeClusterDns(new AbortController().signal), /must have a ClusterIP/);
});

test("node shutdown status refreshes after cancellation and skips an already-cancelled shutdown", async () => {
  const node: KubernetesObject = { apiVersion: "v1", kind: "Node", metadata: { resourceVersion: "4" }, status: { conditions: [] } };
  let refreshes = 0;
  const stoppedDuringPatch = Object.assign(Object.create(NodeAgent.prototype) as object, {
    nodeName: "node", nodeShuttingDown: true,
    api: {
      async get() { return structuredClone(node); },
      async patchStatus() { Object.assign(stoppedDuringPatch, { nodeShuttingDown: false }); },
    },
    async updateNodeStatus() { refreshes++; },
  }) as unknown as { markNodeShuttingDown(signal: AbortSignal): Promise<void> };
  await stoppedDuringPatch.markNodeShuttingDown(new AbortController().signal);
  assert.equal(refreshes, 1);

  const alreadyCancelled = Object.assign(Object.create(NodeAgent.prototype) as object, {
    nodeName: "node", nodeShuttingDown: false,
    api: { async get() { return structuredClone(node); } },
    async updateNodeStatus() { refreshes++; },
  }) as unknown as { markNodeShuttingDown(signal: AbortSignal): Promise<void> };
  await alreadyCancelled.markNodeShuttingDown(new AbortController().signal);
  assert.equal(refreshes, 1);
});

test("node shutdown event failures are logged only while the signal is active", async (context) => {
  const errors: unknown[][] = [];
  context.mock.method(console, "error", (...values: unknown[]) => { errors.push(values); });
  const agent = Object.assign(Object.create(NodeAgent.prototype) as object, {
    nodeName: "node", api: { async get() { throw new Error("API unavailable"); } },
  }) as unknown as {
    recordNodeShutdownEvent(shuttingDown: boolean, signal: AbortSignal): Promise<void>;
    recordSwapVolumeWarning(signal: AbortSignal): Promise<void>;
  };

  await agent.recordNodeShutdownEvent(true, new AbortController().signal);
  const stopped = new AbortController();
  stopped.abort();
  await agent.recordNodeShutdownEvent(false, stopped.signal);
  await agent.recordSwapVolumeWarning(new AbortController().signal);

  assert.equal(errors.length, 2);
  assert.match(String(errors[0]?.[0]), /Node shutdown event could not be recorded/);
  assert.match(String(errors[1]?.[0]), /Node swap warning could not be recorded/);
});

test("node Pod watch ignores unrelated events and retires each deleted Pod once", async () => {
  const calls: string[] = [];
  const tracked: Promise<void>[] = [];
  let releaseRetirement!: () => void;
  const retirement = new Promise<void>((resolve) => { releaseRetirement = resolve; });
  const pod: KubernetesObject = {
    apiVersion: "v1", kind: "Pod", metadata: { name: "pod", namespace: "ns", uid: "pod-uid" },
    spec: { terminationGracePeriodSeconds: 12 },
  };
  const agent = Object.assign(Object.create(NodeAgent.prototype) as object, {
    pendingDeletedPods: new Map<string, unknown>(), podVersions: new Map([["pod-uid", 4n]]), resizePreemption: true,
    podRuntime: { async retirePod(uid: string, grace: unknown, signal: AbortSignal) {
      assert.equal(uid, "pod-uid");
      assert.equal(grace, 12);
      assert.equal(signal, controller.signal);
      calls.push("retire");
      await retirement;
    } },
    trackPodWork(work: Promise<void>) { tracked.push(work); },
    queueAssignedPod(value: KubernetesObject) { calls.push("queue:" + value.metadata.uid); },
    async retryDeferredResizes() { calls.push("retry-resize"); },
  }) as unknown as {
    handlePodEvent(event: unknown, signal: AbortSignal): void;
    pendingDeletedPods: Map<string, unknown>;
    podVersions: Map<string, bigint>;
  };
  const controller = new AbortController();
  const send = (type: string, object: unknown): void => agent.handlePodEvent({ type, object }, controller.signal);

  send("ADDED", { apiVersion: "v1", kind: "Service", metadata: {} });
  send("ADDED", { apiVersion: "v1", kind: "Pod", metadata: { annotations: { "kubernetes.io/config.mirror": "hash" } } });
  send("DELETED", { apiVersion: "v1", kind: "Pod", metadata: {} });
  send("DELETED", pod);
  send("DELETED", pod);
  send("MODIFIED", pod);
  assert.deepEqual(calls, ["retire", "queue:pod-uid"]);
  assert.equal(tracked.length, 1);
  assert.equal(agent.pendingDeletedPods.has("pod-uid"), true);

  releaseRetirement();
  await tracked[0];

  assert.equal(agent.pendingDeletedPods.has("pod-uid"), false);
  assert.equal(agent.podVersions.has("pod-uid"), false);
  assert.deepEqual(calls, ["retire", "queue:pod-uid", "retry-resize"]);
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

test("node filesystem inode pressure remains available when runtime filesystem data fails", {
  skip: process.platform !== "linux",
}, async () => {
  const agent = Object.assign(Object.create(NodeAgent.prototype) as object, {
    evictionHard: { "nodefs.inodesFree": "100%" }, hugepageAwareEviction: false, enforcePodAllocatable: false,
    cri: { async imageFsInfo() { throw new Error("runtime filesystem data unavailable"); } },
  }) as unknown as { resourcePressure(): Promise<{ disk: { status: string }; nodeFs?: { freeInodesPressure: boolean } }> };
  const pressure = await agent.resourcePressure();
  assert.equal(pressure.nodeFs?.freeInodesPressure, true);
  assert.equal(pressure.disk.status, "True");
});

test("node pressure reports unknown when filesystem or PID capacity checks fail", {
  skip: process.platform !== "linux",
}, async () => {
  const originalReadFileSync = fs.readFileSync;
  const originalReaddir = fsPromises.readdir;
  const originalStatfs = fsPromises.statfs;
  let pidLimit = "invalid";
  Object.assign(fs, {
    readFileSync(path: unknown, ...args: unknown[]) {
      if (path === "/proc/sys/kernel/pid_max") return pidLimit;
      return Reflect.apply(originalReadFileSync, fs, [path, ...args]);
    },
  });
  Object.assign(fsPromises, {
    async readdir(path: unknown, ...args: unknown[]) {
      if (path === "/proc") throw new Error("proc listing unavailable");
      return Reflect.apply(originalReaddir, fsPromises, [path, ...args]);
    },
    async statfs(path: unknown, ...args: unknown[]) {
      if (path === "/") throw new Error("filesystem statistics unavailable");
      return Reflect.apply(originalStatfs, fsPromises, [path, ...args]);
    },
  });
  syncBuiltinESMExports();
  try {
    const agent = Object.assign(Object.create(NodeAgent.prototype) as object, {
      evictionHard: { "pid.available": "1%" }, hugepageAwareEviction: false, enforcePodAllocatable: false,
      cri: { async imageFsInfo() { return {}; } },
    }) as unknown as { resourcePressure(): Promise<{ disk: { status: string }; pid: { reason: string } }> };
    const unavailableLimit = await agent.resourcePressure();
    assert.equal(unavailableLimit.disk.status, "Unknown");
    assert.equal(unavailableLimit.pid.reason, "NodePIDPressureCheckUnavailable");

    pidLimit = "4194304";
    const unavailableProc = await agent.resourcePressure();
    assert.equal(unavailableProc.disk.status, "Unknown");
    assert.equal(unavailableProc.pid.reason, "NodePIDPressureCheckUnavailable");
  } finally {
    Object.assign(fs, { readFileSync: originalReadFileSync });
    Object.assign(fsPromises, { readdir: originalReaddir, statfs: originalStatfs });
    syncBuiltinESMExports();
  }
});

test("node summaries retain available filesystem data when runtime statistics are incomplete", {
  skip: process.platform !== "linux",
}, async () => {
  const originalReaddir = fsPromises.readdir;
  const originalStatfs = fsPromises.statfs;
  Object.assign(fsPromises, {
    async readdir(path: unknown, ...args: unknown[]) {
      if (path === "/proc") throw new Error("proc listing unavailable");
      return Reflect.apply(originalReaddir, fsPromises, [path, ...args]);
    },
    async statfs(path: unknown, ...args: unknown[]) {
      if (path === "/unavailable") throw new Error("filesystem statistics unavailable");
      return Reflect.apply(originalStatfs, fsPromises, [path, ...args]);
    },
  });
  syncBuiltinESMExports();
  try {
    const agent = Object.assign(Object.create(NodeAgent.prototype) as object, {
      nodeStartTime: "2026-01-01T00:00:00Z", hugepageAwareEviction: false,
      podRuntime: { async nodeStatsSummary() { return { node: { systemContainers: [{ name: "root" }] }, pods: [] }; } },
      podCgroups: { async podStats() { return { memory: { workingSetBytes: 10n } }; } },
      cri: { async imageFsInfo() { return {
        image_filesystems: [{ fs_id: { mountpoint: "/" }, used_bytes: { value: "malformed" } }],
        container_filesystems: [{ fs_id: { mountpoint: "/unavailable" } }],
      }; } },
    }) as unknown as {
      nodeStatsSummary(): Promise<Record<string, unknown>>;
      processCountsByPodUid(pods: KubernetesObject[], signal: AbortSignal): Promise<Map<string, number>>;
    };
    const summary = await agent.nodeStatsSummary();
    const node = summary.node as Record<string, unknown>;
    assert.ok(node.fs);
    assert.ok(node.runtime && (node.runtime as Record<string, unknown>).imageFs);
    assert.equal((node.runtime as Record<string, unknown>).containerFs, undefined);
    assert.deepEqual((node.systemContainers as Array<{ name: string }>).map((entry) => entry.name), ["root", "pods"]);
    assert.deepEqual(await agent.processCountsByPodUid([{ apiVersion: "v1", kind: "Pod", metadata: { uid: "pod-uid" } }], new AbortController().signal),
      new Map([["pod-uid", 0]]));
  } finally {
    Object.assign(fsPromises, { readdir: originalReaddir, statfs: originalStatfs });
    syncBuiltinESMExports();
  }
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
