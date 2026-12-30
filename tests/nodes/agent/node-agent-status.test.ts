import assert from "node:assert/strict";
import test from "node:test";
import { mergePatch } from "../../../src/api/patch.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { NodeAgent } from "../../../src/node/node-agent.js";

test("NodeAgent reports readiness, preserves addresses, and skips an unchanged status report", {
  skip: process.platform !== "linux",
}, async () => {
  const statusWrites: Array<Record<string, unknown>> = [];
  const metadataPatches: unknown[] = [];
  const addressUpdates: unknown[] = [];
  let current: KubernetesObject = {
    apiVersion: "v1",
    kind: "Node",
    metadata: {
      name: "worker",
      resourceVersion: "1",
      annotations: { "alpha.kubernetes.io/provided-node-ip": "10.0.0.2" },
    },
    spec: { providerID: "cloud://worker" },
    status: {
      conditions: [{ type: "LegacyCondition", status: "True" }],
      addresses: [{ type: "ExternalIP", address: "192.0.2.20" }],
      capacity: { "hugepages-2Mi": "4Mi" },
      allocatable: { "hugepages-2Mi": "4Mi" },
      images: [{ names: ["previous"], sizeBytes: 1 }],
      volumesInUse: [],
    },
  };
  const cri = {
    async ensureCompatible() { return { runtime_name: "containerd", runtime_version: "2.0" }; },
    async runtimeStatus() {
      return {
        status: { conditions: [
          { type: "RuntimeReady", status: true },
          { type: "NetworkReady", status: true },
        ] },
        features: { mount_options: true, user_namespaces_host_network: true },
      };
    },
    async listImages() { return { images: [{ id: "sha256:one", repo_tags: ["example/app:1"], repo_digests: [], size: "1024" }] }; },
  };
  const agent = Object.assign(Object.create(NodeAgent.prototype) as object, {
    nodeName: "worker",
    providedNodeIP: "10.0.0.1",
    externalCloudProvider: true,
    nodeStatusMaxImages: 2,
    nodeStatusReportIntervalMs: 300_000,
    nodeStatusReportDelayMs: 0,
    lastNodeStatusReportAt: undefined,
    reserved: { cpu: 500n, memory: 1024n, "ephemeral-storage": 100n, pid: 0n },
    evictionHard: { "memory.available": "0%", "nodefs.available": "10%" },
    maxPods: 110,
    statsPort: 10_250,
    hostIps: ["10.0.0.1"],
    nodeShuttingDown: false,
    podLevelResizeEnabled: true,
    userNamespacesHostNetworkSupport: true,
    volumeBindMountOptions: true,
    ensureNode: async () => {},
    resourcePressure: async () => ({
      memory: { status: "False", reason: "KubeletHasSufficientMemory", message: "Memory is available", active: false, availableBytes: 1_000_000n },
      disk: { status: "False", reason: "KubeletHasNoDiskPressure", message: "Disk is available", active: false },
      pid: { status: "False", reason: "KubeletHasSufficientPID", message: "PID capacity is available", active: false },
      nodeFs: { capacityBytes: 10_000n, availableBytes: 8_000n, availableBytesPressure: false, freeInodesPressure: false },
    }),
    api: {
      async get() { return structuredClone(current); },
      async patch(_path: string, body: unknown) {
        metadataPatches.push(body);
        const patch = body as { metadata: { annotations: Record<string, string> } };
        current.metadata.annotations = { ...current.metadata.annotations, ...patch.metadata.annotations };
        return structuredClone(current);
      },
      async patchStatus(_path: string, _version: string | undefined, status: Record<string, unknown>) {
        statusWrites.push(structuredClone(status));
        // A status merge patch retains unreported capacity, e.g. when sysfs is unavailable.
        current = { ...current, status: mergePatch(current.status, status) as Record<string, unknown> };
        return structuredClone(current);
      },
    },
    cri,
    podRuntime: {
      async volumesInUse() { return ["example.com/storage/pv"]; },
      setNodeStatusAddresses(addresses: unknown) { addressUpdates.push(addresses); },
    },
    deviceManager: { capacity: () => ({ capacity: { "example.com/device": "2" }, allocatable: { "example.com/device": "1" } }) },
  }) as unknown as {
    writeNodeStatus(signal: AbortSignal): Promise<void>;
    nodeStatusReportIntervalMs: number;
    nodeStatusReportDelayMs: number;
    lastNodeStatusReportAt?: number;
    nodeShuttingDown: boolean;
    cri: {
      ensureCompatible(): Promise<Record<string, unknown>>;
      runtimeStatus(): Promise<Record<string, unknown>>;
      listImages(): Promise<Record<string, unknown>>;
    };
    podRuntime: { volumesInUse(): Promise<string[]> };
  };

  const signal = new AbortController().signal;
  await agent.writeNodeStatus(signal);
  const firstStatus = current.status as Record<string, unknown>;
  const conditions = firstStatus.conditions as Array<Record<string, unknown>>;
  assert.equal(metadataPatches.length, 1);
  assert.deepEqual(firstStatus.addresses, [{ type: "ExternalIP", address: "192.0.2.20" }]);
  assert.equal(conditions.find((condition) => condition.type === "Ready")?.status, "True");
  assert.ok((firstStatus.declaredFeatures as string[]).includes("VolumeBindMountOptions"));
  assert.equal((firstStatus.capacity as Record<string, string>)["example.com/device"], "2");
  assert.deepEqual(firstStatus.volumesInUse, ["example.com/storage/pv"]);
  assert.equal(statusWrites.length, 1);

  await agent.writeNodeStatus(signal);
  assert.equal(statusWrites.length, 1, "an unchanged status should wait until its report interval is due");
  assert.equal(addressUpdates.length, 2);

  agent.cri.ensureCompatible = async () => { throw new Error("runtime unavailable"); };
  agent.cri.listImages = async () => { throw new Error("image service unavailable"); };
  await agent.writeNodeStatus(signal);
  const failedStatus = current.status as Record<string, unknown>;
  const failedConditions = failedStatus.conditions as Array<Record<string, unknown>>;
  assert.equal(failedConditions.find((condition) => condition.type === "Ready")?.message, "runtime unavailable");
  assert.deepEqual(failedStatus.images, firstStatus.images);

  agent.nodeShuttingDown = true;
  await agent.writeNodeStatus(signal);
  const shutdownConditions = (current.status as Record<string, unknown>).conditions as Array<Record<string, unknown>>;
  assert.equal(shutdownConditions.find((condition) => condition.type === "Ready")?.message, "Node is shutting down");

  agent.nodeShuttingDown = false;
  agent.cri.ensureCompatible = async () => ({ runtime_name: "containerd", runtime_version: "2.0" });
  agent.cri.runtimeStatus = async () => ({ status: { conditions: [
    { type: "RuntimeReady", status: false }, { type: "NetworkReady", status: false },
  ] } });
  await agent.writeNodeStatus(signal);
  const unavailableConditions = (current.status as Record<string, unknown>).conditions as Array<Record<string, unknown>>;
  assert.equal(unavailableConditions.find((condition) => condition.type === "Ready")?.message,
    "Container runtime or pod network is not ready");

  agent.cri.ensureCompatible = async () => ({});
  agent.cri.runtimeStatus = async () => ({ status: { conditions: [
    { type: "RuntimeReady", status: true }, { type: "NetworkReady", status: true },
  ] } });
  Object.assign(agent, {
    externalCloudProvider: false,
    nodeStatusMaxImages: 0,
    nodeStatusReportIntervalMs: 0,
    podLevelResizeEnabled: false,
    resourcePressure: async () => ({
      memory: { status: "False", reason: "KubeletHasSufficientMemory", message: "Memory is available", active: false },
      disk: { status: "False", reason: "KubeletHasNoDiskPressure", message: "Disk is available", active: false },
      pid: { status: "False", reason: "KubeletHasSufficientPID", message: "PID capacity is available", active: false },
    }),
  });
  agent.podRuntime.volumesInUse = async () => [];
  await agent.writeNodeStatus(signal);
  const fallbackStatus = current.status as Record<string, unknown>;
  assert.deepEqual(fallbackStatus.images, []);
  assert.deepEqual(fallbackStatus.addresses, [
    { type: "Hostname", address: "worker" },
    { type: "InternalIP", address: "10.0.0.1" },
  ]);
  assert.equal((fallbackStatus.nodeInfo as Record<string, unknown>).containerRuntimeVersion, "unknown://unknown");
  assert.equal((statusWrites.at(-1)!.capacity as Record<string, unknown>)["ephemeral-storage"], undefined);
  assert.equal((fallbackStatus.capacity as Record<string, unknown>)["ephemeral-storage"], "10000");
  assert.deepEqual(fallbackStatus.declaredFeatures, []);

  const reportsBeforeDueRefresh = statusWrites.length;
  await agent.writeNodeStatus(signal);
  assert.equal(statusWrites.length, reportsBeforeDueRefresh + 1);
  assert.equal(agent.nodeStatusReportDelayMs, 0);
});

test("status refreshes run one after another, and those that wait share one write", async () => {
  let releaseFirst!: () => void;
  let markFirstStarted!: () => void;
  const firstStarted = new Promise<void>((resolve) => { markFirstStarted = resolve; });
  const firstGate = new Promise<void>((resolve) => { releaseFirst = resolve; });
  let writes = 0;
  const agent = Object.assign(Object.create(NodeAgent.prototype) as object, {
    nodeStatusUpdate: Promise.resolve(),
    async writeNodeStatus() {
      writes += 1;
      if (writes === 1) {
        markFirstStarted();
        await firstGate;
      }
    },
  }) as unknown as { updateNodeStatus(signal: AbortSignal): Promise<void> };
  const signal = new AbortController().signal;
  const first = agent.updateNodeStatus(signal);
  await firstStarted;
  const waiting = [agent.updateNodeStatus(signal), agent.updateNodeStatus(signal), agent.updateNodeStatus(signal)];
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(writes, 1);
  releaseFirst();
  await Promise.all([first, ...waiting]);
  assert.equal(writes, 2);
});

test("NodeAgent close releases its active services and runtime clients", () => {
  const closed: string[] = [];
  const agent = Object.assign(Object.create(NodeAgent.prototype) as object, {
    clusterDns: { close() { closed.push("dns"); } },
    statsServer: { close() { closed.push("stats"); } },
    csiPlugins: { close() { closed.push("csi"); } },
    draPlugins: { close() { closed.push("dra"); } },
    podResources: { close() { closed.push("pod-resources"); } },
    deviceManager: { close() { closed.push("devices"); } },
    cri: { close() { closed.push("cri"); } },
  }) as unknown as { close(): void };
  agent.close();
  assert.deepEqual(closed, ["dns", "stats", "csi", "dra", "pod-resources", "devices", "cri"]);
});
