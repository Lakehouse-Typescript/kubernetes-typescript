import assert from "node:assert/strict";
import { tmpdir } from "node:os";
import test from "node:test";
import type { KubernetesObject } from "../src/api/types.js";
import { PodRuntimeReconciler } from "../src/node/pod-runtime-reconciler.js";

const uidLabel = "io.kubernetes.pod.uid";
const nameLabel = "io.kubernetes.container.name";
const nodeLabel = "kubernetes-typescript.io/node-name";

function pod(uid: string, priority = 0): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { uid, name: uid, namespace: "default", creationTimestamp: "2024-01-01T00:00:00Z" },
    spec: { nodeName: "node-1", priority, containers: [{ name: "app", resources: { requests: { memory: "100", "ephemeral-storage": "1Ki" },
      limits: { "ephemeral-storage": "1Ki" } } }] },
    status: { phase: "Running", containerStatuses: [{ name: "app", state: { running: { startedAt: "2024-01-02T00:00:00Z" } } }] } };
}

function stat(uid: string, bytes: string) {
  return { attributes: { id: uid + "-container", labels: { [uidLabel]: uid, [nameLabel]: "app" } },
    cpu: { timestamp: "1704067200000000000", usage_core_nano_seconds: { value: "100" }, usage_nano_cores: { value: "25" } },
    memory: { working_set_bytes: { value: "200" }, rss_bytes: { value: "150" } },
    writable_layer: { fs_id: { mountpoint: tmpdir() }, used_bytes: { value: bytes }, inodes_used: { value: "3" } },
    swap: { swap_usage_bytes: { value: "4" } } };
}

test("node statistics combine CRI, filesystem and volume reports for active Pods", async () => {
  const current = pod("web");
  const instance = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    nodeName: "node-1", activePods: new Map([["web", current]]),
    csiVolumeReportsByPod: new Map([["web", { reports: { stats: [{ name: "data", time: "2024-01-01T00:00:00Z", usedBytes: 42n }] } }],
      ["old", { reports: { stats: [{ name: "old" }] } }]]),
    cri: {
      async listContainerStats() { return { stats: [stat("web", "123"), stat("old", "456"), { attributes: {} }] }; },
      async listPodSandboxStats() { return { stats: [{ attributes: { labels: { [uidLabel]: "web" } }, linux: {
        network: { timestamp: "1704067200000000000", default_interface: { name: "eth0", rx_bytes: { value: "9" } },
          interfaces: [{ name: "eth0", tx_bytes: { value: "7" } }, {}] }, process: { process_count: { value: "5" } },
        cpu: { usage_nano_cores: { value: "30" } }, memory: { available_bytes: { value: "500" } },
      } }] }; },
    },
  }) as unknown as PodRuntimeReconciler;
  const summary = await instance.nodeStatsSummary("2023-01-01T00:00:00Z") as {
    node: { nodeName: string }; pods: Array<{ podRef: { uid: string }; startTime: string; containers: Array<{
      startTime: string; cpu: { usageNanoCores: bigint }; memory: { workingSetBytes: bigint };
      rootfs: { usedBytes: bigint; capacityBytes: bigint }; swap: { swapUsageBytes: bigint };
    }>; network: { name: string; rxBytes: bigint }; process_stats: { processCount: bigint }; volume: Array<{ usedBytes: bigint }> }>;
  };
  assert.equal(summary.node.nodeName, "node-1");
  assert.equal(summary.pods.length, 1);
  const row = summary.pods[0]!;
  assert.equal(row.podRef.uid, "web");
  assert.equal(row.containers[0]?.startTime, "2024-01-02T00:00:00Z");
  assert.equal(row.containers[0]?.cpu.usageNanoCores, 25n);
  assert.equal(row.containers[0]?.memory.workingSetBytes, 200n);
  assert.equal(row.containers[0]?.rootfs.usedBytes, 123n);
  assert.ok(row.containers[0]!.rootfs.capacityBytes > 0n);
  assert.equal(row.containers[0]?.swap.swapUsageBytes, 4n);
  assert.equal(row.network.name, "eth0");
  assert.equal(row.network.rxBytes, 9n);
  assert.equal(row.process_stats.processCount, 5n);
  assert.equal(row.volume[0]?.usedBytes, 42n);
  assert.equal(instance.csiVolumeStats().length, 1);
  assert.equal(instance.resourceMetricsAvailable(), true);
});

test("CRI statistics failures are reported once and recover on the next successful sample", async (context) => {
  const errors: unknown[][] = [];
  context.mock.method(console, "error", (...args: unknown[]) => { errors.push(args); });
  let failing = true;
  const instance = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    nodeName: "node-1", activePods: new Map([["web", pod("web")]]), csiVolumeReportsByPod: new Map(),
    cri: { async listContainerStats() { if (failing) throw new Error("runtime unavailable"); return { stats: [] }; },
      async listPodSandboxStats() { if (failing) throw new Error("sandbox unavailable"); return { stats: [] }; } },
  }) as unknown as PodRuntimeReconciler;
  await instance.nodeStatsSummary("start");
  await instance.nodeStatsSummary("start");
  assert.equal(instance.resourceMetricsAvailable(), false);
  assert.equal(errors.length, 2);
  failing = false;
  await instance.nodeStatsSummary("start");
  assert.equal(instance.resourceMetricsAvailable(), true);
  failing = true;
  await instance.nodeStatsSummary("start");
  assert.equal(errors.length, 4);
});

test("local storage limits evict the relevant Pod and retain sampled usage", async () => {
  const pods = [pod("empty"), pod("container"), pod("total"), pod("critical", 2_000_000_000)];
  const evicted: Array<[string | undefined, string]> = [];
  const instance = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    nodeName: "node-1", podLogsDirectory: tmpdir(),
    cri: { async listContainerStats() { return { stats: [stat("empty", "10"), stat("container", "1100"), stat("total", "800"), stat("critical", "9000")] }; },
      async containerStatus() { return { status: { log_path: "app/0.log" } }; } },
    volumeManager: { async pathUsage() { return 10n; }, async localVolumeUsage(current: KubernetesObject) {
      const uid = current.metadata.uid;
      return uid === "empty" || uid === "total" ? [{ name: "scratch", kind: "emptyDir", usedBytes: 300n,
        sizeLimitBytes: uid === "empty" ? 200n : 500n }] : [];
    } },
    async evictPod(current: KubernetesObject, reason: string) { evicted.push([current.metadata.uid, reason]); },
  }) as unknown as PodRuntimeReconciler;
  const usage = await instance.enforceLocalStorageLimits(pods);
  assert.deepEqual(evicted.map(([uid]) => uid), ["empty", "container", "total"]);
  assert.match(evicted[0]![1], /EmptyDir/);
  assert.match(evicted[1]![1], /Container app/);
  assert.match(evicted[2]![1], /Pod ephemeral-storage/);
  assert.deepEqual(usage.get("total"), { memoryBytes: 200n, imageFilesystemBytes: 800n, nodeFilesystemBytes: 310n });
  const aborted = AbortSignal.abort();
  assert.equal((await instance.enforceLocalStorageLimits(pods, aborted)).size, 0);
});

test("node pressure selects eligible Pods by resource usage and priority", async () => {
  const candidates = [pod("critical", 2_000_000_000), pod("low"), pod("high", 100), pod("busy", 200)];
  const evicted: Array<[string | undefined, string]> = [];
  const instance = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    nodeName: "node-1", evictionsInProgress: new Set(), evictedPods: new Set(),
    async evictPod(current: KubernetesObject, reason: string) { evicted.push([current.metadata.uid, reason]); },
  }) as unknown as PodRuntimeReconciler;
  const usage = new Map([
    ["low", { memoryBytes: 50n, imageFilesystemBytes: 0n, nodeFilesystemBytes: 0n }],
    ["high", { memoryBytes: 90n, imageFilesystemBytes: 0n, nodeFilesystemBytes: 0n }],
    ["busy", { memoryBytes: 200n, imageFilesystemBytes: 2000n, nodeFilesystemBytes: 2000n }],
  ]);
  for (const resource of ["memory", "nodefs", "imagefs", "pid"] as const) {
    await instance.evictForNodePressure(candidates, resource, usage, new Map([["low", 1], ["high", 2], ["busy", 5]]));
  }
  assert.deepEqual(evicted.map(([uid]) => uid), ["busy", "busy", "busy", "low"]);
  assert.match(evicted[3]![1], /process ID capacity/);
  await instance.evictForNodePressure(candidates, "memory", usage, new Map(), AbortSignal.abort());
  assert.equal(evicted.length, 4);
});

test("CPU sets are updated only when a running container's allocation changes", async () => {
  let cpus = "0-1";
  const updates: Array<{ container_id: string; linux: { cpuset_cpus: string } }> = [];
  const lastCpuSets = new Map([["stale", "2"]]);
  const instance = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    activePods: new Map([["web", pod("web")]]), lastCpuSets,
    cpuManager: { affinity() { return cpus; } },
    cri: { async listContainers() { return { containers: [
      { id: "container", labels: { [uidLabel]: "web" }, metadata: { name: "app" } },
      { id: "other", labels: { [uidLabel]: "old" }, metadata: { name: "app" } },
    ] }; }, async updateContainerResources(request: { container_id: string; linux: { cpuset_cpus: string } }) { updates.push(request); } },
  }) as unknown as PodRuntimeReconciler;
  await instance.reconcileCpuSets();
  await instance.reconcileCpuSets();
  cpus = "2-3";
  await instance.reconcileCpuSets();
  await instance.reconcileCpuSets(AbortSignal.abort());
  assert.deepEqual(updates.map((entry) => entry.linux.cpuset_cpus), ["0-1", "2-3"]);
  assert.equal(lastCpuSets.has("stale"), false);
});

test("running Pods include owned sandboxes and their running containers", async () => {
  const metadata = (uid: string) => ({ uid, name: uid, namespace: "default" });
  const instance = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    nodeName: "node-1", cri: {
      async listPodSandboxes() { return { items: [
        { id: "ready", metadata: metadata("web"), labels: { [nodeLabel]: "node-1" }, state: "SANDBOX_READY" },
        { id: "stopping", metadata: metadata("old"), labels: { [nodeLabel]: "node-1" }, state: "SANDBOX_NOTREADY" },
        { id: "remote", metadata: metadata("remote"), labels: { [nodeLabel]: "node-2" }, state: "SANDBOX_READY" },
        { id: "invalid", metadata: null, labels: { [nodeLabel]: "node-1" }, state: "SANDBOX_READY" },
      ] }; },
      async listContainers() { return { containers: [
        { pod_sandbox_id: "ready", metadata: { name: "app" }, state: "CONTAINER_RUNNING", image: { image: "web:v1" } },
        { pod_sandbox_id: "stopping", metadata: { name: "sidecar" }, state: "CONTAINER_RUNNING" },
        { pod_sandbox_id: "remote", metadata: { name: "app" }, state: "CONTAINER_RUNNING" },
        { pod_sandbox_id: "ready", metadata: { name: "done" }, state: "CONTAINER_EXITED" },
      ] }; },
    },
  }) as unknown as PodRuntimeReconciler;
  const pods = await instance.runningPods();
  assert.deepEqual(pods.map((entry) => [entry.metadata.uid, entry.spec?.containers]), [
    ["web", [{ name: "app", image: "web:v1" }]], ["old", [{ name: "sidecar", image: "" }]],
  ]);
});
