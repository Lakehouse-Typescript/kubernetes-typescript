import assert from "node:assert/strict";
import { tmpdir } from "node:os";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import { PodRuntimeReconciler } from "../../../src/node/pod-runtime-reconciler.js";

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
    csiVolumeReportsByPod: new Map([["web", { reports: { stats: [{ name: "data", time: "2024-01-01T00:00:00Z",
      availableBytes: 80n, capacityBytes: 100n, usedBytes: 42n, inodesFree: 9n, inodes: 12n, inodesUsed: 3n,
      pvcRef: { name: "claim", namespace: "default" } }, { name: "metadata-only", time: "2024-01-02T00:00:00Z" }] } }],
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
    }>; network: { name: string; rxBytes: bigint }; process_stats: { processCount: bigint }; volume: Array<{
      name: string; time: string; availableBytes?: bigint; capacityBytes?: bigint; usedBytes?: bigint;
      inodesFree?: bigint; inodes?: bigint; inodesUsed?: bigint; pvcRef?: { name: string; namespace: string };
    }> }>;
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
  assert.deepEqual(row.volume[0], {
    name: "data", time: "2024-01-01T00:00:00Z", availableBytes: 80n, capacityBytes: 100n, usedBytes: 42n,
    inodesFree: 9n, inodes: 12n, inodesUsed: 3n, pvcRef: { name: "claim", namespace: "default" },
  });
  assert.deepEqual(row.volume[1], { name: "metadata-only", time: "2024-01-02T00:00:00Z" });
  assert.equal(instance.csiVolumeStats().length, 2);
  assert.equal(instance.resourceMetricsAvailable(), true);
});

test("resource-only node statistics retain resource metrics and omit storage and network data", async () => {
  const current = pod("metrics");
  current.status!.initContainerStatuses = [
    { name: "app", state: { running: { startedAt: "init-start" } } },
    { name: "init-1" }, { name: "init-2" }, { name: "init-3" }, { name: "init-4" }, { name: "init-5" },
  ];
  current.status!.containerStatuses = [
    { name: "app", state: { running: { startedAt: "regular-start" } } },
    { name: "worker", state: { running: { startedAt: "worker-start" } } },
  ];
  const worker = stat("metrics", "999");
  worker.attributes.labels[nameLabel] = "worker";
  const instance = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    nodeName: "node-1", activePods: new Map([["metrics", current]]),
    csiVolumeReportsByPod: new Map([["metrics", { reports: { stats: [{ name: "data", usedBytes: 9n }] } }]]),
    cri: {
      async listContainerStats() { return { stats: [stat("metrics", "123"), worker] }; },
      async listPodSandboxStats() { return { stats: [{ attributes: { labels: { [uidLabel]: "metrics" } }, linux: {
        cpu: { usage_nano_cores: { value: "30" } }, memory: { available_bytes: { value: "500" } },
        network: { default_interface: { name: "eth0", rx_bytes: { value: "9" } } },
        process: { process_count: { value: "5" } },
      } }] }; },
    },
  }) as unknown as PodRuntimeReconciler;

  const summary = await instance.nodeStatsSummary("begin", true) as {
    pods: Array<{ containers: Array<{ name: string; startTime: string; cpu?: unknown; memory?: unknown; rootfs?: unknown }>;
      cpu?: unknown; memory?: unknown; network?: unknown; process_stats?: unknown; volume?: unknown }>;
  };
  assert.equal(summary.pods[0]?.containers[0]?.startTime, "init-start");
  assert.equal(summary.pods[0]?.containers[1]?.startTime, "worker-start");
  assert.ok(summary.pods[0]?.containers[0]?.cpu);
  assert.ok(summary.pods[0]?.containers[0]?.memory);
  assert.equal(summary.pods[0]?.containers[0]?.rootfs, undefined);
  assert.ok(summary.pods[0]?.cpu);
  assert.ok(summary.pods[0]?.memory);
  assert.equal(summary.pods[0]?.network, undefined);
  assert.equal(summary.pods[0]?.process_stats, undefined);
  assert.equal(summary.pods[0]?.volume, undefined);
});

test("node statistics omit empty CRI values and retain optional counters", async () => {
  const current = pod("sparse");
  const instance = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    nodeName: "node-1", activePods: new Map([["sparse", current]]), csiVolumeReportsByPod: new Map(),
    cri: {
      async listContainerStats() { return { stats: [
        { attributes: { labels: { [uidLabel]: "sparse", [nameLabel]: "empty" } },
          memory: { timestamp: "1704067200000000000", usage_bytes: { value: "21" },
            page_faults: { value: "4" }, major_page_faults: { value: "1" } },
          writable_layer: { fs_id: { mountpoint: "" } } },
        { attributes: { labels: { [uidLabel]: "sparse", [nameLabel]: "measured" } }, memory: {},
          writable_layer: { fs_id: { mountpoint: "" }, used_bytes: { value: "5" }, inodes_used: { value: "2" } } },
      ] }; },
      async listPodSandboxStats() { return { stats: [
        { attributes: { labels: { [uidLabel]: "sparse" } }, linux: {} },
        { attributes: { labels: { [uidLabel]: "sparse" } }, linux: { network: { timestamp: "1704067200000000000" } } },
        { attributes: { labels: { [uidLabel]: "sparse" } }, linux: { network: {
          default_interface: { name: "eth0", rx_errors: { value: "2" }, tx_errors: { value: "3" } },
          interfaces: [{ name: "eth1" }],
        } } },
      ] }; },
    },
  }) as unknown as PodRuntimeReconciler;

  const summary = await instance.nodeStatsSummary("begin") as {
    pods: Array<{ containers: Array<Record<string, unknown>>; network: Record<string, unknown> }>;
  };
  const containers = summary.pods[0]!.containers;
  const empty = containers.find((container) => container.name === "empty")!;
  const measured = containers.find((container) => container.name === "measured")!;
  assert.deepEqual(empty.memory, {
    time: "2024-01-01T00:00:00.000Z", usageBytes: 21n, pageFaults: 4n, majorPageFaults: 1n,
  });
  assert.equal(empty.rootfs, undefined);
  const rootfs = measured.rootfs as Record<string, unknown>;
  assert.equal(typeof rootfs.time, "string");
  assert.equal(rootfs.usedBytes, 5n);
  assert.equal(rootfs.inodesUsed, 2n);
  assert.equal(summary.pods[0]?.network.name, "eth0");
  assert.equal(summary.pods[0]?.network.rxErrors, 2n);
  assert.equal(summary.pods[0]?.network.txErrors, 3n);
  assert.deepEqual(summary.pods[0]?.network.interfaces, [{ name: "eth1" }]);
});

test("CRI statistics fall back for zero, malformed, and out-of-range timestamps", async () => {
  const current = pod("timestamp-boundaries");
  const container = stat("timestamp-boundaries", "0");
  container.cpu.timestamp = "0";
  container.cpu.usage_core_nano_seconds = { value: "-1" };
  container.memory = Object.assign(container.memory, { timestamp: "9".repeat(400),
    available_bytes: { value: "not-an-integer" }, working_set_bytes: { value: "200" } });
  const instance = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    nodeName: "node-1", activePods: new Map([["timestamp-boundaries", current]]), csiVolumeReportsByPod: new Map(),
    cri: {
      async listContainerStats() { return { stats: [container] }; },
      async listPodSandboxStats() { return { stats: [{ attributes: { labels: { [uidLabel]: "timestamp-boundaries" } }, linux: {
        network: { timestamp: "9000000000000000000000", default_interface: { name: "eth0" } },
      } }] }; },
    },
  }) as unknown as PodRuntimeReconciler;

  const summary = await instance.nodeStatsSummary("fallback-time") as {
    pods: Array<{ containers: Array<{ cpu: { time: string; usageCoreNanoSeconds?: bigint };
      memory: { time: string; availableBytes?: bigint } }>; network: { time: string } }>;
  };
  const sampleTimes = [summary.pods[0]?.containers[0]?.cpu.time, summary.pods[0]?.containers[0]?.memory.time,
    summary.pods[0]?.network.time].map((time) => Date.parse(time ?? ""));
  assert.ok(sampleTimes.every((time) => Number.isFinite(time) && Math.abs(Date.now() - time) < 10_000));
  assert.equal(summary.pods[0]?.containers[0]?.cpu.usageCoreNanoSeconds, undefined);
  assert.equal(summary.pods[0]?.containers[0]?.memory.availableBytes, undefined);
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

test("unavailable storage samples do not evict Pods using incomplete totals", async (context) => {
  const errors: unknown[][] = [];
  context.mock.method(console, "error", (...args: unknown[]) => { errors.push(args); });
  const pods = [pod("status-failed"), pod("missing-id"), pod("unreadable"), pod("volume-failed"), pod("valid"), pod("remote"), pod("finished")];
  pods[5]!.spec!.nodeName = "other";
  pods[6]!.status!.phase = "Succeeded";
  const evicted: string[] = [];
  const instance = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    nodeName: "node-1", podLogsDirectory: tmpdir(),
    cri: {
      async listContainerStats() {
        const stats = ["status-failed", "missing-id", "unreadable", "valid"].map((uid) => stat(uid, "2000"));
        stats[1]!.attributes.id = "";
        return { stats };
      },
      async containerStatus({ container_id }: { container_id: string }) {
        if (container_id.startsWith("status-failed")) throw new Error("container disappeared");
        return { status: { log_path: container_id.startsWith("unreadable") ? "/unreadable/0.log" : "" } };
      },
    },
    volumeManager: {
      async pathUsage(directory: string) { if (directory === "/unreadable") throw new Error("unavailable"); return 10n; },
      async localVolumeUsage(current: KubernetesObject) {
        if (current.metadata.uid === "volume-failed") throw new Error("volume unavailable");
        return [];
      },
    },
    async evictPod(current: KubernetesObject) { evicted.push(String(current.metadata.uid)); },
  }) as unknown as PodRuntimeReconciler;
  const usage = await instance.enforceLocalStorageLimits(pods);
  assert.deepEqual(evicted, ["valid"]);
  for (const uid of ["status-failed", "missing-id", "unreadable"]) {
    assert.equal(usage.get(uid)?.imageFilesystemBytes, 2000n);
    assert.equal(usage.get(uid)?.nodeFilesystemBytes, undefined);
  }
  assert.equal(usage.get("valid")?.nodeFilesystemBytes, 10n);
  assert.equal(errors.length, 1);
});

test("malformed CRI byte counters contribute zero to local storage accounting", async () => {
  const current = pod("malformed-bytes");
  const sample = stat("malformed-bytes", "10");
  (sample.writable_layer.used_bytes as unknown as { value: unknown }).value = [];
  const instance = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    nodeName: "node-1", podLogsDirectory: tmpdir(),
    cri: {
      async listContainerStats() { return { stats: [sample] }; },
      async containerStatus() { return { status: { log_path: "" } }; },
    },
    volumeManager: { async pathUsage() { return 0n; }, async localVolumeUsage() { return []; } },
  }) as unknown as PodRuntimeReconciler;
  const usage = await instance.enforceLocalStorageLimits([current]);
  assert.equal(usage.get("malformed-bytes")?.imageFilesystemBytes, 0n);
});

test("unparseable CRI byte counters contribute zero to local storage accounting", async () => {
  const current = pod("unparseable-bytes");
  const instance = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    nodeName: "node-1", podLogsDirectory: tmpdir(),
    cri: {
      async listContainerStats() { return { stats: [stat("unparseable-bytes", "not-a-number")] }; },
      async containerStatus() { return { status: { log_path: "" } }; },
    },
    volumeManager: { async pathUsage() { return 0n; }, async localVolumeUsage() { return []; } },
  }) as unknown as PodRuntimeReconciler;

  const usage = await instance.enforceLocalStorageLimits([current]);

  assert.equal(usage.get("unparseable-bytes")?.imageFilesystemBytes, 0n);
});

test("zero CRI byte counters stay at zero in local storage accounting", async () => {
  const current = pod("zero-bytes");
  const instance = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    nodeName: "node-1", podLogsDirectory: tmpdir(),
    cri: {
      async listContainerStats() { return { stats: [stat("zero-bytes", "0")] }; },
      async containerStatus() { return { status: { log_path: "" } }; },
    },
    volumeManager: { async pathUsage() { return 0n; }, async localVolumeUsage() { return []; } },
  }) as unknown as PodRuntimeReconciler;

  const usage = await instance.enforceLocalStorageLimits([current]);

  assert.equal(usage.get("zero-bytes")?.imageFilesystemBytes, 0n);
});

test("local storage accounting skips incomplete identities and stops when sampling is cancelled", async () => {
  const current = pod("fallback-name");
  current.spec!.containers = [{ resources: { limits: { "ephemeral-storage": "1Ki" } } }];
  const fallback = stat("fallback-name", "10");
  delete (fallback.attributes.labels as Record<string, string | undefined>)[nameLabel];
  Object.assign(fallback.attributes, { id: undefined, metadata: { name: "app" } });
  const emptyName = stat("fallback-name", "50");
  emptyName.attributes.labels[nameLabel] = "";
  const malformed = { attributes: null };
  const missingIdentity: KubernetesObject = { apiVersion: "v1", kind: "Pod",
    metadata: { uid: "missing-fields", name: "missing-fields", namespace: "default" } };
  const instance = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    nodeName: "node-1", podLogsDirectory: tmpdir(),
    cri: { async listContainerStats() { return { stats: [malformed, fallback, emptyName] }; } },
    volumeManager: { async localVolumeUsage() { return []; } },
  }) as unknown as PodRuntimeReconciler;
  const clearCacheTimer = (reconciler: PodRuntimeReconciler) => {
    const cache = (reconciler as unknown as { containerLogPaths?: { expiry: NodeJS.Timeout } }).containerLogPaths;
    if (cache !== undefined) clearTimeout(cache.expiry);
  };
  try {
    const usage = await instance.enforceLocalStorageLimits([current, missingIdentity]);
    assert.deepEqual(usage.get("fallback-name"), { memoryBytes: 200n, imageFilesystemBytes: 10n });
    assert.equal(usage.has("missing-fields"), false);
  } finally {
    clearCacheTimer(instance);
  }

  const controller = new AbortController();
  const cancelled = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    nodeName: "node-1", podLogsDirectory: tmpdir(),
    cri: { async listContainerStats() { controller.abort(); return { stats: [stat("cancelled-after-stats", "10")] }; },
      async containerStatus() { assert.fail("cancelled sampling should not inspect container logs"); } },
    volumeManager: { async localVolumeUsage() { return []; } },
  }) as unknown as PodRuntimeReconciler;
  try {
    assert.equal((await cancelled.enforceLocalStorageLimits([pod("cancelled-after-stats")], controller.signal)).size, 0);
  } finally {
    clearCacheTimer(cancelled);
  }
});

test("local storage accounting reuses cached logs and ignores orphan stats during lookup", async () => {
  const cachedPod = pod("cached-logs");
  const withoutStats = pod("no-stats");
  const cachedSample = stat("cached-logs", "100");
  cachedSample.attributes.id = "cached-container-id";
  const orphanSample = stat("orphan", "50");
  orphanSample.attributes.id = "orphan-container-id";
  const cachedKey = "cached-logs\0cached-container-id\0app";
  const paths = new Map<string, string | undefined>([
    [cachedKey, "/cached/0.log"],
    ["stale\0container-id\0app", "/stale/0.log"],
  ]);
  const expiry = setTimeout(() => undefined, 60_000);
  expiry.unref();
  const instance = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    nodeName: "node-1", podLogsDirectory: tmpdir(),
    containerLogPaths: { active: true, expiresAt: Date.now() + 30_000, paths, expiry },
    cri: { async listContainerStats() { return { stats: [cachedSample, orphanSample] }; },
      async containerStatus() { assert.fail("cached or orphan log paths should not trigger status calls"); } },
    volumeManager: { async pathUsage() { return 10n; }, async localVolumeUsage() { return []; } },
  }) as unknown as PodRuntimeReconciler;

  try {
    const usage = await instance.enforceLocalStorageLimits([cachedPod, withoutStats]);
    assert.equal(paths.size, 1);
    assert.equal(paths.has(cachedKey), true);
    assert.deepEqual(usage.get("cached-logs"), { memoryBytes: 200n, imageFilesystemBytes: 100n, nodeFilesystemBytes: 10n });
    assert.deepEqual(usage.get("no-stats"), { memoryBytes: 0n, imageFilesystemBytes: 0n, nodeFilesystemBytes: 0n });
    assert.equal(usage.get("orphan")?.imageFilesystemBytes, 50n);
  } finally {
    clearTimeout(expiry);
  }
});

test("local storage accounting stops before the next Pod after cancellation during volume lookup", async () => {
  const controller = new AbortController();
  const first = pod("first-volume");
  const second = pod("second-volume");
  const instance = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    nodeName: "node-1", podLogsDirectory: tmpdir(),
    cri: { async listContainerStats() { return { stats: [] }; } },
    volumeManager: { async localVolumeUsage(current: KubernetesObject) {
      if (current.metadata.uid === "first-volume") controller.abort();
      return [];
    } },
  }) as unknown as PodRuntimeReconciler;
  try {
    const usage = await instance.enforceLocalStorageLimits([first, second], controller.signal);
    assert.equal(usage.has("first-volume"), true);
    assert.equal(usage.has("second-volume"), false);
  } finally {
    const cache = (instance as unknown as { containerLogPaths?: { expiry: NodeJS.Timeout } }).containerLogPaths;
    if (cache !== undefined) clearTimeout(cache.expiry);
  }
});

test("container status cancellation propagates during local storage usage sampling", async () => {
  const current = pod("cancelled-log");
  const controller = new AbortController();
  const instance = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    nodeName: "node-1", podLogsDirectory: tmpdir(),
    cri: {
      async listContainerStats() { return { stats: [stat("cancelled-log", "10")] }; },
      async containerStatus() { controller.abort(); throw new Error("request cancelled"); },
    },
    volumeManager: { async pathUsage() { return 10n; }, async localVolumeUsage() { return []; } },
  }) as unknown as PodRuntimeReconciler;
  await assert.rejects(instance.enforceLocalStorageLimits([current], controller.signal), /request cancelled/);
});

test("local storage accounting includes restartable init containers and deduplicates log directories", async () => {
  const sidecar = pod("sidecar"), restarted = pod("restarted"), incomplete = pod("incomplete");
  sidecar.spec!.initContainers = [{ name: "helper", restartPolicy: "Always",
    resources: { limits: { "ephemeral-storage": "1Ki" } } }];
  (restarted.spec!.containers as Array<{ resources: { limits: Record<string, string> } }>)[0]!.resources.limits["ephemeral-storage"] = "2Ki";
  incomplete.spec!.containers = [{ name: "app" }, { name: "other" }];
  incomplete.spec!.initContainers = [{ name: "setup", resources: { limits: { "ephemeral-storage": "1Ki" } } }];
  incomplete.status!.containerStatuses = [{ name: "app", state: { running: {} } }, { name: "other", state: { running: {} } }];
  const sidecarStat = stat("sidecar", "1100");
  sidecarStat.attributes.labels[nameLabel] = "helper";
  const first = stat("restarted", "900"), second = stat("restarted", "900");
  first.attributes.id = "old";
  second.attributes.id = "new";
  const evictions: Array<[string | undefined, string]> = [], directories: string[] = [];
  const instance = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    nodeName: "node-1", podLogsDirectory: tmpdir(),
    cri: { async listContainerStats() { return { stats: [sidecarStat, first, second, stat("incomplete", "5000")] }; },
      async containerStatus({ container_id }: { container_id: string }) {
        return { status: { log_path: container_id === "old" ? "app/0.log" : container_id === "new" ? "app/1.log" : "/logs/0.log" } };
      } },
    volumeManager: { async pathUsage(directory: string) { directories.push(directory); return directory.endsWith("/app") ? 300n : 10n; },
      async localVolumeUsage() { return []; } },
    async evictPod(current: KubernetesObject, reason: string) { evictions.push([current.metadata.uid, reason]); },
  }) as unknown as PodRuntimeReconciler;
  const usage = await instance.enforceLocalStorageLimits([sidecar, restarted, incomplete]);
  assert.deepEqual(evictions.map(([uid]) => uid), ["sidecar", "restarted"]);
  assert.match(evictions[0]![1], /Container helper/);
  assert.match(evictions[1]![1], /Container app/);
  assert.equal(directories.filter((path) => path.endsWith("/app")).length, 1);
  assert.equal(usage.get("restarted")?.nodeFilesystemBytes, 300n);
  assert.equal(usage.get("incomplete")?.imageFilesystemBytes, 5000n);
});

test("Pod storage limits include init-container peaks and Pod overhead", async () => {
  const current = pod("pod-limit");
  current.spec!.containers = [{ name: "app", resources: { limits: { "ephemeral-storage": "1Ki" } } }];
  current.spec!.initContainers = [
    { name: "sidecar", restartPolicy: "Always", resources: { limits: { "ephemeral-storage": "200" } } },
    { name: "setup", resources: { limits: { "ephemeral-storage": "1Ki" } } },
    { name: "unlimited-setup" },
  ];
  current.spec!.overhead = { "ephemeral-storage": "100" };
  const sidecar = stat("pod-limit", "100");
  sidecar.attributes.labels[nameLabel] = "sidecar";
  const setup = stat("pod-limit", "650");
  setup.attributes.labels[nameLabel] = "setup";
  const evictions: Array<[string | undefined, string]> = [];
  const instance = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    nodeName: "node-1", podLogsDirectory: tmpdir(),
    cri: { async listContainerStats() { return { stats: [stat("pod-limit", "600"), sidecar, setup] }; },
      async containerStatus() { return { status: { log_path: "" } }; } },
    volumeManager: { async pathUsage() { return 0n; }, async localVolumeUsage() { return []; } },
    async evictPod(candidate: KubernetesObject, reason: string) { evictions.push([candidate.metadata.uid, reason]); },
  }) as unknown as PodRuntimeReconciler;

  await instance.enforceLocalStorageLimits([current]);

  assert.equal(evictions.length, 1);
  assert.equal(evictions[0]?.[0], "pod-limit");
  assert.match(evictions[0]?.[1] ?? "", /Pod ephemeral-storage usage 1350 bytes exceeds its limit of 1324 bytes/);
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

  const missingCounts = [pod("unknown-a"), pod("unknown-b"), pod("known-count")];
  await instance.evictForNodePressure(missingCounts, "pid", new Map(), new Map([["known-count", 5]]));
  assert.equal(evicted.at(-1)?.[0], "unknown-a");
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

test("CPU set reconciliation reports failures and stops quietly after cancellation", async (context) => {
  const logged: unknown[][] = [];
  context.mock.method(console, "error", (...args: unknown[]) => { logged.push(args); });
  const activePods = new Map([["web", pod("web")]]);
  const lastCpuSets = new Map([["stale", "2"]]);
  const containers = [
    { id: "failed", labels: { [uidLabel]: "web" }, metadata: { name: "app" } },
    { id: "updated", labels: { [uidLabel]: "web" }, metadata: { name: "worker" } },
  ];
  const instance = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    activePods,
    lastCpuSets,
    cpuManager: { affinity(_uid: string, name: string) { return name === "app" ? "0-1" : "2-3"; } },
    cri: {
      async listContainers() { return { containers }; },
      async updateContainerResources(request: { container_id: string }) {
        if (request.container_id === "failed") throw new Error("CPU update failed");
      },
    },
  }) as unknown as PodRuntimeReconciler;

  await instance.reconcileCpuSets();
  assert.equal(logged.length, 1);
  assert.equal(lastCpuSets.has("failed"), false);
  assert.equal(lastCpuSets.get("updated"), "2-3");
  assert.equal(lastCpuSets.has("stale"), false);

  const controller = new AbortController();
  const cancelled = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    activePods,
    lastCpuSets: new Map<string, string>(),
    cpuManager: { affinity() { return "4-5"; } },
    cri: {
      async listContainers() { return { containers }; },
      async updateContainerResources() {
        controller.abort();
        throw new Error("CPU update cancelled");
      },
    },
  }) as unknown as PodRuntimeReconciler;
  await cancelled.reconcileCpuSets(controller.signal);
  assert.equal(logged.length, 1);
});

test("Pod resource plans allocate through CPU, device, and memory managers", async () => {
  const guaranteed: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "guaranteed", uid: "uid" }, spec: {
    containers: [{ name: "app", resources: { requests: { cpu: "1", memory: "1Gi" }, limits: { cpu: "1", memory: "1Gi" } } }],
  } };
  const calls: string[] = [];
  const memoryPlan = {
    allocateWithoutCpu() { calls.push("memory.allocateWithoutCpu"); },
    async commit() { calls.push("memory.commit"); },
  };
  const devicePlan = {
    allocateWithoutCpu(_memory: unknown) { calls.push("device.allocateWithoutCpu"); },
    async commit() { calls.push("device.commit"); },
  };
  const createRuntime = (cpuManager: unknown, deviceManager: unknown, memoryManager: unknown) => Object.assign(
    Object.create(PodRuntimeReconciler.prototype) as object,
    { resourceManagerOperations: Promise.resolve(), cpuManager, deviceManager, memoryManager, podQosOptions: {} },
  ) as unknown as { ensurePodResources(pod: KubernetesObject, signal?: AbortSignal): Promise<void> };

  const managed = createRuntime({ async ensurePod() { calls.push("cpu.ensurePod"); } },
    { plan() { calls.push("device.plan"); return devicePlan; } },
    { plan() { calls.push("memory.plan"); return memoryPlan; } });
  await managed.ensurePodResources(guaranteed);
  assert.deepEqual(calls, ["memory.plan", "device.plan", "cpu.ensurePod", "memory.commit", "device.commit"]);

  calls.length = 0;
  const deviceOnly = createRuntime(undefined, { plan() { return devicePlan; } }, { plan() { return memoryPlan; } });
  await deviceOnly.ensurePodResources(guaranteed);
  assert.deepEqual(calls, ["device.allocateWithoutCpu", "memory.commit", "device.commit"]);

  calls.length = 0;
  const memoryOnly = createRuntime(undefined, undefined, { plan() { return memoryPlan; } });
  await memoryOnly.ensurePodResources(guaranteed);
  assert.deepEqual(calls, ["memory.allocateWithoutCpu", "memory.commit"]);

  await assert.rejects(memoryOnly.ensurePodResources(guaranteed, AbortSignal.abort()), { name: "AbortError" });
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
