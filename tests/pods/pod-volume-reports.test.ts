import assert from "node:assert/strict";
import { link, mkdir, mkdtemp, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import type { KubernetesObject } from "../../src/api/types.js";
import { PodVolumeManager } from "../../src/node/pod-volume-manager.js";

test("CSI volume reports distinguish supported, updated and unavailable data", async (context) => {
  const calls: string[] = [];
  let unavailable = false;
  context.mock.method(console, "error", () => {});
  const driver = {
    supports: (capability: string) => ["GET_VOLUME_STATS", "GET_VOLUME_HEALTH"].includes(capability),
    async call(method: string) {
      calls.push(method);
      if (unavailable) throw new Error("driver unavailable");
      if (method === "NodeGetVolumeStats") return { usage: [
        { unit: "BYTES", available: 60, total: 100n, used: "40" },
        { unit: "INODES", available: "8", total: 10, used: 2n },
      ] };
      return { volume_health: { health_statuses: [
        { status: "DEGRADED", reason: "Replica", message: "One replica is rebuilding" },
        { status: "DEGRADED", reason: "Replica" }, { status: "UNKNOWN", reason: "ignored" },
      ] } };
    },
  };
  const instance = Object.assign(Object.create(PodVolumeManager.prototype) as object, {
    podDataDirectory: "/unused", async csiMountState() { return new Map([
      ["data", { name: "data", driver: "example.csi", volumeId: "volume", targetPath: "/unused/mount", stagePath: "/unused/stage" }],
      ["unknown", { name: "unknown", driver: "unknown.csi", volumeId: "unknown", targetPath: "/unused/unknown" }],
    ]); },
    nfsMounter: { async mountedTargetsWithin() { return []; } }, localMounter: { async mountedTargetsWithin() { return []; } },
    iscsiMounter: { async mountedTargetsWithin() { return []; } }, fibreChannelMounter: { async mountedTargetsWithin() { return []; } },
    flexMounter: { async metricVolumes() { return []; } }, csiPlugins: { getDriver(name: string) { return name === "example.csi" ? driver : undefined; } },
  }) as unknown as PodVolumeManager;
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { uid: "uid", name: "web", namespace: "default" },
    spec: { volumes: [{ name: "data", persistentVolumeClaim: { claimName: "claim" } }, { name: "unknown", csi: { driver: "unknown.csi" } }] } };
  const report = await instance.csiVolumeReports(pod, true);
  assert.deepEqual([...report.mountedNames].sort(), ["data", "unknown"]);
  assert.deepEqual([...report.driverKnownNames], ["data"]);
  assert.deepEqual([...report.statsUpdatedNames], ["data"]);
  assert.deepEqual(report.stats[0] && { ...report.stats[0], time: undefined }, {
    name: "data", time: undefined, pvcRef: { name: "claim", namespace: "default" },
    availableBytes: 60n, capacityBytes: 100n, usedBytes: 40n, inodesFree: 8n, inodes: 10n, inodesUsed: 2n,
  });
  assert.deepEqual(report.health.get("data"), [{ status: "Degraded", reason: "Replica", message: "One replica is rebuilding" }]);
  assert.deepEqual([...report.healthUpdatedNames], ["data"]);
  unavailable = true;
  const failed = await instance.csiVolumeReports(pod, false);
  assert.deepEqual([...failed.statsSupportedNames], ["data"]);
  assert.equal(failed.statsUpdatedNames.size, 0);
  assert.equal(failed.healthSupportedNames.size, 0);
  assert.deepEqual(calls, ["NodeGetVolumeStats", "NodeGetVolumeHealth", "NodeGetVolumeStats"]);
});

test("CSI volume reports contain malformed driver data and honor cancelled requests", async (context) => {
  context.mock.method(console, "error", () => {});
  const mounts = new Map([
    ["bad-stats", { name: "bad-stats", driver: "stats.csi", volumeId: "bad", targetPath: "/bad" }],
    ["unknown-units", { name: "unknown-units", driver: "stats.csi", volumeId: "unknown", targetPath: "/unknown" }],
    ["bad-health", { name: "bad-health", driver: "health.csi", volumeId: "health", targetPath: "/health" }],
    ["unsupported", { name: "unsupported", driver: "unsupported.csi", volumeId: "unsupported", targetPath: "/unsupported" }],
    ["missing-driver", { name: "missing-driver", driver: "missing.csi", volumeId: "missing", targetPath: "/missing" }],
  ]);
  const calls: string[] = [];
  const statsDriver = {
    supports(capability: string) { return capability === "GET_VOLUME_STATS"; },
    async call(method: string, request: Record<string, unknown>) {
      calls.push(method + ":" + String(request.volume_id));
      return request.volume_id === "bad" ? { usage: [{ unit: "BYTES", available: "bad", total: "10", used: "2" }] }
        : { usage: [{ unit: "UNRECOGNIZED", available: "1", total: "2", used: "1" }] };
    },
  };
  const healthDriver = {
    supports(capability: string) { return capability === "GET_VOLUME_HEALTH"; },
    async call(method: string) {
      calls.push(method + ":health");
      return method === "NodeGetVolumeHealth" ? { volume_health: { health_statuses: [
        { status: "INACCESSIBLE", reason: "NoPath" },
        { status: "INACCESSIBLE", reason: "NoPath", message: "duplicate" },
        { status: "HEALTHY", reason: "ignored" },
      ] } } : {};
    },
  };
  const instance = Object.assign(Object.create(PodVolumeManager.prototype) as object, {
    podDataDirectory: "/unused",
    async csiMountState() { return mounts; },
    nfsMounter: { async mountedTargetsWithin() { return []; } },
    localMounter: { async mountedTargetsWithin() { return []; } },
    iscsiMounter: { async mountedTargetsWithin() { return []; } },
    fibreChannelMounter: { async mountedTargetsWithin() { return []; } },
    flexMounter: { async metricVolumes() { return []; } },
    csiPlugins: { getDriver(name: string) {
      return name === "stats.csi" ? statsDriver : name === "health.csi" ? healthDriver
        : name === "unsupported.csi" ? { supports() { return false; }, async call() { throw new Error("unsupported"); } }
          : undefined;
    } },
  }) as unknown as PodVolumeManager;
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { uid: "uid", namespace: "ns" }, spec: { volumes: [] } };

  const report = await instance.csiVolumeReports(pod, true);
  assert.deepEqual([...report.driverKnownNames].sort(), ["bad-health", "bad-stats", "unknown-units", "unsupported"]);
  assert.deepEqual([...report.statsSupportedNames].sort(), ["bad-stats", "unknown-units"]);
  assert.deepEqual([...report.statsUpdatedNames], []);
  assert.deepEqual([...report.healthSupportedNames], ["bad-health"]);
  assert.deepEqual([...report.healthUpdatedNames], ["bad-health"]);
  assert.deepEqual(report.health.get("bad-health"), [{ status: "Inaccessible", reason: "NoPath" }]);
  assert.deepEqual(calls, ["NodeGetVolumeStats:bad", "NodeGetVolumeStats:unknown", "NodeGetVolumeHealth:health"]);

  const cancelled = await instance.csiVolumeReports(pod, true, AbortSignal.abort());
  assert.deepEqual([...cancelled.mountedNames].sort(), [...mounts.keys()].sort());
  assert.equal(cancelled.driverKnownNames.size, 0);

  const withoutUid = await instance.csiVolumeReports({ ...pod, metadata: { name: "no-uid" } }, true);
  assert.equal(withoutUid.mountedNames.size, 0);
});

test("CSI volume reports omit missing counters and contain negative counters", async (context) => {
  context.mock.method(console, "error", () => {});
  const mounts = new Map([
    ["missing", { name: "missing", driver: "stats.csi", volumeId: "missing", targetPath: "/missing" }],
    ["negative", { name: "negative", driver: "stats.csi", volumeId: "negative", targetPath: "/negative" }],
  ]);
  const driver = {
    supports: (capability: string) => capability === "GET_VOLUME_STATS",
    async call(_method: string, request: Record<string, unknown>) {
      return request.volume_id === "missing"
        ? { usage: [{ unit: "BYTES", available: null, total: undefined, used: null }] }
        : { usage: [{ unit: "BYTES", available: -1, total: 10, used: 1 }] };
    },
  };
  const instance = Object.assign(Object.create(PodVolumeManager.prototype) as object, {
    podDataDirectory: "/unused",
    async csiMountState() { return mounts; },
    nfsMounter: { async mountedTargetsWithin() { return []; } },
    localMounter: { async mountedTargetsWithin() { return []; } },
    iscsiMounter: { async mountedTargetsWithin() { return []; } },
    fibreChannelMounter: { async mountedTargetsWithin() { return []; } },
    flexMounter: { async metricVolumes() { return []; } },
    csiPlugins: { getDriver(name: string) { return name === "stats.csi" ? driver : undefined; } },
  }) as unknown as PodVolumeManager;
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { uid: "uid", namespace: "ns" },
    spec: { volumes: [{ name: "missing", csi: { driver: "stats.csi" } }, { name: "negative", csi: { driver: "stats.csi" } }] } };

  const report = await instance.csiVolumeReports(pod, false);
  assert.deepEqual([...report.statsSupportedNames].sort(), ["missing", "negative"]);
  assert.equal(report.statsUpdatedNames.size, 0);
  assert.equal(report.stats.length, 0);
});

test("CSI reports handle missing payloads, data-loss health, and absent claim references", async (context) => {
  context.mock.method(console, "error", () => {});
  const mounts = new Map([
    ["no-usage", { name: "no-usage", driver: "stats.csi", volumeId: "no-usage", targetPath: "/no-usage" }],
    ["data-loss", { name: "data-loss", driver: "health.csi", volumeId: "data-loss", targetPath: "/data-loss" }],
    ["missing-health", { name: "missing-health", driver: "health.csi", volumeId: "missing-health", targetPath: "/missing-health" }],
  ]);
  const statsDriver = {
    supports(capability: string) { return capability === "GET_VOLUME_STATS"; },
    async call() { return {}; },
  };
  const healthDriver = {
    supports(capability: string) { return capability === "GET_VOLUME_HEALTH"; },
    async call(_method: string, request: Record<string, unknown>) {
      return request.volume_id === "data-loss" ? { volume_health: { health_statuses: [
        null,
        { status: "DATA_LOSS" },
        { status: "INACCESSIBLE", message: 7 },
        { status: "UNKNOWN", reason: "ignored" },
      ] } } : {};
    },
  };
  const instance = Object.assign(Object.create(PodVolumeManager.prototype) as object, {
    podDataDirectory: "/unused",
    async csiMountState() { return mounts; },
    nfsMounter: { async mountedTargetsWithin() { return []; } },
    localMounter: { async mountedTargetsWithin() { return []; } },
    iscsiMounter: { async mountedTargetsWithin() { return []; } },
    fibreChannelMounter: { async mountedTargetsWithin() { return []; } },
    flexMounter: { async metricVolumes() { return []; } },
    csiPlugins: { getDriver(name: string) { return name === "stats.csi" ? statsDriver : name === "health.csi" ? healthDriver : undefined; } },
  }) as unknown as PodVolumeManager;

  const report = await instance.csiVolumeReports({
    apiVersion: "v1", kind: "Pod", metadata: { uid: "uid" }, spec: { volumes: [] },
  }, true);

  assert.deepEqual([...report.statsSupportedNames], ["no-usage"]);
  assert.equal(report.statsUpdatedNames.size, 0);
  assert.deepEqual([...report.healthSupportedNames].sort(), ["data-loss", "missing-health"]);
  assert.deepEqual([...report.healthUpdatedNames], ["data-loss"]);
  assert.deepEqual(report.health.get("data-loss"), [
    { status: "DataLoss", reason: "" },
    { status: "Inaccessible", reason: "" },
  ]);
});

test("NFS volume report batches stop after cancellation", async (context) => {
  context.mock.method(console, "error", () => {});
  const controller = new AbortController();
  const names = Array.from({ length: 9 }, (_, index) => `nfs-${index}`);
  let statsCalls = 0;
  const instance = Object.assign(Object.create(PodVolumeManager.prototype) as object, {
    podDataDirectory: "/pods",
    async csiMountState() { return new Map(); },
    nfsMounter: {
      async mountedTargetsWithin(root: string) { return names.map((name) => join(root, name, "mount")); },
      async volumeStats() {
        statsCalls++;
        controller.abort();
        throw new Error("request cancelled");
      },
    },
    localMounter: { async mountedTargetsWithin() { return []; } },
    iscsiMounter: { async mountedTargetsWithin() { return []; } },
    fibreChannelMounter: { async mountedTargetsWithin() { return []; } },
    flexMounter: { async metricVolumes() { return []; } },
    filesystemStats: { async collect() { return { capacityBytes: 10n, usedBytes: 1n }; } },
    csiPlugins: { getDriver() { return undefined; } },
  }) as unknown as PodVolumeManager;
  const pod: KubernetesObject = {
    apiVersion: "v1", kind: "Pod", metadata: { uid: "uid" },
    spec: { volumes: names.map((name) => ({ name, nfs: { server: "nfs.example", path: "/export" } })) },
  };

  const report = await instance.csiVolumeReports(pod, false, controller.signal);

  assert.equal(statsCalls, 8);
  assert.equal(report.statsSupportedNames.size, 8);
  assert.equal(report.statsUpdatedNames.size, 0);
});

test("volume reports collect mounted local, NFS, iSCSI, Fibre Channel and FlexVolume statistics", { skip: process.platform !== "linux" }, async (context) => {
  context.mock.method(console, "error", () => {});
  let fail = false;
  let failAll = false;
  const abortWhileCollecting: { run?: () => void } = {};
  const mount = (name: string) => ({ async mountedTargetsWithin(root: string) { return [join(root, name, "mount")]; } });
  const instance = Object.assign(Object.create(PodVolumeManager.prototype) as object, {
    podDataDirectory: "/pods", async csiMountState() { return new Map(); },
    nfsMounter: { ...mount("nfs"), async volumeStats() {
      if (abortWhileCollecting.run !== undefined) { abortWhileCollecting.run(); throw new Error("request cancelled"); }
      if (failAll) throw new Error("statistics unavailable");
      return { capacityBytes: 100n, usedBytes: 40n };
    } },
    localMounter: mount("local"), iscsiMounter: mount("iscsi"), fibreChannelMounter: mount("fc"),
    flexMounter: { async metricVolumes() { return [{ name: "flex", path: "/flex" }]; } },
    filesystemStats: { async collect(path: string) {
      if (failAll || fail && path.includes("fc")) throw new Error("statistics unavailable");
      return { capacityBytes: 100n, usedBytes: 25n };
    } },
    csiPlugins: { getDriver() { return undefined; } },
  }) as unknown as PodVolumeManager;
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { uid: "uid", namespace: "ns" },
    spec: { volumes: ["nfs", "local", "iscsi", "fc", "flex"].map((name) => ({ name, persistentVolumeClaim: { claimName: name + "-claim" } })) } };
  const report = await instance.csiVolumeReports(pod, true);
  const names = ["nfs", "local", "iscsi", "fc", "flex"];
  assert.deepEqual([...report.statsUpdatedNames].sort(), [...names].sort());
  assert.deepEqual([...report.driverKnownNames].sort(), [...names].sort());
  for (const sample of report.stats) assert.deepEqual(sample.pvcRef, { name: sample.name + "-claim", namespace: "ns" });
  fail = true;
  const partial = await instance.csiVolumeReports(pod, false);
  assert.equal(partial.statsSupportedNames.has("fc"), true);
  assert.equal(partial.statsUpdatedNames.has("fc"), false);
  assert.equal(partial.stats.length, 4);
  failAll = true;
  const unavailable = await instance.csiVolumeReports(pod, false);
  assert.deepEqual([...unavailable.statsSupportedNames].sort(), [...names].sort());
  assert.equal(unavailable.statsUpdatedNames.size, 0);
  assert.equal(unavailable.stats.length, 0);

  const controller = new AbortController();
  abortWhileCollecting.run = () => controller.abort();
  const cancelled = await instance.csiVolumeReports(pod, false, controller.signal);
  assert.equal(cancelled.statsSupportedNames.has("nfs"), true);
  assert.equal(cancelled.statsUpdatedNames.has("nfs"), false);
});

test("local volume usage counts allocated blocks once and excludes memory volumes", async () => {
  const directory = await mkdtemp(join(tmpdir(), "volume-usage-"));
  const volume = join(directory, "uid", "volumes", "scratch");
  const manager = Object.assign(Object.create(PodVolumeManager.prototype) as object, { podDataDirectory: directory }) as unknown as PodVolumeManager;
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { uid: "uid" }, spec: { volumes: [
    { name: "scratch", emptyDir: { sizeLimit: "1Mi" } }, { name: "memory", emptyDir: { medium: "Memory" } },
    { name: "huge", emptyDir: { medium: "HugePages-2Mi" } }, { name: "missing", configMap: { name: "config" } },
  ] } };
  try {
    await mkdir(volume, { recursive: true });
    await writeFile(join(volume, "data"), Buffer.alloc(8192, 1));
    await link(join(volume, "data"), join(volume, "other-link"));
    const expected = (await stat(volume, { bigint: true })).blocks * 512n + (await stat(join(volume, "data"), { bigint: true })).blocks * 512n;
    const usages = await manager.localVolumeUsage(pod);
    assert.deepEqual(usages, [{ name: "scratch", kind: "emptyDir", usedBytes: expected, sizeLimitBytes: 1048576n },
      { name: "missing", kind: "configMap", usedBytes: 0n }]);
    assert.equal(await manager.pathUsage(volume), expected);
    await assert.rejects(manager.pathUsage(join(directory, "missing")));
    await assert.rejects(manager.localVolumeUsage({ ...pod, spec: { volumes: [{ name: "scratch", emptyDir: { sizeLimit: "invalid" } }] } }), /invalid sizeLimit/);
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test("local volume usage skips malformed sources and reports missing host paths as empty", async () => {
  const manager = Object.assign(Object.create(PodVolumeManager.prototype) as object, {
    podDataDirectory: "/path-that-does-not-exist",
  }) as unknown as PodVolumeManager;
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { uid: "uid" }, spec: { volumes: [
    null,
    {},
    { name: "" },
    { name: "missing-source" },
    { name: "unknown-source", unsupported: null },
    { name: "host-without-path", hostPath: {} },
    { name: "scratch", emptyDir: { sizeLimit: "4Mi" } },
    { name: "host", hostPath: { path: "/path-that-does-not-exist/host" } },
  ] } };
  assert.deepEqual(await manager.localVolumeUsage(pod), [
    { name: "scratch", kind: "emptyDir", usedBytes: 0n, sizeLimitBytes: 4n * 1024n * 1024n },
    { name: "host", kind: "hostPath", usedBytes: 0n },
  ]);
});
