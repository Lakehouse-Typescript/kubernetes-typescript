import assert from "node:assert/strict";
import { link, mkdir, mkdtemp, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import type { KubernetesObject } from "../src/api/types.js";
import { PodVolumeManager } from "../src/node/pod-volume-manager.js";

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
        { unit: "BYTES", available: "60", total: "100", used: "40" },
        { unit: "INODES", available: "8", total: "10", used: "2" },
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
