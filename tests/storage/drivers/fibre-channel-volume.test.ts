import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { mkdir, mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { normalizeObject, ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import type { CsiNodePluginManager } from "../../../src/node/csi-node-plugins.js";
import { FibreChannelVolumeMounter, type FibreChannelOperations } from "../../../src/node/fibre-channel-volume.js";
import type { KubernetesApiClient } from "../../../src/node/kubernetes-api-client.js";
import { LocalVolumeMounter, type LocalVolumeOperations } from "../../../src/node/local-volume.js";
import { PodVolumeManager } from "../../../src/node/pod-volume-manager.js";

function fakeFibreChannel(root: string, multipath = true) {
  const pods = join(root, "pods");
  const global = join(root, "plugins", "fc");
  const mounts = new Map<string, { readOnly: boolean; source: string }>();
  const commands: Array<{ command: string; args: string[] }> = [];
  const writes: Array<{ path: string; value: string }> = [];
  let visible = false;
  const operations: FibreChannelOperations = {
    list: async (path) => {
      if (path === "/dev/disk/by-path") return visible ? ["pci-0000:01:00.0-fc-0x500123456789abcd-lun-3"] : [];
      if (path === "/dev/disk/by-id") return visible ? ["scsi-3600123456789abcd"] : [];
      if (path === "/sys/class/scsi_host") return ["host0"];
      if (path === "/sys/block/sda/holders") return multipath ? ["dm-0"] : [];
      if (path === "/sys/block/dm-0/slaves") return ["sda", "sdb"];
      return [];
    },
    read: async (path) => path === "/sys/block/dm-0/dm/uuid" ? "mpath-3600123456789abcd\n" : "",
    realpath: async (path) => path.startsWith("/dev/disk/") ? "/dev/sda" : path,
    isBlockDevice: async (path) => /^\/dev\/(?:sd[ab]|dm-0)$/.test(path),
    write: async (path, value) => { writes.push({ path, value }); if (path.endsWith("/scan")) visible = true; },
    run: async (command, args) => { commands.push({ command, args }); },
    pause: async () => {},
  };
  const block = { dev: 1n, ino: 10n, rdev: 42n, isDirectory: () => false, isBlockDevice: () => true };
  const mounted = { dev: 42n, ino: 2n, rdev: 0n, isDirectory: () => true, isBlockDevice: () => false };
  const localOperations: LocalVolumeOperations = {
    mountInfo: async () => [...mounts].map(([path, entry], index) =>
      `${index + 1} 0 8:42 / ${path} ${entry.readOnly ? "ro" : "rw"} - ext4 ${entry.source} rw`).join("\n"),
    stat: async (path) => {
      if (mounts.has(path)) return mounted;
      if (path === "/dev/dm-0" || path === "/dev/sda") return block;
      throw new Error("Unexpected path " + path);
    },
    mkdir: async (path) => { await mkdir(path, { recursive: true }); },
    removeDirectory: async () => {},
    run: async (command, args) => {
      commands.push({ command, args });
      if (command === "wipefs") return "ext4";
      if (command === "blkid") return "TYPE=ext4\nUSAGE=filesystem\n";
      if (command === "mount") {
        const path = args.at(-1)!;
        const source = args.at(-2)!;
        mounts.set(path, { source, readOnly: args.some((arg) => arg.split(",").includes("ro")) });
      }
      if (command === "umount") mounts.delete(args[0]!);
      return "";
    },
  };
  const local = new LocalVolumeMounter(pods, global, localOperations, "kubernetes.io~fc");
  const mounter = new FibreChannelVolumeMounter(pods, global, operations, local);
  const directory = (pod: string, name = "data") => join(pods, pod, "volumes", "kubernetes.io~fc", name);
  return { pods, global, mounts, commands, writes, mounter, directory, operations, local };
}

test("Fibre Channel sources validate identifiers and LUNs for Pods and PVs", () => {
  const registry = new ResourceRegistry();
  const pods = registry.getByPlural("pods")!, volumes = registry.getByPlural("persistentvolumes")!;
  const hasField = (field: string) => (error: unknown) => error instanceof ApiError &&
    error.details.causes?.some((cause) => cause.field === field) === true;
  const pod = (fc: Record<string, unknown>) => ({ metadata: { name: "app" }, spec: {
    containers: [{ name: "app", image: "app" }], volumes: [{ name: "data", fc }],
  } });
  assert.throws(() => normalizeObject(pod({}), pods, "ns"), hasField("spec.volumes[0].fc.targetWWNs"));
  assert.throws(() => normalizeObject(pod({ targetWWNs: ["5001"], wwids: ["3600"], lun: 0 }), pods, "ns"),
    hasField("spec.volumes[0].fc.targetWWNs"));
  assert.throws(() => normalizeObject(pod({ targetWWNs: ["5001"], lun: 256 }), pods, "ns"),
    hasField("spec.volumes[0].fc.lun"));
  assert.throws(() => normalizeObject({ metadata: { name: "pv" }, spec: { fc: { targetWWNs: ["5001"] } } }, volumes, undefined),
    hasField("spec.fc.lun"));
  assert.doesNotThrow(() => normalizeObject(pod({ wwids: ["3600"] }), pods, "ns"));
  assert.doesNotThrow(() => normalizeObject(pod({ targetWWNs: ["5001"], lun: 0 }), pods, "ns"));
});

test("Fibre Channel discovers multipath devices, shares mounts and releases the last reference", { skip: process.platform !== "linux" }, async () => {
  const root = await mkdtemp(join(tmpdir(), "fibre-channel-"));
  const fake = fakeFibreChannel(root);
  const source = { targetWWNs: ["500123456789abcd"], lun: 3, fsType: "ext4" };
  try {
    const first = await fake.mounter.prepare({ source, podVolumeDirectory: fake.directory("one"), block: false, readOnly: false });
    const second = await fake.mounter.prepare({ source, podVolumeDirectory: fake.directory("two"), block: false, readOnly: true });
    assert.equal(first.path, join(fake.directory("one"), "mount"));
    assert.equal(second.readOnly, true);
    assert.deepEqual(fake.writes, [{ path: "/sys/class/scsi_host/host0/scan", value: "- - -" }]);
    assert.equal(fake.commands.filter((call) => call.command === "mount").length, 3);
    const state = JSON.parse(await readFile(join(fake.directory("one"), ".fc.json"), "utf8")) as { device: string };
    assert.equal(state.device, "/dev/dm-0");
    const restarted = new FibreChannelVolumeMounter(fake.pods, fake.global, fake.operations, fake.local);
    await restarted.cleanupPod(join(fake.pods, "one"));
    assert.equal(fake.mounts.size, 2);
    assert.equal(fake.commands.some((call) => call.command === "multipath"), false);
    await restarted.cleanupPod(join(fake.pods, "two"));
    assert.equal(fake.mounts.size, 0);
    assert.deepEqual(fake.commands.filter((call) => call.command === "multipath").map((call) => call.args), [["-f", "/dev/dm-0"]]);
    assert.deepEqual(fake.writes.filter((entry) => entry.path.endsWith("/delete")).map((entry) => entry.path),
      ["/sys/block/sda/device/delete", "/sys/block/sdb/device/delete"]);
    await restarted.cleanupPod(join(fake.pods, "two"));
  } finally { await rm(root, { recursive: true, force: true }); }
});

test("Fibre Channel raw blocks and PersistentVolume claims use the discovered device", { skip: process.platform !== "linux" }, async () => {
  const root = await mkdtemp(join(tmpdir(), "fibre-channel-"));
  const fake = fakeFibreChannel(root);
  const claim: KubernetesObject = { apiVersion: "v1", kind: "PersistentVolumeClaim",
    metadata: { name: "claim", namespace: "ns", uid: "claim-uid" }, spec: { volumeName: "pv", volumeMode: "Block" } };
  const volume: KubernetesObject = { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "pv" },
    spec: { claimRef: { name: "claim", namespace: "ns", uid: "claim-uid" }, volumeMode: "Block", fc: { wwids: ["3600123456789abcd"] } } };
  const api = { get: async (path: string) => path.endsWith("/claim") ? claim : volume };
  const manager = new PodVolumeManager(api as unknown as KubernetesApiClient, fake.pods, {} as CsiNodePluginManager,
    "node", false, undefined, undefined, undefined, undefined, fake.mounter);
  const inlinePod: KubernetesObject = { apiVersion: "v1", kind: "Pod",
    metadata: { name: "inline-app", namespace: "ns", uid: "inline-pod-uid" },
    spec: { volumes: [{ name: "inline-data", fc: { targetWWNs: ["500123456789abcd"], lun: 3, fsType: "ext4" } }] } };
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "app", namespace: "ns", uid: "pod-uid" },
    spec: { volumes: [{ name: "data", persistentVolumeClaim: { claimName: "claim" } }] } };
  try {
    const inline = await manager.prepare(inlinePod);
    assert.deepEqual(inline.volumes.get("inline-data"), {
      path: join(fake.pods, "inline-pod-uid", "volumes", "kubernetes.io~fc", "inline-data", "mount"),
      kind: "fc", readOnly: false, selinuxRelabel: true,
    });
    await manager.cleanupPod("inline-pod-uid");

    const mountsBeforeBlockClaim = fake.commands.filter((call) => call.command === "mount").length;
    const prepared = await manager.prepare(pod);
    assert.deepEqual(prepared.volumes.get("data"), { path: "/dev/dm-0", kind: "fc", readOnly: false, selinuxRelabel: false, block: true });
    assert.equal(fake.commands.filter((call) => call.command === "mount").length, mountsBeforeBlockClaim);
    await manager.cleanupPod("pod-uid");
    assert.equal(fake.commands.some((call) => call.command === "multipath"), true);
  } finally { await rm(root, { recursive: true, force: true }); }
});

test("orphaned volume scans tolerate an absent Pod data directory", async () => {
  const podDataDirectory = join(tmpdir(), "missing-pod-volume-data-" + randomUUID());
  const manager = new PodVolumeManager({} as KubernetesApiClient, podDataDirectory, {} as CsiNodePluginManager, "node", false);
  assert.deepEqual(await manager.orphanedCsiPodUids(new Set()), []);
  assert.deepEqual(await manager.orphanedPodVolumeUids(new Set()), []);
});

test("single-path Fibre Channel preserves mounted devices and applies ownership to a writable Pod", { skip: process.platform !== "linux" }, async () => {
  const root = await mkdtemp(join(tmpdir(), "fibre-channel-single-"));
  const fake = fakeFibreChannel(root, false);
  const source = { wwids: ["3600123456789abcd"], fsType: "ext4" };
  let ownership = 0;
  try {
    await fake.mounter.prepare({ source, podVolumeDirectory: fake.directory("reader"), block: false, readOnly: true,
      setOwnership: async () => { ownership++; } });
    await fake.mounter.prepare({ source, podVolumeDirectory: fake.directory("writer"), block: false, readOnly: false,
      setOwnership: async () => { ownership++; } });
    assert.equal(ownership, 1);
    await fake.mounter.cleanupPod(join(fake.pods, "reader"));
    const busy = new FibreChannelVolumeMounter(fake.pods, fake.global, { ...fake.operations,
      read: async (path) => path === "/proc/self/mountinfo" ? "1 0 8:1 / /external rw - ext4 /dev/sda rw" : fake.operations.read(path),
    }, fake.local);
    await assert.rejects(busy.cleanupPod(join(fake.pods, "writer")), /still mounted/);
    assert.equal(fake.writes.some((entry) => entry.path.endsWith("/delete")), false);
    await fake.mounter.cleanupPod(join(fake.pods, "writer"));
    assert.deepEqual(fake.writes.filter((entry) => entry.path.endsWith("/delete")).map((entry) => entry.path), ["/sys/block/sda/device/delete"]);
  } finally { await rm(root, { recursive: true, force: true }); }
});

test("Fibre Channel rejects invalid paths and cancelled setup", { skip: process.platform !== "linux" }, async () => {
  const root = await mkdtemp(join(tmpdir(), "fibre-channel-invalid-"));
  const fake = fakeFibreChannel(root);
  const source = { targetWWNs: ["500123456789abcd"], lun: 3 };
  const stop = new AbortController();
  stop.abort(new Error("stopped"));
  try {
    await assert.rejects(fake.mounter.prepare({ source, podVolumeDirectory: join(root, "outside"), block: false, readOnly: false }), /Invalid/);
    await assert.rejects(fake.mounter.prepare({ source, podVolumeDirectory: fake.directory("one"), block: false, readOnly: false, signal: stop.signal }), /stopped/);
    assert.deepEqual(fake.writes, []);
  } finally { await rm(root, { recursive: true, force: true }); }
});
