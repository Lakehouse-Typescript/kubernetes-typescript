import assert from "node:assert/strict";
import { mkdir, mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import type { KubernetesObject } from "../../src/api/types.js";
import type { CsiNodePluginManager } from "../../src/node/csi-node-plugins.js";
import type { KubernetesApiClient } from "../../src/node/kubernetes-api-client.js";
import { LocalVolumeMounter, type LocalVolumeOperations } from "../../src/node/local-volume.js";
import { PodVolumeManager } from "../../src/node/pod-volume-manager.js";

function fakeLocalVolumes() {
  type File = Awaited<ReturnType<LocalVolumeOperations["stat"]>>;
  const directory = (dev: bigint, ino: bigint): File => ({ dev, ino, rdev: 0n, isDirectory: () => true, isBlockDevice: () => false });
  const files = new Map<string, File>([["/disk", directory(1n, 10n)], ["/dev/disk", {
    dev: 1n, ino: 11n, rdev: 42n, isDirectory: () => false, isBlockDevice: () => true,
  }]]);
  const mounts = new Map<string, { file: File; device: string; root: string; readOnly: boolean }>();
  const calls: Array<{ command: string; args: string[] }> = [];
  let signature = "ext4";
  const operations: LocalVolumeOperations = {
    mountInfo: async () => [...mounts].map(([path, mount], index) =>
      `${index + 1} 0 ${mount.device} ${mount.root} ${path} ${mount.readOnly ? "ro" : "rw"} - ext4 /dev/disk rw`).join("\n"),
    stat: async (path) => {
      const file = mounts.get(path)?.file ?? files.get(path);
      if (file === undefined) throw new Error("Missing file " + path);
      return file;
    },
    mkdir: async () => undefined,
    removeDirectory: async () => undefined,
    run: async (command, args) => {
      calls.push({ command, args });
      if (command === "wipefs") return signature;
      if (command === "blkid") return `TYPE=${signature}\nUSAGE=${signature === "gpt" ? "partition" : "filesystem"}\n`;
      if (command === "mkfs") signature = "ext4";
      if (command === "mount") {
        const target = args.at(-1)!;
        const source = args.at(-2)!;
        const file = source === "/dev/disk" ? directory(42n, 2n) : await operations.stat(source);
        const device = file.dev === 42n ? "8:42" : "8:1";
        const options = args.includes("-o") ? args[args.indexOf("-o") + 1]!.split(",") : [];
        mounts.set(target, { file, device, root: file.dev === 42n ? "/" : "/disk", readOnly: options.includes("ro") });
      }
      if (command === "umount") mounts.delete(args[0]!);
      return "";
    },
  };
  return { operations, mounts, calls, setSignature: (value: string) => { signature = value; },
    mounter: new LocalVolumeMounter("/pods", "/plugins/local", operations) };
}

const target = (pod: string) => `/pods/${pod}/volumes/kubernetes.io~local-volume/data/mount`;

test("local directories are bound per Pod and ownership is applied once while shared", { skip: process.platform !== "linux" }, async () => {
  const { mounter, calls, mounts } = fakeLocalVolumes();
  let ownership = 0;
  const input = { source: "/disk", volumeName: "pv", block: false, readOnly: false, options: [],
    setOwnership: async () => { ownership++; } };
  await Promise.all([mounter.mount({ ...input, target: target("one") }), mounter.mount({ ...input, target: target("two") })]);
  assert.equal(ownership, 1);
  await mounter.mount({ ...input, target: target("one") });
  assert.equal(calls.filter((call) => call.command === "mount").length, 2);
  await assert.rejects(mounter.mount({ ...input, target: target("one"), readOnly: true }), /different mount/);
  await mounter.cleanupPod("/pods/one");
  assert.equal(mounts.size, 1);
  await mounter.cleanupPod("/pods/two");
  assert.equal(mounts.size, 0);
  await mounter.mount({ ...input, target: target("three"), readOnly: true });
  assert.deepEqual(calls.at(-1)?.args, ["-o", "bind,ro", "--", "/disk", target("three")]);
  assert.equal(ownership, 1);
});

test("read-only local binds retain restrictions from the source mount", { skip: process.platform !== "linux" }, async () => {
  const { operations, calls, mounter } = fakeLocalVolumes();
  const mountInfo = operations.mountInfo;
  operations.mountInfo = async () => [
    "11 10 8:1 / /disk rw,nosuid,nodev,noexec,relatime - ext4 /dev/disk rw",
    "12 10 8:1 / /disk-backup rw,noatime - ext4 /dev/disk rw",
    "10 0 8:2 / / rw,relatime - ext4 /dev/root rw",
    await mountInfo(),
  ].join("\n");
  const input = { source: "/disk", volumeName: "pv", block: false, readOnly: true, options: ["nodev"], target: target("one") };
  await mounter.mount(input);
  await mounter.mount(input);
  assert.deepEqual(calls, [{ command: "mount", args: ["-o", "bind,nodev,nosuid,noexec,ro", "--", "/disk", target("one")] }]);
});

test("local filesystem devices share a global mount and recover after restart", { skip: process.platform !== "linux" }, async () => {
  const { mounter, operations, mounts, calls, setSignature } = fakeLocalVolumes();
  setSignature("");
  const input = { source: "/dev/disk", volumeName: "pv", block: false, readOnly: false, options: ["noatime"] };
  await mounter.mount({ ...input, target: target("one") });
  assert.deepEqual(calls.slice(0, 3).map((call) => call.command), ["wipefs", "mkfs", "mount"]);
  assert.deepEqual(calls[2]?.args, ["-t", "ext4", "-o", "noatime", "--", "/dev/disk", "/plugins/local/pv"]);
  const restarted = new LocalVolumeMounter("/pods", "/plugins/local", operations);
  await restarted.mount({ ...input, target: target("one") });
  await restarted.mount({ ...input, target: target("two") });
  await restarted.cleanupPod("/pods/one");
  assert.equal(mounts.has("/plugins/local/pv"), true);
  await restarted.cleanupPod("/pods/two");
  assert.equal(mounts.size, 0);
  assert.equal(calls.filter((call) => call.command === "mkfs").length, 1);
});

test("local raw devices bypass mounts and incompatible signatures are preserved", { skip: process.platform !== "linux" }, async () => {
  const { mounter, calls, setSignature } = fakeLocalVolumes();
  const input = { source: "/dev/disk", volumeName: "pv", target: target("one"), block: true, readOnly: true, options: [] };
  assert.equal(await mounter.mount(input), "/dev/disk");
  assert.equal(calls.length, 0);
  await assert.rejects(mounter.mount({ ...input, source: "/disk" }), /requires a block device/);
  setSignature("gpt");
  await assert.rejects(mounter.mount({ ...input, block: false }), /incompatible signature/);
  assert.deepEqual(calls.map((call) => call.command), ["wipefs", "blkid"]);
  await assert.rejects(mounter.mount({ ...input, source: "/disk/../dev/disk" }), /Invalid local/);
  setSignature("");
  await assert.rejects(mounter.mount({ ...input, block: false }), /unformatted and read-only/);
  assert.equal(calls.some((call) => call.command === "mkfs"), false);
});

test("Pod claims publish local volume mounts and filesystem statistics", { skip: process.platform !== "linux" }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "local-volume-pod-"));
  const { operations, mounts } = fakeLocalVolumes();
  const pods = join(directory, "pods");
  const local = new LocalVolumeMounter(pods, join(directory, "plugins", "local"), {
    ...operations, mkdir: async (path) => { await mkdir(path, { recursive: true }); },
  });
  const claim: KubernetesObject = { apiVersion: "v1", kind: "PersistentVolumeClaim",
    metadata: { name: "claim", namespace: "ns", uid: "claim-uid" }, spec: { volumeName: "pv" } };
  const volume: KubernetesObject = { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "pv" },
    spec: { claimRef: { name: "claim", namespace: "ns", uid: "claim-uid" }, local: { path: "/disk" } } };
  const api = { get: async (path: string) => path.endsWith("/claim") ? claim : volume };
  const manager = new PodVolumeManager(api as unknown as KubernetesApiClient, pods, {} as CsiNodePluginManager,
    "node", false, undefined, undefined, local);
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "app", namespace: "ns", uid: "pod-uid" },
    spec: { volumes: [{ name: "data", persistentVolumeClaim: { claimName: "claim" } }] } };
  try {
    const prepared = await manager.prepare(pod);
    const path = join(pods, "pod-uid", "volumes", "kubernetes.io~local-volume", "data", "mount");
    assert.equal(prepared.volumes.get("data")?.path, path);
    const settings = await manager.containerSettings({ volumeMounts: [{ name: "data", mountPath: "/app" }] }, prepared);
    assert.equal(settings.mounts[0]?.host_path, path);
    const reports = await manager.csiVolumeReports(pod, true);
    assert.deepEqual(reports.stats[0]?.pvcRef, { name: "claim", namespace: "ns" });
    assert.ok((reports.stats[0]?.capacityBytes ?? 0n) > 0n);
    await manager.cleanupPod("pod-uid");
    assert.equal(mounts.size, 0);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});
