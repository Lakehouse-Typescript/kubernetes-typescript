import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { normalizeObject, ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import type { CsiNodePluginManager } from "../../../src/node/csi-node-plugins.js";
import type { KubernetesApiClient } from "../../../src/node/kubernetes-api-client.js";
import { NfsVolumeMounter } from "../../../src/node/nfs-volume.js";
import { PodVolumeManager } from "../../../src/node/pod-volume-manager.js";

function fakeMounts() {
  const mounted = new Map<string, string>();
  const calls: Array<{ command: string; args: string[] }> = [];
  const operations = {
    mountInfo: async () => [...mounted].map(([path, type], index) =>
      `${index + 1} 0 0:1 / ${path.replace(/ /g, "\\040")} rw - ${type} server:/export rw`).join("\n"),
    run: async (command: string, args: string[]) => {
      calls.push({ command, args });
      const path = args.at(-1)!;
      if (command === "mount") mounted.set(path, "nfs4");
      if (command === "umount") mounted.delete(path);
    },
  };
  return { mounted, calls, operations, mounter: new NfsVolumeMounter(operations) };
}

test("NFS sources require a server and an absolute path in Pods and persistent volumes", () => {
  const registry = new ResourceRegistry();
  const pods = registry.getByPlural("pods", "", "v1")!;
  const volumes = registry.getByPlural("persistentvolumes", "", "v1")!;
  const hasField = (field: string) => (error: unknown) => error instanceof ApiError &&
    error.details.causes?.some((cause) => cause.field === field) === true;
  assert.throws(() => normalizeObject({ metadata: { name: "app" }, spec: {
    containers: [{ name: "app", image: "app" }], volumes: [{ name: "data", nfs: { path: "relative" } }],
  } }, pods, "ns"), hasField("spec.volumes[0].nfs.server"));
  assert.throws(() => normalizeObject({ metadata: { name: "disk" }, spec: {
    nfs: { server: "storage", path: "relative" },
  } }, volumes, undefined), hasField("spec.nfs.path"));
});

test("NFS mounts honor options, reuse mounts and unmount only their own paths", { skip: process.platform !== "linux" }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "nfs-mount-"));
  const { mounted, calls, mounter } = fakeMounts();
  const target = join(directory, "volumes", "a b");
  try {
    await mounter.mount({ server: "2001:db8::1", path: "/export" }, target, ["vers=4.1", "hard"], true);
    assert.deepEqual(calls[0], { command: "mount", args: ["-t", "nfs", "-o", "vers=4.1,hard,ro", "--", "[2001:db8::1]:/export", target] });
    await mounter.mount({ server: "2001:db8::1", path: "/export" }, target, [], true);
    assert.equal(calls.length, 1);
    mounted.set(join(directory, "other"), "nfs");
    mounted.set(join(directory, "volumes", "foreign"), "tmpfs");
    await mounter.unmountWithin(join(directory, "volumes"));
    assert.deepEqual(calls[1], { command: "umount", args: [target] });
    assert.equal(mounted.size, 2);
    await assert.rejects(mounter.mount({ server: "server", path: "/export" }, join(directory, "volumes", "foreign"), [], false), /already mounted/);
    await assert.rejects(mounter.mount({ server: "server", path: "relative" }, target, [], false), /absolute export/);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test("NFS mount failures roll back partial mounts and cleanup respects path boundaries", {
  skip: process.platform !== "linux",
}, async () => {
  const directory = await mkdtemp(join(tmpdir(), "nfs-rollback-"));
  const target = join(directory, "volumes", "with space");
  const calls: Array<{ command: string; args: string[] }> = [];
  let reportMounted = false;
  const mounter = new NfsVolumeMounter({
    mountInfo: async () => reportMounted
      ? `1 0 0:1 / ${target.replace(/ /g, "\\040")} rw - nfs4 server:/export rw\n` +
        `2 0 0:1 / ${join(directory, "volumes-extra")} rw - nfs server:/export rw\n` +
        `3 0 0:1 / ${join(directory, "volumes", "foreign")} rw - tmpfs none rw\n` +
        "malformed mount entry"
      : "malformed mount entry",
    run: async (command, args) => {
      calls.push({ command, args });
      if (command === "mount") {
        reportMounted = true;
        throw new Error("mount reported failure after attaching the filesystem");
      }
      if (command === "umount") reportMounted = false;
    },
  });
  try {
    await assert.rejects(mounter.mount({ server: "storage", path: "/export" }, target, [], false), /after attaching/);
    assert.deepEqual(calls, [
      { command: "mount", args: ["-t", "nfs", "--", "storage:/export", target] },
      { command: "umount", args: [target] },
    ]);
    assert.deepEqual(await mounter.mountedTargetsWithin(join(directory, "volumes")), []);
    await assert.rejects(mounter.mount({ server: "bad host", path: "/export" }, target, [], false), /requires a server/);
    await assert.rejects(mounter.mount({ server: "2001:db8::zz", path: "/export" }, target, [], false), /requires a server/);
    await assert.rejects(mounter.mount({ server: "storage", path: "/export" }, "relative", [], false), /requires a server/);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test("NFS operations reject native mounts on non-Linux platforms", async () => {
  const descriptor = Object.getOwnPropertyDescriptor(process, "platform")!;
  Object.defineProperty(process, "platform", { ...descriptor, value: "darwin" });
  try {
    const mounter = new NfsVolumeMounter({ mountInfo: async () => "", run: async () => {} });
    await assert.rejects(mounter.mount({ server: "storage", path: "/export" }, "/mnt/data", [], false), /require Linux/);
    assert.deepEqual(await mounter.mountedTargetsWithin("/mnt"), []);
  } finally {
    Object.defineProperty(process, "platform", descriptor);
  }
});

test("Pod volumes resolve inline NFS and bound NFS claims", { skip: process.platform !== "linux" }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "nfs-pod-"));
  const { calls, mounter } = fakeMounts();
  const claim: KubernetesObject = { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: { name: "claim", namespace: "ns", uid: "claim-uid" }, spec: { volumeName: "pv" } };
  const volume: KubernetesObject = { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "pv" }, spec: {
    claimRef: { name: "claim", namespace: "ns", uid: "claim-uid" }, mountOptions: ["vers=4.1"], nfs: { server: "storage", path: "/data" },
  } };
  const api = { get: async (path: string) => path.endsWith("/claim") ? claim : volume };
  const manager = new PodVolumeManager(api as unknown as KubernetesApiClient, directory, {} as CsiNodePluginManager,
    "node", false, undefined, mounter);
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "app", namespace: "ns", uid: "pod-uid" }, spec: {
    volumes: [{ name: "inline", nfs: { server: "storage", path: "/inline", readOnly: true } },
      { name: "claim", persistentVolumeClaim: { claimName: "claim" } }],
  } };
  try {
    const prepared = await manager.prepare(pod);
    assert.equal(prepared.volumes.get("inline")?.readOnly, true);
    assert.equal(prepared.volumes.get("claim")?.readOnly, false);
    assert.deepEqual(calls.map((call) => call.args.slice(0, -1)), [
      ["-t", "nfs", "-o", "ro", "--", "storage:/inline"],
      ["-t", "nfs", "-o", "vers=4.1", "--", "storage:/data"],
    ]);
    const reports = await manager.csiVolumeReports(pod, true);
    assert.deepEqual([...reports.mountedNames].sort(), ["claim", "inline"]);
    assert.deepEqual(reports.stats.find((entry) => entry.name === "claim")?.pvcRef, { name: "claim", namespace: "ns" });
    assert.ok(reports.stats.every((entry) => (entry.capacityBytes ?? 0n) > 0n));
    assert.equal(reports.stats.find((entry) => entry.name === "inline")?.pvcRef, undefined);
    await manager.cleanupPod("pod-uid");
    assert.equal(calls.filter((call) => call.command === "umount").length, 2);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});
