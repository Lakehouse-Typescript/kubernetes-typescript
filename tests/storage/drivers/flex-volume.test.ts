import assert from "node:assert/strict";
import { chmod, lstat, mkdir, mkdtemp, readFile, readdir, rm, symlink, writeFile } from "node:fs/promises";
import { createRequire, syncBuiltinESMExports } from "node:module";
import { delimiter, join } from "node:path";
import { tmpdir } from "node:os";
import test from "node:test";
import { normalizeObject, ResourceRegistry } from "../../../src/api/resources.js";
import { ApiError } from "../../../src/api/errors.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { FlexVolumeController } from "../../../src/cluster/flex-volume-controller.js";
import { FlexVolumeMounter, type FlexMountOperations } from "../../../src/node/flex-volume.js";
import type { CsiNodePluginManager } from "../../../src/node/csi-node-plugins.js";
import type { KubernetesApiClient } from "../../../src/node/kubernetes-api-client.js";
import { PodVolumeManager } from "../../../src/node/pod-volume-manager.js";
import { FlexVolumeDrivers, flexDriverDirectory, flexExecutablePaths, flexVolumeOptions, type FlexExecutor } from "../../../src/storage/flex-volume.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";
import type { StoreChange } from "../../../src/storage/object-store.js";

const driverName = "example.com/storage";
const fsPromises = createRequire(import.meta.url)("node:fs/promises") as typeof import("node:fs/promises");

async function fixture(attach: boolean, requiresFSResize = true, supportsMetrics = true) {
  const root = await mkdtemp(join(tmpdir(), "flex-volume-"));
  const pluginRoot = join(root, "drivers");
  const executable = join(pluginRoot, "example.com~storage", "storage");
  await mkdir(join(pluginRoot, "example.com~storage"), { recursive: true });
  await writeFile(executable, "");
  await chmod(executable, 0o755);
  const mounts = new Set<string>();
  const calls: Array<{ command: string; args: string[] }> = [];
  const operationCalls: Array<{ command: string; args: string[] }> = [];
  let supportedMount = true;
  let supportedDeviceMount = true;
  const unsupportedCommands = new Set<string>();
  let failDetach = false;
  let attached = false;
  const execute: FlexExecutor = async (_executable, [command, ...args]) => {
    assert.ok(command);
    calls.push({ command, args });
    if (command === "init") return JSON.stringify({ status: "Success", capabilities: {
      attach, selinuxRelabel: true, supportsMetrics, fsGroup: true, requiresFSResize,
    } });
    if (unsupportedCommands.has(command)) return JSON.stringify({ status: "Not supported" });
    if (command === "getvolumename" || command === "waitforattach") return JSON.stringify({ status: "Not supported" });
    if (command === "attach") { attached = true; return JSON.stringify({ status: "Success", device: "/dev/example" }); }
    if (command === "isattached") return JSON.stringify({ status: "Success", attached });
    if (command === "detach") {
      if (failDetach) { failDetach = false; return JSON.stringify({ status: "Failure", message: "try again" }); }
      attached = false;
    }
    if (command === "mountdevice" && !supportedDeviceMount) return JSON.stringify({ status: "Not supported" });
    if (command === "mountdevice" || command === "mount" && supportedMount) mounts.add(args[0]!);
    if (command === "unmount" || command === "unmountdevice") mounts.delete(args[0]!);
    if (command === "mount" && !supportedMount) return JSON.stringify({ status: "Not supported" });
    return JSON.stringify({ status: "Success" });
  };
  const operations: FlexMountOperations = {
    isMount: async (path) => mounts.has(path),
    run: async (command, args) => {
      operationCalls.push({ command, args });
      if (command === "mount") mounts.add(args.at(-1)!);
      else if (command === "umount") mounts.delete(args[0]!);
      else if (["resize2fs", "xfs_growfs", "btrfs"].includes(command)) return;
      else assert.fail(command);
    },
  };
  const drivers = new FlexVolumeDrivers(pluginRoot, process.platform, execute);
  return {
    root, pluginRoot, drivers, mounts, calls, operationCalls, operations,
    mounter: new FlexVolumeMounter(join(root, "pods"), drivers, operations),
    setSupportedMount: (value: boolean) => { supportedMount = value; },
    setSupportedDeviceMount: (value: boolean) => { supportedDeviceMount = value; },
    setFilesystemType: (value: string | undefined) => {
      if (value === undefined) delete operations.filesystemType;
      else operations.filesystemType = async () => value;
    },
    setUnsupportedCommand: (command: string, value: boolean) => {
      if (value) unsupportedCommands.add(command);
      else unsupportedCommands.delete(command);
    },
    failNextDetach: () => { failDetach = true; },
    cleanup: () => rm(root, { recursive: true, force: true }),
  };
}

test("FlexVolume validates source options and resolves platform driver paths", () => {
  const registry = new ResourceRegistry();
  const pods = registry.getByPlural("pods")!, volumes = registry.getByPlural("persistentvolumes")!;
  const pod = (flexVolume: object) => ({ metadata: { name: "app" }, spec: {
    containers: [{ name: "app", image: "app" }], volumes: [{ name: "data", flexVolume }],
  } });
  const invalid = (field: string) => (error: unknown) => error instanceof ApiError &&
    error.details.causes?.some((cause) => cause.field === field) === true;
  assert.throws(() => normalizeObject(pod({}), pods, "ns"), invalid("spec.volumes[0].flexVolume.driver"));
  assert.throws(() => normalizeObject(pod({ driver: driverName, options: { "x.k8s.io/key": "v" } }), pods, "ns"),
    invalid("spec.volumes[0].flexVolume.options[x.k8s.io/key]"));
  assert.throws(() => normalizeObject({ metadata: { name: "pv" }, spec: { flexVolume: {} } }, volumes, undefined),
    invalid("spec.flexVolume.driver"));
  assert.doesNotThrow(() => normalizeObject(pod({ driver: driverName, options: { "example.com/key": "v" } }), pods, "ns"));
  assert.equal(flexDriverDirectory(driverName), "example.com~storage");
  assert.throws(() => flexDriverDirectory("../storage"));
  assert.deepEqual(flexExecutablePaths("C:\\plugins", driverName, "win32"), [
    "C:\\plugins\\example.com~storage\\storage.exe",
    "C:\\plugins\\example.com~storage\\storage.ps1",
    "C:\\plugins\\example.com~storage\\storage.cmd",
    "C:\\plugins\\example.com~storage\\storage.bat",
    "C:\\plugins\\example.com~storage\\storage.com",
    "C:\\plugins\\example.com~storage\\storage",
  ]);
  assert.deepEqual(flexVolumeOptions({ driver: driverName, name: "pv", source: { fsType: "ext4", options: { key: "value" } }, readOnly: true }), {
    "kubernetes.io/fsType": "ext4", "kubernetes.io/readwrite": "ro", "kubernetes.io/pvOrVolumeName": "pv", key: "value",
  });
});

test("FlexVolume mounts, recovers, shares devices and releases the final reference", async () => {
  const f = await fixture(true);
  const input = { spec: { driver: driverName, name: "pv", source: { fsType: "ext4" }, readOnly: false },
    podUID: "pod-one", volumeName: "data", podName: "one", namespace: "ns", serviceAccount: "default",
    fsGroup: 123, secrets: { password: "c2VjcmV0" } };
  try {
    await assert.rejects(f.mounter.prepare(input), /waiting for attachment/);
    assert.deepEqual(await f.mounter.volumesInUse(), [driverName + "/pv"]);
    const owned: string[] = [];
    const first = await f.mounter.prepare({ ...input, attachedDevice: async () => "/dev/example", setOwnership: async (path) => { owned.push(path); } });
    const second = await f.mounter.prepare({ ...input, podUID: "pod-two", podName: "two", attachedDevice: async () => "/dev/example" });
    assert.equal(first.path, join(f.root, "pods", "pod-one", "volumes", "example.com~storage", "data"));
    assert.deepEqual(owned, [first.path]);
    assert.equal(second.supportsMetrics, true);
    assert.equal(f.calls.filter((call) => call.command === "mountdevice").length, 1);
    const mount = f.calls.find((call) => call.command === "mount")!;
    const options = JSON.parse(mount.args[1]!) as Record<string, string>;
    assert.equal(options["kubernetes.io/secret/password"], "c2VjcmV0");
    assert.equal(options["kubernetes.io/mounterArgs.FsGroup"], "123");
    const state = await readFile(join(f.root, "pods", "pod-one", "plugins", "kubernetes.io~flexvolume", "data.json"), "utf8");
    assert.doesNotMatch(state, /c2VjcmV0|password/);
    const restarted = new FlexVolumeMounter(join(f.root, "pods"), f.drivers, f.operations);
    assert.deepEqual(await restarted.metricVolumes("pod-one"), [{ name: "data", path: first.path }]);
    await restarted.prepare({ ...input, attachedDevice: async () => "/dev/example" });
    assert.equal(f.calls.filter((call) => call.command === "mount").length, 2);
    await restarted.cleanupPod("pod-one");
    assert.equal(f.calls.filter((call) => call.command === "unmountdevice").length, 0);
    await restarted.cleanupPod("pod-two");
    assert.equal(f.calls.filter((call) => call.command === "unmountdevice").length, 1);
    assert.deepEqual(await restarted.volumesInUse(), []);
    assert.equal(f.mounts.size, 0);
    assert.deepEqual(await readdir(join(f.root, "pods", "pod-one", "plugins", "kubernetes.io~flexvolume")), []);
  } finally { await f.cleanup(); }
});

test("FlexVolume uses the default bind mount when the driver omits mount", async () => {
  const f = await fixture(true);
  f.setSupportedMount(false);
  try {
    const input = { spec: { driver: driverName, name: "pv", source: {}, readOnly: true },
      podUID: "pod-one", volumeName: "data", podName: "one", namespace: "ns", serviceAccount: "default",
      attachedDevice: async () => "/dev/example" };
    const result = await f.mounter.prepare(input);
    assert.ok(f.mounts.has(result.path));
    await f.mounter.cleanupPod("pod-one");
    assert.equal(f.mounts.size, 0);
  } finally { await f.cleanup(); }
});

test("FlexVolume creates a default filesystem for a block-device mount", { skip: process.platform !== "linux" }, async (context) => {
  const f = await fixture(true);
  const directory = await mkdtemp(join(tmpdir(), "flex-filesystem-"));
  const originalPath = process.env.PATH;
  const executable = (name: string) => join(directory, name);
  const originalStat = fsPromises.stat.bind(fsPromises);
  context.mock.method(fsPromises, "stat", async (path: string) => {
    if (path === "/dev/example") return { isBlockDevice: () => true } as Awaited<ReturnType<typeof fsPromises.stat>>;
    return originalStat(path);
  });
  syncBuiltinESMExports();
  try {
    await writeFile(executable("wipefs"), "#!/bin/sh\nexit 0\n", { mode: 0o755 });
    await writeFile(executable("mkfs"), "#!/bin/sh\nexit 0\n", { mode: 0o755 });
    process.env.PATH = directory + delimiter + (originalPath ?? "");
    f.setSupportedDeviceMount(false);
    const result = await f.mounter.prepare({ spec: { driver: driverName, name: "pv", source: { fsType: "ext4" }, readOnly: false },
      podUID: "pod-one", volumeName: "data", podName: "one", namespace: "ns", serviceAccount: "default",
      attachedDevice: async () => "/dev/example" });
    assert.ok(f.mounts.has(result.path));
    assert.ok(f.operationCalls.some((entry) => entry.command === "mount" && entry.args.includes("ext4")));
    await f.mounter.cleanupPod("pod-one");
  } finally {
    context.mock.restoreAll();
    syncBuiltinESMExports();
    if (originalPath === undefined) delete process.env.PATH; else process.env.PATH = originalPath;
    await rm(directory, { recursive: true, force: true });
    await f.cleanup();
  }
});

test("FlexVolume rejects default device mounts that are not Linux block devices", { skip: process.platform !== "linux" }, async () => {
  const f = await fixture(true);
  f.setSupportedDeviceMount(false);
  try {
    await assert.rejects(f.mounter.prepare({ spec: { driver: driverName, name: "pv", source: {}, readOnly: false },
      podUID: "pod-one", volumeName: "data", podName: "one", namespace: "ns", serviceAccount: "default",
      attachedDevice: async () => "/dev/null" }), /requires a Linux block device/);
  } finally { await f.cleanup(); }
});

test("FlexVolume uses and cleans up Windows junction fallbacks", { skip: process.platform !== "linux" }, async () => {
  const f = await fixture(true);
  const platform = Object.getOwnPropertyDescriptor(process, "platform");
  assert.ok(platform?.configurable);
  f.setSupportedMount(false);
  f.setUnsupportedCommand("unmount", true);
  f.setUnsupportedCommand("unmountdevice", true);
  try {
    Object.defineProperty(process, "platform", { ...platform, value: "win32" });
    const result = await f.mounter.prepare({ spec: { driver: driverName, name: "pv", source: {}, readOnly: false },
      podUID: "pod-one", volumeName: "data", podName: "one", namespace: "ns", serviceAccount: "default",
      attachedDevice: async () => "/dev/example" });
    const global = join(f.root, "plugins", "kubernetes.io", "flexvolume", "example.com", "storage", "mounts", "pv");
    await rm(global, { recursive: true, force: true });
    await symlink(f.root, global, "junction");
    f.mounts.add(result.path);
    await f.mounter.cleanupPod("pod-one");
    await assert.rejects(lstat(result.path), { code: "ENOENT" });
    await assert.rejects(lstat(global), { code: "ENOENT" });
  } finally {
    Object.defineProperty(process, "platform", platform);
    await f.cleanup();
  }
});

test("FlexVolume rejects changed mount sources and corrupted persisted state", async () => {
  const f = await fixture(false);
  const input = { spec: { driver: driverName, name: "pv", source: {}, readOnly: false },
    podUID: "pod-one", volumeName: "data", podName: "one", namespace: "ns", serviceAccount: "default" };
  const statePath = join(f.root, "pods", "pod-one", "plugins", "kubernetes.io~flexvolume", "data.json");
  try {
    await f.mounter.prepare(input);
    await assert.rejects(f.mounter.prepare({ ...input, spec: { ...input.spec, name: "different-pv" } }),
      /FlexVolume source changed while mounted/);
    assert.deepEqual(await f.mounter.volumesInUse(), []);

    await writeFile(statePath, JSON.stringify({ version: 2, driver: driverName, name: "pv", attach: false,
      readOnly: false, mountAttempted: true, mounted: true, podUnmounted: false }));
    await assert.rejects(f.mounter.metricVolumes("pod-one"), /Invalid FlexVolume state/);
    await assert.rejects(f.mounter.prepare({ ...input, podUID: "../escape" }), /Invalid FlexVolume name/);
  } finally { await f.cleanup(); }
});

test("FlexVolume runs installed drivers and caches unsupported commands", { skip: process.platform === "win32" }, async () => {
  const root = await mkdtemp(join(tmpdir(), "flex-executable-"));
  const directory = join(root, "example.com~storage"), executable = join(directory, "storage");
  try {
    await mkdir(directory);
    await writeFile(executable, '#!/bin/sh\ncase "$1" in\ninit) printf \'%s\' \'{"status":"Success","capabilities":{"attach":false}}\' ;;\nmount) printf \'%s\' \'{"status":"Not supported"}\'; exit 1 ;;\n*) printf \'%s\' \'{"status":"Failure","message":"failed"}\' ;;\nesac\n');
    await chmod(executable, 0o755);
    const drivers = new FlexVolumeDrivers(root);
    const driver = await drivers.get(driverName);
    assert.equal((await driver.initialize()).attach, false);
    assert.equal(await driver.call("mount", ["path", '{"key":"value"}']), undefined);
    assert.equal(await driver.call("mount", ["path"]), undefined);
    await assert.rejects(driver.call("unmount", ["secret"]), /unmount failed: failed/);
    assert.equal(await drivers.get(driverName), driver);
  } finally { await rm(root, { recursive: true, force: true }); }
});

test("FlexVolume controller attaches, respects in-use nodes and retries a failed detach", async () => {
  const f = await fixture(true);
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const pods = registry.getByPlural("pods")!, claims = registry.getByPlural("persistentvolumeclaims")!;
  const volumes = registry.getByPlural("persistentvolumes")!, nodes = registry.getByPlural("nodes")!;
  const object = (kind: string, name: string, spec: Record<string, unknown>, namespace?: string): KubernetesObject => ({
    apiVersion: "v1", kind, metadata: { name, ...(namespace === undefined ? {} : { namespace }) }, spec,
  });
  const errors: unknown[] = [];
  const controller = new FlexVolumeController(store, registry, { drivers: f.drivers, onError: (error) => { errors.push(error); } });
  const signal = new AbortController().signal;
  try {
    await store.create(nodes, { ...object("Node", "node", {}), status: { conditions: [{ type: "Ready", status: "True" }] } });
    await store.create(volumes, object("PersistentVolume", "pv", { flexVolume: { driver: driverName, options: { key: "value" } }, accessModes: ["ReadWriteOnce"] }));
    await store.create(claims, object("PersistentVolumeClaim", "claim", { volumeName: "pv" }, "ns"));
    let pod = await store.create(pods, object("Pod", "app", { nodeName: "node", volumes: [{ name: "data", persistentVolumeClaim: { claimName: "claim" } }] }, "ns"));
    await controller.reconcile(signal);
    let node = (await store.get(nodes, undefined, "node"))!;
    assert.deepEqual(node.status?.volumesAttached, [{ name: driverName + "/pv", devicePath: "/dev/example" }]);
    node = await store.update(nodes, { ...node, status: { ...node.status, volumesInUse: [driverName + "/pv"] } }, node.metadata.resourceVersion);
    pod = await store.update(pods, { ...pod, status: { phase: "Succeeded" } }, pod.metadata.resourceVersion);
    await controller.reconcile(signal);
    assert.equal(f.calls.filter((call) => call.command === "detach").length, 0);
    node = await store.update(nodes, { ...node, status: { ...node.status, volumesInUse: [] } }, node.metadata.resourceVersion);
    f.failNextDetach();
    await controller.reconcile(signal);
    assert.equal(errors.length, 1);
    assert.deepEqual((await store.get(nodes, undefined, "node"))?.status?.volumesAttached, []);
    await controller.reconcile(signal);
    assert.equal(f.calls.filter((call) => call.command === "detach").length, 2);
    assert.equal(pod.status?.phase, "Succeeded");
  } finally { await store.close(); await f.cleanup(); }
});

test("FlexVolume controller detaches managed volumes after their node disappears", async () => {
  const f = await fixture(true);
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const controller = new FlexVolumeController(store, registry, { drivers: f.drivers });
  const internal = controller as unknown as {
    active: boolean;
    managedDrivers: Set<string>;
    pendingDetach: Map<string, unknown>;
    processing: Promise<void> | undefined;
    changed(resource: string, change: StoreChange, signal: AbortSignal): void;
  };
  internal.active = true;
  internal.managedDrivers.add(driverName);
  const signal = new AbortController().signal;
  try {
    const deletedNode: KubernetesObject = { apiVersion: "v1", kind: "Node", metadata: { name: "lost-node" }, status: {
      volumesAttached: [
        { name: driverName + "/disk", devicePath: "/dev/example" },
        { name: "other.example/foreign", devicePath: "/dev/other" },
      ],
    } };
    internal.changed("nodes", { type: "DELETED", revision: "7", object: deletedNode }, signal);
    await internal.processing;
    assert.equal(f.calls.filter((call) => call.command === "detach").length, 1);
    assert.deepEqual(f.calls.find((call) => call.command === "detach")?.args, ["disk", "lost-node"]);
    assert.equal(internal.pendingDetach.size, 0);
  } finally { await store.close(); await f.cleanup(); }
});

test("FlexVolume expands the device and filesystem once per volume", async () => {
  const f = await fixture(true);
  const spec = { driver: driverName, name: "pv", source: { fsType: "ext4" }, readOnly: false };
  try {
    await f.mounter.prepare({ spec, podUID: "pod-one", volumeName: "data", podName: "one", namespace: "ns",
      serviceAccount: "default", attachedDevice: async () => "/dev/example" });
    const expansion = { spec, podUID: "pod-one", volumeName: "data", volumeUID: "pv-uid", oldSize: 1024n, newSize: 2048n };
    await f.mounter.expand(expansion);
    await f.mounter.expand(expansion);
    const calls = f.calls.filter((call) => call.command === "expandfs");
    assert.equal(calls.length, 1);
    assert.deepEqual(calls[0]?.args.slice(1), ["/dev/example", join(f.root, "pods", "pod-one", "volumes", "example.com~storage", "data"), "2048", "1024"]);
    await f.mounter.cleanupPod("pod-one");
  } finally { await f.cleanup(); }
});

test("FlexVolume handles absent state, non-metric drivers, and aborted operations", async () => {
  const f = await fixture(false, false, false);
  const input = { spec: { driver: driverName, name: "pv", source: {}, readOnly: false },
    podUID: "pod-one", volumeName: "data", podName: "one", namespace: "ns", serviceAccount: "default" };
  try {
    const empty = new FlexVolumeMounter(join(f.root, "empty-pods"), f.drivers, f.operations);
    assert.deepEqual(await empty.volumesInUse(), []);
    assert.deepEqual(await empty.metricVolumes("missing-pod"), []);
    const mounted = await f.mounter.prepare(input);
    assert.equal(mounted.supportsMetrics, false);
    assert.deepEqual(await f.mounter.metricVolumes("pod-one"), []);
    await f.mounter.expand({ ...input, volumeUID: "pv-uid", oldSize: 1024n, newSize: 2048n });
    assert.equal(f.calls.filter((call) => call.command === "expandfs").length, 0);

    const stopped = new AbortController();
    stopped.abort(new Error("cancelled"));
    await assert.rejects(f.mounter.prepare({ ...input, signal: stopped.signal }), /cancelled/);
    await assert.rejects(f.mounter.expand({ ...input, volumeUID: "other", oldSize: 1n, newSize: 2n, signal: stopped.signal }), /cancelled/);
    await f.mounter.cleanupPod("pod-one");
  } finally { await f.cleanup(); }
});

test("FlexVolume reports unsupported host filesystem expansion and tolerates a missing target", async () => {
  const f = await fixture(true);
  const input = { spec: { driver: driverName, name: "pv", source: {}, readOnly: false },
    podUID: "pod-one", volumeName: "data", podName: "one", namespace: "ns", serviceAccount: "default",
    attachedDevice: async () => "/dev/example" };
  try {
    const prepared = await f.mounter.prepare(input);
    f.setUnsupportedCommand("expandfs", true);
    await assert.rejects(f.mounter.expand({ ...input, volumeUID: "pv-uid", oldSize: 1024n, newSize: 2048n }),
      /default filesystem expansion requires a Linux block device/);
    await rm(prepared.path, { recursive: true, force: true });
    await f.mounter.cleanupPod("pod-one");
  } finally { await f.cleanup(); }
});

test("FlexVolume uses host umount when installed drivers do not support unmount commands", async () => {
  const f = await fixture(true);
  try {
    const prepared = await f.mounter.prepare({ spec: { driver: driverName, name: "pv", source: {}, readOnly: false },
      podUID: "pod-one", volumeName: "data", podName: "one", namespace: "ns", serviceAccount: "default",
      attachedDevice: async () => "/dev/example" });
    f.setUnsupportedCommand("unmount", true);
    f.setUnsupportedCommand("unmountdevice", true);
    await f.mounter.cleanupPod("pod-one");
    assert.ok(f.operationCalls.some((entry) => entry.command === "umount" && entry.args[0] === prepared.path));
    assert.ok(f.operationCalls.some((entry) => entry.command === "umount" && entry.args[0]?.includes("/mounts/pv")));
  } finally { await f.cleanup(); }
});

test("FlexVolume resizes supported host filesystem types after driver expansion is unavailable", { skip: process.platform !== "linux" }, async () => {
  const f = await fixture(true);
  const input = { spec: { driver: driverName, name: "pv", source: {}, readOnly: false },
    podUID: "pod-one", volumeName: "data", podName: "one", namespace: "ns", serviceAccount: "default",
    attachedDevice: async () => "/dev/example" };
  try {
    await f.mounter.prepare(input);
    f.setUnsupportedCommand("expandfs", true);
    for (const [type, expected] of [["ext3", "resize2fs"], ["ext4", "resize2fs"], ["xfs", "xfs_growfs"], ["btrfs", "btrfs"]] as const) {
      f.setFilesystemType(type);
      await f.mounter.expand({ ...input, volumeUID: type, oldSize: 1024n, newSize: 2048n });
      assert.ok(f.operationCalls.some((entry) => entry.command === expected));
    }
    f.setFilesystemType("unknown");
    await assert.rejects(f.mounter.expand({ ...input, volumeUID: "unknown", oldSize: 1n, newSize: 2n }), /cannot be expanded/);
    f.setFilesystemType("");
    await f.mounter.expand({ ...input, volumeUID: "empty", oldSize: 1n, newSize: 2n });
  } finally { await f.cleanup(); }
});

test("FlexVolume resize reconciles controller and node expansion states", async () => {
  for (const requiresFSResize of [true, false]) {
    const f = await fixture(false, requiresFSResize);
    const registry = new ResourceRegistry(), store = new MemoryObjectStore();
    const claims = registry.getByPlural("persistentvolumeclaims")!, volumes = registry.getByPlural("persistentvolumes")!;
    const classes = registry.getByPlural("storageclasses", "storage.k8s.io", "v1")!;
    const errors: unknown[] = [];
    const controller = new FlexVolumeController(store, registry, { drivers: f.drivers, onError: (error) => { errors.push(error); } });
    const signal = new AbortController().signal;
    try {
      await store.create(classes, { apiVersion: "storage.k8s.io/v1", kind: "StorageClass", metadata: { name: "fast" },
        allowVolumeExpansion: true });
      await store.create(volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "pv", uid: "pv-uid" }, spec: {
        flexVolume: { driver: driverName }, capacity: { storage: "1Gi" }, claimRef: { name: "claim", namespace: "ns", uid: "claim-uid" },
      } });
      await store.create(claims, { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: { name: "claim", namespace: "ns", uid: "claim-uid" },
        spec: { volumeName: "pv", storageClassName: "fast", resources: { requests: { storage: "2Gi" } } }, status: { capacity: { storage: "1Gi" } } });
      await controller.reconcile(signal);
      const claim = (await store.get(claims, "ns", "claim"))!, volume = (await store.get(volumes, undefined, "pv"))!;
      assert.deepEqual(errors, []);
      assert.equal((volume.spec?.capacity as Record<string, unknown>).storage, "2147483648");
      assert.equal(f.calls.filter((call) => call.command === "expandvolume").length, 1);
      if (requiresFSResize) {
        assert.equal((claim.status?.allocatedResourceStatuses as Record<string, unknown>).storage, "NodeResizePending");
        assert.equal(volume.metadata.annotations?.["volume.alpha.kubernetes.io/pre-resize-capacity"], "1073741824");
        await controller.reconcile(signal);
        assert.equal(f.calls.filter((call) => call.command === "expandvolume").length, 1);
        await store.update(claims, { ...claim, status: { ...claim.status, capacity: { storage: "2Gi" }, allocatedResourceStatuses: {} } },
          claim.metadata.resourceVersion);
        await controller.reconcile(signal);
        assert.equal((await store.get(volumes, undefined, "pv"))?.metadata.annotations?.["volume.alpha.kubernetes.io/pre-resize-capacity"], undefined);
      } else {
        assert.equal((claim.status?.capacity as Record<string, unknown>).storage, "2147483648");
        assert.equal(claim.metadata.annotations?.["volume.kubernetes.io/node-expansion-not-required"], "true");
      }
    } finally { await store.close(); await f.cleanup(); }
  }
});

test("Pod volume setup passes FlexVolume secrets and completes a pending filesystem resize", async () => {
  const f = await fixture(false);
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "app", namespace: "ns", uid: "pod-uid" },
    spec: { volumes: [{ name: "data", persistentVolumeClaim: { claimName: "claim" } }] } };
  let claim: KubernetesObject = { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: {
    name: "claim", namespace: "ns", uid: "claim-uid", resourceVersion: "1",
  }, spec: { volumeName: "pv", accessModes: ["ReadWriteOnce"] }, status: {
    capacity: { storage: "1Gi" }, allocatedResourceStatuses: { storage: "NodeResizePending" },
    conditions: [{ type: "FileSystemResizePending", status: "True" }],
  } };
  const volume: KubernetesObject = { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "pv", uid: "pv-uid" },
    spec: { claimRef: { name: "claim", namespace: "ns", uid: "claim-uid" }, capacity: { storage: "2Gi" },
      flexVolume: { driver: driverName, secretRef: { name: "credentials" } } } };
  const patches: Array<Record<string, unknown>> = [];
  const api = {
    get: async (path: string) => {
      if (path.endsWith("/claim")) return claim;
      if (path.endsWith("/pv")) return volume;
      if (path.endsWith("/credentials")) return { data: { password: "c2VjcmV0" } };
      throw new Error("Unexpected path " + path);
    },
    patchStatus: async (_path: string, _version: string | undefined, status: Record<string, unknown>) => {
      patches.push(status);
      claim = { ...claim, metadata: { ...claim.metadata, resourceVersion: String(patches.length + 1) },
        status: { ...claim.status, ...status } };
      return claim;
    },
  };
  const manager = new PodVolumeManager(api as unknown as KubernetesApiClient, join(f.root, "pods"),
    {} as CsiNodePluginManager, "node", false, undefined, undefined, undefined, undefined, undefined, f.mounter);
  try {
    const prepared = await manager.prepare(pod);
    assert.equal(prepared.volumes.get("data")?.kind, "flexVolume");
    assert.deepEqual(await manager.volumesInUse(), []);
    const mount = f.calls.find((call) => call.command === "mount")!;
    assert.equal((JSON.parse(mount.args[1]!) as Record<string, string>)["kubernetes.io/secret/password"], "c2VjcmV0");
    assert.deepEqual(patches[0], { allocatedResourceStatuses: { storage: "NodeResizeInProgress" } });
    assert.deepEqual(patches[1], { capacity: { storage: "2147483648" }, allocatedResources: { storage: null },
      allocatedResourceStatuses: { storage: null }, conditions: [] });
    assert.equal(f.calls.filter((call) => call.command === "expandfs").length, 1);
    await manager.cleanupPod("pod-uid");
  } finally { await f.cleanup(); }
});

test("Pod volume setup expands a shared FlexVolume without rewriting its claim status", async () => {
  const f = await fixture(false);
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "shared", namespace: "ns", uid: "shared-pod" },
    spec: { volumes: [{ name: "data", persistentVolumeClaim: { claimName: "shared-claim" } }] } };
  const claim: KubernetesObject = { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: {
    name: "shared-claim", namespace: "ns", uid: "shared-claim-uid",
  }, spec: { volumeName: "shared-pv", accessModes: ["ReadWriteMany"] }, status: { capacity: { storage: "1Gi" } } };
  const volume: KubernetesObject = { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "shared-pv" },
    spec: { claimRef: { name: "shared-claim", namespace: "ns", uid: "shared-claim-uid" }, capacity: { storage: "1Gi" },
      flexVolume: { driver: driverName } } };
  let patches = 0;
  const api = {
    async get(path: string) {
      if (path.endsWith("/shared-claim")) return claim;
      if (path.endsWith("/shared-pv")) return volume;
      throw new Error("Unexpected path " + path);
    },
    async patchStatus() { patches++; return claim; },
  };
  const manager = new PodVolumeManager(api as unknown as KubernetesApiClient, join(f.root, "pods"),
    {} as CsiNodePluginManager, "node", false, undefined, undefined, undefined, undefined, undefined, f.mounter);
  try {
    const prepared = await manager.prepare(pod);
    assert.equal(prepared.volumes.get("data")?.kind, "flexVolume");
    assert.equal(patches, 0);
    assert.equal(f.calls.filter((call) => call.command === "expandfs").length, 1);
  } finally { await f.cleanup(); }
});

test("an attachable FlexVolume is reported in use before the node looks for its device", async () => {
  const f = await fixture(true);
  const steps: string[] = [];
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "ns", uid: "pod-uid" },
    spec: { volumes: [{ name: "data", flexVolume: { driver: driverName } }] } };
  const api = { async get(path: string) {
    assert.equal(path, "/api/v1/nodes/node");
    steps.push("read node");
    return { metadata: { name: "node" }, status: { volumesAttached: [] } };
  } };
  const manager = new PodVolumeManager(api as unknown as KubernetesApiClient, join(f.root, "pods"),
    {} as CsiNodePluginManager, "node", false, undefined, undefined, undefined, undefined, undefined, f.mounter);
  manager.configureVolumesInUse(async () => { steps.push("report " + (await manager.volumesInUse()).join()); });
  try {
    await assert.rejects(manager.prepare(pod), /waiting for attachment/);
    assert.equal(steps.length, 2);
    assert.match(steps[0]!, /^report .*example\.com\/storage/);
    assert.equal(steps[1], "read node");
  } finally { await f.cleanup(); }
});
