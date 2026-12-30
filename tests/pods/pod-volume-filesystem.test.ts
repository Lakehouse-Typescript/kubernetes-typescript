import assert from "node:assert/strict";
import { chmod, mkdir, mkdtemp, readFile, readdir, rm, stat, writeFile } from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import type { KubernetesObject } from "../../src/api/types.js";
import type { CsiNodePluginManager } from "../../src/node/csi-node-plugins.js";
import type { KubernetesApiClient } from "../../src/node/kubernetes-api-client.js";
import { PodVolumeManager } from "../../src/node/pod-volume-manager.js";

test("host paths, memory volumes and subpaths prepare and clean up their own files", { skip: process.platform !== "linux" }, async () => {
  const root = await mkdtemp(join(tmpdir(), "pod-volume-filesystem-"));
  const mount = join(root, "mount"), log = join(root, "mount.log");
  const previousPath = process.env.PATH, previousLog = process.env.MOUNT_LOG;
  try {
    await writeFile(mount, '#!/bin/sh\nprintf "%s\\n" "$@" >> "$MOUNT_LOG"\n');
    await chmod(mount, 0o755);
    process.env.PATH = root + ":" + (previousPath ?? "");
    process.env.MOUNT_LOG = log;
    const manager = new PodVolumeManager({} as KubernetesApiClient, join(root, "pods"), {} as CsiNodePluginManager, "worker");
    manager.configureEmptyDirVolumeMode(true);
    manager.configureTmpfsNoSwap(true);
    const directory = join(root, "host-dir"), file = join(root, "host-file");
    await mkdir(directory, { recursive: true });
    await writeFile(join(directory, "existing-file"), "subpath content");
    const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "ns", uid: "pod-1" },
      spec: { enableServiceLinks: false, volumes: [{ name: "directory", hostPath: { path: directory, type: "DirectoryOrCreate" } },
        { name: "file", hostPath: { path: file, type: "FileOrCreate" } },
        { name: "memory", emptyDir: { medium: "Memory", sizeLimit: "2Mi", mode: 0o750 } }] } };
    const prepared = await manager.prepare(pod);
    assert.ok((await stat(directory)).isDirectory());
    assert.ok((await stat(file)).isFile());
    assert.equal((await stat(prepared.volumes.get("memory")!.path)).mode & 0o777, 0o750);
    const settings = await manager.containerSettings({ name: "app", volumeMounts: [
      { name: "directory", mountPath: "/data", subPath: "nested" }, { name: "file", mountPath: "/file" },
      { name: "directory", mountPath: "/projected-file", subPath: "existing-file" },
    ] }, prepared);
    assert.ok((await stat(join(directory, "nested"))).isDirectory());
    assert.ok((await stat(settings.mounts[2]!.host_path!)).isFile());
    assert.match(settings.mounts[0]?.host_path ?? "", /subpaths/);
    const calls = await readFile(log, "utf8");
    assert.match(calls, /-t\ntmpfs\n-o\nmode=0750,noswap,size=2097152\ntmpfs\n/);
    assert.match(calls, /--bind\n--no-canonicalize\n\/proc\//);
    const ensureTmpfs = manager as unknown as { ensureTmpfs(path: string, sizeLimit: bigint | undefined, mode?: number): Promise<void> };
    await assert.rejects(ensureTmpfs.ensureTmpfs("/proc", undefined), /mounted with a non-tmpfs filesystem/);
    const mountInfo = await readFile("/proc/self/mountinfo", "utf8");
    const tmpfsEntry = mountInfo.split("\n").find((line) => line.split(" - ")[1]?.split(" ")[0] === "tmpfs");
    assert.ok(tmpfsEntry);
    const tmpfsPath = tmpfsEntry.split(" ")[4]!.replace(/\\040/g, " ").replace(/\\011/g, "\t")
      .replace(/\\012/g, "\n").replace(/\\134/g, "\\");
    await ensureTmpfs.ensureTmpfs(tmpfsPath, undefined);
    const caches = manager as unknown as {
      fsGroupCache: Map<string, number>;
      emptyDirPermissions: Map<string, string>;
      tokenCache: Map<string, unknown>;
      projectionFingerprints: Map<string, string>;
    };
    const podRoot = join(root, "pods", "pod-1");
    caches.fsGroupCache.set(join(podRoot, "volumes", "cached"), 1000);
    caches.emptyDirPermissions.set(join(podRoot, "volumes", "memory"), "1000:1000");
    caches.tokenCache.set("pod-1/default//3600/token", {});
    caches.projectionFingerprints.set(join(podRoot, "volumes", "projected"), "fingerprint");
    await manager.cleanupPod("pod-1");
    assert.equal(caches.fsGroupCache.size, 0);
    assert.equal(caches.emptyDirPermissions.size, 0);
    assert.equal(caches.tokenCache.size, 0);
    assert.equal(caches.projectionFingerprints.size, 0);
    await assert.rejects(stat(join(root, "pods", "pod-1")), { code: "ENOENT" });
    assert.ok((await stat(directory)).isDirectory());
    assert.ok((await stat(file)).isFile());
  } finally {
    if (previousPath === undefined) delete process.env.PATH; else process.env.PATH = previousPath;
    if (previousLog === undefined) delete process.env.MOUNT_LOG; else process.env.MOUNT_LOG = previousLog;
    await rm(root, { recursive: true, force: true });
  }
});

test("host paths validate existing file, directory, socket and device types", { skip: process.platform !== "linux" }, async () => {
  const root = await mkdtemp(join(tmpdir(), "pod-hostpath-"));
  const socketPath = join(root, "socket"), file = join(root, "file");
  const socket = createServer();
  const manager = new PodVolumeManager({} as KubernetesApiClient, join(root, "pods"), {} as CsiNodePluginManager, "worker");
  const prepare = (path: string, type?: string) => manager.prepare({ apiVersion: "v1", kind: "Pod",
    metadata: { name: "web", namespace: "ns", uid: "pod" },
    spec: { enableServiceLinks: false, volumes: [{ name: "data", hostPath: { path, ...(type === undefined ? {} : { type }) } }] } });
  try {
    await writeFile(file, "data");
    await new Promise<void>((resolve, reject) => socket.once("error", reject).listen(socketPath, resolve));
    for (const [path, type] of [[root, "Directory"], [file, "File"], [socketPath, "Socket"], ["/dev/null", "CharDevice"],
      [root, "DirectoryOrCreate"], [file, "FileOrCreate"]]) {
      assert.equal((await prepare(path!, type!)).volumes.get("data")?.path, path);
    }
    assert.equal((await prepare(file)).volumes.get("data")?.path, file);
    await assert.rejects(prepare("relative", ""), /absolute path/);
    await assert.rejects(prepare(join(root, "missing"), "Directory"), /does not exist/);
    await assert.rejects(prepare("/dev/null/child", "Directory"), { code: "ENOTDIR" });
    await assert.rejects(prepare("/dev/null/child", "DirectoryOrCreate"), { code: "ENOTDIR" });
    await assert.rejects(prepare(file, "Directory"), /does not match type/);
    await assert.rejects(prepare("/dev/null", "BlockDevice"), /does not match type/);
    await assert.rejects(prepare(file, "Unknown"), /does not match type/);
    await assert.rejects(prepare(file, "DirectoryOrCreate"), /not a directory/);
    await assert.rejects(prepare(root, "FileOrCreate"), /not a regular file/);
    await assert.rejects(prepare(join(root, "invalid\0path"), "FileOrCreate"), { code: "ERR_INVALID_ARG_VALUE" });
  } finally {
    if (socket.listening) await new Promise<void>((resolve) => socket.close(() => resolve()));
    await rm(root, { recursive: true, force: true });
  }
});

test("failed file subpath mounts remove their staging file", { skip: process.platform !== "linux" }, async () => {
  const root = await mkdtemp(join(tmpdir(), "pod-subpath-failure-"));
  const volumeRoot = join(root, "volume"), mount = join(root, "mount");
  const previousPath = process.env.PATH;
  try {
    await mkdir(volumeRoot);
    await writeFile(join(volumeRoot, "file"), "content");
    await writeFile(mount, "#!/bin/sh\nexit 1\n");
    await chmod(mount, 0o755);
    process.env.PATH = root + ":" + (previousPath ?? "");
    const manager = new PodVolumeManager({} as KubernetesApiClient, join(root, "pods"), {} as CsiNodePluginManager, "node");
    const prepared = await manager.prepare({ apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "ns", uid: "pod" },
      spec: { volumes: [{ name: "data", hostPath: { path: volumeRoot, type: "Directory" } }] } });
    await assert.rejects(manager.containerSettings({ name: "app", volumeMounts: [
      { name: "data", mountPath: "/file", subPath: "file" },
    ] }, prepared), /mount/);
    assert.deepEqual(await readdir(join(root, "pods", "pod", "subpaths")), []);
  } finally {
    if (previousPath === undefined) delete process.env.PATH; else process.env.PATH = previousPath;
    await rm(root, { recursive: true, force: true });
  }
});

test("emptyDir validates modes, media and memory limits before mounting", async () => {
  const root = await mkdtemp(join(tmpdir(), "empty-dir-validation-"));
  const manager = new PodVolumeManager({} as KubernetesApiClient, join(root, "pods"), {} as CsiNodePluginManager, "node");
  manager.configureEmptyDirVolumeMode(true);
  const prepare = (uid: string, emptyDir: Record<string, unknown>) => manager.prepare({ apiVersion: "v1", kind: "Pod",
    metadata: { name: "web", namespace: "ns", uid }, spec: { volumes: [{ name: "data", emptyDir }] } });
  try {
    await assert.rejects(prepare("bad-mode", { mode: 0o2000 }), /mode must be between/);
    await assert.rejects(prepare("bad-medium", { medium: "disk" }), /medium disk is not supported/);
    await assert.rejects(prepare("bad-limit", { medium: "Memory", sizeLimit: "not-a-quantity" }), /sizeLimit is not a valid/);
    await assert.rejects(prepare("missing-hugepages", { medium: "HugePages-2Mi" }), /matching huge page resource request/);
    await assert.rejects(prepare("invalid-hugepages", { medium: "HugePages-invalid" }), /Invalid huge page medium/);
  } finally { await rm(root, { recursive: true, force: true }); }
});
