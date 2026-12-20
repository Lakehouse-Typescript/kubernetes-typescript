import assert from "node:assert/strict";
import { chmod, mkdtemp, readFile, rm, stat, writeFile } from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import type { KubernetesObject } from "../src/api/types.js";
import type { CsiNodePluginManager } from "../src/node/csi-node-plugins.js";
import type { KubernetesApiClient } from "../src/node/kubernetes-api-client.js";
import { PodVolumeManager } from "../src/node/pod-volume-manager.js";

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
    ] }, prepared);
    assert.ok((await stat(join(directory, "nested"))).isDirectory());
    assert.match(settings.mounts[0]?.host_path ?? "", /subpaths/);
    const calls = await readFile(log, "utf8");
    assert.match(calls, /-t\ntmpfs\n-o\nmode=0750,noswap,size=2097152\ntmpfs\n/);
    assert.match(calls, /--bind\n--no-canonicalize\n\/proc\//);
    await manager.cleanupPod("pod-1");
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
  const prepare = (path: string, type: string) => manager.prepare({ apiVersion: "v1", kind: "Pod",
    metadata: { name: "web", namespace: "ns", uid: "pod" },
    spec: { enableServiceLinks: false, volumes: [{ name: "data", hostPath: { path, type } }] } });
  try {
    await writeFile(file, "data");
    await new Promise<void>((resolve, reject) => socket.once("error", reject).listen(socketPath, resolve));
    for (const [path, type] of [[root, "Directory"], [file, "File"], [socketPath, "Socket"], ["/dev/null", "CharDevice"],
      [root, "DirectoryOrCreate"], [file, "FileOrCreate"]]) {
      assert.equal((await prepare(path!, type!)).volumes.get("data")?.path, path);
    }
    await assert.rejects(prepare("relative", ""), /absolute path/);
    await assert.rejects(prepare(join(root, "missing"), "Directory"), /does not exist/);
    await assert.rejects(prepare(file, "Directory"), /does not match type/);
    await assert.rejects(prepare(file, "DirectoryOrCreate"), /not a directory/);
    await assert.rejects(prepare(root, "FileOrCreate"), /not a regular file/);
  } finally {
    if (socket.listening) await new Promise<void>((resolve) => socket.close(() => resolve()));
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
