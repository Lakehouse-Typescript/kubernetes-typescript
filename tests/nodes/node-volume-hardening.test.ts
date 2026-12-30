import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import fs, { chmod, lstat, mkdir, mkdtemp, rename, rm, stat, symlink, writeFile } from "node:fs/promises";
import { syncBuiltinESMExports } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import type { CsiNodePluginManager } from "../../src/node/csi-node-plugins.js";
import type { KubernetesApiClient } from "../../src/node/kubernetes-api-client.js";
import { PodVolumeManager } from "../../src/node/pod-volume-manager.js";

const linux = { skip: process.platform !== "linux" };

interface VolumeInternals extends Pick<PodVolumeManager, "localVolumeUsage" | "cleanupPod"> {
  applyFsGroup(root: string, group: number, readOnly?: boolean): Promise<void>;
  volumeOwnership(context: unknown, group: number): { setOwnership(path: string): Promise<void> };
}

function volumeManager(directory: string): VolumeInternals {
  return new PodVolumeManager({} as KubernetesApiClient, directory, {} as CsiNodePluginManager, "node") as unknown as
    VolumeInternals;
}

async function permissions(path: string): Promise<number> {
  return (await stat(path)).mode & 0o7777;
}

/** Runs a change right after the first matching file system call has returned, as a racing container would. */
async function afterCall(name: "readdir" | "lstat", matches: (path: string) => boolean, change: () => Promise<void>, run: () => Promise<void>) {
  const original = fs[name] as (...args: unknown[]) => Promise<unknown>;
  let changed = false;
  const replacement = async (...args: unknown[]): Promise<unknown> => {
    const result = await original(...args);
    if (!changed && matches(String(args[0]))) { changed = true; await change(); }
    return result;
  };
  Object.assign(fs, { [name]: replacement });
  syncBuiltinESMExports();
  try { await run(); }
  finally { Object.assign(fs, { [name]: original }); syncBuiltinESMExports(); }
  assert.ok(changed, `${name} was not called`);
}

for (const call of ["readdir", "lstat"] as const) {
  test(`fsGroup changes never leave the volume when entries are swapped after ${call}`, linux, async () => {
    const root = await mkdtemp(join(tmpdir(), "volume-swap-"));
    try {
      const volume = join(root, "volume"), hostFile = join(root, "host-file"), hostDirectory = join(root, "host-directory");
      await mkdir(join(volume, "directory"), { recursive: true });
      await mkdir(hostDirectory, { mode: 0o700 });
      await writeFile(join(hostDirectory, "secret"), "host", { mode: 0o600 });
      await writeFile(hostFile, "host", { mode: 0o600 });
      await writeFile(join(volume, "file"), "data", { mode: 0o600 });
      const manager = volumeManager(join(root, "pods"));
      let calls = 0;
      await afterCall(call, () => call === "readdir" || ++calls === 2, async () => {
        await rename(join(volume, "file"), join(root, "moved-file"));
        await symlink(hostFile, join(volume, "file"));
        await rename(join(volume, "directory"), join(root, "moved-directory"));
        await symlink(hostDirectory, join(volume, "directory"));
      }, () => manager.applyFsGroup(volume, process.getgid!()));
      assert.equal(await permissions(hostFile), 0o600);
      assert.equal(await permissions(hostDirectory), 0o700);
      assert.equal(await permissions(join(hostDirectory, "secret")), 0o600);
      assert.equal(await permissions(volume) & 0o2770, 0o2770);
    } finally { await rm(root, { recursive: true, force: true }); }
  });
}

test("fsGroup changes reach every kind of entry and only what needs changing", linux, async () => {
  const root = await mkdtemp(join(tmpdir(), "volume-owner-"));
  try {
    const volume = join(root, "volume"), outside = join(root, "outside");
    await mkdir(join(volume, "nested", "deeper"), { recursive: true, mode: 0o700 });
    await writeFile(outside, "host", { mode: 0o600 });
    await writeFile(join(volume, "nested", "deeper", "script"), "data", { mode: 0o700 });
    await writeFile(join(volume, "unreadable"), "data", { mode: 0 });
    await symlink(outside, join(volume, "link"));
    await symlink(join(root, "missing"), join(volume, "dangling"));
    execFileSync("mkfifo", ["-m", "600", join(volume, "pipe")]);
    const manager = volumeManager(join(root, "pods"));
    // Opening a FIFO instead of pinning it would block here.
    await manager.applyFsGroup(volume, process.getgid!());
    for (const directory of ["", "nested", "nested/deeper"]) assert.equal(await permissions(join(volume, directory)) & 0o2770, 0o2770);
    assert.equal(await permissions(join(volume, "nested/deeper/script")), 0o760);
    assert.equal(await permissions(join(volume, "unreadable")), 0o660);
    assert.equal(await permissions(join(volume, "pipe")), 0o660);
    assert.equal(await permissions(outside), 0o600);
    assert.ok((await lstat(join(volume, "dangling"))).isSymbolicLink());

    const before = (await stat(join(volume, "unreadable"), { bigint: true })).ctimeNs;
    await volumeManager(join(root, "pods")).applyFsGroup(volume, process.getgid!());
    assert.equal((await stat(join(volume, "unreadable"), { bigint: true })).ctimeNs, before);
  } finally { await rm(root, { recursive: true, force: true }); }
});

test("OnRootMismatch skips the walk only when the volume root already matches", linux, async () => {
  const root = await mkdtemp(join(tmpdir(), "volume-policy-"));
  try {
    const file = join(root, "file"), group = process.getgid!();
    await writeFile(file, "data", { mode: 0o600 });
    const apply = (fsGroupChangePolicy: string) => volumeManager(join(root, "pods"))
      .volumeOwnership({ pod: { spec: { securityContext: { fsGroupChangePolicy } } } }, group).setOwnership(root);
    await chmod(root, 0o2770);
    await apply("OnRootMismatch");
    assert.equal(await permissions(file), 0o600);
    await chmod(root, 0o700);
    await apply("OnRootMismatch");
    assert.equal(await permissions(file), 0o660);
    await chmod(file, 0o600);
    await apply("Always");
    assert.equal(await permissions(file), 0o660);
  } finally { await rm(root, { recursive: true, force: true }); }
});

test("directories nested beyond PATH_MAX still count towards limits and are cleaned up", linux, async () => {
  const root = await mkdtemp(join(tmpdir(), "volume-deep-"));
  try {
    const volume = join(root, "pod-uid", "volumes", "data");
    await mkdir(volume, { recursive: true });
    execFileSync(process.execPath, ["-e", `
      const fs = require("node:fs"), name = "d".repeat(200);
      for (let level = 0; level < 30; level++) { fs.mkdirSync(name); process.chdir(name); }
      fs.writeFileSync("hidden", Buffer.alloc(1024 * 1024, 1));
    `], { cwd: volume });
    const manager = volumeManager(root);
    const [usage] = await manager.localVolumeUsage({ apiVersion: "v1", kind: "Pod", metadata: { name: "app", uid: "pod-uid" },
      spec: { volumes: [{ name: "data", emptyDir: { sizeLimit: "1Ki" } }] } });
    assert.ok(usage!.usedBytes >= 1024n * 1024n, String(usage!.usedBytes));
    await manager.cleanupPod("pod-uid");
    await assert.rejects(stat(join(root, "pod-uid")), { code: "ENOENT" });
  } finally { execFileSync("rm", ["-rf", "--", root]); }
});
