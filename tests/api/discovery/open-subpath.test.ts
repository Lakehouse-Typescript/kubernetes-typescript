import assert from "node:assert/strict";
import { chmod, mkdir, mkdtemp, readFile, rename, rm, stat, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { openOrCreateSubPath, openSubPath } from "../../../src/node/open-subpath.js";

test("subpaths stay within the volume and opened files remain pinned after replacement", {
  skip: process.platform !== "linux",
}, async () => {
  const directory = await mkdtemp(join(tmpdir(), "cluster-subpath-"));
  const volume = join(directory, "volume");
  try {
    await mkdir(volume);
    await mkdir(join(volume, "nested"));
    await writeFile(join(volume, "nested", "file"), "original");
    await writeFile(join(directory, "outside"), "outside");
    await symlink(join(directory, "outside"), join(volume, "escape"));
    await assert.rejects(openSubPath(volume, "../outside"));
    await assert.rejects(openSubPath(volume, "escape"));
    const handle = await openSubPath(volume, "nested/file");
    try {
      await rename(join(volume, "nested", "file"), join(volume, "nested", "old"));
      await symlink(join(directory, "outside"), join(volume, "nested", "file"));
      assert.equal(await handle.readFile("utf8"), "original");
      assert.equal(await readFile(`/proc/${process.pid}/fd/${handle.fd}`, "utf8"), "original");
      await assert.rejects(openSubPath(volume, "nested/file"));
    } finally {
      await handle.close();
    }
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test("missing subpath directories inherit volume permissions and stay within the volume", {
  skip: process.platform !== "linux",
}, async () => {
  const directory = await mkdtemp(join(tmpdir(), "cluster-create-subpath-"));
  const volume = join(directory, "volume");
  const outside = join(directory, "outside");
  try {
    await mkdir(volume);
    await mkdir(outside);
    await chmod(volume, 0o2770);
    await symlink(outside, join(volume, "escape"));
    await symlink(join(volume, "missing"), join(volume, "dangling"));
    await mkdir(join(volume, "existing"));
    await symlink(join(volume, "existing"), join(volume, "alias"));
    await writeFile(join(volume, "file"), "content");
    await assert.rejects(openSubPath(volume, "new/child"));
    const handles = await Promise.all(Array.from({ length: 8 }, () => openOrCreateSubPath(volume, "new/child")));
    try {
      for (const handle of handles) assert.equal((await handle.stat()).ino, (await stat(join(volume, "new/child"))).ino);
    } finally { await Promise.all(handles.map((handle) => handle.close())); }
    assert.equal((await stat(join(volume, "new"))).mode & 0o7777, 0o2770);
    assert.equal((await stat(join(volume, "new/child"))).mode & 0o7777, 0o2770);
    const alias = await openOrCreateSubPath(volume, "alias/child");
    await alias.close();
    assert.ok((await stat(join(volume, "existing/child"))).isDirectory());
    await assert.rejects(openOrCreateSubPath(volume, "../outside/new"));
    await assert.rejects(openOrCreateSubPath(volume, "escape/new"));
    await assert.rejects(openOrCreateSubPath(volume, "dangling/new"));
    await assert.rejects(openOrCreateSubPath(volume, "file/new"));
    await assert.rejects(stat(join(outside, "new")));
    await assert.rejects(stat(join(volume, "missing")));
    const file = await openOrCreateSubPath(volume, "file");
    try { assert.equal(await file.readFile("utf8"), "content"); } finally { await file.close(); }
  } finally { await rm(directory, { recursive: true, force: true }); }
});
