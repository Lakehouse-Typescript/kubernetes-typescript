import assert from "node:assert/strict";
import { link, lstat, mkdir, mkdtemp, rm, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { PodVolumeManager } from "../../../src/node/pod-volume-manager.js";

test("disk usage counts allocated blocks across batches and skips symlink targets", { skip: process.platform === "win32" }, async () => {
  const base = await mkdtemp(join(tmpdir(), "disk-usage-"));
  const root = join(base, "root"), first = join(root, "first"), second = join(root, "second");
  const manager = Object.create(PodVolumeManager.prototype) as PodVolumeManager;
  try {
    await mkdir(first, { recursive: true });
    await mkdir(second);
    const files = Array.from({ length: 40 }, (_, index) => join(index % 2 === 0 ? first : second, `file-${index}`));
    await Promise.all(files.map((file, index) => writeFile(file, Buffer.alloc(4096, index))));
    const hardlink = join(second, "hardlink"), symbolic = join(root, "outside-link"), outside = join(base, "outside");
    await link(files[0]!, hardlink);
    await writeFile(outside, Buffer.alloc(1024 * 1024));
    await symlink(outside, symbolic);
    let expected = 0n;
    for (const path of [root, first, second, ...files, symbolic]) expected += (await lstat(path, { bigint: true })).blocks * 512n;
    assert.equal(await manager.pathUsage(root), expected);
    await assert.rejects(manager.pathUsage(join(root, "missing")));
  } finally { await rm(base, { recursive: true, force: true }); }
});

test("disk usage treats files removed during a scan as zero or retained directory blocks", { skip: process.platform === "win32" }, async () => {
  const base = await mkdtemp(join(tmpdir(), "disk-usage-races-"));
  const manager = Object.create(PodVolumeManager.prototype) as PodVolumeManager;
  const inspect = manager as unknown as {
    measureDiskUsageWithin(path: string, device: bigint, dedupedInodes: Set<string>, metadata?: Awaited<ReturnType<typeof lstat>>): Promise<bigint>;
  };
  const root = join(base, "root"), file = join(root, "file");
  try {
    await mkdir(root);
    await writeFile(file, "content");
    const fileMetadata = await lstat(file, { bigint: true });
    assert.equal(await inspect.measureDiskUsageWithin(file, fileMetadata.dev, new Set()), fileMetadata.blocks * 512n);
    assert.equal(await inspect.measureDiskUsageWithin(join(root, "removed-file"), fileMetadata.dev, new Set()), 0n);

    const directoryMetadata = await lstat(root, { bigint: true });
    await rm(root, { recursive: true });
    assert.equal(await inspect.measureDiskUsageWithin(root, directoryMetadata.dev, new Set(), directoryMetadata), directoryMetadata.blocks * 512n);
  } finally { await rm(base, { recursive: true, force: true }); }
});
