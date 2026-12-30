import assert from "node:assert/strict";
import { tmpdir } from "node:os";
import test from "node:test";
import { FilesystemVolumeStats } from "../../../src/node/filesystem-volume-stats.js";

test("zero-capacity filesystems report zero use without unsigned underflow", { skip: process.platform !== "linux" }, async () => {
  const stats = await new FilesystemVolumeStats().collect("/proc");
  assert.deepEqual(stats, {
    capacityBytes: 0n,
    availableBytes: 0n,
    usedBytes: 0n,
    inodes: 0n,
    inodesFree: 0n,
    inodesUsed: 0n,
  });
});

test("allocated filesystems report used blocks and inodes", { skip: process.platform !== "linux" }, async () => {
  const stats = await new FilesystemVolumeStats().collect(tmpdir());
  assert.ok(stats.usedBytes > 0n);
  assert.ok(stats.inodesUsed > 0n);
});
