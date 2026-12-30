import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { NfsVolumeMounter } from "../../../src/node/nfs-volume.js";

const server = process.env.KUBERNETES_TEST_NFS_SERVER;
const exportPath = process.env.KUBERNETES_TEST_NFS_EXPORT;

test("a live NFS export mounts read-only and reports filesystem statistics", {
  skip: process.platform !== "linux" || !server || !exportPath,
  timeout: 120_000,
}, async () => {
  const directory = await mkdtemp(join(tmpdir(), "nfs-live-"));
  const target = join(directory, "mount");
  const mounter = new NfsVolumeMounter();
  try {
    const options = (process.env.KUBERNETES_TEST_NFS_OPTIONS ?? "").split(",").filter(Boolean);
    await mounter.mount({ server, path: exportPath }, target, options, true);
    assert.deepEqual(await mounter.mountedTargetsWithin(directory), [target]);
    assert.ok((await mounter.volumeStats(target)).capacityBytes > 0n);
    await mounter.mount({ server, path: exportPath }, target, options, true);
  } finally {
    await mounter.unmountWithin(directory);
    assert.deepEqual(await mounter.mountedTargetsWithin(directory), []);
    await rm(directory, { recursive: true, force: true });
  }
});
