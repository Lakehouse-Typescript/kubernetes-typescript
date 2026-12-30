import assert from "node:assert/strict";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { LocalVolumeMounter } from "../../src/node/local-volume.js";

test("local directory mounts work in a Linux mount namespace", {
  skip: process.platform !== "linux" || process.env.KUBERNETES_LOCAL_VOLUME_LIVE !== "true",
}, async () => {
  const base = await mkdtemp(join(tmpdir(), "local-volume-live-"));
  const pods = join(base, "pods");
  const source = join(base, "disk");
  const target = (pod: string) => join(pods, pod, "volumes", "kubernetes.io~local-volume", "data", "mount");
  const mounter = new LocalVolumeMounter(pods, join(base, "plugins", "local"));
  try {
    await mkdir(source);
    await writeFile(join(source, "data"), "hello");
    const input = { source, volumeName: "pv", block: false, options: [] };
    await mounter.mount({ ...input, target: target("one"), readOnly: false });
    await mounter.mount({ ...input, target: target("two"), readOnly: true });
    assert.equal(await readFile(join(target("two"), "data"), "utf8"), "hello");
    await assert.rejects(writeFile(join(target("two"), "other"), "x"), { code: "EROFS" });
    await writeFile(join(target("one"), "data"), "updated");
    assert.equal(await readFile(join(target("two"), "data"), "utf8"), "updated");
  } finally {
    await mounter.cleanupPod(join(pods, "one"));
    await mounter.cleanupPod(join(pods, "two"));
    await rm(base, { recursive: true, force: true });
  }
});
