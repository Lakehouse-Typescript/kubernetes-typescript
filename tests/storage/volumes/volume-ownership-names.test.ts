import assert from "node:assert/strict";
import { lstat, mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test, { type TestContext } from "node:test";
import { setVolumeOwnership } from "../../../src/node/volume-ownership.js";

const linux = { skip: process.platform === "linux" ? false : "needs Linux file descriptors" };

async function volume(context: TestContext): Promise<string> {
  const directory = await mkdtemp(join(tmpdir(), "volume-ownership-"));
  context.after(() => rm(directory, { recursive: true, force: true }));
  return directory;
}

test("a volume can hold names that are not valid UTF-8", linux, async (context) => {
  const root = await volume(context), prefix = Buffer.from(root + "/");
  const path = (...parts: number[][]): Buffer => Buffer.concat([prefix, ...parts.map((part) => Buffer.from(part))]);
  const name = [0x63, 0x61, 0x66, 0xe9], inner = [0x2f, 0xff];
  await mkdir(path(name), { mode: 0o700 });
  await writeFile(path(name, inner), "", { mode: 0o600 });
  await setVolumeOwnership(root, process.getgid!());
  assert.equal((await lstat(path(name))).mode & 0o7777, 0o2770);
  assert.equal((await lstat(path(name, inner))).mode & 0o7777, 0o660);
});

test("a volume can be hundreds of levels deep", linux, async (context) => {
  const root = await volume(context), deepest = join(root, ...Array.from({ length: 700 }, () => "d"));
  await mkdir(deepest, { recursive: true });
  await writeFile(join(deepest, "file"), "", { mode: 0o600 });
  await setVolumeOwnership(root, process.getgid!());
  assert.equal((await lstat(join(deepest, "file"))).mode & 0o7777, 0o660);
});
