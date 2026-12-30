import assert from "node:assert/strict";
import fs, { mkdir, mkdtemp, rm } from "node:fs/promises";
import { syncBuiltinESMExports } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { writeResourceCheckpoint } from "../../src/node/resource-checkpoint.js";

test("resource checkpoint cleanup removes its temporary file after a failed rename", async () => {
  const root = await mkdtemp(join(tmpdir(), "resource-checkpoint-"));
  const destination = join(root, "directory");
  try {
    await mkdir(destination);
    await assert.rejects(writeResourceCheckpoint(destination, { version: 1 }));
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("resource checkpoint reports a cleanup failure after a failed rename", async () => {
  const root = await mkdtemp(join(tmpdir(), "resource-checkpoint-cleanup-"));
  const destination = join(root, "directory");
  await mkdir(destination);
  const originalUnlink = fs.unlink;
  const originalConsoleError = console.error;
  const cleanupError = new Error("cleanup denied");
  let logged: unknown[] = [];
  fs.unlink = async () => { throw cleanupError; };
  syncBuiltinESMExports();
  console.error = (...values: unknown[]) => { logged = values; };
  try {
    await assert.rejects(writeResourceCheckpoint(destination, { version: 2 }));
    assert.deepEqual(logged, ["Resource checkpoint cleanup failed", cleanupError]);
  } finally {
    fs.unlink = originalUnlink;
    syncBuiltinESMExports();
    console.error = originalConsoleError;
    await rm(root, { recursive: true, force: true });
  }
});

test("resource checkpoint ignores a cleanup race after a failed rename", async () => {
  const root = await mkdtemp(join(tmpdir(), "resource-checkpoint-race-"));
  const destination = join(root, "directory");
  await mkdir(destination);
  const originalUnlink = fs.unlink;
  const originalConsoleError = console.error;
  const cleanupError = Object.assign(new Error("temporary file already gone"), { code: "ENOENT" });
  let logged = false;
  fs.unlink = async () => { throw cleanupError; };
  syncBuiltinESMExports();
  console.error = () => { logged = true; };
  try {
    await assert.rejects(writeResourceCheckpoint(destination, { version: 3 }));
    assert.equal(logged, false);
  } finally {
    fs.unlink = originalUnlink;
    syncBuiltinESMExports();
    console.error = originalConsoleError;
    await rm(root, { recursive: true, force: true });
  }
});
