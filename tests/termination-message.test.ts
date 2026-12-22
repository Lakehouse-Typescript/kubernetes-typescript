import assert from "node:assert/strict";
import fs from "node:fs/promises";
import { mkdtemp, readFile, rm, stat, writeFile } from "node:fs/promises";
import { syncBuiltinESMExports } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import type { KubernetesObject } from "../src/api/types.js";
import {
  createTerminationFile, limitTerminationMessage, terminationContainerPath, terminationFilePath, terminationMessage,
} from "../src/node/termination-message.js";

test("termination messages prefer the mounted file and fall back to bounded logs on error", async () => {
  const root = await mkdtemp(join(tmpdir(), "termination-message-"));
  const filePath = terminationFilePath(root, "uid", "app", 0), logPath = join(root, "app.log");
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { uid: "uid" },
    spec: { containers: [{ name: "app" }] } };
  const spec = { terminationMessagePath: "/custom", terminationMessagePolicy: "FallbackToLogsOnError" };
  const read = (exit_code: number, extra: Record<string, unknown> = {}) =>
    terminationMessage({ spec, status: { exit_code, ...extra }, filePath, logPath });
  try {
    await createTerminationFile(filePath);
    assert.equal((await stat(filePath)).mode & 0o777, 0o666);
    assert.equal(await readFile(filePath, "utf8"), "");
    await writeFile(logPath, Array.from({ length: 100 }, (_, i) =>
      `2026-01-01T00:00:00Z stdout F line-${i}\n`).join(""));
    assert.equal(await read(0), "");
    assert.equal(await read(1, { reason: "ContainerCannotRun" }), "");
    const fallback = await read(1);
    assert.ok(fallback.startsWith("line-20\n"));
    assert.ok(fallback.endsWith("line-99\n"));
    await writeFile(filePath, "a".repeat(5000) + "done");
    const message = await read(1);
    assert.equal(Buffer.byteLength(message), 4096);
    assert.ok(message.endsWith("done"));

    const mountedPath = join(root, "mounted.termination");
    await writeFile(mountedPath, "mounted message");
    assert.equal(await terminationMessage({ spec, status: { mounts: [{ container_path: "/custom", host_path: mountedPath }] },
      filePath, logPath }), "mounted message");
    assert.match(await terminationMessage({ spec, status: {}, filePath: root, logPath }), /not a regular file/);

    const missingTerminationPath = join(root, "missing.termination");
    await writeFile(logPath, `2026-01-01T00:00:00Z stdout F ${"x".repeat(3000)}\n`);
    const oversizedFallback = await terminationMessage({ spec, status: { exit_code: 1 }, filePath: missingTerminationPath, logPath });
    assert.equal(Buffer.byteLength(oversizedFallback), 2048);
    assert.equal(oversizedFallback.trimEnd().at(-1), "x");
    assert.match(await terminationMessage({ spec, status: { exit_code: 1 }, filePath: missingTerminationPath,
      logPath: join(root, "missing.log") }), /Error on reading termination message from logs/);

    assert.equal(limitTerminationMessage("a".repeat(5000), {
      ...pod, spec: { containers: [{}, {}, {}, {}] },
    }).length, 3072);
    assert.equal(limitTerminationMessage("short", pod), "short");
    assert.equal(terminationContainerPath({ terminationMessagePath: "" }), "");
    assert.equal(terminationContainerPath({ terminationMessagePath: "relative" }), "/relative");
    assert.equal(terminationContainerPath({ terminationMessagePath: 12 }), "/dev/termination-log");
  } finally { await rm(root, { recursive: true, force: true }); }
});

test("termination files report non-Error read failures", async () => {
  const originalOpen = fs.open;
  fs.open = (() => Promise.reject("unexpected filesystem failure")) as typeof fs.open;
  syncBuiltinESMExports();
  try {
    const message = await terminationMessage({
      spec: { terminationMessagePath: "/custom" }, status: {}, filePath: "/tmp/termination.termination", logPath: "",
    });
    assert.equal(message, "Error on reading termination log /tmp/termination.termination: unexpected filesystem failure");
  } finally {
    fs.open = originalOpen;
    syncBuiltinESMExports();
  }
});

test("termination log fallback reports non-Error stream failures", async () => {
  const filePath = "/tmp/missing-termination.termination";
  const logPath = "/tmp/unreadable-container.log";
  const originalOpen = fs.open;
  const missing = Object.assign(new Error("missing termination file"), { code: "ENOENT" });
  fs.open = ((path: string) => path === filePath
    ? Promise.reject(missing)
    : Promise.reject("log open failure")) as typeof fs.open;
  syncBuiltinESMExports();
  try {
    const message = await terminationMessage({
      spec: { terminationMessagePath: "/custom", terminationMessagePolicy: "FallbackToLogsOnError" },
      status: { exit_code: 1 }, filePath, logPath,
    });
    assert.equal(message, "Error on reading termination message from logs: log open failure");
  } finally {
    fs.open = originalOpen;
    syncBuiltinESMExports();
  }
});
