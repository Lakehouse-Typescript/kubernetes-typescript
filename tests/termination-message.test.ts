import assert from "node:assert/strict";
import { mkdtemp, readFile, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import type { KubernetesObject } from "../src/api/types.js";
import { createTerminationFile, limitTerminationMessage, terminationFilePath, terminationMessage } from "../src/node/termination-message.js";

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
    assert.equal(limitTerminationMessage("a".repeat(5000), {
      ...pod, spec: { containers: [{}, {}, {}, {}] },
    }).length, 3072);
  } finally { await rm(root, { recursive: true, force: true }); }
});
