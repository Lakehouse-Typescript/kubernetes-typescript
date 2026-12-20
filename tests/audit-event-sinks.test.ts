import assert from "node:assert/strict";
import { chmod, mkdir, mkdtemp, readFile, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { AuditEventSinks } from "../src/audit/audit-event-sinks.js";

test("audit files rotate, retain backups, and recover after a write failure", async (context) => {
  const directory = await mkdtemp(join(tmpdir(), "audit-sinks-"));
  const path = join(directory, "logs", "audit.log");
  const errors: unknown[][] = [];
  context.mock.method(console, "error", (...args: unknown[]) => { errors.push(args); });
  try {
    const sinks = new AuditEventSinks({ logPath: path, logMaxSizeBytes: 16, logMaxBackups: 2 });
    for (let n = 1; n <= 5; n += 1) sinks.record({ n });
    await sinks.close();
    assert.equal(await readFile(path, "utf8"), '{"n":5}\n');
    assert.equal(await readFile(path + ".1", "utf8"), '{"n":3}\n{"n":4}\n');
    assert.equal(await readFile(path + ".2", "utf8"), '{"n":1}\n{"n":2}\n');
    if (process.platform !== "win32") assert.equal((await stat(path)).mode & 0o777, 0o600);

    const obstacle = join(directory, "obstacle");
    await writeFile(obstacle, "file");
    const retry = new AuditEventSinks({ logPath: join(obstacle, "audit.log"), logMaxSizeBytes: 1, logMaxBackups: 0 });
    const queue = retry as unknown as { fileQueue: Promise<void> };
    retry.record({ n: 1 });
    await queue.fileQueue;
    assert.equal(errors.length, 1);
    await rm(obstacle);
    await mkdir(obstacle);
    await chmod(obstacle, 0o700);
    retry.record({ n: 2 });
    retry.record({ n: 3 });
    await retry.close();
    assert.equal(await readFile(join(obstacle, "audit.log"), "utf8"), '{"n":3}\n');
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test("audit webhook batches retry in order and drain on close", async (context) => {
  const errors: unknown[][] = [], batches: unknown[] = [];
  context.mock.method(console, "error", (...args: unknown[]) => { errors.push(args); });
  const sinks = new AuditEventSinks({ webhookBatchSize: 2, webhookBufferSize: 4, webhookInitialBackoffMs: 10_000 });
  let fail = true;
  Object.assign(sinks, { webhook: { async postJson(batch: unknown) {
    if (fail) throw new Error("temporary failure");
    batches.push(batch);
  } } });
  const internal = sinks as unknown as { webhookFlush: Promise<boolean> | undefined; flushWebhook(): Promise<boolean> };
  try {
    sinks.record({ n: 1 });
    sinks.record({ n: 2 });
    assert.ok(internal.webhookFlush);
    assert.equal(await internal.webhookFlush, false);
    assert.equal(errors.length, 1);
    fail = false;
    assert.equal(await internal.flushWebhook(), true);
    sinks.record({ n: 3 });
    await sinks.close();
    sinks.record({ n: 4 });
    await sinks.close();
    assert.deepEqual(batches, [
      { apiVersion: "audit.k8s.io/v1", kind: "EventList", items: [{ n: 1 }, { n: 2 }] },
      { apiVersion: "audit.k8s.io/v1", kind: "EventList", items: [{ n: 3 }] },
    ]);
  } finally { await sinks.close(); }
});
