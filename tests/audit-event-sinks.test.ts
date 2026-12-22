import assert from "node:assert/strict";
import { chmod, mkdir, mkdtemp, readFile, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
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

test("audit sink options reject invalid limits and validate webhook buffering", async () => {
  for (const [options, message] of [
    [{ logMaxSizeBytes: 0 }, /maximum size/],
    [{ logMaxBackups: -1 }, /maximum backups/],
    [{ webhookBatchSize: 0 }, /batch size/],
    [{ webhookBatchSize: 2, webhookBufferSize: 1 }, /buffer size/],
    [{ webhookMaxWaitMs: 0 }, /maximum wait/],
    [{ webhookInitialBackoffMs: 0 }, /initial backoff/],
  ] as const) assert.throws(() => new AuditEventSinks(options), message);
  const directory = await mkdtemp(join(tmpdir(), "audit-webhook-config-"));
  try {
    const config = join(directory, "config.json");
    await writeFile(config, JSON.stringify({ apiVersion: "v1", kind: "Config", "current-context": "webhook",
      contexts: [{ name: "webhook", context: { cluster: "review" } }],
      clusters: [{ name: "review", cluster: { server: "https://127.0.0.1" } }] }));
    assert.doesNotThrow(() => new AuditEventSinks({ webhookConfigFile: config }));
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test("audit webhook buffers are bounded and timed batches flush", async (context) => {
  const errors: unknown[][] = [], batches: unknown[] = [];
  context.mock.method(console, "error", (...args: unknown[]) => { errors.push(args); });
  const bounded = new AuditEventSinks({ webhookBatchSize: 2, webhookBufferSize: 2, webhookMaxWaitMs: 10_000 });
  let release: (() => void) | undefined;
  const blocked = new Promise<void>((resolve) => { release = resolve; });
  Object.assign(bounded, { webhook: { async postJson(batch: unknown) { batches.push(batch); await blocked; } } });
  try {
    bounded.record({ n: 1 });
    bounded.record({ n: 2 });
    bounded.record({ n: 3 });
    bounded.record({ n: 4 });
    bounded.record({ n: 5 });
    assert.equal(errors.length, 1);
    release?.();
    await bounded.close();
    assert.deepEqual((batches[0] as { items: unknown[] }).items, [{ n: 1 }, { n: 2 }]);
  } finally { await bounded.close(); }

  const timed = new AuditEventSinks({ webhookBatchSize: 2, webhookBufferSize: 2, webhookMaxWaitMs: 1 });
  Object.assign(timed, { webhook: { async postJson(batch: unknown) { batches.push(batch); } } });
  timed.record({ n: 3 });
  await new Promise((resolve) => setTimeout(resolve, 20));
  assert.equal((batches.at(-1) as { items: unknown[] }).items.length, 1);
  await timed.close();
});
