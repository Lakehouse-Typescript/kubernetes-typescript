import assert from "node:assert/strict";
import { mkdir, mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { AuditEventSinks } from "../../../src/audit/audit-event-sinks.js";

interface InternalAuditEventSinks {
  fileQueue: Promise<void>;
  webhookQueue: Array<Record<string, unknown>>;
  webhookFlush: Promise<boolean> | undefined;
  flushWebhook(): Promise<boolean>;
  deliverWebhookBatch(): Promise<boolean>;
  scheduleWebhookFlush(delayMs: number): void;
}

function internal(sinks: AuditEventSinks): InternalAuditEventSinks {
  return sinks as unknown as InternalAuditEventSinks;
}

test("audit sink reports filesystem errors without treating them as missing files", async (context) => {
  const errors: unknown[][] = [];
  context.mock.method(console, "error", (...args: unknown[]) => { errors.push(args); });

  const invalidPath = new AuditEventSinks({ logPath: "\0" });
  invalidPath.record({ event: "invalid path" });
  await invalidPath.close();

  const nonErrorFailure = new AuditEventSinks({ logPath: "/unused/audit.log" });
  Object.assign(nonErrorFailure, { async writeLogLine() { throw "write failed"; } });
  nonErrorFailure.record({ event: "string failure" });
  await nonErrorFailure.close();

  assert.equal(errors.length, 2);
  assert.equal(errors[1]?.[1], "write failed");
});

test("audit rotation reports a non-missing backup rename failure", async (context) => {
  const directory = await mkdtemp(join(tmpdir(), "audit-rename-"));
  const path = join(directory, "audit.log");
  const errors: unknown[][] = [];
  context.mock.method(console, "error", (...args: unknown[]) => { errors.push(args); });
  try {
    const sinks = new AuditEventSinks({ logPath: path, logMaxSizeBytes: 1, logMaxBackups: 1 });
    sinks.record({ n: 1 });
    await internal(sinks).fileQueue;
    await mkdir(path + ".1");
    sinks.record({ n: 2 });
    await sinks.close();
    assert.equal(errors.length, 1);
    assert.match(String(errors[0]?.[1]), /EISDIR|directory/i);
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test("audit webhook handles empty and unavailable delivery queues", async () => {
  const unavailable = new AuditEventSinks({});
  const unavailableInternal = internal(unavailable);
  unavailableInternal.scheduleWebhookFlush(10_000);
  await unavailableInternal.flushWebhook();
  unavailableInternal.webhookQueue.push({ n: 1 });
  assert.equal(await unavailableInternal.deliverWebhookBatch(), true);
  await unavailable.close();

  const batches: unknown[] = [];
  const available = new AuditEventSinks({ webhookBatchSize: 2, webhookBufferSize: 2 });
  Object.assign(available, { webhook: { async postJson(value: unknown) { batches.push(value); } } });
  const availableInternal = internal(available);
  await availableInternal.flushWebhook();
  assert.equal(await availableInternal.deliverWebhookBatch(), true);
  availableInternal.scheduleWebhookFlush(10_000);
  availableInternal.scheduleWebhookFlush(20_000);
  await available.close();
  availableInternal.scheduleWebhookFlush(1);
  assert.deepEqual(batches, []);
});

test("audit webhook close stops retrying a failed non-Error batch", async (context) => {
  const errors: unknown[][] = [];
  context.mock.method(console, "error", (...args: unknown[]) => { errors.push(args); });
  const sinks = new AuditEventSinks({ webhookBatchSize: 1, webhookBufferSize: 1, webhookMaxWaitMs: 10_000 });
  let attempts = 0;
  Object.assign(sinks, { webhook: { async postJson() { attempts += 1; throw "webhook unavailable"; } } });
  sinks.record({ n: 1 });
  await sinks.close();
  assert.equal(attempts, 2);
  assert.equal(errors.length, 2);
  assert.equal(errors[0]?.[1], "webhook unavailable");
});

test("audit webhook schedules queued batches after an in-flight delivery", async () => {
  let firstStarted!: () => void;
  let releaseFirst!: () => void;
  const started = new Promise<void>((resolve) => { firstStarted = resolve; });
  const blocked = new Promise<void>((resolve) => { releaseFirst = resolve; });
  const batches: unknown[] = [];
  const sinks = new AuditEventSinks({ webhookBatchSize: 1, webhookBufferSize: 2, webhookMaxWaitMs: 10_000 });
  let attempts = 0;
  Object.assign(sinks, { webhook: { async postJson(value: unknown) {
    attempts += 1;
    if (attempts === 1) { firstStarted(); await blocked; }
    batches.push(value);
  } } });
  const internals = internal(sinks);
  internals.scheduleWebhookFlush(10_000);
  sinks.record({ n: 1 });
  await started;
  sinks.record({ n: 2 });
  const firstFlush = internals.webhookFlush;
  assert.ok(firstFlush);
  releaseFirst();
  await firstFlush;
  assert.ok(internals.webhookFlush === undefined);
  internals.scheduleWebhookFlush(20_000);
  await sinks.close();
  assert.equal(attempts, 2);
  assert.deepEqual(batches.map((batch) => (batch as { items: unknown[] }).items), [[{ n: 1 }], [{ n: 2 }]]);
});
