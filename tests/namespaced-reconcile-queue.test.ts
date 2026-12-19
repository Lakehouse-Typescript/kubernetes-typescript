import assert from "node:assert/strict";
import test from "node:test";
import { NamespacedReconcileQueue } from "../src/cluster/namespaced-reconcile-queue.js";
import { ApiError } from "../src/api/errors.js";

test("a synchronous requeue waits for the current reconciliation", async () => {
  const stop = new AbortController();
  let calls = 0;
  let active = 0;
  let maximumActive = 0;
  const queue = new NamespacedReconcileQueue(stop.signal, async () => {
    active += 1;
    maximumActive = Math.max(maximumActive, active);
    calls += 1;
    if (calls === 1) void queue.request("default");
    await Promise.resolve();
    active -= 1;
  }, (error) => { throw error; });
  await queue.request("default");
  assert.equal(calls, 2);
  assert.equal(maximumActive, 1);
});

test("a continuously requeued controller yields to cancellation", async () => {
  const stop = new AbortController();
  let reconciliations = 0;
  const queue = new NamespacedReconcileQueue(stop.signal, async () => {
    await Promise.resolve();
    reconciliations += 1;
    if (reconciliations < 1_000) void queue.request("default");
  }, (error) => { throw error; });
  setImmediate(() => stop.abort());
  await queue.request("default");
  assert.ok(reconciliations > 0 && reconciliations < 1_000);
});

test("conflicts retry quietly while other errors are reported", { timeout: 5000 }, async () => {
  const stop = new AbortController();
  const reported: unknown[] = [];
  const failure = new Error("reconciliation failed");
  let calls = 0;
  const queue = new NamespacedReconcileQueue(stop.signal, async () => {
    calls += 1;
    if (calls === 1) throw new ApiError("Conflict", "object changed");
    if (calls === 2) throw failure;
  }, (error) => reported.push(error));
  try {
    await queue.request("default");
    assert.equal(calls, 3);
    assert.deepEqual(reported, [failure]);
  } finally {
    stop.abort();
  }
});
