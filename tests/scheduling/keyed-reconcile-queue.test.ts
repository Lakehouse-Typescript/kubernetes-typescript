import assert from "node:assert/strict";
import test from "node:test";
import { setImmediate as nextTurn, setTimeout as delay } from "node:timers/promises";
import { ApiError } from "../../src/api/errors.js";
import { KeyedReconcileQueue } from "../../src/cluster/keyed-reconcile-queue.js";

function gate(): { promise: Promise<void>; open: () => void } {
  let open!: () => void;
  const promise = new Promise<void>((resolve) => { open = resolve; });
  return { promise, open };
}

async function waitUntil(check: () => boolean): Promise<void> {
  const deadline = Date.now() + 2_000;
  while (!check()) {
    if (Date.now() >= deadline) assert.fail("queue did not reach the expected state");
    await nextTurn();
  }
}

test("keys run concurrently within the limit and requeued keys never overlap", async () => {
  const stop = new AbortController();
  const gates = new Map(["a", "b", "c"].map((key) => [key, gate()]));
  const started: string[] = [];
  const active = new Set<string>();
  let maximum = 0;
  const queue = new KeyedReconcileQueue(stop.signal, 2, async (key) => {
    assert.equal(active.has(key), false);
    active.add(key);
    maximum = Math.max(maximum, active.size);
    started.push(key);
    await gates.get(key)!.promise;
    active.delete(key);
  }, (error) => assert.fail(String(error)));
  try {
    queue.request("a");
    queue.request("a");
    queue.request("b");
    queue.request("c");
    await waitUntil(() => started.length === 2);
    assert.deepEqual(started, ["a", "b"]);
    queue.request("a");
    queue.request("a");
    gates.get("b")!.open();
    await waitUntil(() => started.length === 3);
    assert.deepEqual(started, ["a", "b", "c"]);
    gates.get("a")!.open();
    gates.get("c")!.open();
    await queue.settled();
    assert.deepEqual(started, ["a", "b", "c", "a"]);
    assert.equal(maximum, 2);
  } finally {
    stop.abort();
    for (const item of gates.values()) item.open();
    await queue.settled();
  }
});

test("a failed key retries without delaying other keys", { timeout: 5_000 }, async () => {
  const stop = new AbortController();
  const started: string[] = [];
  const errors: unknown[] = [];
  const failure = new Error("storage unavailable");
  let attempts = 0;
  const queue = new KeyedReconcileQueue(stop.signal, 1, async (key) => {
    started.push(key);
    if (key !== "a") return;
    attempts += 1;
    if (attempts === 1) throw new ApiError("Conflict", "object changed");
    if (attempts === 2) throw failure;
  }, (error) => errors.push(error));
  try {
    queue.request("a");
    queue.request("b");
    await waitUntil(() => started.includes("b"));
    assert.deepEqual(started, ["a", "b"]);
    await queue.settled();
    assert.deepEqual(started, ["a", "b", "a", "a"]);
    assert.deepEqual(errors, [failure]);
  } finally {
    stop.abort();
  }
});

test("a new request cancels a scheduled retry and contains reporting failures", async () => {
  const stop = new AbortController();
  const reported: unknown[] = [];
  const originalError = console.error;
  console.error = (...values) => { reported.push(values[1]); };
  let attempts = 0;
  const queue = new KeyedReconcileQueue(stop.signal, 1, async () => {
    attempts++;
    if (attempts === 1) throw new Error("temporary failure");
  }, () => { throw new Error("reporting failed"); });
  const state = queue as unknown as { retries: Map<string, ReturnType<typeof setTimeout>> };
  try {
    queue.request("work");
    await waitUntil(() => state.retries.has("work"));
    queue.request("work");
    assert.equal(state.retries.has("work"), false);
    await queue.settled();
    assert.equal(attempts, 2);
    assert.equal(reported.length, 1);
    assert.equal((reported[0] as Error).message, "reporting failed");
  } finally {
    stop.abort();
    console.error = originalError;
  }
});

test("cancellation clears retries and waits for active work", async () => {
  const stop = new AbortController();
  const blocked = gate();
  const started: string[] = [];
  const queue = new KeyedReconcileQueue(stop.signal, 2, async (key) => {
    started.push(key);
    if (key === "retry") throw new ApiError("Conflict", "object changed");
    await blocked.promise;
  }, (error) => assert.fail(String(error)));
  queue.request("retry");
  queue.request("blocked");
  await waitUntil(() => started.length === 2);
  stop.abort();
  queue.request("ignored");
  let settled = false;
  const finished = queue.settled().then(() => { settled = true; });
  await delay(10);
  assert.equal(settled, false);
  blocked.open();
  await finished;
  assert.deepEqual(started, ["retry", "blocked"]);
});

test("worker counts must be positive integers", () => {
  const stop = new AbortController();
  for (const count of [0, -1, 1.5, Number.NaN]) {
    assert.throws(() => new KeyedReconcileQueue(stop.signal, count, async () => {}, () => {}), RangeError);
  }
});
