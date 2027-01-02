import assert from "node:assert/strict";
import test from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { ApiError } from "../../src/api/errors.js";
import { NamespacedReconcileQueue } from "../../src/cluster/namespaced-reconcile-queue.js";
import { ObjectReconciler } from "../../src/cluster/reconcile-each.js";
import { RetryBackoff } from "../../src/cluster/retry-backoff.js";
import { parallelBatch, slowStartBatch } from "../../src/cluster/slow-start-batch.js";

test("a namespace that keeps failing does not hold up the others", { timeout: 5_000 }, async (t) => {
  const stop = new AbortController();
  t.after(() => stop.abort());
  const passes: string[] = [];
  const queue = new NamespacedReconcileQueue(stop.signal, async (namespace) => {
    passes.push(namespace ?? "*");
    if (namespace === "broken") throw new Error("one bad object");
  }, () => undefined);
  void queue.request("broken");
  await delay(10);
  const started = performance.now();
  void queue.request("healthy");
  while (!passes.includes("healthy")) await delay(1);
  const waited = performance.now() - started;
  assert.ok(waited < 150, `waited ${waited} ms for the backoff of another namespace`);
  stop.abort();
  await queue.settled();
});

test("a failing namespace backs off even when it is requested again", async (t) => {
  const stop = new AbortController();
  t.after(() => stop.abort());
  let attempts = 0;
  const queue = new NamespacedReconcileQueue(stop.signal, async () => {
    attempts += 1;
    throw new Error("storage unavailable");
  }, () => undefined);
  void queue.request("broken");
  // Watch events caused by the partial writes of a failing pass must not turn it into a hot loop.
  for (let index = 0; index < 90; index += 1) {
    void queue.request("broken");
    await delay(5);
  }
  assert.ok(attempts >= 2 && attempts <= 3, `${attempts} attempts in 450 ms`);
  stop.abort();
  await queue.settled();
});

test("a delayed request runs at the earliest deadline and stops with the controller", async (t) => {
  const stop = new AbortController();
  t.after(() => stop.abort());
  const passes: number[] = [];
  const started = performance.now();
  const queue = new NamespacedReconcileQueue(stop.signal, async () => { passes.push(performance.now() - started); }, () => undefined);
  queue.requestAfter("default", 400);
  queue.requestAfter("default", 60);
  queue.requestAfter("default", 200);
  await delay(150);
  assert.equal(passes.length, 1);
  assert.ok(passes[0]! >= 55);
  queue.requestAfter("default", 50);
  stop.abort();
  await delay(100);
  assert.equal(passes.length, 1);
});

test("one pass handles every object and raises a conflict at its end", async () => {
  const reported: unknown[] = [], handled: string[] = [];
  const objects = ["a", "conflict", "broken", "z"].map((name) => ({ apiVersion: "v1", kind: "ConfigMap", metadata: { name, namespace: "default" } }));
  const reconciler = new ObjectReconciler((error) => reported.push(error));
  const failure = new Error("broken");
  await assert.rejects(reconciler.each(objects, (object) => object, async (object) => {
    handled.push(object.metadata.name);
    if (object.metadata.name === "conflict") throw new ApiError("Conflict", "changed");
    if (object.metadata.name === "broken") throw failure;
  }), /changed/);
  assert.deepEqual(handled, ["a", "conflict", "broken", "z"]);
  assert.deepEqual(reported, [failure]);
});

test("slow start stops after the first failing batch", async () => {
  const started: number[] = [];
  await assert.rejects(slowStartBatch(100, async (index) => {
    started.push(index);
    if (index >= 3) throw new Error("rejected");
  }), /rejected/);
  assert.equal(started.length, 7);
  let active = 0, maximum = 0;
  const completed = await parallelBatch(40, async () => {
    active += 1;
    maximum = Math.max(maximum, active);
    await delay(1);
    active -= 1;
  });
  assert.equal(completed, true);
  assert.equal(maximum, 16);
  assert.equal(await slowStartBatch(10, async () => undefined, async () => false), false);
});

test("retry delays grow, reset after a quiet period and are collected", () => {
  let now = 0;
  const backoff = new RetryBackoff(1_000, 4_000, () => now);
  assert.deepEqual([backoff.next("a"), backoff.next("a"), backoff.next("a"), backoff.next("a")], [1_000, 2_000, 4_000, 4_000]);
  now += 1_500;
  assert.equal(backoff.remaining("a"), 2_500);
  now += 9_000;
  backoff.next("b");
  assert.equal((backoff as unknown as { entries: Map<string, unknown> }).entries.size, 1);
  assert.equal(backoff.next("a"), 1_000);
});
