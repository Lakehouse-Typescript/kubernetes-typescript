import assert from "node:assert/strict";
import test from "node:test";
import type { KubernetesObject } from "../../src/api/types.js";
import { SchedulingBackoff } from "../../src/scheduler/scheduling-backoff.js";

const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "p" }, spec: { containers: [] } };

test("scheduling backoff rejects invalid durations", () => {
  for (const [initial, maximum] of [[0, 10], [10, 0], [20, 10], [1, 2_147_483_648], [Number.NaN, 10]]) {
    assert.throws(() => new SchedulingBackoff(initial!, maximum!, () => {}), /requires positive durations/);
  }
});

test("failed scheduling waits for a relevant event and applies capped exponential backoff", (context) => {
  context.mock.timers.enable({ apis: ["setTimeout", "Date"], now: 1_000 });
  let wakes = 0;
  const backoff = new SchedulingBackoff(20, 50, () => { wakes++; });
  try {
    backoff.fail("p", backoff.begin("p"));
    context.mock.timers.tick(100);
    assert.equal(backoff.ready("p"), false);
    backoff.notify("pods", { type: "MODIFIED", revision: "1", previous: pod,
      object: { ...pod, status: { conditions: [{ type: "PodScheduled", status: "False" }] } } });
    assert.equal(wakes, 0);
    backoff.notify("nodes", { type: "ADDED", revision: "2", object: { apiVersion: "v1", kind: "Node", metadata: { name: "n" } } });
    context.mock.timers.tick(0);
    assert.equal(wakes, 1);
    assert.equal(backoff.ready("p"), true);
    backoff.fail("p", backoff.begin("p"), true);
    context.mock.timers.tick(39);
    assert.equal(backoff.ready("p"), false);
    context.mock.timers.tick(1);
    assert.equal(backoff.ready("p"), true);
    backoff.fail("p", backoff.begin("p"), true);
    context.mock.timers.tick(49);
    assert.equal(backoff.ready("p"), false);
    context.mock.timers.tick(1);
    assert.equal(backoff.ready("p"), true);
    backoff.forget("p");
    assert.equal(backoff.ready("p"), true);
  } finally {
    backoff.close();
  }
});

test("idle failures are flushed after five minutes and close cancels retries", (context) => {
  context.mock.timers.enable({ apis: ["setTimeout", "Date"], now: 1_000 });
  let wakes = 0;
  const backoff = new SchedulingBackoff(20, 50, () => { wakes++; });
  backoff.fail("p", backoff.begin("p"));
  context.mock.timers.tick(300_000);
  assert.equal(wakes, 1);
  assert.equal(backoff.ready("p"), true);
  backoff.fail("p", backoff.begin("p"), true);
  backoff.close();
  context.mock.timers.tick(1_000);
  assert.equal(wakes, 1);
});

test("backoff flushes can wake before a long retry delay expires", (context) => {
  context.mock.timers.enable({ apis: ["setTimeout", "Date"], now: 1_000 });
  let wakes = 0;
  const backoff = new SchedulingBackoff(600_000, 600_000, () => { wakes++; });
  try {
    backoff.fail("p", backoff.begin("p"));
    context.mock.timers.tick(300_000);
    assert.equal(wakes, 1);
    assert.equal(backoff.ready("p"), false);
    context.mock.timers.tick(300_000);
    assert.equal(wakes, 2);
    assert.equal(backoff.ready("p"), true);
  } finally {
    backoff.close();
  }
});
