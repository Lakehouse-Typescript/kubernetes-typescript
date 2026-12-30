import assert from "node:assert/strict";
import test from "node:test";
import { AsyncQueue } from "../../src/storage/async-queue.js";

test("async queue termination is final across close, fail and push", async () => {
  const queue = new AsyncQueue<number>();
  queue.close();
  queue.close();
  queue.fail(new Error("late failure"));

  assert.equal(queue.push(1), false);
  assert.deepEqual(await queue[Symbol.asyncIterator]().next(), { value: undefined, done: true });
});

test("a failed async queue rejects pending and later readers", async () => {
  const queue = new AsyncQueue<number>();
  const error = new Error("queue failed");
  const iterator = queue[Symbol.asyncIterator]();
  const pending = iterator.next();

  queue.fail(error);
  queue.fail(new Error("late failure"));

  await assert.rejects(pending, error);
  await assert.rejects(iterator.next(), error);
  assert.equal(queue.push(1), false);
});

test("an async queue rejects values beyond its buffer limit", () => {
  const queue = new AsyncQueue<number>();
  for (let index = 0; index < 4_096; index += 1) assert.equal(queue.push(index), true);
  assert.equal(queue.push(4_096), false);
});
