import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../src/api/resources.js";
import { EventExpirationQueue } from "../../src/storage/event-expiration-queue.js";

test("event expiration deadlines stay ordered through updates and removals", () => {
  const resource = new ResourceRegistry().getByPlural("events", "", "v1")!;
  const queue = new EventExpirationQueue();
  const expected = new Map<string, { deadline: number; sequence: number }>();
  let random = 17;
  const next = () => { random = (Math.imul(random, 1_664_525) + 1_013_904_223) >>> 0; return random >>> 16; };
  const check = () => {
    const first = [...expected].sort((a, b) => a[1].deadline - b[1].deadline || a[1].sequence - b[1].sequence)[0];
    assert.equal(queue.peek()?.key, first?.[0]);
    assert.equal(queue.peek()?.deadline, first?.[1].deadline);
  };
  for (let sequence = 0; sequence < 5_000; sequence++) {
    const key = `event-${next() % 100}`;
    if (next() % 4 === 0) {
      assert.equal(queue.delete(key), expected.delete(key));
    } else {
      const deadline = next() % 30;
      queue.set({ key, deadline, resource, namespace: "ns", name: key, resourceVersion: String(sequence) });
      expected.set(key, { deadline, sequence });
    }
    check();
  }
  while (expected.size > 0) {
    const key = queue.peek()!.key;
    assert.equal(queue.delete(key), true);
    expected.delete(key);
    check();
  }
  queue.set({ key: "last", deadline: 1, resource, namespace: "ns", name: "last", resourceVersion: "1" });
  queue.clear();
  assert.equal(queue.peek(), undefined);
  assert.equal(queue.delete("last"), false);
});
