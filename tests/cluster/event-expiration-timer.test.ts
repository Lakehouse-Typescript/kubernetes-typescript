import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../src/api/resources.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

test("event expiry shares a timer and follows updates, removals and deadlines", async () => {
  const originalTimeout = globalThis.setTimeout, originalClear = globalThis.clearTimeout, originalNow = Date.now;
  const timers: Array<{ callback: () => void; delay: number; cleared: boolean; unref(): void }> = [];
  let now = 1_000;
  globalThis.setTimeout = ((callback: () => void, delay = 0) => {
    const timer = { callback, delay, cleared: false, unref() {} };
    timers.push(timer);
    return timer;
  }) as unknown as typeof globalThis.setTimeout;
  globalThis.clearTimeout = ((timer: (typeof timers)[number]) => { timer.cleared = true; }) as unknown as typeof globalThis.clearTimeout;
  Date.now = () => now;
  const resource = new ResourceRegistry().getByPlural("events", "", "v1")!;
  const store = new MemoryObjectStore(0, 1), bulk = new MemoryObjectStore(0, 1), long = new MemoryObjectStore(0, 3_000_000);
  const create = (target: MemoryObjectStore, name: string) => target.create(resource, {
    apiVersion: "v1", kind: "Event", metadata: { name, namespace: "ns" },
  });
  try {
    const watch = await store.watch({ resource, includeInitialState: false });
    const a = await create(store, "a");
    now = 1_100;
    await create(store, "b");
    assert.equal(timers.length, 1);
    now = 1_200;
    await store.update(resource, { ...a, reason: "Updated" }, a.metadata.resourceVersion);
    assert.equal(timers[0]?.cleared, true);
    assert.equal(timers[1]?.delay, 900);
    now = 1_300;
    await store.delete(resource, "ns", "b");
    assert.equal(timers[1]?.cleared, true);
    assert.equal(timers[2]?.delay, 900);
    await create(store, "c");
    await create(store, "d");
    assert.equal(timers.length, 3);
    now = 2_100;
    timers[0]!.callback();
    timers[1]!.callback();
    assert.equal(await store.count(resource), 3);
    now = 2_200;
    timers[2]!.callback();
    assert.equal(timers[3]?.delay, 100);
    now = 2_300;
    timers[3]!.callback();
    assert.equal(await store.count(resource), 0);
    const iterator = watch.events[Symbol.asyncIterator]();
    const changes = [];
    for (let index = 0; index < 9; index++) {
      const event = (await iterator.next()).value;
      if (event?.type !== "BOOKMARK") changes.push([event?.type, event?.object.metadata.name]);
    }
    assert.deepEqual(changes, [["ADDED", "a"], ["ADDED", "b"], ["MODIFIED", "a"], ["DELETED", "b"],
      ["ADDED", "c"], ["ADDED", "d"], ["DELETED", "a"], ["DELETED", "c"], ["DELETED", "d"]]);
    watch.close();

    const firstBulkTimer = timers.length;
    for (let index = 0; index < 300; index++) await create(bulk, `bulk-${index}`);
    assert.equal(timers.length, firstBulkTimer + 1);
    now += 1_000;
    timers[firstBulkTimer]!.callback();
    assert.equal(await bulk.count(resource), 44);
    assert.equal(timers[firstBulkTimer + 1]?.delay, 0);
    timers[firstBulkTimer + 1]!.callback();
    assert.equal(await bulk.count(resource), 0);

    await create(long, "long");
    const longTimer = timers.at(-1)!;
    assert.equal(longTimer.delay, 2_147_483_647);
    now += longTimer.delay;
    longTimer.callback();
    assert.equal(await long.count(resource), 1);
    assert.equal(timers.at(-1)?.delay, 3_000_000_000 - 2_147_483_647);
  } finally {
    await Promise.all([store.close(), bulk.close(), long.close()]);
    globalThis.setTimeout = originalTimeout;
    globalThis.clearTimeout = originalClear;
    Date.now = originalNow;
  }
});
