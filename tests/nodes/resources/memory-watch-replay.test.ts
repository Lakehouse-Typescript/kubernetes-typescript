import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";
import { WatchProjectionError, type StoreWatchEvent } from "../../../src/storage/object-store.js";

const resource = new ResourceRegistry().getByPlural("configmaps")!;
const options = { resource, includeInitialState: false, resourceVersion: "0" };
const map = (name: string, value = name): KubernetesObject => ({
  apiVersion: "v1", kind: "ConfigMap", metadata: { name, namespace: "default" }, data: { value },
});

async function next(iterator: AsyncIterator<StoreWatchEvent>) {
  const result = await iterator.next();
  assert.ok(!result.done && result.value.type !== "BOOKMARK");
  return result.value;
}

test("retained history crosses the live event limit and hands off once in order", async (t) => {
  const store = new MemoryObjectStore(5_000);
  t.after(() => store.close());
  for (let i = 0; i < 4_098; i++) await store.create(resource, map(String(i)));
  for (const backlog of [4_095, 4_096, 4_097]) {
    const first = 4_098 - backlog;
    const watch = await store.watch({ ...options, resourceVersion: String(first) });
    assert.equal(watch.resourceVersion, String(first));
    assert.equal(store.watchMetrics().bufferedEvents, 0);
    assert.equal(store.watchMetrics().pendingHistoryEntries, backlog);
    const events = watch.events[Symbol.asyncIterator]();
    for (let i = first; i < 4_098; i++) assert.equal((await next(events)).object.metadata.name, String(i));
    assert.equal(store.watchMetrics().pendingHistoryEntries, 0);
    watch.close();
    assert.equal((await events.next()).done, true);
  }
  assert.equal(store.watchMetrics().completedReplays, 3);
  assert.equal(store.watchMetrics().replayedEvents, 3 * 4_096);
  assert.equal(store.watchMetrics().overflows, 0);
});

test("replay spans the byte limit and buffers only new writes", async (t) => {
  const store = new MemoryObjectStore();
  t.after(() => store.close());
  const payload = "x".repeat(1024 * 1024);
  for (let i = 0; i < 9; i++) await store.create(resource, map(String(i), payload));
  const opening = store.watch(options);
  await store.create(resource, map("live"));
  const watch = await opening;
  const events = watch.events[Symbol.asyncIterator]();
  assert.equal(store.watchMetrics().bufferedEvents, 1);
  assert.ok(store.watchMetrics().bufferedBytes > 0 && store.watchMetrics().bufferedBytes < 1024);
  for (let i = 0; i < 9; i++) {
    const event = await next(events);
    assert.equal(event.object.metadata.name, String(i));
    assert.equal(event.object.data?.value, payload);
  }
  assert.equal((await next(events)).object.metadata.name, "live");
  assert.equal(store.watchMetrics().bufferedBytes, 0);
  watch.close();
});

test("ring rotation preserves transaction siblings and orders live changes before bookmarks", async (t) => {
  const store = new MemoryObjectStore(4);
  t.after(() => store.close());
  await store.transact(["a", "b", "c", "d"].map((name) => ({ type: "create", resource, object: map(name) })));
  const watch = await store.watch({ ...options, allowBookmarks: true, bookmarkCompleteRevisions: true });
  const events = watch.events[Symbol.asyncIterator]();
  for (const name of ["a", "b", "c", "d"]) {
    const event = await next(events);
    assert.equal(event.revision, "1");
    assert.equal(event.object.metadata.name, name);
    event.object.metadata.name = "mutated";
    await store.update(resource, map(name, "changed"), "1");
  }
  for (const name of ["a", "b", "c", "d"]) {
    const event = await next(events);
    assert.equal(event.type, "MODIFIED");
    assert.equal(event.previous?.metadata.name, name);
    assert.deepEqual((await events.next()).value, { type: "BOOKMARK", revision: event.revision });
  }
  watch.close();
});

test("evicting unread history forces a relist instead of skipping to live changes", async (t) => {
  const store = new MemoryObjectStore(2);
  t.after(() => store.close());
  await store.create(resource, map("first"));
  await store.create(resource, map("second"));
  const watch = await store.watch(options);
  const events = watch.events[Symbol.asyncIterator]();
  assert.equal((await next(events)).revision, "1");
  await store.create(resource, map("third"));
  await store.create(resource, map("fourth"));
  await assert.rejects(events.next(), { code: 410, reason: "Gone" });
  assert.equal((await events.next()).done, true);
  await assert.rejects(store.watch(options), { code: 410 });
  assert.equal(store.watchMetrics().expired, 2);
  assert.equal(store.watchMetrics().activeWatchers, 0);
  assert.equal(store.watchMetrics().completedReplays, 0);
});

test("closing replay releases the watcher and projection errors stay local", async (t) => {
  const store = new MemoryObjectStore();
  t.after(() => store.close());
  for (const name of ["first", "second"]) await store.create(resource, map(name));
  let calls = 0;
  const watch = await store.watch({ ...options, projectLiveChange: (change) => { calls++; return change; } });
  assert.equal(calls, 0);
  const events = watch.events[Symbol.asyncIterator]();
  assert.equal((await next(events)).revision, "1");
  watch.close();
  assert.equal((await events.next()).done, true);
  assert.equal(calls, 1);
  const broken = await store.watch({ ...options, projectLiveChange: () => { throw new Error("bad projection"); } });
  await assert.rejects(broken.events[Symbol.asyncIterator]().next(), WatchProjectionError);
  assert.equal(store.watchMetrics().activeWatchers, 0);
  assert.equal(store.watchMetrics().pendingHistoryEntries, 0);
});

test("a live overflow during replay still forces a relist", async (t) => {
  const store = new MemoryObjectStore();
  t.after(() => store.close());
  await store.create(resource, map("historical"));
  const watch = await store.watch(options);
  await store.create(resource, map("live", "x".repeat(8 * 1024 * 1024)));
  await assert.rejects(watch.events[Symbol.asyncIterator]().next(), { code: 410 });
  assert.equal(store.watchMetrics().overflows, 1);
  assert.equal(store.watchMetrics().expired, 0);
  assert.equal(store.watchMetrics().activeWatchers, 0);
});

test("custom live queue limits apply independently of replay size", async (t) => {
  for (const limits of [{ maxBufferedEvents: 0 }, { maxBufferedBytes: 1.5 }]) {
    assert.throws(() => new MemoryObjectStore(10, undefined, undefined, limits), RangeError);
  }
  const store = new MemoryObjectStore(10, undefined, undefined, { maxBufferedEvents: 1, maxBufferedBytes: 1024 });
  t.after(() => store.close());
  for (const name of ["one", "two"]) await store.create(resource, map(name, "x".repeat(2048)));
  const watch = await store.watch(options);
  const events = watch.events[Symbol.asyncIterator]();
  await store.create(resource, map("three"));
  for (const name of ["one", "two", "three"]) assert.equal((await next(events)).object.metadata.name, name);
  await store.create(resource, map("four"));
  await store.create(resource, map("five"));
  assert.equal((await next(events)).object.metadata.name, "four");
  await assert.rejects(events.next(), { code: 410 });
  const live = await store.watch({ ...options, resourceVersion: await store.currentRevision() });
  await store.create(resource, map("six", "x".repeat(2048)));
  await assert.rejects(live.events[Symbol.asyncIterator]().next(), { code: 410 });
  assert.equal(store.watchMetrics().overflows, 2);
});

test("replay includes only the winning transaction when writers race on the same version", async (t) => {
  const store = new MemoryObjectStore();
  t.after(() => store.close());
  const original = await store.create(resource, map("shared"));
  const version = original.metadata.resourceVersion!;
  const results = await Promise.allSettled(Array.from({ length: 16 }, (_, i) => store.transact([
    { type: "create", resource, object: map(`candidate-${i}`) },
    { type: "update", resource, object: map("shared", String(i)), expectedResourceVersion: version },
  ])));
  const winners = results.filter((result) => result.status === "fulfilled");
  assert.equal(winners.length, 1);
  for (const result of results) if (result.status === "rejected") assert.equal(result.reason.code, 409);
  assert.equal((await store.list(resource, "default")).items.length, 2);
  const watch = await store.watch({ ...options, resourceVersion: version });
  const events = watch.events[Symbol.asyncIterator]();
  await store.create(resource, map("live"));
  for (const object of winners[0]!.value) assert.deepEqual((await next(events)).object, object);
  assert.equal((await next(events)).object.metadata.name, "live");
  watch.close();
});
