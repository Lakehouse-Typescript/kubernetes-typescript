import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { EtcdV3ObjectStore } from "../../../src/storage/etcd-v3-object-store.js";
import { rememberObjectByteSize } from "../../../src/storage/object-size.js";
import type { StoreChange, StoreWatchEvent, WatchOptions } from "../../../src/storage/object-store.js";
import { PodWatchHub } from "../../../src/storage/pod-watch-hub.js";
import { FakeEtcdGateway } from "../../helpers/fake-etcd-gateway.js";

const pods = new ResourceRegistry().getByPlural("pods")!;

function pod(nodeName: string, label = "one"): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { name: "pod", namespace: "default", labels: { label } },
    spec: { nodeName, nested: { value: "original" } } };
}

function options(node: string, extra: Partial<WatchOptions> = {}): WatchOptions {
  return { resource: pods, includeInitialState: false, podNodeName: node, ...extra };
}

async function change(iterator: AsyncIterator<StoreWatchEvent>): Promise<StoreChange> {
  while (true) {
    const result = await iterator.next();
    assert.equal(result.done, false);
    if (result.value.type !== "BOOKMARK") return result.value;
  }
}

test("shared Pod watches route moves, project metadata and isolate returned objects", async () => {
  let closes = 0;
  const hub = new PodWatchHub(10n, () => closes++);
  const a = hub.subscribe(options("a"), 10n)!;
  const anotherA = hub.subscribe(options("a"), 10n)!;
  const projected = hub.subscribe(options("a", { metadataFields: ["name", "labels"], metadataChangesOnly: true }), 10n)!;
  const b = hub.subscribe(options("b", { allowBookmarks: true }), 10n)!;
  const first = a.events[Symbol.asyncIterator]();
  const second = anotherA.events[Symbol.asyncIterator]();
  const metadata = projected.events[Symbol.asyncIterator]();
  const other = b.events[Symbol.asyncIterator]();
  try {
    const original = pod("a");
    hub.push({ type: "ADDED", revision: "11", object: original });
    const received = await change(first);
    received.object.metadata.labels!.label = "mutated";
    (received.object.spec!.nested as { value: string }).value = "mutated";
    const independent = await change(second);
    assert.equal(independent.object.metadata.labels?.label, "one");
    assert.deepEqual(independent.object.spec?.nested, { value: "original" });
    const partial = await change(metadata);
    assert.deepEqual(partial.object.metadata, { name: "pod", labels: { label: "one" } });
    assert.equal(partial.object.spec, undefined);

    const moved = pod("b");
    hub.push({ type: "MODIFIED", revision: "12", object: moved, previous: pod("a") });
    assert.equal((await change(first)).object.spec?.nodeName, "b");
    assert.equal((await change(second)).previous?.spec?.nodeName, "a");
    assert.equal((await change(other)).object.spec?.nodeName, "b");

    hub.push({ type: "MODIFIED", revision: "13", object: pod("a", "two"), previous: pod("b") });
    const updated = await change(metadata);
    assert.equal(updated.revision, "13");
    assert.deepEqual(updated.object.metadata, { name: "pod", labels: { label: "two" } });
    assert.deepEqual(updated.previous?.metadata, { name: "pod", labels: { label: "one" } });
    assert.equal(updated.previous?.spec, undefined);
    assert.equal((await change(other)).previous?.spec?.nodeName, "b");
    hub.push({ type: "BOOKMARK", revision: "14" });
    assert.deepEqual((await other.next()).value, { type: "BOOKMARK", revision: "14" });
  } finally {
    a.close(); anotherA.close(); projected.close(); b.close(); hub.close();
  }
  assert.equal(closes, 1);
  assert.equal(hub.signal.aborted, true);
});

test("shared Pod watches replay recent events and reject snapshots older than their history", async () => {
  const hub = new PodWatchHub(10n, () => {});
  const first = hub.subscribe(options("a"), 10n)!;
  hub.push({ type: "ADDED", revision: "12", object: pod("a") });
  assert.equal(hub.subscribe(options("a"), 9n), undefined);
  const recent = hub.subscribe(options("a"), 11n)!;
  const otherNode = hub.subscribe(options("b", { allowBookmarks: true }), 11n)!;
  const same = hub.subscribe(options("a"), 12n)!;
  const future = hub.subscribe(options("a"), 14n)!;
  try {
    for (const revision of ["12", "13", "14", "15"]) hub.push({ type: "ADDED", revision, object: pod("a") });
    const replayed = recent.events[Symbol.asyncIterator]();
    assert.equal((await change(replayed)).revision, "12");
    assert.equal((await change(replayed)).revision, "12");
    hub.push({ type: "BOOKMARK", revision: "15" });
    assert.deepEqual((await otherNode.events[Symbol.asyncIterator]().next()).value, { type: "BOOKMARK", revision: "15" });
    assert.equal((await change(same.events[Symbol.asyncIterator]())).revision, "13");
    assert.equal((await change(future.events[Symbol.asyncIterator]())).revision, "15");
  } finally { first.close(); same.close(); future.close(); recent.close(); otherNode.close(); }
});

test("watch history releases evicted objects immediately and resumes after an oversized change", async () => {
  const hub = new PodWatchHub(0n, () => {});
  const push = (revision: number, bytes: number) => {
    const object = pod("a");
    rememberObjectByteSize(object, bytes);
    hub.push({ type: "ADDED", revision: String(revision), object });
  };
  // Use the decoder's size hint so the test needs only a few small objects.
  for (let i = 1; i <= 10; i++) push(i, 1024 * 1024);
  const retained = () => (hub as unknown as { history: unknown[] }).history.filter(Boolean).length;
  assert.equal(retained(), 3);
  assert.equal(hub.subscribe(options("a"), 6n), undefined);
  const live = hub.subscribe(options("a"), 10n)!;
  push(11, 5 * 1024 * 1024);
  assert.equal((await change(live.events[Symbol.asyncIterator]())).revision, "11");
  assert.equal(retained(), 0);
  assert.equal(hub.subscribe(options("a"), 10n), undefined);
  push(12, 1024);
  const replay = hub.subscribe(options("a"), 11n)!;
  assert.equal((await change(replay.events[Symbol.asyncIterator]())).revision, "12");
  hub.close();
});

test("watch replay starts after the entire requested revision as repeated revisions rotate out", async () => {
  const base = 9_007_199_254_740_993n;
  const hub = new PodWatchHub(base, () => {});
  const revision = (i: number) => String(base + BigInt(i));
  for (let i = 1; i <= 800; i++) {
    for (const label of ["first", "second", "third"]) {
      hub.push({ type: "ADDED", revision: revision(i), object: pod("a", label) });
    }
  }
  // 1,024 slots hold 341 complete revisions and only the last event from 459.
  assert.equal(hub.subscribe(options("a"), base + 458n), undefined);
  const oldest = hub.subscribe(options("a"), base + 459n)!;
  const latest = hub.subscribe(options("a", { allowBookmarks: true, bookmarkCompleteRevisions: true }), base + 799n)!;
  hub.completeRevision(revision(800));
  const replayed = oldest.events[Symbol.asyncIterator]();
  assert.equal((await change(replayed)).revision, revision(460));
  const tail = latest.events[Symbol.asyncIterator]();
  for (const label of ["first", "second", "third"]) {
    const event = await change(tail);
    assert.equal(event.revision, revision(800));
    assert.equal(event.object.metadata.labels?.label, label);
  }
  assert.deepEqual((await tail.next()).value, { type: "BOOKMARK", revision: revision(800) });
  hub.close();
});

test("Pod watch hubs skip older bookmarks and ignore pushes after closing", async () => {
  const hub = new PodWatchHub(0n, () => {});
  const watch = hub.subscribe(options("a", { allowBookmarks: true }), 10n)!;
  assert.equal(hub.push({ type: "ADDED", revision: "1", object: pod("unwatched") }), true);
  assert.equal(hub.push({ type: "BOOKMARK", revision: "9" }), true);
  assert.equal(hub.push({ type: "BOOKMARK", revision: "10" }), true);
  assert.deepEqual((await watch.events[Symbol.asyncIterator]().next()).value, { type: "BOOKMARK", revision: "10" });
  watch.close();
  assert.equal(hub.isClosed, true);
  assert.equal(hub.push({ type: "BOOKMARK", revision: "11" }), true);
});

test("a new subscriber learns the last complete revision before the events of an incomplete one", async () => {
  const hub = new PodWatchHub(10n, () => undefined);
  hub.push({ type: "ADDED", revision: "11", object: pod("a") });
  hub.completeRevision("11");
  // A transaction wrote two Pods at revision 12, and only one of them has arrived.
  hub.push({ type: "MODIFIED", revision: "12", object: pod("a", "two"), previous: pod("a") });
  const late = hub.subscribe(options("a", { allowBookmarks: true, bookmarkCompleteRevisions: true }), 10n)!;
  const events = late.events[Symbol.asyncIterator]();
  const next = async (): Promise<string> => {
    const { value } = await events.next() as { value: StoreWatchEvent };
    return `${value.type} ${value.revision}`;
  };
  assert.deepEqual([await next(), await next(), await next()], ["ADDED 11", "BOOKMARK 11", "MODIFIED 12"]);
  hub.completeRevision("12");
  assert.equal(await next(), "BOOKMARK 12");
  hub.close();
});

test("a slow Pod bookmark subscriber fails when its queue is full", async () => {
  const hub = new PodWatchHub(0n, () => {});
  const watch = hub.subscribe(options("a", { allowBookmarks: true }), 0n)!;
  const iterator = watch.events[Symbol.asyncIterator]();
  for (let revision = 1; revision <= 4_097; revision++) {
    hub.push({ type: "BOOKMARK", revision: String(revision) });
  }
  for (let revision = 1; revision <= 4_096; revision++) {
    assert.deepEqual(await iterator.next(), { value: { type: "BOOKMARK", revision: String(revision) }, done: false });
  }
  await assert.rejects(iterator.next(), (error: unknown) => error instanceof ApiError && error.reason === "Gone");
  assert.equal(hub.isClosed, true);
});

test("shared Pod watches retain their original selector and projection", async () => {
  const hub = new PodWatchHub(0n, () => {});
  const fields = ["name"];
  const selection = options("a", { metadataFields: fields });
  const watch = hub.subscribe(selection, 0n)!;
  selection.podNodeName = "b";
  fields.push("labels");
  hub.push({ type: "ADDED", revision: "1", object: pod("a") });
  const received = await change(watch.events[Symbol.asyncIterator]());
  assert.deepEqual(received.object.metadata, { name: "pod" });
  watch.close();
  assert.equal(hub.isClosed, true);
});

test("a slow shared Pod subscriber fails independently", { timeout: 20_000 }, async () => {
  const hub = new PodWatchHub(0n, () => {});
  const slow = hub.subscribe(options("a"), 0n)!;
  const fast = hub.subscribe(options("a"), 0n)!;
  const iterator = fast.events[Symbol.asyncIterator]();
  try {
    for (let i = 1; i <= 4_097; i++) {
      hub.push({ type: "ADDED", revision: String(i), object: pod("a") });
      assert.equal((await change(iterator)).revision, String(i));
    }
    const lagging = slow.events[Symbol.asyncIterator]();
    for (let i = 0; i < 4_096; i++) assert.equal((await change(lagging)).type, "ADDED");
    await assert.rejects(lagging.next(), (error: unknown) => error instanceof ApiError && error.reason === "Gone");
    assert.equal(hub.isClosed, false);
  } finally { slow.close(); fast.close(); hub.close(); }
});

test("etcd shares node watches, reconnects them and replays recent revisions", { timeout: 30_000 }, async () => {
  const gateway = new FakeEtcdGateway();
  const store = new EtcdV3ObjectStore({ endpoints: [await gateway.listen()], compactionIntervalMs: 0 });
  const watches: Array<Awaited<ReturnType<typeof store.watch>>> = [];
  try {
    const a = await store.watch(options("a", { namespace: "default" }));
    const b = await store.watch(options("b", { namespace: "default", allowBookmarks: true }));
    watches.push(a, b);
    await gateway.waitForWatchCount(1);
    const created = await store.create(pods, pod("a"));
    const first = await change(a.events[Symbol.asyncIterator]());
    assert.equal(first.object.metadata.resourceVersion, created.metadata.resourceVersion);
    assert.equal(gateway.watchCount, 1);

    const old = await store.watch(options("a", { namespace: "default", resourceVersion: a.resourceVersion }));
    watches.push(old);
    assert.equal((await change(old.events[Symbol.asyncIterator]())).revision, created.metadata.resourceVersion);
    old.close();
    gateway.closeWatches();
    await gateway.waitForWatchCount(2);
    const moved = await store.update(pods, { ...created, spec: { nodeName: "b" } }, created.metadata.resourceVersion);
    assert.equal((await change(a.events[Symbol.asyncIterator]())).revision, moved.metadata.resourceVersion);
    assert.equal((await change(b.events[Symbol.asyncIterator]())).revision, moved.metadata.resourceVersion);
    assert.equal(gateway.watchCount, 2);
    gateway.sendWatchMessage({ result: { header: { revision: moved.metadata.resourceVersion }, events: [] } });
    assert.equal((await b.events[Symbol.asyncIterator]().next()).value?.type, "BOOKMARK");

    await store.close();
    assert.equal((await a.events[Symbol.asyncIterator]().next()).done, true);
    assert.equal((await b.events[Symbol.asyncIterator]().next()).done, true);
  } finally {
    for (const watch of watches) watch.close();
    await store.close();
    await gateway.close();
  }
});

test("a compacted shared watch fails every subscriber and can be reopened", { timeout: 20_000 }, async () => {
  const gateway = new FakeEtcdGateway();
  const store = new EtcdV3ObjectStore({ endpoints: [await gateway.listen()], compactionIntervalMs: 0 });
  const a = await store.watch(options("a"));
  const b = await store.watch(options("b"));
  try {
    await gateway.waitForWatchCount(1);
    gateway.compactWatches("10");
    for (const watch of [a, b]) {
      await assert.rejects(watch.events[Symbol.asyncIterator]().next(),
        (error: unknown) => error instanceof ApiError && error.reason === "Gone");
    }
    const reopened = await store.watch(options("a"));
    try {
      await gateway.waitForWatchCount(2);
      await store.create(pods, pod("a"));
      assert.equal((await change(reopened.events[Symbol.asyncIterator]())).type, "ADDED");
    } finally { reopened.close(); }
  } finally { a.close(); b.close(); await store.close(); await gateway.close(); }
});

const etcdEndpoint = process.env.KUBERNETES_TEST_ETCD_ENDPOINT;
test("real etcd shares live node watches and replays older revisions", {
  skip: etcdEndpoint === undefined, timeout: 30_000,
}, async () => {
  const store = new EtcdV3ObjectStore({ endpoints: [etcdEndpoint!], prefix: `/pod-hub-test/${randomUUID()}`, compactionIntervalMs: 0 });
  const watches: Array<Awaited<ReturnType<typeof store.watch>>> = [];
  try {
    const a = await store.watch(options("a", { namespace: "default" }));
    const b = await store.watch(options("b", { namespace: "default" }));
    watches.push(a, b);
    const created = await store.create(pods, pod("a"));
    assert.equal((await change(a.events[Symbol.asyncIterator]())).type, "ADDED");

    const replay = await store.watch(options("a", { namespace: "default", resourceVersion: a.resourceVersion }));
    watches.push(replay);
    const replayed = replay.events[Symbol.asyncIterator]();
    assert.equal((await change(replayed)).revision, created.metadata.resourceVersion);
    const moved = await store.update(pods, { ...created, spec: { nodeName: "b" } }, created.metadata.resourceVersion);
    for (const iterator of [a.events[Symbol.asyncIterator](), b.events[Symbol.asyncIterator](), replayed]) {
      const event = await change(iterator);
      assert.equal(event.revision, moved.metadata.resourceVersion);
      assert.equal(event.previous?.spec?.nodeName, "a");
    }
  } finally {
    for (const watch of watches) watch.close();
    for (const item of (await store.list(pods)).items) await store.delete(pods, item.metadata.namespace, item.metadata.name!);
    await store.close();
  }
});
