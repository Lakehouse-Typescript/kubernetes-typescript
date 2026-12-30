import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { ResourceRegistry } from "../../../src/api/resources.js";
import { EtcdV3ObjectStore, WatchDecodeCache } from "../../../src/storage/etcd-v3-object-store.js";
import type { StoreChange, WatchOptions } from "../../../src/storage/object-store.js";

interface WatchMessageProcessor {
  processWatchMessage(
    line: string,
    options: WatchOptions,
    queue: { push(change: StoreChange): boolean },
    saveRevision: (revision: bigint) => void,
    getLastRevision?: () => bigint | undefined,
    cache?: object,
  ): Promise<void>;
}

const resource = new ResourceRegistry().getByPlural("configmaps");
if (resource === undefined) throw new Error("ConfigMap resource is not registered");

function value(name: string): string {
  return Buffer.from(JSON.stringify({ apiVersion: "v1", kind: "ConfigMap", metadata: { name, namespace: "default" } })).toString("base64");
}

function processor(): WatchMessageProcessor {
  return new EtcdV3ObjectStore() as unknown as WatchMessageProcessor;
}

test("etcd watch reports retry failures without logging credentials", async (context) => {
  const controller = new AbortController();
  const errors: unknown[][] = [];
  context.mock.method(console, "error", (...args: unknown[]) => {
    errors.push(args);
    controller.abort();
  });
  const store = new EtcdV3ObjectStore();
  const watch = store as unknown as {
    openWatch(): Promise<never>;
    consumeWatch(options: WatchOptions, queue: object, signal: AbortSignal, closed: () => boolean,
      saveRevision: (revision: bigint) => void, revision: () => bigint | undefined, fail: (error: unknown) => void): Promise<void>;
  };
  context.mock.method(watch, "openWatch", async () => {
    throw new TypeError("sensitive credential", { cause: { code: "UND_ERR_INVALID_ARG" } });
  });
  try {
    await watch.consumeWatch({ resource, includeInitialState: false }, {}, controller.signal, () => controller.signal.aborted,
      () => undefined, () => undefined, () => assert.fail("Unexpected terminal failure"));
    assert.deepEqual(errors, [["etcd watch failed; retrying", {
      resource: "configmaps", error: "TypeError", code: "UND_ERR_INVALID_ARG",
    }]]);
  } finally {
    await store.close();
  }
});

test("etcd watch accepts omitted PUT types and commits the complete response revision", async () => {
  const changes: StoreChange[] = [];
  const revisions: bigint[] = [];
  await processor().processWatchMessage(JSON.stringify({ result: { events: [
    { kv: { value: value("first"), create_revision: "10", mod_revision: "10" } },
    { type: "DELETE", kv: { mod_revision: "11" }, prev_kv: { value: value("first"), mod_revision: "10" } },
  ] } }), { resource, includeInitialState: false }, { push: (change) => { changes.push(change); return true; } }, (revision) => revisions.push(revision));

  assert.deepEqual(changes.map((change) => change.type), ["ADDED", "DELETED"]);
  assert.equal(changes[1]?.object.metadata.resourceVersion, "11");
  assert.deepEqual(revisions, [11n]);
});

test("decoded watch revisions are reused only for the same key and revision", async () => {
  const changes: StoreChange[] = [];
  const key = (name: string) => Buffer.from(name).toString("base64");
  const events = [
    { kv: { key: key("a"), value: value("a"), create_revision: "10", mod_revision: "10" } },
    { kv: { key: key("b"), value: value("b"), create_revision: "9", mod_revision: "11" },
      prev_kv: { key: key("b"), value: value("b-before"), mod_revision: "10" } },
    { kv: { key: key("b"), value: value("b-new"), create_revision: "9", mod_revision: "12" },
      prev_kv: { key: key("b"), value: value("b-older"), mod_revision: "9" } },
  ];
  const options: WatchOptions = { resource, includeInitialState: false, projectedObjectsOwned: true,
    projectLiveChange: (change) => ({ object: structuredClone(change.object),
      ...(change.previous === undefined ? {} : { previous: structuredClone(change.previous) }) }) };
  await processor().processWatchMessage(JSON.stringify({ events }), options,
    { push: (change) => { changes.push(change); return true; } }, () => {}, () => undefined, new WatchDecodeCache());
  assert.equal(changes[1]?.previous?.metadata.name, "b-before");
  assert.equal(changes[2]?.previous?.metadata.name, "b-older");
});

test("a failed decode leaves the whole etcd transaction revision available for replay", async () => {
  const revisions: bigint[] = [];
  const changes: StoreChange[] = [];
  const events = [
    { kv: { value: value("first"), create_revision: "12", mod_revision: "12" } },
    { kv: { value: Buffer.from("invalid").toString("base64"), create_revision: "12", mod_revision: "12" } },
  ];
  const queue = { push: (change: StoreChange) => { changes.push(change); return true; } };
  await assert.rejects(processor().processWatchMessage(JSON.stringify({ events }), { resource, includeInitialState: false }, queue, (revision) => revisions.push(revision)));
  assert.equal(changes.length, 1);
  assert.deepEqual<bigint[]>(revisions, []);

  events[1] = { kv: { value: value("second"), create_revision: "12", mod_revision: "12" } };
  await processor().processWatchMessage(JSON.stringify({ events }), { resource, includeInitialState: false }, queue, (revision) => revisions.push(revision));
  assert.deepEqual(revisions, [12n]);
});

test("complete revision bookmarks follow every event in an etcd response", async () => {
  const changes: Array<{ type: string; revision: string }> = [];
  const events = ["first", "second"].map((name) => ({
    kv: { value: value(name), create_revision: "12", mod_revision: "12" },
  }));
  await processor().processWatchMessage(JSON.stringify({ events }),
    { resource, includeInitialState: false, allowBookmarks: true, bookmarkCompleteRevisions: true },
    { push: (change) => { changes.push(change); return true; } }, () => {});
  assert.deepEqual(changes.map((change) => [change.type, change.revision]),
    [["ADDED", "12"], ["ADDED", "12"], ["BOOKMARK", "12"]]);
});

test("etcd watch requests a relist when a deletion cannot be reconstructed", async () => {
  const revisions: bigint[] = [];
  await assert.rejects(
    processor().processWatchMessage(JSON.stringify({ events: [{ type: "DELETE", kv: { mod_revision: "13" } }] }),
      { resource, includeInitialState: false }, { push: () => true }, (revision) => revisions.push(revision)),
    (error: unknown) => error instanceof ApiError && error.reason === "Gone",
  );
  assert.deepEqual(revisions, []);
});

test("etcd watch emits progress bookmarks without moving backwards", async () => {
  const changes: StoreChange[] = [], revisions: bigint[] = [];
  const queue = { push: (change: StoreChange) => { changes.push(change); return true; } };
  const process = processor();
  const receive = (result: object, last: bigint, allowBookmarks = true) => process.processWatchMessage(
    JSON.stringify({ result }), { resource, allowBookmarks, includeInitialState: false }, queue, (revision) => revisions.push(revision), () => last,
  );
  await receive({ header: { revision: "10" } }, 9n);
  await receive({ header: { revision: "8" } }, 10n);
  await receive({ created: true, header: { revision: "11" } }, 10n);
  await receive({ header: { revision: "12" } }, 10n, false);
  assert.deepEqual(changes, [{ type: "BOOKMARK", revision: "10" }]);
  assert.deepEqual(revisions, [10n]);
});

test("etcd watch preserves previous objects for updates and relists after queue overflow", async () => {
  const changes: StoreChange[] = [], revisions: bigint[] = [];
  const line = JSON.stringify({ result: { events: [{ type: "PUT",
    kv: { value: value("updated"), create_revision: "4", mod_revision: "15" },
    prev_kv: { value: value("previous"), create_revision: "4", mod_revision: "9" },
  }] } });
  await processor().processWatchMessage(line, { resource, includeInitialState: false }, { push: (change) => { changes.push(change); return true; } },
    (revision) => revisions.push(revision), () => 9n);
  assert.equal(changes[0]?.type, "MODIFIED");
  assert.equal(changes[0]?.previous?.metadata.resourceVersion, "9");
  assert.equal(changes[0]?.object.metadata.resourceVersion, "15");
  assert.deepEqual(revisions, [15n]);
  revisions.length = 0;
  await assert.rejects(processor().processWatchMessage(line, { resource, includeInitialState: false }, { push: () => false },
    (revision) => revisions.push(revision), () => 9n), (error: unknown) => error instanceof ApiError && error.reason === "Gone");
  assert.deepEqual(revisions, []);
});

test("etcd watch reports compacted history and malformed stream messages", async () => {
  const queue = { push: () => true };
  const receive = (line: string) => processor().processWatchMessage(line, { resource, includeInitialState: false }, queue, () => assert.fail("No revision expected"), () => 1n);
  await assert.rejects(receive(JSON.stringify({ result: { canceled: true, compact_revision: "20" } })),
    (error: unknown) => error instanceof ApiError && error.reason === "Gone");
  await assert.rejects(receive(JSON.stringify({ canceled: true, cancel_reason: "stream stopped" })), /stream stopped/);
  await assert.rejects(receive("{"), /invalid watch response/);
  await assert.rejects(receive(JSON.stringify({ events: [{ type: "PUT" }] })), /invalid watch event/);
  await assert.rejects(processor().processWatchMessage(JSON.stringify({ header: { revision: "10" } }),
    { resource, allowBookmarks: true, includeInitialState: false }, { push: () => false }, () => assert.fail("No revision expected"), () => 1n),
  (error: unknown) => error instanceof ApiError && error.reason === "Gone");
});
