import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

const registry = new ResourceRegistry();
const configMaps = registry.getByPlural("configmaps")!;
const secrets = registry.getByPlural("secrets")!;
const events = registry.getByPlural("events")!;

function configMap(name: string, namespace = "default", value = name): KubernetesObject {
  return { apiVersion: "v1", kind: "ConfigMap", metadata: { name, namespace }, data: { value } };
}

function apiError(reason: string): (error: unknown) => boolean {
  return (error: unknown) => error instanceof ApiError && error.reason === reason;
}

test("memory storage rejects invalid event expiration TTLs", () => {
  for (const ttl of [-1, 0.5, Number.NaN, Number.POSITIVE_INFINITY, 9_223_372_037]) {
    assert.throws(() => new MemoryObjectStore(10_000, ttl), /Event TTL must be an integer/);
  }
  assert.doesNotThrow(() => new MemoryObjectStore(10_000, 0));
  assert.doesNotThrow(() => new MemoryObjectStore(10_000, 9_223_372_036));
});

test("memory storage validates history limits and keeps current reads with zero retention", async () => {
  for (const limit of [-1, 0.5, Number.NaN, Number.POSITIVE_INFINITY]) {
    assert.throws(() => new MemoryObjectStore(limit), /history limit must be a nonnegative integer/);
  }

  const store = new MemoryObjectStore(0);
  try {
    const created = await store.create(configMaps, configMap("retained-currently"));
    assert.deepEqual((await store.listAtRevision(configMaps, "default", created.metadata.resourceVersion!)).items, [created]);
    await assert.rejects(store.listAtRevision(configMaps, "default", "0"), apiError("Gone"));
    await assert.rejects(store.watch({ resource: configMaps, includeInitialState: false, resourceVersion: "0" }), apiError("Gone"));
  } finally {
    await store.close();
  }
});

test("memory storage validates reads and reconstructs lists at retained revisions", async () => {
  const store = new MemoryObjectStore();
  assert.equal(await store.currentRevision(), "0");
  const controller = new AbortController();
  controller.abort();
  await assert.rejects(store.get(configMaps, "default", "missing", { signal: controller.signal }),
    (error: unknown) => error instanceof Error && error.name === "AbortError");
  await assert.rejects(store.get(configMaps, "default", "missing", { minimumRevision: "invalid" }), apiError("BadRequest"));
  await assert.rejects(store.get(configMaps, "default", "missing", { minimumRevision: "1" }), apiError("Timeout"));
  assert.equal(await store.get(configMaps, "default", "missing", { minimumRevision: "0" }), undefined);
  assert.equal(await store.count(registry.getByPlural("nodes")!), 0);

  await assert.rejects(store.create(configMaps, { apiVersion: "v1", kind: "ConfigMap", metadata: {} }), apiError("Invalid"));
  const created = await store.create(configMaps, configMap("item", "default", "before"));
  const firstRevision = created.metadata.resourceVersion!;
  assert.equal((await store.get(configMaps, "default", "item"))?.data?.value, "before");
  await assert.rejects(store.create(configMaps, configMap("item")), apiError("AlreadyExists"));
  await store.create(secrets, { apiVersion: "v1", kind: "Secret", metadata: { name: "unrelated", namespace: "default" } });
  await store.create(configMaps, configMap("zulu"));
  const updated = await store.update(configMaps, { ...created, data: { value: "after" } }, firstRevision);
  const implicitUpdate = await store.update(configMaps, { ...updated, data: { value: "implicit" } });
  await assert.rejects(store.update(configMaps, configMap("", "default")), apiError("Invalid"));
  await assert.rejects(store.update(configMaps, created, firstRevision), apiError("Conflict"));
  await assert.rejects(store.update(configMaps, configMap("missing")), apiError("NotFound"));
  await assert.rejects(store.delete(configMaps, "default", "item", firstRevision), apiError("Conflict"));
  await assert.rejects(store.delete(configMaps, "default", "missing"), apiError("NotFound"));

  const atCreation = await store.listAtRevision(configMaps, "default", firstRevision);
  const atUpdate = await store.listAtRevision(configMaps, "default", implicitUpdate.metadata.resourceVersion!);
  assert.equal(atCreation.items[0]?.data?.value, "before");
  assert.equal(atUpdate.items[0]?.data?.value, "implicit");
  await assert.rejects(store.listAtRevision(configMaps, "default", "99"), apiError("Timeout"));
  assert.equal((await store.listPage(configMaps, "default", {
    revision: implicitUpdate.metadata.resourceVersion!, limit: 1,
  })).totalCount, 2);
  assert.deepEqual((await store.list(configMaps, "other")).items, []);
  assert.equal(await store.count(configMaps), 2);

  const page = await store.listPage(configMaps, "default", { limit: 1 });
  assert.equal(page.more, true);
  assert.equal(page.totalCount, 2);
  assert.deepEqual((await store.listPage(configMaps, "default", {
    after: { namespace: "default", name: "item" }, limit: 1,
  })).items.map((object) => object.metadata.name), ["zulu"]);
  assert.ok(await store.estimatedAverageObjectSize(configMaps) > 0);
  assert.equal(await store.estimatedAverageObjectSize(registry.getByPlural("nodes")!), 0);

  const nodes = registry.getByPlural("nodes")!;
  const node = await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "worker" } });
  assert.equal((await store.get(nodes, undefined, "worker"))?.metadata.name, "worker");
  assert.equal((await store.listAtRevision(nodes, undefined, node.metadata.resourceVersion!)).items.length, 1);
  await store.update(nodes, { ...node, status: { phase: "Ready" } });
  assert.equal((await store.listAtRevision(nodes, undefined, node.metadata.resourceVersion!)).items[0]?.status, undefined);
  assert.equal((await store.listPage(nodes, undefined, {
    after: { namespace: "", name: "worker" }, limit: 1,
  })).items.length, 0);
  await store.delete(nodes, undefined, "worker");
  assert.equal(await store.count(nodes), 0);

  await store.delete(configMaps, "default", "item");
  assert.equal((await store.listAtRevision(configMaps, "default", implicitUpdate.metadata.resourceVersion!)).items.length, 2);
  assert.equal((await store.list(configMaps, "default")).items.length, 1);
  const initial = await store.watch({ resource: configMaps, namespace: "default", includeInitialState: true });
  assert.equal(initial.resourceVersion, await store.currentRevision());
  assert.deepEqual(initial.initial.map((change) => change.object.metadata.name), ["zulu"]);
  initial.close();
  await store.close();
});

test("memory list snapshots reconstruct older revisions and honor their cursor", async () => {
  const store = new MemoryObjectStore();
  try {
    const first = await store.create(configMaps, configMap("first"));
    await store.create(configMaps, configMap("second"));
    const historical = await store.openListSnapshot(configMaps, "default", {
      limit: 1, revision: first.metadata.resourceVersion,
    });
    const oldNames: string[] = [];
    for await (const page of historical.pages) oldNames.push(...page.map((object) => object.metadata.name!));
    assert.deepEqual(oldNames, ["first"]);

    const current = await store.openListSnapshot(configMaps, "default", {
      limit: 1, after: { namespace: "default", name: "first" },
    });
    const laterNames: string[] = [];
    for await (const page of current.pages) laterNames.push(...page.map((object) => object.metadata.name!));
    assert.deepEqual(laterNames, ["second"]);

    const empty = await store.openListSnapshot(registry.getByPlural("nodes")!, undefined, { limit: 1 });
    const emptyPages: KubernetesObject[][] = [];
    for await (const page of empty.pages) emptyPages.push(page);
    assert.deepEqual(emptyPages, []);
  } finally { await store.close(); }
});

test("memory transactions validate the whole batch before committing and reuse one revision", async () => {
  const store = new MemoryObjectStore();
  assert.deepEqual(await store.transact([]), []);
  await assert.rejects(store.transact([{ type: "create", resource: configMaps, object: configMap("") }]), apiError("Invalid"));
  await assert.rejects(store.transact([{
    type: "create", resource: configMaps,
    object: { apiVersion: "v1", kind: "ConfigMap", metadata: { name: "missing-namespace" } },
  }]), apiError("Invalid"));
  await assert.rejects(store.transact([
    { type: "create", resource: configMaps, object: configMap("duplicate") },
    { type: "create", resource: configMaps, object: configMap("duplicate") },
  ]), apiError("Invalid"));

  const [createdMap, createdSecret] = await store.transact([
    { type: "create", resource: configMaps, object: configMap("map") },
    { type: "create", resource: secrets, object: {
      apiVersion: "v1", kind: "Secret", metadata: { name: "secret", namespace: "default" },
    } },
  ]);
  assert.ok(createdMap && createdSecret);
  assert.equal(createdMap.metadata.resourceVersion, createdSecret.metadata.resourceVersion);
  await assert.rejects(store.transact([
    { type: "create", resource: configMaps, object: configMap("map") },
  ]), apiError("AlreadyExists"));
  await assert.rejects(store.transact([
    { type: "update", resource: configMaps, object: configMap("map"), expectedResourceVersion: "0" },
  ]), apiError("Conflict"));
  await assert.rejects(store.transact([
    { type: "update", resource: configMaps, object: configMap("missing"), expectedResourceVersion: "0" },
  ]), apiError("NotFound"));
  await assert.rejects(store.transact([
    { type: "delete", resource: configMaps, object: configMap("missing"), expectedResourceVersion: "0" },
  ]), apiError("NotFound"));

  const [updated, deleted] = await store.transact([
    { type: "update", resource: configMaps, object: configMap("map", "default", "after"),
      expectedResourceVersion: createdMap.metadata.resourceVersion! },
    { type: "delete", resource: secrets, object: createdSecret,
      expectedResourceVersion: createdSecret.metadata.resourceVersion! },
  ]);
  assert.ok(updated && deleted);
  assert.equal(updated.metadata.resourceVersion, deleted.metadata.resourceVersion);
  assert.equal((await store.get(configMaps, "default", "map"))?.data?.value, "after");
  assert.equal(await store.count(secrets), 0);

  const nodes = registry.getByPlural("nodes")!;
  const [createdNode] = await store.transact([{
    type: "create", resource: nodes,
    object: { apiVersion: "v1", kind: "Node", metadata: { name: "worker" } },
  }]);
  assert.ok(createdNode);
  const [updatedNode] = await store.transact([{
    type: "update", resource: nodes,
    object: { ...createdNode, status: { phase: "Ready" } },
    expectedResourceVersion: createdNode.metadata.resourceVersion!,
  }]);
  assert.ok(updatedNode);
  await store.transact([{
    type: "delete", resource: nodes, object: updatedNode,
    expectedResourceVersion: updatedNode.metadata.resourceVersion!,
  }]);
  await store.close();
});

test("memory transactions publish one completion bookmark per changed resource", async () => {
  const store = new MemoryObjectStore();
  const configWatch = await store.watch({ resource: configMaps, includeInitialState: false, allowBookmarks: true, bookmarkCompleteRevisions: true });
  const secretWatch = await store.watch({ resource: secrets, includeInitialState: false, allowBookmarks: true, bookmarkCompleteRevisions: true });
  try {
    const configEvents = configWatch.events[Symbol.asyncIterator]();
    const secretEvents = secretWatch.events[Symbol.asyncIterator]();
    const [configMapResult, secretResult] = await store.transact([
      { type: "create", resource: configMaps, object: configMap("transaction-map") },
      { type: "create", resource: secrets, object: {
        apiVersion: "v1", kind: "Secret", metadata: { name: "transaction-secret", namespace: "default" },
      } },
    ]);
    assert.equal(configMapResult?.metadata.resourceVersion, secretResult?.metadata.resourceVersion);
    assert.equal((await configEvents.next()).value?.type, "ADDED");
    assert.deepEqual((await configEvents.next()).value, { type: "BOOKMARK", revision: "1" });
    assert.equal((await secretEvents.next()).value?.type, "ADDED");
    assert.deepEqual((await secretEvents.next()).value, { type: "BOOKMARK", revision: "1" });
  } finally {
    configWatch.close();
    secretWatch.close();
    await store.close();
  }
});

test("invalid list keys leave existing indexes and revisions intact", async (t) => {
  const store = new MemoryObjectStore();
  t.after(() => store.close());
  const original = await store.create(configMaps, configMap("original"));
  const snapshot = await store.list(configMaps);
  await assert.rejects(store.create(configMaps, configMap("bad\ud800")), apiError("Invalid"));
  await assert.rejects(store.transact([
    { type: "delete", resource: configMaps, object: original, expectedResourceVersion: original.metadata.resourceVersion! },
    { type: "create", resource: configMaps, object: configMap("another", "bad\udc00") },
  ]), apiError("Invalid"));
  assert.deepEqual(await store.list(configMaps), snapshot);
});

test("watch projections see the complete transaction from its first event", async (t) => {
  const store = new MemoryObjectStore();
  t.after(() => store.close());
  const original = await store.create(configMaps, configMap("original"));
  const snapshots: Array<ReturnType<typeof store.list>> = [];
  const watch = await store.watch({
    resource: configMaps, includeInitialState: false, allowBookmarks: true, bookmarkCompleteRevisions: true,
    projectLiveChange(change) {
      snapshots.push(store.list(configMaps));
      return change;
    },
  });
  const [added, removed] = await store.transact([
    { type: "create", resource: configMaps, object: configMap("replacement") },
    { type: "delete", resource: configMaps, object: original, expectedResourceVersion: original.metadata.resourceVersion! },
  ]);
  assert.equal(added?.metadata.resourceVersion, "2");
  assert.equal(removed?.metadata.resourceVersion, "2");
  const expected = { revision: "2", items: [added] };
  assert.deepEqual(await Promise.all(snapshots), [expected, expected]);
  watch.close();
  const changes = [];
  for await (const change of watch.events) changes.push([change.type, change.revision]);
  assert.deepEqual(changes, [["ADDED", "2"], ["DELETED", "2"], ["BOOKMARK", "2"]]);
});

test("a write and watch opened by a projection respect revision boundaries", async (t) => {
  const store = new MemoryObjectStore();
  t.after(() => store.close());
  const options = { resource: configMaps, includeInitialState: false, allowBookmarks: true, bookmarkCompleteRevisions: true };
  let nested: ReturnType<typeof store.watch> | undefined;
  let write: ReturnType<typeof store.create> | undefined;
  const watch = await store.watch({ ...options, projectLiveChange(change) {
    if (change.object.metadata.name === "first") {
      nested = store.watch({ ...options, includeInitialState: true });
      write = store.create(configMaps, configMap("third"));
    }
    return change;
  } });
  await store.transact(["first", "second"].map((name) => ({ type: "create", resource: configMaps, object: configMap(name) })));
  await write;
  const joined = await nested;
  assert.ok(joined);
  assert.deepEqual(joined.initial.map(change => change.object.metadata.name), ["first", "second"]);
  const drain = async (subscription: typeof watch) => {
    subscription.close();
    const entries = [];
    for await (const event of subscription.events) {
      entries.push([event.type === "BOOKMARK" ? event.type : event.object.metadata.name, event.revision]);
    }
    return entries;
  };
  const later = [["third", "2"], ["BOOKMARK", "2"]];
  assert.deepEqual(await drain(watch), [["first", "1"], ["second", "1"], ["BOOKMARK", "1"], ...later]);
  assert.deepEqual(await drain(joined), later);
});

test("canceling a pending initial list releases its watcher and queued changes", async (t) => {
  const store = new MemoryObjectStore();
  t.after(() => store.close());
  const controller = new AbortController();
  const reason = new Error("stop reading");
  const list = store.list.bind(store);
  let resume!: () => void;
  const blocked = new Promise<void>((resolve) => { resume = resolve; });
  let received: AbortSignal | undefined;
  store.list = async (...args) => {
    received = args[3]?.signal;
    const snapshot = await list(...args);
    await blocked;
    return snapshot;
  };
  const opening = store.watch({ resource: configMaps, includeInitialState: true, signal: controller.signal, allowBookmarks: true });
  const rejected = assert.rejects(opening, (error) => error === reason);
  try {
    await store.create(configMaps, configMap("live"));
    assert.equal(store.watchMetrics().bufferedEvents, 1);
    controller.abort(reason);
    await new Promise<void>((resolve) => setImmediate(resolve));
    assert.equal(received, controller.signal);
    assert.equal(store.watchMetrics().activeWatchers, 0);
    assert.equal(store.watchMetrics().bufferedEvents, 0);
  } finally {
    resume();
    await rejected;
  }
});

test("canceling an initial projection discards its page and stops projecting", async (t) => {
  const store = new MemoryObjectStore();
  t.after(() => store.close());
  for (const name of ["one", "two"]) await store.create(configMaps, configMap(name));
  for (const stopAt of [1, 2]) {
    const controller = new AbortController();
    let calls = 0;
    await assert.rejects(store.watch({
      resource: configMaps, includeInitialState: true, signal: controller.signal,
      projectInitialObject(object) {
        if (++calls === stopAt) controller.abort();
        return object;
      },
    }), (error) => error === controller.signal.reason);
    assert.equal(calls, stopAt);
    assert.equal(store.watchMetrics().activeWatchers, 0);
  }
});

test("a pending disconnect can interrupt a large projected Pod snapshot", async (t) => {
  const store = new MemoryObjectStore();
  t.after(() => store.close());
  const resource = registry.getByPlural("pods")!;
  for (let index = 0; index < 300; index++) {
    await store.create(resource, { apiVersion: "v1", kind: "Pod", metadata: { name: String(index), namespace: "default" },
      spec: { nodeName: "worker" } });
  }
  const controller = new AbortController();
  let projected = 0;
  await assert.rejects(store.watch({
    resource, includeInitialState: true, podNodeName: "worker", metadataFields: ["name"], signal: controller.signal,
    projectInitialObject(object) {
      if (++projected === 1) setImmediate(() => controller.abort());
      return object;
    },
  }), (error) => error === controller.signal.reason);
  assert.ok(projected > 0 && projected < 300);
  assert.equal(store.watchMetrics().activeWatchers, 0);
});

test("memory watches replay only matching changes and reject invalid, future, and compacted revisions", async () => {
  const store = new MemoryObjectStore();
  await store.create(configMaps, configMap("other-scope", "other"));
  await store.create(secrets, { apiVersion: "v1", kind: "Secret", metadata: { name: "other-resource", namespace: "default" } });
  await store.create(configMaps, configMap("matching", "default"));
  const replay = await store.watch({ resource: configMaps, includeInitialState: false, namespace: "default", resourceVersion: "0" });
  const iterator = replay.events[Symbol.asyncIterator]();
  assert.equal((await iterator.next()).value?.object.metadata.name, "matching");
  replay.close();
  replay.close();
  assert.equal((await iterator.next()).done, true);

  await assert.rejects(store.watch({ resource: configMaps, includeInitialState: false, resourceVersion: "not-a-revision" }), apiError("BadRequest"));
  await assert.rejects(store.watch({ resource: configMaps, includeInitialState: false, resourceVersion: "99" }), apiError("Timeout"));

  const compacted = new MemoryObjectStore(1);
  await compacted.create(configMaps, configMap("first"));
  await compacted.create(configMaps, configMap("second"));
  await assert.rejects(compacted.listAtRevision(configMaps, "default", "0"), apiError("Gone"));
  await assert.rejects(compacted.watch({ resource: configMaps, includeInitialState: false, resourceVersion: "0" }), apiError("Gone"));
  await compacted.close();
  await store.close();
});

test("memory watch bookmarks and event expiration follow their scheduled timers", async () => {
  const originalSetInterval = globalThis.setInterval;
  const originalClearInterval = globalThis.clearInterval;
  const originalSetTimeout = globalThis.setTimeout;
  const originalClearTimeout = globalThis.clearTimeout;
  const originalNow = Date.now;
  const originalConsoleError = console.error;
  const fakeTimer = { unref() {} } as unknown as NodeJS.Timeout;
  let bookmark: (() => void) | undefined;
  let intervalCleared = false;
  let timeoutCleared = 0;
  let now = 10_000;
  const timeouts: Array<{ callback: () => void; delay: number }> = [];
  const consoleErrors: unknown[][] = [];

  globalThis.setInterval = ((callback: () => void) => { bookmark = callback; return fakeTimer; }) as typeof globalThis.setInterval;
  globalThis.clearInterval = ((timer: NodeJS.Timeout | number) => { if (timer === fakeTimer) intervalCleared = true; }) as typeof globalThis.clearInterval;
  globalThis.setTimeout = ((callback: () => void, delay = 0) => { timeouts.push({ callback, delay }); return fakeTimer; }) as typeof globalThis.setTimeout;
  globalThis.clearTimeout = (() => { timeoutCleared += 1; }) as typeof globalThis.clearTimeout;
  Date.now = () => now;
  console.error = (...values: unknown[]) => { consoleErrors.push(values); };

  try {
    const store = new MemoryObjectStore(10_000, 1);
    const watch = await store.watch({ resource: configMaps, includeInitialState: false, allowBookmarks: true });
    bookmark?.();
    await store.create(configMaps, configMap("bookmark-source"));
    const iterator = watch.events[Symbol.asyncIterator]();
    assert.equal((await iterator.next()).value?.type, "ADDED");
    const pending = iterator.next();
    bookmark?.();
    const event = await pending;
    assert.equal(event.value?.type, "BOOKMARK");
    assert.equal(event.value?.revision, "1");
    const secondWatch = await store.watch({ resource: configMaps, includeInitialState: false, allowBookmarks: true });
    const plainWatch = await store.watch({ resource: configMaps, includeInitialState: false });
    watch.close();
    watch.close();
    plainWatch.close();
    assert.equal(intervalCleared, false);
    const secondPending = secondWatch.events[Symbol.asyncIterator]().next();
    bookmark?.();
    assert.equal((await secondPending).value?.type, "BOOKMARK");
    secondWatch.close();
    assert.equal(intervalCleared, true);

    const createdEvent = await store.create(events, {
      apiVersion: "v1", kind: "Event", metadata: { name: "expiring", namespace: "default" },
    });
    assert.ok(createdEvent.metadata.resourceVersion);
    assert.equal(timeouts.length, 1);
    now += 500;
    const updatedEvent = await store.update(events, { ...createdEvent, reason: "Updated" }, createdEvent.metadata.resourceVersion);
    assert.equal(timeouts.length, 2);
    assert.equal(timeoutCleared, 1);
    now += 500;
    timeouts[0]!.callback();
    timeouts[1]!.callback();
    assert.equal(timeouts[2]?.delay, 500);
    now += 500;
    timeouts[2]!.callback();
    await new Promise<void>((resolve) => setImmediate(resolve));
    assert.equal(await store.get(events, "default", "expiring"), undefined);
    assert.notEqual(updatedEvent.metadata.resourceVersion, createdEvent.metadata.resourceVersion);
    await store.create(events, { apiVersion: "v1", kind: "Event", metadata: { name: "cancel-on-close", namespace: "default" } });
    assert.equal(timeouts.length, 4);
    await store.close();
    assert.equal(timeoutCleared, 2);

    const noExpiry = new MemoryObjectStore(10_000, 0);
    await noExpiry.create(events, { apiVersion: "v1", kind: "Event", metadata: { name: "retained", namespace: "default" } });
    assert.equal(timeouts.length, 4);
    await noExpiry.close();

    class FailingDeleteStore extends MemoryObjectStore {
      override async delete(): Promise<KubernetesObject> {
        throw new Error("test delete failure");
      }
    }
    const failing = new FailingDeleteStore(10_000, 1);
    await failing.create(events, { apiVersion: "v1", kind: "Event", metadata: { name: "failure", namespace: "default" } });
    const failureTimer = timeouts.at(-1)!;
    now += 1_000;
    failureTimer.callback();
    await new Promise<void>((resolve) => setImmediate(resolve));
    assert.equal(consoleErrors.length, 1);
    assert.match(String(consoleErrors[0]?.[0]), /Event expiration failed/);
    await failing.close();
  } finally {
    globalThis.setInterval = originalSetInterval;
    globalThis.clearInterval = originalClearInterval;
    globalThis.setTimeout = originalSetTimeout;
    globalThis.clearTimeout = originalClearTimeout;
    Date.now = originalNow;
    console.error = originalConsoleError;
  }
});

test("a failed transaction preserves objects, history, watches and Event deadlines", async (t) => {
  t.mock.timers.enable({ apis: ["Date", "setTimeout"], now: 1_000 });
  const store = new MemoryObjectStore(2, 1);
  t.after(() => store.close());
  const original = await store.create(configMaps, configMap("original"));
  const event = await store.create(events, { apiVersion: "v1", kind: "Event", metadata: { name: "one", namespace: "default" } });
  const revision = await store.currentRevision();
  await store.watch({ resource: configMaps, includeInitialState: false, allowBookmarks: true, bookmarkCompleteRevisions: true });
  await store.watch({ resource: events, includeInitialState: false });
  t.mock.timers.tick(500);
  await assert.rejects(store.transact([
    { type: "delete", resource: configMaps, object: original, expectedResourceVersion: original.metadata.resourceVersion! },
    { type: "update", resource: events, object: { ...event, reason: "Later" }, expectedResourceVersion: event.metadata.resourceVersion! },
    { type: "create", resource: configMaps, object: configMap("new") },
    { type: "create", resource: configMaps, object: { ...configMap("invalid"), data: { unsupported: () => true } } },
  ]), { name: "DataCloneError" });
  assert.equal(await store.currentRevision(), revision);
  assert.deepEqual((await store.list(configMaps)).items, [original]);
  assert.deepEqual((await store.list(events)).items, [event]);
  assert.deepEqual((await store.listAtRevision(configMaps, undefined, "0")).items, []);
  assert.equal(store.watchMetrics().bufferedEvents, 0);
  t.mock.timers.tick(500);
  assert.equal(await store.count(events), 0);
  assert.equal(await store.currentRevision(), "3");
});

test("memory watches close pending readers and report when a consumer falls behind", async () => {
  const store = new MemoryObjectStore(5_000);
  const waiting = await store.watch({ resource: configMaps, includeInitialState: false });
  const pending = waiting.events[Symbol.asyncIterator]().next();
  waiting.close();
  assert.deepEqual(await pending, { value: undefined, done: true });

  const slow = await store.watch({ resource: configMaps, includeInitialState: false });
  for (let index = 0; index < 4_098; index += 1) {
    await store.create(configMaps, configMap(`buffer-${String(index).padStart(4, "0")}`));
  }
  const iterator = slow.events[Symbol.asyncIterator]();
  for (let index = 0; index < 4_096; index += 1) await iterator.next();
  await assert.rejects(iterator.next(), (error: unknown) => error instanceof ApiError && error.reason === "Gone");
  slow.close();
  await store.close();
});

test("memory watches publish only to matching resource and namespace scopes", async () => {
  const store = new MemoryObjectStore();
  const scoped = await store.watch({ resource: configMaps, includeInitialState: false, namespace: "default" });
  const scopedIterator = scoped.events[Symbol.asyncIterator]();
  await store.create(configMaps, configMap("other-namespace", "other"));
  await store.create(secrets, { apiVersion: "v1", kind: "Secret", metadata: { name: "other-resource", namespace: "default" } });
  await store.create(configMaps, configMap("matching", "default"));
  assert.equal((await scopedIterator.next()).value?.object.metadata.name, "matching");
  scoped.close();

  const nodes = registry.getByPlural("nodes")!;
  const cluster = await store.watch({ resource: nodes, includeInitialState: false });
  const clusterIterator = cluster.events[Symbol.asyncIterator]();
  await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "worker" } });
  assert.equal((await clusterIterator.next()).value?.object.metadata.name, "worker");
  const pending = clusterIterator.next();
  await store.close();
  assert.deepEqual(await pending, { value: undefined, done: true });
});

test("memory size estimates stop after the configured sample limit", async () => {
  const store = new MemoryObjectStore();
  for (let index = 0; index < 33; index += 1) {
    await store.create(configMaps, configMap(`sample-${String(index).padStart(2, "0")}`));
  }
  assert.ok(await store.estimatedAverageObjectSize(configMaps) > 0);
  await store.close();
});

test("memory watch event mutations cannot change stored or historical objects", async () => {
  const store = new MemoryObjectStore();
  const watch = await store.watch({ resource: configMaps, includeInitialState: false, namespace: "default" });
  const iterator = watch.events[Symbol.asyncIterator]();
  try {
    const created = await store.create(configMaps, configMap("immutable-watch", "default", "before"));
    const added = (await iterator.next()).value;
    assert.equal(added?.type, "ADDED");
    if (added?.type === "ADDED") {
      (added.object.data as Record<string, unknown>).value = "mutated-added-event";
    }

    const updated = await store.update(configMaps, configMap("immutable-watch", "default", "after"), created.metadata.resourceVersion);
    const modified = (await iterator.next()).value;
    assert.equal(modified?.type, "MODIFIED");
    if (modified?.type === "MODIFIED") {
      (modified.object.data as Record<string, unknown>).value = "mutated-current-event";
      (modified.previous!.data as Record<string, unknown>).value = "mutated-previous-event";
    }

    assert.equal((await store.get(configMaps, "default", "immutable-watch"))?.data?.value, "after");
    assert.equal((await store.listAtRevision(configMaps, "default", created.metadata.resourceVersion!)).items[0]?.data?.value, "before");
    assert.equal((await store.listAtRevision(configMaps, "default", updated.metadata.resourceVersion!)).items[0]?.data?.value, "after");
  } finally {
    watch.close();
    await store.close();
  }
});

test("memory Pod versions isolate callers and retain history", async () => {
  const store = new MemoryObjectStore();
  const pods = registry.getByPlural("pods")!;
  try {
    const created = await store.create(pods, { apiVersion: "v1", kind: "Pod",
      metadata: { name: "pod", namespace: "default" }, spec: { nodeName: "one", containers: [{ name: "app" }] } });
    const updated = await store.update(pods, { ...created, status: { phase: "Running" } }, created.metadata.resourceVersion);
    const [transaction] = await store.transact([{ type: "update", resource: pods,
      object: { ...updated, status: { phase: "Pending" } }, expectedResourceVersion: updated.metadata.resourceVersion! }]);
    assert.ok(transaction);
    const changed = await store.update(pods, { ...transaction, spec: { nodeName: "two", containers: [{ name: "app" }] } },
      transaction.metadata.resourceVersion);
    created.spec!.nodeName = "mutated";
    updated.spec!.nodeName = "mutated";
    changed.spec!.nodeName = "mutated";
    assert.equal((await store.listAtRevision(pods, "default", created.metadata.resourceVersion!)).items[0]?.spec?.nodeName, "one");
    assert.equal((await store.listAtRevision(pods, "default", updated.metadata.resourceVersion!)).items[0]?.spec?.nodeName, "one");
    assert.equal((await store.get(pods, "default", "pod"))?.spec?.nodeName, "two");
  } finally { await store.close(); }
});

test("memory Pod updates preserve references shared between spec and status", async () => {
  const store = new MemoryObjectStore();
  const pods = registry.getByPlural("pods")!;
  try {
    const created = await store.create(pods, { apiVersion: "v1", kind: "Pod",
      metadata: { name: "pod", namespace: "default" }, spec: { value: { count: 1 } } });
    const shared = { count: 1 };
    const updated = await store.update(pods, { ...created, spec: { value: shared }, status: { shared } }, created.metadata.resourceVersion);
    assert.equal(updated.spec?.value, updated.status?.shared);
    assert.notEqual(updated.spec?.value, shared);
    const [transaction] = await store.transact([{ type: "update", resource: pods, object: updated,
      expectedResourceVersion: updated.metadata.resourceVersion! }]);
    assert.equal(transaction?.spec?.value, transaction?.status?.shared);
    const stored = await store.get(pods, "default", "pod");
    assert.equal(stored?.spec?.value, stored?.status?.shared);
    shared.count = 2;
    assert.deepEqual(stored?.spec?.value, { count: 1 });
  } finally { await store.close(); }
});

test("memory transactions detect an operation that changes between validation and commit", async () => {
  const store = new MemoryObjectStore();
  const current = await store.create(configMaps, configMap("stable"));
  let metadataReads = 0;
  const changingObject = {
    apiVersion: "v1",
    kind: "ConfigMap",
    get metadata() {
      metadataReads += 1;
      return {
        name: metadataReads > 2 ? "changed" : "stable",
        namespace: "default",
        resourceVersion: current.metadata.resourceVersion,
      };
    },
  } as KubernetesObject;
  await assert.rejects(store.transact([{
    type: "update", resource: configMaps, object: changingObject,
    expectedResourceVersion: current.metadata.resourceVersion!,
  }]), /precondition changed/);
  assert.equal(await store.currentRevision(), current.metadata.resourceVersion);
  assert.deepEqual((await store.list(configMaps)).items, [current]);
  await store.close();
});
