import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../src/api/errors.js";
import { ResourceRegistry } from "../src/api/resources.js";
import type { KubernetesObject } from "../src/api/types.js";
import { MemoryObjectStore } from "../src/storage/memory-object-store.js";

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

test("memory watches replay only matching changes and reject invalid, future, and compacted revisions", async () => {
  const store = new MemoryObjectStore();
  await store.create(configMaps, configMap("other-scope", "other"));
  await store.create(secrets, { apiVersion: "v1", kind: "Secret", metadata: { name: "other-resource", namespace: "default" } });
  await store.create(configMaps, configMap("matching", "default"));
  const replay = await store.watch({ resource: configMaps, namespace: "default", resourceVersion: "0" });
  const iterator = replay.events[Symbol.asyncIterator]();
  assert.equal((await iterator.next()).value?.object.metadata.name, "matching");
  replay.close();
  replay.close();
  assert.equal((await iterator.next()).done, true);

  await assert.rejects(store.watch({ resource: configMaps, resourceVersion: "not-a-revision" }), apiError("BadRequest"));
  await assert.rejects(store.watch({ resource: configMaps, resourceVersion: "99" }), apiError("Timeout"));

  const compacted = new MemoryObjectStore(1);
  await compacted.create(configMaps, configMap("first"));
  await compacted.create(configMaps, configMap("second"));
  await assert.rejects(compacted.listAtRevision(configMaps, "default", "0"), apiError("Gone"));
  await assert.rejects(compacted.watch({ resource: configMaps, resourceVersion: "0" }), apiError("Gone"));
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
    const watch = await store.watch({ resource: configMaps, allowBookmarks: true });
    bookmark?.();
    await store.create(configMaps, configMap("bookmark-source"));
    const iterator = watch.events[Symbol.asyncIterator]();
    assert.equal((await iterator.next()).value?.type, "ADDED");
    const pending = iterator.next();
    bookmark?.();
    const event = await pending;
    assert.equal(event.value?.type, "BOOKMARK");
    assert.equal(event.value?.revision, "1");
    watch.close();
    assert.equal(intervalCleared, true);

    const createdEvent = await store.create(events, {
      apiVersion: "v1", kind: "Event", metadata: { name: "expiring", namespace: "default" },
    });
    assert.ok(createdEvent.metadata.resourceVersion);
    assert.equal(timeouts.length, 1);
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

test("memory watches close pending readers and report when a consumer falls behind", async () => {
  const store = new MemoryObjectStore(5_000);
  const waiting = await store.watch({ resource: configMaps });
  const pending = waiting.events[Symbol.asyncIterator]().next();
  waiting.close();
  assert.deepEqual(await pending, { value: undefined, done: true });

  const slow = await store.watch({ resource: configMaps });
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
  const scoped = await store.watch({ resource: configMaps, namespace: "default" });
  const scopedIterator = scoped.events[Symbol.asyncIterator]();
  await store.create(configMaps, configMap("other-namespace", "other"));
  await store.create(secrets, { apiVersion: "v1", kind: "Secret", metadata: { name: "other-resource", namespace: "default" } });
  await store.create(configMaps, configMap("matching", "default"));
  assert.equal((await scopedIterator.next()).value?.object.metadata.name, "matching");
  scoped.close();

  const nodes = registry.getByPlural("nodes")!;
  const cluster = await store.watch({ resource: nodes });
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
  await store.close();
});
