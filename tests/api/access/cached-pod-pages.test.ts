import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { setTimeout as sleep } from "node:timers/promises";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { ResourceRegistry, type ResourceDefinition } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { AsyncQueue } from "../../../src/storage/async-queue.js";
import { EtcdV3ObjectStore } from "../../../src/storage/etcd-v3-object-store.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";
import type { StoreListPage, StoreListPageOptions, StoreWatchEvent, WatchOptions, WatchSubscription } from "../../../src/storage/object-store.js";
import { ReadCachingObjectStore } from "../../../src/storage/read-caching-object-store.js";

const pods = new ResourceRegistry().getByPlural("pods")!;
const configMaps = new ResourceRegistry().getByPlural("configmaps")!;

function pod(name: string, nodeName: string, namespace = "default"): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { name, namespace, labels: { app: "sample" } }, spec: { nodeName } };
}

class ControlledPageStore extends MemoryObjectStore {
  readonly events = new AsyncQueue<StoreWatchEvent>();
  nodePages = 0;
  validations = 0;
  expired = false;
  bookmarks = false;

  override async listPage(resource: ResourceDefinition, namespace: string | undefined, options: StoreListPageOptions): Promise<StoreListPage> {
    if (options.podNodeName === undefined) {
      this.validations++;
      if (this.expired) throw new ApiError("Gone", "revision compacted");
    } else this.nodePages++;
    return super.listPage(resource, namespace, options);
  }

  override async watch(options: WatchOptions): Promise<WatchSubscription> {
    this.bookmarks = options.allowBookmarks === true;
    return { initial: [], resourceVersion: await this.currentRevision(), events: this.events, close: () => this.events.close() };
  }
}

const settle = (): Promise<void> => new Promise((resolve) => setImmediate(resolve));

test("node pages preserve order, membership and counts across moves, replacements and status updates", async () => {
  const backing = new MemoryObjectStore();
  const cache = new ReadCachingObjectStore(backing, true);
  try {
    for (const namespace of ["ns", "ns-z", "other"]) {
      for (const name of ["z", "a-1", "a", "b", "c"]) {
        await backing.create(pods, pod(name, name === "b" ? "node-b" : "node-a", namespace));
      }
    }
    const snapshot = await backing.list(pods);
    const check = async ({ revision, items }: typeof snapshot) => {
      for (const namespace of [undefined, "ns", "ns-z", "missing"]) {
        for (const podNodeName of ["node-a", "node-b", ""]) {
          const expected = items.filter(item => item.spec?.nodeName === podNodeName &&
            (namespace === undefined || item.metadata.namespace === namespace));
          for (const store of [backing, cache]) {
            let after: StoreListPageOptions["after"];
            for (let offset = 0; ; offset += 2) {
              const page = await store.listPage(pods, namespace, { revision, podNodeName, after, limit: 2 });
              assert.equal(page.revision, revision);
              assert.deepEqual(page.items, expected.slice(offset, offset + 2));
              if (store === backing) assert.equal(page.totalCount, expected.length - offset);
              assert.equal(page.more, offset + 2 < expected.length);
              if (!page.more) break;
              const { metadata } = page.items.at(-1)!;
              after = { namespace: metadata.namespace!, name: metadata.name! };
            }
          }
        }
      }
    };
    await cache.list(pods);
    await check(snapshot);
    await cache.update(pods, { ...pod("a", "node-a", "ns"), status: { phase: "Running" } });
    await settle();
    await check(await backing.list(pods));
    await cache.update(pods, pod("a-1", "node-b", "ns"));
    await cache.update(pods, pod("b", "node-a", "ns-z"));
    await cache.delete(pods, "ns", "c");
    await cache.create(pods, pod("c", "", "ns"));
    await cache.delete(pods, "other", "a");
    await cache.create(pods, pod("new", "node-a", "ns-z"));
    await settle();
    await check(snapshot);
    await check(await backing.list(pods));
  } finally { await cache.close(); }
});

test("memory watch completion bookmarks follow the entire transaction", async () => {
  const backing = new MemoryObjectStore();
  const watch = await backing.watch({ resource: pods, includeInitialState: false,
    allowBookmarks: true, bookmarkCompleteRevisions: true });
  try {
    await backing.transact(["a", "b"].map((name) => ({ type: "create", resource: pods, object: pod(name, "node-a") })));
    const events = watch.events[Symbol.asyncIterator]();
    const received = [await events.next(), await events.next(), await events.next()];
    assert.deepEqual(received.map((event) => [event.value?.type, event.value?.revision]),
      [["ADDED", "1"], ["ADDED", "1"], ["BOOKMARK", "1"]]);
  } finally { watch.close(); await backing.close(); }
});

test("concurrent cached pages share barriers started after their requests", async () => {
  const backing = new ControlledPageStore();
  const cache = new ReadCachingObjectStore(backing);
  try {
    await backing.create(pods, pod("a", "node-a"));
    await cache.list(pods);
    await settle();
    const currentRevision = backing.currentRevision.bind(backing);
    const revision = await currentRevision();
    let barriers = 0;
    backing.currentRevision = async () => { barriers++; return currentRevision(); };
    await Promise.all(Array.from({ length: 16 }, () => cache.listPage(pods, "default", { podNodeName: "node-a", limit: 1 })));
    assert.equal(barriers, 1);
    await Promise.all(Array.from({ length: 16 }, () => cache.listPage(pods, "default", { podNodeName: "node-a", limit: 1, revision })));
    assert.equal(backing.validations, 1);

    let release: () => void = () => {};
    const gate = new Promise<void>((resolve) => { release = resolve; });
    backing.currentRevision = async () => { barriers++; await gate; return currentRevision(); };
    const first = cache.listPage(pods, "default", { podNodeName: "node-a", limit: 1 });
    await Promise.resolve();
    const second = cache.listPage(pods, "default", { podNodeName: "node-a", limit: 1 });
    await Promise.resolve();
    assert.equal(barriers, 3);
    release();
    await Promise.all([first, second]);
    assert.equal(backing.nodePages, 0);
  } finally { await cache.close(); await backing.close(); }
});

test("a cache change during revision validation falls back to the historical page", async () => {
  const backing = new ControlledPageStore();
  const cache = new ReadCachingObjectStore(backing);
  try {
    const original = await backing.create(pods, pod("a", "node-a"));
    await cache.list(pods);
    await settle();
    const revision = await backing.currentRevision();
    let start: () => void = () => {}, release: () => void = () => {};
    const started = new Promise<void>((resolve) => { start = resolve; });
    const gate = new Promise<void>((resolve) => { release = resolve; });
    const listPage = backing.listPage.bind(backing);
    backing.listPage = async (resource, namespace, options) => {
      if (options.podNodeName === undefined) { start(); await gate; }
      return listPage(resource, namespace, options);
    };
    const pending = cache.listPage(pods, "default", { podNodeName: "node-a", limit: 1, revision });
    await started;
    const updated = await backing.update(pods, { ...original, spec: { nodeName: "node-b" } }, original.metadata.resourceVersion);
    backing.events.push({ type: "MODIFIED", revision: updated.metadata.resourceVersion!, object: updated });
    backing.events.push({ type: "BOOKMARK", revision: updated.metadata.resourceVersion! });
    await settle();
    release();
    const page = await pending;
    assert.deepEqual(page.items.map((item) => item.metadata.name), ["a"]);
    assert.equal(backing.nodePages, 1);
  } finally { await cache.close(); await backing.close(); }
});

test("cached node pages require a complete revision and preserve historical expiration", async () => {
  const backing = new ControlledPageStore();
  const cache = new ReadCachingObjectStore(backing);
  try {
    const a = await backing.create(pods, pod("a", "node-a"));
    const c = await backing.create(pods, pod("c", "node-a"));
    await backing.create(pods, pod("b", "node-b"));
    await backing.create(pods, pod("z", "node-a", "other"));
    const original = await backing.currentRevision();
    await cache.list(pods);
    await settle();
    assert.equal(backing.bookmarks, true);

    const first = await cache.listPage(pods, "default", { podNodeName: "node-a", limit: 1 });
    assert.equal(first.revision, original);
    assert.deepEqual(first.items.map((item) => item.metadata.name), ["a"]);
    assert.equal(first.more, true);
    first.items[0]!.metadata.labels!.app = "changed";
    const next = await cache.listPage(pods, "default", { podNodeName: "node-a", limit: 1, revision: original,
      after: { namespace: "default", name: "a" } });
    assert.deepEqual(next.items.map((item) => item.metadata.name), ["c"]);
    assert.equal(next.more, false);
    assert.equal(backing.nodePages, 0);
    assert.equal(backing.validations, 1);

    const [movedA, movedC] = await backing.transact([a, c].map((object) => ({ type: "update", resource: pods,
      object: { ...object, spec: { nodeName: "node-b" } }, expectedResourceVersion: object.metadata.resourceVersion! })));
    const changed = await backing.currentRevision();
    const lagging = await cache.listPage(pods, "default", { podNodeName: "node-b", limit: 10 });
    assert.deepEqual(lagging.items.map((item) => item.metadata.name), ["a", "b", "c"]);
    assert.equal(backing.nodePages, 1);

    backing.events.push({ type: "MODIFIED", revision: changed, object: movedA! });
    await settle();
    const partial = await cache.listPage(pods, "default", { podNodeName: "node-b", limit: 10, revision: changed });
    assert.deepEqual(partial.items.map((item) => item.metadata.name), ["a", "b", "c"]);
    assert.equal(backing.nodePages, 2);

    backing.events.push({ type: "MODIFIED", revision: changed, object: movedC! });
    backing.events.push({ type: "BOOKMARK", revision: changed });
    await settle();
    const complete = await cache.listPage(pods, "default", { podNodeName: "node-b", limit: 10, revision: changed });
    assert.deepEqual(complete.items.map((item) => item.metadata.name), ["a", "b", "c"]);
    assert.equal(backing.nodePages, 2);

    await backing.create(configMaps, { apiVersion: "v1", kind: "ConfigMap", metadata: { name: "settings", namespace: "default" } });
    const unrelated = await backing.currentRevision();
    await cache.listPage(pods, "default", { podNodeName: "node-b", limit: 10 });
    assert.equal(backing.nodePages, 3);
    backing.events.push({ type: "BOOKMARK", revision: unrelated });
    await settle();
    const current = await cache.listPage(pods, "default", { podNodeName: "node-b", limit: 10 });
    assert.equal(current.revision, unrelated);
    assert.equal(backing.nodePages, 3);

    backing.expired = true;
    await assert.rejects(cache.listPage(pods, "default", { podNodeName: "node-b", limit: 10, revision: changed }),
      (error: unknown) => error instanceof ApiError && error.reason === "Gone");
    assert.equal(backing.nodePages, 3);
  } finally { await cache.close(); await backing.close(); }
});

const etcdEndpoint = process.env.KUBERNETES_TEST_ETCD_ENDPOINT;
test("real etcd node pages use the cache after a complete transaction", {
  skip: etcdEndpoint === undefined, timeout: 20_000,
}, async () => {
  const backing = new EtcdV3ObjectStore({ endpoints: [etcdEndpoint!], prefix: `/cached-pages-test/${randomUUID()}`, compactionIntervalMs: 0 });
  const cache = new ReadCachingObjectStore(backing);
  let nodePages = 0;
  const listPage = backing.listPage.bind(backing);
  backing.listPage = (resource, namespace, options) => {
    if (options.podNodeName !== undefined) nodePages++;
    return listPage(resource, namespace, options);
  };
  try {
    const a = await backing.create(pods, pod("a", "node-a"));
    const b = await backing.create(pods, pod("b", "node-a"));
    await cache.list(pods, "default", { metadataFields: ["name"] }, { podNodeName: "node-a" });
    await backing.transact([a, b].map((object) => ({ type: "update", resource: pods,
      object: { ...object, spec: { nodeName: "node-b" } }, expectedResourceVersion: object.metadata.resourceVersion! })));
    const revision = await backing.currentRevision();
    const deadline = Date.now() + 5_000;
    let served = false;
    while (Date.now() < deadline) {
      const before = nodePages;
      const page = await cache.listPage(pods, "default", { podNodeName: "node-b", revision, limit: 10 });
      assert.deepEqual(page.items.map((item) => item.metadata.name), ["a", "b"]);
      if (nodePages === before) { served = true; break; }
      await sleep(10);
    }
    assert.equal(served, true);
  } finally {
    await cache.close();
    try {
      for (const object of (await backing.list(pods)).items) await backing.delete(pods, object.metadata.namespace, object.metadata.name!);
    } finally { await backing.close(); }
  }
});
