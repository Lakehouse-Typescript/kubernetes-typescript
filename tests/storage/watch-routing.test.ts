import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { EtcdV3ObjectStore } from "../../src/storage/etcd-v3-object-store.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";
import type { StoreWatchEvent, WatchOptions } from "../../src/storage/object-store.js";
import { FakeEtcdGateway } from "../helpers/fake-etcd-gateway.js";

const pods = new ResourceRegistry().getByPlural("pods")!;
function pod(namespace: string, name: string, nodeName = "a"): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { namespace, name }, spec: { nodeName } };
}

async function next(iterator: AsyncIterator<StoreWatchEvent>) {
  const event = await iterator.next();
  assert.ok(!event.done && event.value.type !== "BOOKMARK");
  return event.value;
}

for (const backend of ["memory", "etcd"]) {
  test(`${backend} exact-name watches keep namespace and node filters across snapshots, moves and replay`, { timeout: 15_000 }, async (t) => {
    const gateway = backend === "etcd" ? new FakeEtcdGateway() : undefined;
    const store = gateway === undefined ? new MemoryObjectStore() :
      new EtcdV3ObjectStore({ endpoints: [await gateway.listen()], compactionIntervalMs: 0 });
    t.after(async () => { await store.close(); await gateway?.close(); });
    const before = await store.currentRevision();
    const original = await store.create(pods, pod("one", "app"));
    await store.create(pods, pod("two", "app"));
    await store.create(pods, pod("one", "other"));
    const revision = await store.currentRevision();
    const options: WatchOptions = { resource: pods, exactName: "app", includeInitialState: true };
    const all = await store.watch(options);
    const scoped = await store.watch({ ...options, namespace: "one", podNodeName: "a", metadataFields: ["namespace"] });
    const missing = await store.watch({ ...options, namespace: "one", exactName: "later" });
    options.exactName = "other";
    assert.deepEqual(all.initial.map(change => change.object.metadata.namespace), ["one", "two"]);
    assert.deepEqual(scoped.initial.map(change => change.object.metadata), [{ namespace: "one" }]);
    assert.deepEqual(missing.initial, []);
    assert.equal(missing.resourceVersion, revision);
    await gateway?.waitForWatchCount(1);

    await store.create(pods, pod("one", "noise"));
    await store.delete(pods, "one", "noise");
    await store.delete(pods, "two", "app");
    const moved = await store.update(pods, pod("one", "app", "b"), original.metadata.resourceVersion);
    await store.delete(pods, "one", "app");
    await store.create(pods, pod("one", "later"));
    const restored = await store.create(pods, pod("one", "app"));

    const allEvents = all.events[Symbol.asyncIterator]();
    const received = [];
    for (let i = 0; i < 4; i++) {
      const event = await next(allEvents);
      received.push([event.type, event.object.metadata.namespace, event.object.metadata.name]);
    }
    assert.deepEqual(received, [["DELETED", "two", "app"], ["MODIFIED", "one", "app"],
      ["DELETED", "one", "app"], ["ADDED", "one", "app"]]);
    assert.equal((await next(missing.events[Symbol.asyncIterator]())).object.metadata.name, "later");
    const replay = await store.watch({ resource: pods, namespace: "one", exactName: "app", podNodeName: "a",
      includeInitialState: false, resourceVersion: revision, metadataFields: ["namespace"] });
    for (const watch of [scoped, replay]) {
      const events = watch.events[Symbol.asyncIterator]();
      const left = await next(events);
      assert.deepEqual(left.object.metadata, { namespace: "one" });
      assert.equal(left.revision, moved.metadata.resourceVersion);
      assert.equal((await next(events)).revision, restored.metadata.resourceVersion);
      watch.close();
      watch.close();
    }
    // Earlier than the shared hub's first revision, forcing a separate etcd stream.
    const older = await store.watch({ resource: pods, namespace: "one", exactName: "app", includeInitialState: false,
      resourceVersion: before });
    const history = older.events[Symbol.asyncIterator]();
    for (const type of ["ADDED", "MODIFIED", "DELETED", "ADDED"]) {
      const event = await next(history);
      assert.equal(event.type, type);
      assert.equal(event.object.metadata.name, "app");
    }
    older.close();
    all.close();
    missing.close();
    if (store instanceof MemoryObjectStore) {
      assert.equal(store.watchMetrics().activeWatchers, 0);
    }
  });
}

test("named watch bookmarks follow complete transactions even if nothing matched", async (t) => {
  const store = new MemoryObjectStore();
  t.after(() => store.close());
  const watch = await store.watch({ resource: pods, namespace: "one", exactName: "app", includeInitialState: false,
    allowBookmarks: true, bookmarkCompleteRevisions: true });
  await store.create(pods, pod("one", "other"));
  await store.transact([pod("one", "app"), pod("two", "app"), pod("one", "noise")].map(object => ({
    type: "create", resource: pods, object,
  })));
  watch.close();
  const received = [];
  for await (const event of watch.events) {
    received.push([event.type, event.revision]);
  }
  assert.deepEqual(received, [["BOOKMARK", "1"], ["ADDED", "2"], ["BOOKMARK", "2"]]);
});
