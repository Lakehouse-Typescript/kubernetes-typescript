import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { EtcdV3ObjectStore } from "../../../src/storage/etcd-v3-object-store.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";
import { ReadCachingObjectStore } from "../../../src/storage/read-caching-object-store.js";
import type { WatchOptions, WatchSubscription } from "../../../src/storage/object-store.js";

const resource = new ResourceRegistry().getByPlural("configmaps")!;
function object(name: string): KubernetesObject {
  return { apiVersion: "v1", kind: "ConfigMap", metadata: { name, namespace: "ns", labels: { app: "original" } }, data: { value: "full" } };
}

for (const cached of [false, true]) {
  test(`projected initial snapshots preserve full live events through ${cached ? "a cache" : "memory storage"}`, async () => {
    const backing = new MemoryObjectStore();
    const store = cached ? new ReadCachingObjectStore(backing) : backing;
    try {
      for (let index = 0; index < 300; index++) await backing.create(resource, object(`item-${String(index).padStart(3, "0")}`));
      if (cached) await store.list(resource);
      let update: Promise<KubernetesObject> | undefined;
      const watch = await store.watch({ resource, namespace: "ns", includeInitialState: true,
        projectInitialObject: (initial) => {
          if (update === undefined) {
            update = backing.update(resource, { ...object("item-000"), data: { value: "updated" } });
            initial.metadata.labels!.app = "changed by projection";
          }
          return { apiVersion: initial.apiVersion, kind: initial.kind, metadata: { name: initial.metadata.name } };
        } });
      try {
        await update;
        assert.equal(watch.initial.length, 300);
        assert.ok(watch.initial.every((change) => change.object.data === undefined && change.object.metadata.namespace === undefined));
        const event = await watch.events[Symbol.asyncIterator]().next();
        if (event.value?.type !== "MODIFIED") assert.fail("Expected a modification");
        assert.equal(event.value.object.data?.value, "updated");
        assert.equal((await backing.get(resource, "ns", "item-001"))?.metadata.labels?.app, "original");
        assert.equal((await store.list(resource, "ns")).items[1]?.data?.value, "full");
        assert.equal((await store.list(resource, "ns")).items[0]?.data?.value, "updated");
      } finally { watch.close(); }
    } finally { await store.close(); await backing.close(); }
  });
}

test("a failed initial projection closes its memory watch", async () => {
  const store = new MemoryObjectStore();
  try {
    await store.create(resource, object("item"));
    const failure = new Error("projection failed");
    await assert.rejects(store.watch({ resource, includeInitialState: true, projectInitialObject: () => { throw failure; } }),
      (error) => error === failure);
    const watchers = store as unknown as { watchers: Set<unknown> };
    assert.equal(watchers.watchers.size, 0);
  } finally { await store.close(); }
});

test("a projected snapshot refreshes a cache whose background watch is delayed", async () => {
  let release!: () => void, first = true;
  const gate = new Promise<void>((resolve) => { release = resolve; });
  class DelayedStore extends MemoryObjectStore {
    override async watch(options: WatchOptions): Promise<WatchSubscription> {
      const delay = first;
      first = false;
      const subscription = await super.watch(options);
      if (!delay) return subscription;
      return { ...subscription, events: { async *[Symbol.asyncIterator]() { await gate; yield* subscription.events; } } };
    }
  }
  const backing = new DelayedStore(), cache = new ReadCachingObjectStore(backing);
  try {
    const created = await backing.create(resource, object("item"));
    await cache.list(resource);
    await backing.update(resource, { ...created, data: { value: "updated" } });
    assert.equal((await cache.list(resource)).items[0]?.data?.value, "full");
    const watch = await cache.watch({ resource, includeInitialState: true,
      projectInitialObject: (initial) => ({ apiVersion: initial.apiVersion, kind: initial.kind, metadata: { name: initial.metadata.name } }) });
    try {
      assert.deepEqual(watch.initial[0]?.object.metadata, { name: "item" });
      assert.equal((await cache.list(resource)).items[0]?.data?.value, "updated");
    } finally { watch.close(); }
  } finally { release(); await cache.close(); await backing.close(); }
});

const endpoint = process.env.KUBERNETES_TEST_ETCD_ENDPOINT;
test("etcd and its cache preserve full objects after a projected watch snapshot", { skip: !endpoint, timeout: 30_000 }, async () => {
  const options = { endpoints: [endpoint!], prefix: `/kts-projected-watch/${randomUUID()}`, compactionIntervalMs: 0 };
  const backing = new EtcdV3ObjectStore(options), writer = new EtcdV3ObjectStore(options);
  const cache = new ReadCachingObjectStore(backing);
  try {
    const created = await writer.create(resource, object("item"));
    await cache.list(resource);
    const watch = await cache.watch({ resource, includeInitialState: true,
      projectInitialObject: (initial) => ({ apiVersion: initial.apiVersion, kind: initial.kind, metadata: { name: initial.metadata.name } }) });
    try {
      assert.deepEqual(watch.initial[0]?.object.metadata, { name: "item" });
      assert.equal((await cache.list(resource)).items[0]?.data?.value, "full");
      await writer.update(resource, { ...created, data: { value: "updated" } });
      const timer = new AbortController();
      try {
        const event = await Promise.race([
          watch.events[Symbol.asyncIterator]().next(),
          new Promise<never>((_resolve, reject) => {
            const timeout = setTimeout(() => reject(new Error("watch timed out")), 5_000);
            timer.signal.addEventListener("abort", () => clearTimeout(timeout), { once: true });
          }),
        ]);
        if (event.value?.type !== "MODIFIED") assert.fail("Expected a modification");
        assert.equal(event.value.object.data?.value, "updated");
        assert.equal((await cache.list(resource)).items[0]?.data?.value, "updated");
      } finally { timer.abort(); }
    } finally { watch.close(); }
  } finally {
    try { if (await writer.get(resource, "ns", "item")) await writer.delete(resource, "ns", "item"); }
    finally { await Promise.all([cache.close(), backing.close(), writer.close()]); }
  }
});

test("etcd projects streamed initial objects after metadata selection", async () => {
  const store = new EtcdV3ObjectStore();
  const snapshot = store as unknown as {
    scanSnapshot(resource: unknown, namespace: unknown, visit: (object: KubernetesObject) => void): Promise<string>;
    watchSnapshot(options: { resource: typeof resource; metadataFields: string[]; projectInitialObject: (object: KubernetesObject) => KubernetesObject }): Promise<{ revision: string; items: KubernetesObject[] }>;
  };
  snapshot.scanSnapshot = async (_resource, _namespace, visit) => { visit(object("item")); return "7"; };
  try {
    const result = await snapshot.watchSnapshot({ resource, metadataFields: ["name"],
      projectInitialObject: (initial) => ({ ...initial, metadata: { name: `${initial.metadata.name}-projected` } }) });
    assert.equal(result.revision, "7");
    assert.deepEqual(result.items[0]?.metadata, { name: "item-projected" });
    assert.equal(result.items[0]?.data, undefined);
  } finally { await store.close(); }
});
