import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../src/api/resources.js";
import { EtcdV3ObjectStore } from "../../src/storage/etcd-v3-object-store.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";
import { ReadCachingObjectStore } from "../../src/storage/read-caching-object-store.js";
import { FakeEtcdGateway } from "../helpers/fake-etcd-gateway.js";

const resource = new ResourceRegistry().getByPlural("configmaps")!;
const fields = ["name", "namespace", "uid", "finalizers"];
const configMap = (name: string, value: string) => ({
  apiVersion: "v1", kind: "ConfigMap",
  metadata: { name, namespace: "default", uid: name, finalizers: ["example.com/hold"], labels: { app: "example" } },
  data: { value },
});

test("projected memory watches leave full cached objects intact", async () => {
  const backing = new MemoryObjectStore();
  const store = new ReadCachingObjectStore(backing);
  await store.create(resource, configMap("one", "before"));
  await store.list(resource);
  const watch = await store.watch({ resource, includeInitialState: true, metadataFields: fields, metadataChangesOnly: true });
  try {
    assert.deepEqual(watch.initial[0]?.object.metadata, {
      name: "one", namespace: "default", uid: "one", finalizers: ["example.com/hold"],
    });
    assert.equal(watch.initial[0]?.object.data, undefined);
    watch.initial[0]!.object.metadata.finalizers!.push("changed");
    await store.update(resource, configMap("one", "after"));
    const changed = configMap("one", "after");
    changed.metadata.finalizers = ["example.com/changed"];
    await store.update(resource, changed);
    const event = await watch.events[Symbol.asyncIterator]().next();
    assert.equal(event.value?.type, "MODIFIED");
    assert.equal(event.value?.object.data, undefined);
    assert.equal(event.value?.previous?.data, undefined);
    assert.deepEqual(event.value?.previous?.metadata.finalizers, ["example.com/hold"]);
    assert.deepEqual(event.value?.object.metadata.finalizers, ["example.com/changed"]);
    assert.equal((await store.list(resource)).items[0]?.data?.value, "after");
  } finally {
    watch.close();
    await store.close();
    await backing.close();
  }
});

test("initial watch snapshots keep individual cache revisions", async () => {
  const backing = new MemoryObjectStore();
  const store = new ReadCachingObjectStore(backing);
  const other = new ResourceRegistry().getByPlural("secrets")!;
  try {
    const created = await store.create(resource, configMap("one", "value"));
    await store.list(resource);
    await backing.create(other, { apiVersion: "v1", kind: "Secret", metadata: { name: "other", namespace: "default" } });
    const watch = await store.watch({ resource, includeInitialState: true });
    try {
      assert.notEqual(watch.initial[0]?.revision, created.metadata.resourceVersion);
      assert.equal(watch.initial[0]?.object.metadata.resourceVersion, created.metadata.resourceVersion);
      const cache = store as unknown as { collections: Map<string, { fallbackRevisions: Map<string, string> }> };
      assert.equal([...cache.collections.values()][0]?.fallbackRevisions.size, 0);
    } finally { watch.close(); }
  } finally { await store.close(); await backing.close(); }
});

test("etcd watches page their initial snapshot and project live events", async () => {
  const gateway = new FakeEtcdGateway();
  for (let index = 0; index < 1_002; index++) {
    const name = "item-" + String(index).padStart(4, "0");
    const value = Buffer.from(JSON.stringify(configMap(name, "before"))).toString("base64");
    gateway.seed("/kubernetes-typescript/registry/core/v1/configmaps/default/" + name, value);
  }
  const endpoint = await gateway.listen();
  const store = new EtcdV3ObjectStore({ endpoints: [endpoint], compactionIntervalMs: 0 });
  try {
    const watch = await store.watch({ resource, namespace: "default", includeInitialState: true,
      metadataFields: fields, metadataChangesOnly: true });
    try {
      assert.equal(gateway.countRequests("/v3/kv/range"), 2);
      assert.equal(watch.initial.length, 1_002);
      assert.equal(watch.initial.at(-1)?.object.metadata.name, "item-1001");
      assert.equal(watch.initial[0]?.object.data, undefined);
      await gateway.waitForWatchCount(1);
      const updated = await store.update(resource, configMap("item-0000", "after"), "1");
      const changed = configMap("item-0000", "after");
      changed.metadata.finalizers = ["example.com/changed"];
      await store.update(resource, changed, updated.metadata.resourceVersion);
      const event = await watch.events[Symbol.asyncIterator]().next();
      assert.equal(event.value?.type, "MODIFIED");
      assert.equal(event.value?.object.data, undefined);
      assert.equal(event.value?.previous?.metadata.name, "item-0000");
      assert.deepEqual(event.value?.object.metadata.finalizers, ["example.com/changed"]);
      await store.delete(resource, "default", "item-0000");
      const deleted = await watch.events[Symbol.asyncIterator]().next();
      assert.equal(deleted.value?.type, "DELETED");
      assert.equal(deleted.value?.object.metadata.resourceVersion, undefined);
      assert.equal(deleted.value?.previous?.metadata.resourceVersion, undefined);
    } finally {
      watch.close();
    }
  } finally {
    await store.close();
    await gateway.close();
  }
});
