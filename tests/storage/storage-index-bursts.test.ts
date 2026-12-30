import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../src/api/resources.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";
import { ReadCachingObjectStore } from "../../src/storage/read-caching-object-store.js";
import type { ObjectStore } from "../../src/storage/object-store.js";

const resource = new ResourceRegistry().getByPlural("configmaps")!;
const name = (prefix: string, index: number) => prefix + String(index).padStart(4, "0");
const namespace = (index: number) => "ns" + index % 3;
const object = (prefix: string, index: number) => ({ apiVersion: "v1", kind: "ConfigMap",
  metadata: { name: name(prefix, index), namespace: namespace(index) }, data: { value: String(index) } });

async function checkBursts(store: ObjectStore): Promise<void> {
  for (let index = 0; index < 400; index++) await store.create(resource, object("a", index));
  const initial = await store.list(resource);
  for (let index = 0; index < 3; index++) await store.list(resource, "ns" + index);
  for (let index = 0; index < 300; index++) await store.delete(resource, namespace(index), name("a", index));
  for (let index = 299; index >= 0; index--) await store.create(resource, object("b", index));
  const current = await store.list(resource);
  assert.equal(current.items.length, 400);
  for (let scope = 0; scope < 3; scope++) {
    const expected = current.items.filter((item) => item.metadata.namespace === "ns" + scope).map((item) => item.metadata.name);
    const listed = await store.list(resource, "ns" + scope);
    assert.deepEqual(listed.items.map((item) => item.metadata.name), expected);
    assert.deepEqual(expected, [...expected].sort());
  }
  assert.deepEqual((await store.listAtRevision(resource, undefined, initial.revision)).items, initial.items);
  const page = await store.listPage(resource, undefined, { limit: 17 });
  assert.deepEqual(page.items, current.items.slice(0, 17));
  const last = page.items.at(-1)!;
  const next = await store.listPage(resource, undefined, { revision: page.revision, limit: 17,
    after: { namespace: last.metadata.namespace!, name: last.metadata.name! } });
  assert.deepEqual(next.items, current.items.slice(17, 34));
}

test("ordered indexes recover after bursts of writes in memory and cache", async () => {
  for (const cached of [false, true]) {
    const backing = new MemoryObjectStore();
    const store = cached ? new ReadCachingObjectStore(backing) : backing;
    try { await checkBursts(store); }
    finally {
      await store.close();
      if (cached) await backing.close();
    }
  }
});
