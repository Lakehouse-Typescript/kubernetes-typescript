import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../src/api/resources.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";
import type { StoreListPageOptions } from "../../src/storage/object-store.js";

test("historical pages preserve the original list through changes", async () => {
  const resource = new ResourceRegistry().getByPlural("configmaps")!;
  const store = new MemoryObjectStore();
  const make = (namespace: string, name: string, value: string) => ({
    apiVersion: "v1", kind: "ConfigMap", metadata: { namespace, name }, data: { value },
  });
  try {
    for (const namespace of ["a", "a-b", "z"]) {
      for (const name of ["alpha", "alpha-1", "beta", "gamma"]) await store.create(resource, make(namespace, name, "old"));
    }
    const snapshots = await Promise.all([undefined, "a", "a-b", "z"].map(async (namespace) => ({
      namespace, ...await store.list(resource, namespace),
    })));
    await store.update(resource, make("a", "alpha", "new"));
    await store.update(resource, make("a", "alpha", "newer"));
    await store.delete(resource, "a-b", "beta");
    await store.create(resource, make("a-b", "beta", "replacement"));
    await store.delete(resource, "z", "gamma");
    await store.create(resource, make("a", "added", "new"));

    for (const snapshot of snapshots) {
      let after: StoreListPageOptions["after"];
      let seen = 0;
      do {
        const page = await store.listPage(resource, snapshot.namespace, { revision: snapshot.revision, after, limit: 2 });
        assert.equal(page.totalCount, snapshot.items.length - seen);
        assert.deepEqual(page.items, snapshot.items.slice(seen, seen + 2));
        seen += page.items.length;
        assert.equal(page.more, seen < snapshot.items.length);
        const last = page.items.at(-1);
        after = last?.metadata.name === undefined ? undefined : { namespace: last.metadata.namespace ?? "", name: last.metadata.name };
        if (!page.more) break;
      } while (after !== undefined);
      assert.equal(seen, snapshot.items.length);
    }
  } finally {
    await store.close();
  }
});

test("historical pages rebuild the retained boundary after history wraps", async () => {
  const resource = new ResourceRegistry().getByPlural("configmaps")!;
  const store = new MemoryObjectStore(2);
  const object = (name: string, value: string) => ({
    apiVersion: "v1", kind: "ConfigMap", metadata: { name, namespace: "default" }, data: { value },
  });
  try {
    const first = await store.create(resource, object("boundary", "at-boundary"));
    await store.update(resource, object("boundary", "after-boundary"), first.metadata.resourceVersion);
    await store.create(resource, object("later", "after-boundary"));

    assert.deepEqual((await store.listAtRevision(resource, "default", first.metadata.resourceVersion!)).items, [first]);
    const page = await store.listPage(resource, "default", { revision: first.metadata.resourceVersion, limit: 1 });
    assert.deepEqual(page.items, [first]);
    assert.equal(page.totalCount, 1);
    assert.equal(page.more, false);
  } finally {
    await store.close();
  }
});
