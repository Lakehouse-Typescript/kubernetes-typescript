import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";
import { ReadCachingObjectStore } from "../../../src/storage/read-caching-object-store.js";

test("cached Pod lists and pages return independent copies of stored values", async () => {
  const pods = new ResourceRegistry().getByPlural("pods")!;
  const backing = new MemoryObjectStore(), store = new ReadCachingObjectStore(backing);
  const shared = { value: "original" };
  const payload = { left: shared, right: shared, date: new Date("2026-01-01T00:00:00Z") };
  try {
    await backing.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "a", namespace: "default", labels: { app: "original" } },
      spec: { nodeName: "node", payload: { value: "original" } } });
    await backing.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "b", namespace: "default" },
      spec: { nodeName: "node", payload } });
    const snapshot = await store.list(pods, "default");
    const reads = [
      await store.list(pods, "default"),
      await store.list(pods, "default", undefined, { podNodeName: "node" }),
      await store.listPage(pods, "default", { podNodeName: "node", limit: 2, revision: snapshot.revision }),
    ];
    for (const read of reads) {
      assert.deepEqual(read.items, snapshot.items);
      read.items[0]!.metadata.labels!.app = "changed";
      (read.items[0]!.spec!.payload as { value: string }).value = "changed";
      const copied = read.items[1]!.spec!.payload as typeof payload;
      assert.equal(copied.left, copied.right);
      assert.ok(copied.date instanceof Date);
      copied.left.value = "changed";
    }
    assert.deepEqual((await store.list(pods, "default")).items, snapshot.items);
  } finally { await store.close(); await backing.close(); }
});
