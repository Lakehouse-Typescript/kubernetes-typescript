import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../src/api/resources.js";
import { cloneStoredObject } from "../../src/storage/clone-stored-object.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";
import { clonePlainObject } from "../../src/util/clone.js";

test("mutable copies preserve graphs and follow changes between calls", () => {
  assert.equal(cloneStoredObject(null), null);
  assert.equal(cloneStoredObject(42), 42);
  assert.equal(cloneStoredObject("stored"), "stored");
  const source: { first: { value: number }; second: { value: number }; self?: unknown } = {
    first: { value: 1 }, second: { value: 2 },
  };
  const first = clonePlainObject(source);
  source.second = source.first;
  source.self = source;
  const second = clonePlainObject(source);
  assert.notEqual(first.first, first.second);
  assert.equal(second.first, second.second);
  assert.equal(second.self, second);
  second.first.value = 3;
  assert.equal(source.first.value, 1);
  for (const value of [new Date(), new Map([["key", 1]]), new Set([1]), new Uint8Array([1, 2]), /abc/g]) {
    assert.deepEqual(clonePlainObject({ value }), structuredClone({ value }));
  }
  const proxy = new Proxy({}, {});
  assert.throws(() => clonePlainObject({ proxy }), { name: "DataCloneError" });
  assert.throws(() => clonePlainObject({ fn: () => undefined }), { name: "DataCloneError" });
});

test("copies use native behavior for accessors and changing properties", () => {
  let reads = 0;
  const source = {
    get first() {
      reads++;
      Reflect.deleteProperty(this, "second");
      return new Date(0);
    },
    second: 1,
  };
  const copy = clonePlainObject(source);
  assert.equal(reads, 1);
  assert.deepEqual(copy, { first: new Date(0) });
  assert.equal(Object.hasOwn(copy, "second"), false);
});

test("stored clones preserve graphs, sparse arrays, and special values", () => {
  const shared = { value: "original" };
  const sparse = Object.assign(new Array<typeof shared>(2), { extra: shared });
  sparse[1] = shared;
  const source = { shared, other: shared, sparse, specialKey: JSON.parse('{"__proto__":{"value":1}}') as unknown };
  const graph: typeof source & { self?: unknown } = source;
  graph.self = graph;
  const stored = structuredClone(graph);
  const copy = cloneStoredObject(stored);
  assert.deepEqual(copy, stored);
  assert.notEqual(copy, stored);
  assert.equal(copy.self, copy);
  assert.equal(copy.shared, copy.other);
  assert.equal(copy.sparse[1], copy.shared);
  assert.equal(copy.sparse.extra, copy.shared);
  assert.equal(0 in copy.sparse, false);
  const repeated = cloneStoredObject(stored);
  assert.equal(repeated.self, repeated);
  assert.equal(repeated.sparse.extra, repeated.shared);
  assert.equal(0 in repeated.sparse, false);
  copy.shared.value = "changed";
  assert.equal(stored.shared.value, "original");
  for (const special of [new Date(), new Map([["key", shared]]), new Set([shared]), new Uint8Array([1, 2]), /abc/g]) {
    const value = structuredClone({ special });
    assert.deepEqual(cloneStoredObject(value), structuredClone(value));
  }
});

test("repeated tree copies preserve values and own properties", () => {
  const source = structuredClone({
    values: [undefined, null, NaN, -0, Infinity, 42n, { nested: ["value"] }],
    specialKey: JSON.parse('{"__proto__":{"value":1}}') as Record<string, unknown>,
  });
  cloneStoredObject(source);
  const copy = cloneStoredObject(source);
  assert.deepEqual(copy, structuredClone(source));
  assert.equal(Object.hasOwn(copy.specialKey, "__proto__"), true);
  assert.equal(Object.getPrototypeOf(copy.specialKey), Object.prototype);
  (copy.values[6] as { nested: string[] }).nested[0] = "changed";
  assert.deepEqual(source.values[6], { nested: ["value"] });
});

test("repeated copies preserve sparse arrays with extra properties", () => {
  const sparse = Object.assign(new Array<string>(2), { extra: "value" });
  sparse[1] = "item";
  const source = structuredClone({ sparse });
  cloneStoredObject(source);
  const copy = cloneStoredObject(source);
  assert.deepEqual(copy, source);
  assert.equal(0 in copy.sparse, false);
  assert.equal(copy.sparse.extra, "value");
});

test("deepened cached trees use the structured-clone fallback after recursion fails", () => {
  const source: Record<string, unknown> = {};
  cloneStoredObject(source);
  let current = source;
  for (let index = 0; index < 20_000; index++) {
    const child: Record<string, unknown> = {};
    current.child = child;
    current = child;
  }

  const nativeClone = globalThis.structuredClone;
  let fallbackCalls = 0;
  globalThis.structuredClone = <T>(_value: T): T => {
    fallbackCalls++;
    return { fallback: true } as T;
  };
  try {
    assert.deepEqual(cloneStoredObject(source), { fallback: true });
    assert.equal(fallbackCalls, 1);
  } finally {
    globalThis.structuredClone = nativeClone;
  }
});

test("cached tree copies propagate non-recursion failures from newly attached values", () => {
  const source = structuredClone({ child: {} });
  cloneStoredObject(source);
  const failure = new Error("nested value could not be inspected");
  source.child = new Proxy({}, {
    ownKeys() { throw failure; },
  });

  assert.throws(() => cloneStoredObject(source), (error: unknown) => error === failure);
});

test("memory store reads and watch events keep stored versions independent", async () => {
  const resource = new ResourceRegistry().getByPlural("configmaps")!;
  const store = new MemoryObjectStore();
  const watch = await store.watch({ resource, includeInitialState: false });
  try {
    const created = await store.create(resource, { apiVersion: "v1", kind: "ConfigMap",
      metadata: { name: "example", namespace: "default", labels: { app: "original" } }, data: { value: "original" } });
    created.metadata.labels!.app = "changed";
    const event = await watch.events[Symbol.asyncIterator]().next();
    assert.ok(event.value && event.value.type !== "BOOKMARK");
    assert.equal(event.value.object.metadata.labels?.app, "original");
    event.value.object.metadata.labels!.app = "changed again";
    const page = await store.openListSnapshot(resource, "default", { limit: 1 });
    for await (const items of page.pages) items[0]!.metadata.labels!.app = "changed in page";
    assert.equal((await store.get(resource, "default", "example"))?.metadata.labels?.app, "original");
  } finally { watch.close(); await store.close(); }
});
