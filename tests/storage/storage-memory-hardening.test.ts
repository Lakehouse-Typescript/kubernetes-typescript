import assert from "node:assert/strict";
import test from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { ApiError } from "../../src/api/errors.js";
import { ResourceRegistry } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { EtcdV3ObjectStore } from "../../src/storage/etcd-v3-object-store.js";
import { openStoreListSnapshot } from "../../src/storage/list-snapshot.js";
import { mapInSlices } from "../../src/storage/map-in-slices.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";
import { storedObjectByteSize } from "../../src/storage/object-size.js";
import { storedObjectsEqual, type StoreWatchEvent, type WatchSubscription } from "../../src/storage/object-store.js";
import { ReadCachingObjectStore } from "../../src/storage/read-caching-object-store.js";
import { FakeEtcdGateway } from "../helpers/fake-etcd-gateway.js";

const registry = new ResourceRegistry();
const configMaps = registry.getByPlural("configmaps")!;
const secrets = registry.getByPlural("secrets")!;
const pods = registry.getByPlural("pods")!;

function configMap(name: string, data: Record<string, unknown> = {}, namespace = "default"): KubernetesObject {
  return { apiVersion: "v1", kind: "ConfigMap", metadata: { name, namespace, uid: "uid-" + name }, data };
}

const reason = (expected: string) => (error: unknown) => error instanceof ApiError && error.reason === expected;

async function pending(watch: WatchSubscription): Promise<StoreWatchEvent[]> {
  watch.close();
  const events: StoreWatchEvent[] = [];
  for await (const event of watch.events) events.push(event);
  return events;
}

test("updates that change nothing keep the stored version and stay silent", async () => {
  const store = new MemoryObjectStore();
  try {
    const created = await store.create(configMaps, configMap("settings", { a: "1", b: "2" }));
    const version = created.metadata.resourceVersion!;
    const watch = await store.watch({ resource: configMaps, includeInitialState: false, allowBookmarks: true, bookmarkCompleteRevisions: true });
    // Field order, undefined fields and the submitted resourceVersion are not changes.
    const same = { kind: "ConfigMap", apiVersion: "v1", data: { b: "2", a: "1", c: undefined },
      metadata: { uid: "uid-settings", namespace: "default", name: "settings" } } as unknown as KubernetesObject;
    assert.deepEqual(await store.update(configMaps, same, version), created);
    assert.deepEqual(await store.update(configMaps, created), created);
    assert.deepEqual(await store.transact([{ type: "update", resource: configMaps, object: same, expectedResourceVersion: version }]), [created]);
    assert.equal(await store.currentRevision(), version);
    await assert.rejects(store.update(configMaps, same, "99"), reason("Conflict"));
    await assert.rejects(store.transact([{ type: "update", resource: configMaps, object: same, expectedResourceVersion: "99" }]), reason("Conflict"));
    assert.deepEqual(await pending(watch), []);

    // The returned object belongs to the caller.
    const returned = await store.update(configMaps, same, version);
    (returned.data as Record<string, unknown>).a = "mutated";
    assert.equal((await store.get(configMaps, "default", "settings"))?.data?.a, "1");
  } finally { await store.close(); }
});

test("a transaction commits its changes and checks the versions of its unchanged updates", async () => {
  const store = new MemoryObjectStore();
  try {
    const kept = await store.create(configMaps, configMap("kept", { a: "1" }));
    const changed = await store.create(secrets, { ...configMap("changed"), kind: "Secret" });
    const watches = [configMaps, secrets].map((resource) => store.watch({ resource, includeInitialState: false,
      allowBookmarks: true, bookmarkCompleteRevisions: true }));
    const operations = (keptVersion: string) => [
      { type: "update" as const, resource: configMaps, object: kept, expectedResourceVersion: keptVersion },
      { type: "update" as const, resource: secrets, object: { ...changed, data: { b: "2" } }, expectedResourceVersion: changed.metadata.resourceVersion! },
    ];
    await assert.rejects(store.transact(operations("77")), reason("Conflict"));
    assert.equal((await store.get(secrets, "default", "changed"))?.data?.b, undefined);
    const [first, second] = await store.transact(operations(kept.metadata.resourceVersion!));
    assert.equal(first?.metadata.resourceVersion, kept.metadata.resourceVersion);
    assert.equal(second?.metadata.resourceVersion, "3");
    const [quiet, active] = await Promise.all(watches.map(async (watch) => pending(await watch)));
    assert.deepEqual(quiet, []);
    assert.deepEqual(active?.map((event) => event.type), ["MODIFIED", "BOOKMARK"]);
  } finally { await store.close(); }
});

test("an update is unchanged only when its JSON is the same", () => {
  const base = configMap("one", { list: [1, { a: null }], nested: { x: "1" } });
  assert.equal(storedObjectsEqual(base, structuredClone(base)), true);
  assert.equal(storedObjectsEqual(base, { ...structuredClone(base), apiVersion: "v2" }), false);
  for (const data of [{ list: [1, { a: null }] }, { list: [1, { a: null }, 2], nested: { x: "1" } }, { list: [1, {}], nested: { x: "1" } },
    { list: { 0: 1, 1: { a: null } }, nested: { x: "1" } }, { list: [1, { a: null }], nested: { x: 1 } },
    { list: [1, { a: null }], nested: { x: "1" }, extra: false }]) {
    assert.equal(storedObjectsEqual(base, configMap("one", data)), false, JSON.stringify(data));
    assert.equal(storedObjectsEqual(configMap("one", data), base), false, JSON.stringify(data));
  }
  const dated = (time: number) => configMap("one", { at: new Date(time) });
  assert.equal(storedObjectsEqual(dated(1), dated(2)), false);
  const cyclic = () => { const data: Record<string, unknown> = {}; data.self = data; return configMap("one", data); };
  assert.equal(storedObjectsEqual(cyclic(), cyclic()), false);
});

test("snapshot pages stay exact while the collection keeps changing", async () => {
  const store = new MemoryObjectStore(5_000);
  let seed = 7;
  const random = (limit: number): number => { seed = seed * 1_103_515_245 + 12_345 & 0x7fffffff; return seed % limit; };
  const mutate = async (): Promise<void> => {
    const namespace = "ns-" + random(3), name = "item-" + random(60);
    const current = await store.get(configMaps, namespace, name);
    if (current === undefined) await store.create(configMaps, configMap(name, { value: String(random(1_000)) }, namespace));
    else if (random(3) === 0) await store.delete(configMaps, namespace, name);
    else await store.update(configMaps, { ...current, data: { value: String(random(1_000)) } });
  };
  try {
    for (let index = 0; index < 300; index++) await mutate();
    const snapshots = await Promise.all([undefined, "ns-1"].map(async (namespace) => ({ namespace, list: await store.list(configMaps, namespace) })));
    for (let round = 0; round < 12; round++) {
      for (const { namespace, list } of snapshots) {
        const items: KubernetesObject[] = [];
        let after: { namespace: string; name: string } | undefined;
        for (;;) {
          const page = await store.listPage(configMaps, namespace, { revision: list.revision, limit: 7, after });
          assert.equal(page.revision, list.revision);
          assert.equal(page.totalCount, list.items.length - items.length);
          items.push(...page.items);
          if (!page.more) break;
          const last = page.items.at(-1)!;
          after = { namespace: last.metadata.namespace!, name: last.metadata.name! };
          for (let index = 0; index < 3; index++) await mutate();
        }
        assert.deepEqual(items, list.items);
        assert.deepEqual((await store.listAtRevision(configMaps, namespace, list.revision)).items, list.items);
        const { pages } = await openStoreListSnapshot(store, configMaps, namespace, { revision: list.revision, limit: 11 });
        const streamed: KubernetesObject[] = [];
        for await (const page of pages) streamed.push(...page);
        assert.deepEqual(streamed, list.items);
      }
    }
  } finally { await store.close(); }
});

test("paging releases old versions once their snapshot is compacted", async () => {
  const store = new MemoryObjectStore(20);
  try {
    for (let index = 0; index < 5; index++) await store.create(configMaps, configMap("item-" + index));
    const revision = await store.currentRevision();
    const rewinds = (store as unknown as { rewinds: Map<string, unknown> }).rewinds;
    await store.create(configMaps, configMap("later"));
    assert.equal((await store.listPage(configMaps, undefined, { revision, limit: 2 })).totalCount, 5);
    assert.equal(rewinds.size, 1);
    for (let index = 0; index < 30; index++) await store.create(configMaps, configMap("more-" + index));
    assert.equal(rewinds.size, 0);
    await assert.rejects(store.listPage(configMaps, undefined, { revision, limit: 2 }), reason("Gone"));
  } finally { await store.close(); }
});

test("large copies return to the event loop and stop when the request is canceled", async () => {
  let turns = 0;
  const timer = setInterval(() => { turns++; }, 1);
  const busy = (value: number): number => { const end = performance.now() + 0.25; while (performance.now() < end); return value * 2; };
  const values = Array.from({ length: 512 }, (_, index) => index);
  try {
    assert.deepEqual(await mapInSlices(values, busy), values.map((value) => value * 2));
    assert.ok(turns >= 2, `the event loop ran ${turns} times`);
    const controller = new AbortController();
    const copying = mapInSlices(values, busy, controller.signal);
    controller.abort(new Error("canceled"));
    await assert.rejects(copying, /canceled/);
  } finally { clearInterval(timer); }
});

test("shared watch events reuse one object while other watches receive their own copies", async () => {
  const store = new MemoryObjectStore();
  try {
    const watch = (sharedEvents: boolean) => store.watch({ resource: pods, includeInitialState: false, sharedEvents });
    const watches = await Promise.all([true, true, false, false].map(watch));
    await store.create(pods, { ...configMap("pod"), kind: "Pod", spec: { containers: [] } });
    const objects = (await Promise.all(watches.map(pending))).map(([event]) => event?.type === "ADDED" ? event.object : assert.fail());
    assert.equal(objects[0], objects[1]);
    assert.notEqual(objects[2], objects[3]);
    assert.notEqual(objects[2], objects[0]);
    assert.deepEqual(objects[2], objects[0]);
    objects[2]!.metadata.name = "mutated";
    assert.equal((await store.get(pods, "default", "pod"))?.metadata.name, "pod");
    await delay(0);
  } finally { await store.close(); }
});

test("pages keep the measured size of their objects", async (context) => {
  const gateway = new FakeEtcdGateway();
  const memory = new MemoryObjectStore();
  const etcd = new EtcdV3ObjectStore({ endpoints: [await gateway.listen()], compactionIntervalMs: 0 });
  const cached = new ReadCachingObjectStore(etcd);
  const pod = (index: number): KubernetesObject => ({ ...configMap("pod-" + index), kind: "Pod", spec: { nodeName: "node", containers: [] } });
  try {
    for (const store of [memory, etcd]) for (let index = 0; index < 20; index++) await store.create(pods, pod(index));
    const revision = await memory.currentRevision();
    await memory.create(pods, pod(20));
    await cached.list(pods);
    // Measure each stored version once.
    const pages = [
      () => memory.listPage(pods, undefined, { limit: 10 }),
      () => memory.listPage(pods, undefined, { limit: 10, revision }),
      () => memory.listPage(pods, undefined, { limit: 10, podNodeName: "node" }),
      () => etcd.listPage(pods, undefined, { limit: 10 }),
      () => etcd.listPage(pods, undefined, { limit: 10, podNodeName: "node" }),
      () => cached.listPage(pods, undefined, { limit: 10, podNodeName: "node" }),
    ];
    for (const page of pages) await page();
    const stringify = JSON.stringify;
    let measured = 0;
    context.mock.method(JSON, "stringify", (value: unknown, ...rest: []) => {
      if ((value as { kind?: string } | undefined)?.kind === "Pod") measured++;
      return stringify(value, ...rest);
    });
    for (const [index, page] of pages.entries()) {
      const { items } = await page();
      assert.equal(items.length, 10);
      const sizes = items.map(storedObjectByteSize);
      assert.equal(measured, 0, `page ${index} was serialized to measure it`);
      // etcd adds the resourceVersion after it measures the stored value.
      for (const [item, object] of items.entries()) {
        const difference = Buffer.byteLength(stringify(object)) - sizes[item]!;
        assert.ok(difference >= 0 && difference < 40, `size of page ${index} differs by ${difference} bytes`);
      }
    }
  } finally { await cached.close(); await etcd.close(); await memory.close(); await gateway.close(); }
});
