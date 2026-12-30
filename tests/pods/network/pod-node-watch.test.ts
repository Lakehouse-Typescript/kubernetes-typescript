import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";
import { EtcdV3ObjectStore } from "../../../src/storage/etcd-v3-object-store.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";
import type { ObjectStore, StoreChange } from "../../../src/storage/object-store.js";
import { ReadCachingObjectStore } from "../../../src/storage/read-caching-object-store.js";
import { FakeEtcdGateway } from "../../helpers/fake-etcd-gateway.js";

const registry = new ResourceRegistry();
const pods = registry.getByPlural("pods")!;
const configMaps = registry.getByPlural("configmaps")!;

function pod(name: string, nodeName: string, namespace = "default"): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { name, namespace, labels: { app: "keep" } }, spec: { nodeName } };
}

async function nextChange(iterator: AsyncIterator<unknown>): Promise<StoreChange> {
  const result = await iterator.next();
  assert.equal(result.done, false);
  const event = result.value as StoreChange;
  assert.notEqual(event.type as string, "BOOKMARK");
  return event;
}

for (const backend of ["memory", "cached", "etcd"] as const) {
  test(`${backend} Pod node watches retain transitions and update the snapshot index`, { timeout: 20_000 }, async () => {
    const gateway = backend === "etcd" ? new FakeEtcdGateway() : undefined;
    const backing: ObjectStore = gateway === undefined ? new MemoryObjectStore() :
      new EtcdV3ObjectStore({ endpoints: [await gateway.listen()], compactionIntervalMs: 0 });
    const store: ObjectStore = backend === "cached" ? new ReadCachingObjectStore(backing, true) : backing;
    try {
      const a = await store.create(pods, pod("a", "node-a"));
      const b = await store.create(pods, pod("b", "node-b"));
      await store.create(pods, pod("unassigned", ""));
      await store.create(pods, pod("other", "node-a", "other"));
      if (backend === "cached") await store.list(pods);
      if (backing instanceof EtcdV3ObjectStore) {
        const listPage = backing.listPage.bind(backing);
        backing.listPage = (resource, namespace, options) => listPage(resource, namespace, { ...options, limit: 2 });
      }
      await assert.rejects(store.watch({ resource: configMaps, includeInitialState: true, podNodeName: "node-a" }),
        (error: unknown) => error instanceof ApiError && error.reason === "BadRequest");
      const watch = await store.watch({ resource: pods, namespace: "default", includeInitialState: true, podNodeName: "node-a" });
      const unassigned = await store.watch({ resource: pods, namespace: "default", includeInitialState: true,
        podNodeName: "", metadataFields: ["name"] });
      try {
        assert.deepEqual(watch.initial.map((change) => change.object.metadata.name), ["a"]);
        assert.deepEqual(unassigned.initial.map((change) => change.object.metadata.name), ["unassigned"]);
        assert.equal(unassigned.initial[0]?.object.spec, undefined);
        assert.equal(watch.resourceVersion, await store.currentRevision());
        if (gateway !== undefined) await gateway.waitForWatchCount(1);
        const unrelated = await store.create(pods, pod("unrelated", "node-c"));
        const movedIn = await store.update(pods, { ...b, spec: { nodeName: "node-a" } }, b.metadata.resourceVersion);
        const movedOut = await store.update(pods, { ...a, spec: { nodeName: "node-b" } }, a.metadata.resourceVersion);
        await store.delete(pods, "default", "unrelated", unrelated.metadata.resourceVersion);
        await store.delete(pods, "default", "b", movedIn.metadata.resourceVersion);
        const iterator = watch.events[Symbol.asyncIterator]();
        const changes = [await nextChange(iterator), await nextChange(iterator), await nextChange(iterator)];
        assert.deepEqual(changes.map((change) => [change.type, change.object.metadata.name]),
          [["MODIFIED", "b"], ["MODIFIED", "a"], ["DELETED", "b"]]);
        assert.equal(changes[0]?.previous?.spec?.nodeName, "node-b");
        assert.equal(changes[1]?.previous?.spec?.nodeName, "node-a");
        const current = await store.watch({ resource: pods, includeInitialState: true, podNodeName: "node-a" });
        const newNode = await store.watch({ resource: pods, namespace: "default", includeInitialState: true, podNodeName: "node-b" });
        try {
          assert.deepEqual(current.initial.map((change) => change.object.metadata.name), ["other"]);
          assert.deepEqual(newNode.initial.map((change) => change.object.metadata.name), ["a"]);
          assert.equal(newNode.initial[0]?.object.metadata.resourceVersion, movedOut.metadata.resourceVersion);
        } finally { current.close(); newNode.close(); }
      } finally { watch.close(); unassigned.close(); }
    } finally { await store.close?.(); await gateway?.close(); }
  });

  test(`${backend} Pod node lists preserve pages and historical revisions`, { timeout: 30_000 }, async () => {
    const gateway = backend === "etcd" ? new FakeEtcdGateway() : undefined;
    const backing: ObjectStore = gateway === undefined ? new MemoryObjectStore() :
      new EtcdV3ObjectStore({ endpoints: [await gateway.listen()], compactionIntervalMs: 0 });
    const store: ObjectStore = backend === "cached" ? new ReadCachingObjectStore(backing, true) : backing;
    try {
      const a = await store.create(pods, pod("a", "node-a"));
      const b = await store.create(pods, pod("b", "node-b"));
      const c = await store.create(pods, pod("c", "node-a"));
      await store.create(pods, pod("d", "node-a", "other"));
      await store.create(pods, pod("unassigned", ""));
      if (backing instanceof EtcdV3ObjectStore) {
        const listPage = backing.listPage.bind(backing);
        backing.listPage = (resource, namespace, options) => listPage(resource, namespace,
          options.podNodeName === undefined ? { ...options, limit: 2 } : options);
      }
      const selector = { podNodeName: "node-a" };
      const snapshot = await store.list(pods, undefined, undefined, selector);
      assert.deepEqual(snapshot.items.map((item) => item.metadata.name), ["a", "c", "d"]);
      const projected = await store.list(pods, "default", { metadataFields: ["name"] }, selector);
      assert.deepEqual(projected.items.map((item) => item.metadata.name), ["a", "c"]);
      assert.equal(projected.items[0]?.spec, undefined);
      const first = await store.listPage(pods, undefined, { ...selector, limit: 1 });
      assert.deepEqual(first.items.map((item) => item.metadata.name), ["a"]);
      assert.equal(first.more, true);
      assert.equal(first.revision, snapshot.revision);

      await store.update(pods, { ...a, spec: { nodeName: "node-b" } }, a.metadata.resourceVersion);
      await store.update(pods, { ...b, spec: { nodeName: "node-a" } }, b.metadata.resourceVersion);
      await store.delete(pods, "default", "c", c.metadata.resourceVersion);
      await store.create(pods, pod("e", "node-a"));
      const second = await store.listPage(pods, undefined, { ...selector, revision: first.revision,
        after: { namespace: "default", name: "a" }, limit: 1 });
      const third = await store.listPage(pods, undefined, { ...selector, revision: first.revision,
        after: { namespace: "default", name: "c" }, limit: 1 });
      assert.deepEqual(second.items.map((item) => item.metadata.name), ["c"]);
      assert.equal(second.more, true);
      assert.deepEqual(third.items.map((item) => item.metadata.name), ["d"]);
      assert.equal(third.more, false);
      assert.deepEqual((await store.listAtRevision(pods, undefined, snapshot.revision, selector)).items, snapshot.items);
      assert.deepEqual((await store.list(pods, undefined, undefined, selector)).items.map((item) => item.metadata.name), ["b", "e", "d"]);
      assert.deepEqual((await store.list(pods, "default", undefined, { podNodeName: "" })).items.map((item) => item.metadata.name), ["unassigned"]);
      await assert.rejects(store.listPage(configMaps, "default", { ...selector, limit: 1 }),
        (error: unknown) => error instanceof ApiError && error.reason === "BadRequest");
    } finally { await store.close?.(); await gateway?.close(); }
  });
}

test("memory Pod watch routing handles unchanged nodes, moves, replay and transactions", async () => {
  const store = new MemoryObjectStore();
  const a = await store.create(pods, pod("a", "node-a"));
  const b = await store.create(pods, pod("b", "node-b"));
  const unassigned = await store.create(pods, pod("unassigned", ""));
  const revision = await store.currentRevision();
  const watches = await Promise.all([undefined, "node-a", "node-b", ""].map((podNodeName) =>
    store.watch({ resource: pods, namespace: "default", includeInitialState: true, podNodeName })));
  try {
    const updated = await store.update(pods, { ...a, status: { phase: "Running" } }, a.metadata.resourceVersion);
    const moved = await store.update(pods, { ...updated, spec: { nodeName: "node-b" } }, updated.metadata.resourceVersion);
    await store.transact([
      { type: "update", resource: pods, object: { ...unassigned, spec: { nodeName: "node-a" } },
        expectedResourceVersion: unassigned.metadata.resourceVersion! },
      { type: "create", resource: pods, object: pod("new", "node-a") },
      { type: "delete", resource: pods, object: b, expectedResourceVersion: b.metadata.resourceVersion! },
    ]);
    const names = async (index: number, count: number): Promise<string[]> => {
      const iterator = watches[index]!.events[Symbol.asyncIterator]();
      const result: string[] = [];
      for (let i = 0; i < count; i++) result.push((await nextChange(iterator)).object.metadata.name!);
      return result;
    };
    assert.deepEqual(await names(0, 5), ["a", "a", "unassigned", "new", "b"]);
    assert.deepEqual(await names(1, 4), ["a", "a", "unassigned", "new"]);
    assert.deepEqual(await names(2, 2), ["a", "b"]);
    assert.deepEqual(await names(3, 1), ["unassigned"]);
    const replay = await store.watch({ resource: pods, namespace: "default", includeInitialState: false,
      resourceVersion: revision, podNodeName: "node-b" });
    const snapshot = await store.watch({ resource: pods, namespace: "default", includeInitialState: true, podNodeName: "node-a" });
    try {
      const iterator = replay.events[Symbol.asyncIterator]();
      assert.deepEqual([(await nextChange(iterator)).object.metadata.name, (await nextChange(iterator)).object.metadata.name], ["a", "b"]);
      assert.deepEqual(snapshot.initial.map((change) => change.object.metadata.name), ["new", "unassigned"]);
      assert.equal((await store.get(pods, "default", "a"))?.metadata.resourceVersion, moved.metadata.resourceVersion);
    } finally { replay.close(); snapshot.close(); }
  } finally { for (const watch of watches) watch.close(); await store.close(); }
});

test("cached Pod node indexes follow local and external changes", { timeout: 20_000 }, async () => {
  const backing = new MemoryObjectStore();
  const store = new ReadCachingObjectStore(backing, true);
  const names = async (node: string, namespace?: string): Promise<string[]> =>
    (await store.list(pods, namespace, { metadataFields: ["name"] }, { podNodeName: node })).items.map((item) => item.metadata.name!);
  try {
    const a = await backing.create(pods, pod("a", "node-a"));
    const b = await backing.create(pods, pod("b", "node-b"));
    await backing.create(pods, pod("c", "node-a", "other"));
    assert.deepEqual(await names("node-a"), ["a", "c"]);
    assert.deepEqual(await names("node-a", "default"), ["a"]);
    assert.deepEqual(await names("node-b"), ["b"]);

    const moved = await store.update(pods, { ...a, spec: { nodeName: "node-b" } }, a.metadata.resourceVersion);
    assert.deepEqual(await names("node-a"), ["c"]);
    assert.deepEqual(await names("node-b"), ["a", "b"]);
    await store.delete(pods, "default", "b", b.metadata.resourceVersion);
    await store.create(pods, pod("d", "node-b"));
    assert.deepEqual(await names("node-b"), ["a", "d"]);

    const watch = await store.watch({ resource: pods, includeInitialState: false });
    try {
      await backing.update(pods, { ...moved, spec: { nodeName: "" } }, moved.metadata.resourceVersion);
      const event = await nextChange(watch.events[Symbol.asyncIterator]());
      assert.equal(event.object.metadata.name, "a");
      assert.deepEqual(await names("node-b"), ["d"]);
      assert.deepEqual(await names(""), ["a"]);
      const result = await store.list(pods, undefined, undefined, { podNodeName: "" });
      result.items[0]!.spec!.nodeName = "changed";
      assert.deepEqual(await names(""), ["a"]);
    } finally { watch.close(); }
  } finally { await store.close(); }
});

test("API Pod watches apply node and label selectors across transitions", { timeout: 20_000 }, async () => {
  const store = new MemoryObjectStore();
  const a = await store.create(pods, pod("a", "node-a"));
  const b = await store.create(pods, pod("b", "node-b"));
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store,
    bearerToken: "admin-token", shutdownGracePeriodMs: 0 });
  const controller = new AbortController();
  try {
    await server.listen();
    const address = server.address;
    assert.ok(address);
    const response = await fetch(`http://127.0.0.1:${address.port}/api/v1/namespaces/default/pods` +
      "?watch=true&sendInitialEvents=true&resourceVersionMatch=NotOlderThan&allowWatchBookmarks=true" +
      "&fieldSelector=spec.host%3Dnode-a&labelSelector=app%3Dkeep", {
      headers: { authorization: "Bearer admin-token" }, signal: controller.signal,
    });
    assert.equal(response.status, 200);
    const reader = response.body?.getReader();
    assert.ok(reader);
    const decoder = new TextDecoder();
    let pending = "";
    const next = async (): Promise<{ type: string; object: KubernetesObject }> => {
      while (!pending.includes("\n")) {
        const result = await reader.read();
        assert.equal(result.done, false);
        pending += decoder.decode(result.value, { stream: true });
      }
      const end = pending.indexOf("\n");
      const event = JSON.parse(pending.slice(0, end)) as { type: string; object: KubernetesObject };
      pending = pending.slice(end + 1);
      return event;
    };
    const initial = await next();
    assert.deepEqual([initial.type, initial.object.metadata.name], ["ADDED", "a"]);
    assert.equal((await next()).type, "BOOKMARK");
    await store.update(pods, { ...b, spec: { nodeName: "node-a" } }, b.metadata.resourceVersion);
    await store.update(pods, { ...a, spec: { nodeName: "node-b" } }, a.metadata.resourceVersion);
    const added = await next();
    const deleted = await next();
    assert.deepEqual([added.type, added.object.metadata.name], ["ADDED", "b"]);
    assert.deepEqual([deleted.type, deleted.object.metadata.name, deleted.object.spec?.nodeName], ["DELETED", "a", "node-a"]);
  } finally { controller.abort(); await server.close(); await store.close(); }
});

test("API Pod node lists keep filtered continuation snapshots stable", { timeout: 20_000 }, async () => {
  const store = new MemoryObjectStore();
  await store.create(pods, pod("a", "node-a"));
  await store.create(pods, pod("b", "node-b"));
  const c = await store.create(pods, pod("c", "node-a"));
  await store.create(pods, pod("d", "node-a"));
  const ignored = pod("ignored", "node-a");
  ignored.metadata.labels = { app: "drop" };
  await store.create(pods, ignored);
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store,
    bearerToken: "admin-token", shutdownGracePeriodMs: 0 });
  try {
    await server.listen();
    assert.ok(server.address);
    const base = `http://127.0.0.1:${server.address.port}/api/v1/pods`;
    const list = async (token = "", limit = "1"): Promise<{ items: KubernetesObject[]; metadata: { continue: string; resourceVersion: string } }> => {
      const query = new URLSearchParams({ fieldSelector: "spec.host=node-a", labelSelector: "app=keep" });
      if (limit !== "") query.set("limit", limit);
      if (token !== "") query.set("continue", token);
      const response = await fetch(`${base}?${query}`, { headers: { authorization: "Bearer admin-token" } });
      assert.equal(response.status, 200);
      return await response.json() as { items: KubernetesObject[]; metadata: { continue: string; resourceVersion: string } };
    };
    const first = await list();
    assert.deepEqual(first.items.map((item) => item.metadata.name), ["a"]);
    assert.ok(first.metadata.continue);
    await store.update(pods, { ...c, spec: { nodeName: "node-b" } }, c.metadata.resourceVersion);
    await store.create(pods, pod("e", "node-a"));
    const second = await list(first.metadata.continue);
    const third = await list(second.metadata.continue);
    assert.deepEqual(second.items.map((item) => item.metadata.name), ["c"]);
    assert.deepEqual(third.items.map((item) => item.metadata.name), ["d"]);
    assert.equal(third.metadata.continue, "");
    assert.equal(second.metadata.resourceVersion, first.metadata.resourceVersion);
    assert.deepEqual((await list("", "")).items.map((item) => item.metadata.name), ["a", "d", "e"]);
  } finally { await server.close(); await store.close(); }
});

const etcdEndpoint = process.env.KUBERNETES_TEST_ETCD_ENDPOINT;
test("real etcd Pod node pages and watch replay retain the selected revision", {
  skip: etcdEndpoint === undefined, timeout: 30_000,
}, async () => {
  const store = new EtcdV3ObjectStore({ endpoints: [etcdEndpoint!], prefix: `/pod-node-test/${randomUUID()}`, compactionIntervalMs: 0 });
  try {
    const a = await store.create(pods, pod("a", "node-a"));
    await store.create(pods, pod("b", "node-b"));
    await store.create(pods, pod("c", "node-a"));
    const first = await store.listPage(pods, "default", { podNodeName: "node-a", limit: 1 });
    assert.deepEqual(first.items.map((item) => item.metadata.name), ["a"]);
    await store.update(pods, { ...a, spec: { nodeName: "node-b" } }, a.metadata.resourceVersion);
    await store.delete(pods, "default", "c");
    await store.create(pods, pod("d", "node-a"));
    const second = await store.listPage(pods, "default", { podNodeName: "node-a", limit: 1,
      revision: first.revision, after: { namespace: "default", name: "a" } });
    assert.deepEqual(second.items.map((item) => item.metadata.name), ["c"]);
    assert.equal(second.more, false);
    const watch = await store.watch({ resource: pods, namespace: "default", resourceVersion: first.revision,
      includeInitialState: false, podNodeName: "node-a" });
    try {
      const iterator = watch.events[Symbol.asyncIterator]();
      const events = [await nextChange(iterator), await nextChange(iterator), await nextChange(iterator)];
      assert.deepEqual(events.map((event) => [event.type, event.object.metadata.name]),
        [["MODIFIED", "a"], ["DELETED", "c"], ["ADDED", "d"]]);
      assert.equal(events[0]?.previous?.spec?.nodeName, "node-a");
    } finally { watch.close(); }
  } finally {
    for (const item of (await store.list(pods)).items) await store.delete(pods, item.metadata.namespace, item.metadata.name!);
    await store.close();
  }
});
