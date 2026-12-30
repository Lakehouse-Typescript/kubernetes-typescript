import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { EtcdV3ObjectStore } from "../../../src/storage/etcd-v3-object-store.js";
import { FakeEtcdGateway } from "../../helpers/fake-etcd-gateway.js";

const pods = new ResourceRegistry().getByPlural("pods")!;

function pod(name: string, nodeName: string): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "default", labels: { app: "sample" } },
    spec: { nodeName, containers: [{ name: "main", image: "sample" }] }, status: { phase: "Running" } };
}

test("concurrent node snapshots share a revision and keep returned objects independent", { timeout: 20_000 }, async () => {
  const gateway = new FakeEtcdGateway();
  const store = new EtcdV3ObjectStore({ endpoints: [await gateway.listen()], compactionIntervalMs: 0 });
  const watches: Array<Awaited<ReturnType<typeof store.watch>>> = [];
  try {
    const a = await store.create(pods, pod("a", "node-a"));
    await store.create(pods, pod("b", "node-b"));
    await store.create(pods, pod("c", "node-a"));
    const revision = await store.currentRevision();
    const listPage = store.listPage.bind(store);
    let pages = 0;
    let wrote = false;
    store.listPage = async (resource, namespace, options) => {
      const page = await listPage(resource, namespace, { ...options, limit: 2 });
      if (++pages === 1 && !wrote) {
        wrote = true;
        await store.update(pods, { ...a, spec: { nodeName: "node-b" } }, a.metadata.resourceVersion);
      }
      return page;
    };
    watches.push(...await Promise.all([
      store.watch({ resource: pods, namespace: "default", includeInitialState: true, podNodeName: "node-a" }),
      store.watch({ resource: pods, namespace: "default", includeInitialState: true, podNodeName: "node-a" }),
      store.watch({ resource: pods, namespace: "default", includeInitialState: true, podNodeName: "node-a", metadataFields: ["name"] }),
      store.watch({ resource: pods, namespace: "default", includeInitialState: true, podNodeName: "node-b" }),
    ]));
    assert.equal(pages, 2);
    assert.deepEqual(watches.map((watch) => watch.resourceVersion), Array(4).fill(revision));
    assert.deepEqual(watches.map((watch) => watch.initial.map((change) => change.object.metadata.name)),
      [["a", "c"], ["a", "c"], ["a", "c"], ["b"]]);
    watches[0]!.initial[0]!.object.metadata.labels!.app = "changed";
    assert.equal(watches[1]!.initial[0]!.object.metadata.labels?.app, "sample");
    assert.deepEqual(watches[2]!.initial[0]!.object.metadata, { name: "a" });
    assert.equal(watches[2]!.initial[0]!.object.spec, undefined);
  } finally {
    for (const watch of watches) watch.close();
    await store.close();
    await gateway.close();
  }
});

test("a failed node snapshot rejects its batch and allows a later snapshot", { timeout: 20_000 }, async () => {
  const gateway = new FakeEtcdGateway();
  const store = new EtcdV3ObjectStore({ endpoints: [await gateway.listen()], compactionIntervalMs: 0 });
  try {
    gateway.failNext("/v3/kv/range", 503, { message: "unavailable" });
    const results = await Promise.allSettled(["node-a", "node-b"].map((podNodeName) =>
      store.watch({ resource: pods, includeInitialState: true, podNodeName })));
    assert.equal(results.every((result) => result.status === "rejected"), true);
    const watch = await store.watch({ resource: pods, includeInitialState: true, podNodeName: "node-a" });
    watch.close();
  } finally { await store.close(); await gateway.close(); }
});

test("node lists and watches share a snapshot while preserving projections and history", { timeout: 20_000 }, async () => {
  const gateway = new FakeEtcdGateway();
  const store = new EtcdV3ObjectStore({ endpoints: [await gateway.listen()], compactionIntervalMs: 0 });
  const cancel = new AbortController();
  let watch: Awaited<ReturnType<typeof store.watch>> | undefined;
  try {
    const a = await store.create(pods, pod("a", "node-a"));
    await store.create(pods, pod("b", "node-b"));
    await store.create(pods, pod("c", "node-a"));
    const revision = await store.currentRevision();
    const listPage = store.listPage.bind(store);
    let pages = 0;
    let wrote = false;
    store.listPage = async (resource, namespace, options) => {
      const page = await listPage(resource, namespace, { ...options, limit: 2 });
      if (++pages === 1 && !wrote) {
        cancel.abort();
        wrote = true;
        await store.update(pods, { ...a, spec: { nodeName: "node-b" } }, a.metadata.resourceVersion);
      }
      return page;
    };
    const [full, projected, initial] = await Promise.all([
      store.list(pods, "default", undefined, { podNodeName: "node-a" }),
      store.list(pods, "default", { metadataFields: ["name"], statusFields: ["phase"] }, { podNodeName: "node-b" }),
      store.watch({ resource: pods, namespace: "default", includeInitialState: true, podNodeName: "node-a" }),
      assert.rejects(store.list(pods, "default", undefined, { podNodeName: "node-a", signal: cancel.signal }), { name: "AbortError" }),
    ]);
    watch = initial;
    assert.equal(pages, 2);
    assert.deepEqual([full.revision, projected.revision, initial.resourceVersion], [revision, revision, revision]);
    assert.deepEqual(full.items.map((item) => item.metadata.name), ["a", "c"]);
    assert.deepEqual(projected.items[0]?.metadata, { name: "b" });
    assert.deepEqual(projected.items[0]?.status, { phase: "Running" });
    assert.equal(projected.items[0]?.spec, undefined);
    full.items[0]!.metadata.labels!.app = "changed";
    assert.equal(initial.initial[0]?.object.metadata.labels?.app, "sample");

    pages = 0;
    const historical = await Promise.all(["node-a", "node-b"].map((podNodeName) =>
      store.listAtRevision(pods, "default", revision, { podNodeName })));
    assert.equal(pages, 2);
    assert.deepEqual(historical.map((list) => list.items.map((item) => item.metadata.name)), [["a", "c"], ["b"]]);
  } finally { watch?.close(); await store.close(); await gateway.close(); }
});

test("concurrent first pages share a scan and keep independent limits and cursors", { timeout: 20_000 }, async () => {
  const gateway = new FakeEtcdGateway();
  const store = new EtcdV3ObjectStore({ endpoints: [await gateway.listen()], compactionIntervalMs: 0 });
  try {
    for (const [index, name] of [..."abcdefghij"].entries()) await store.create(pods, pod(name, index % 2 ? "node-b" : "node-a"));
    const listPage = store.listPage.bind(store);
    let pages = 0;
    store.listPage = (resource, namespace, options) => {
      if (options.podNodeName === undefined) {
        pages++;
        return listPage(resource, namespace, { ...options, limit: 2 });
      }
      return listPage(resource, namespace, options);
    };
    const [a, b] = await Promise.all([
      store.listPage(pods, "default", { podNodeName: "node-a", limit: 1 }),
      store.listPage(pods, "default", { podNodeName: "node-b", limit: 1 }),
    ]);
    assert.equal(pages, 2);
    assert.equal(a.revision, b.revision);
    assert.deepEqual([a.items[0]?.metadata.name, b.items[0]?.metadata.name], ["a", "b"]);
    assert.equal(a.more, true);
    assert.equal(b.more, true);
    const next = await store.listPage(pods, "default", { podNodeName: "node-a", limit: 2, revision: a.revision,
      after: { namespace: "default", name: "a" } });
    assert.deepEqual(next.items.map((item) => item.metadata.name), ["c", "e"]);
    assert.equal(next.more, true);

    const [larger, missing, full] = await Promise.all([
      store.listPage(pods, "default", { podNodeName: "node-b", limit: 3, revision: a.revision }),
      store.listPage(pods, "default", { podNodeName: "missing", limit: 1, revision: a.revision }),
      store.list(pods, "default", undefined, { podNodeName: "node-a" }),
    ]);
    assert.deepEqual(larger.items.map((item) => item.metadata.name), ["b", "d", "f"]);
    assert.equal(larger.more, true);
    assert.deepEqual(missing.items, []);
    assert.equal(missing.more, false);
    assert.equal(full.items.length, 5);
  } finally { await store.close(); await gateway.close(); }
});

test("closing storage rejects node snapshots waiting to start", async () => {
  const gateway = new FakeEtcdGateway();
  const store = new EtcdV3ObjectStore({ endpoints: [await gateway.listen()], compactionIntervalMs: 0 });
  try {
    const watch = store.watch({ resource: pods, includeInitialState: true, podNodeName: "node-a" });
    const rejected = assert.rejects(watch, (error: unknown) => error instanceof ApiError && error.reason === "ServiceUnavailable");
    await store.close();
    await rejected;
  } finally { await store.close(); await gateway.close(); }
});

test("canceling a queued node list or watch avoids reading the Pod collection", async () => {
  const gateway = new FakeEtcdGateway();
  const store = new EtcdV3ObjectStore({ endpoints: [await gateway.listen()], compactionIntervalMs: 0 });
  try {
    const cancel = new AbortController();
    const options = { podNodeName: "worker", signal: cancel.signal };
    const pending = [
      store.list(pods, undefined, undefined, options),
      store.listPage(pods, undefined, { ...options, limit: 1 }),
      store.listAtRevision(pods, undefined, "1", options),
      store.watch({ ...options, resource: pods, includeInitialState: true }),
    ];
    cancel.abort(new Error("client left"));
    await Promise.all(pending.map(request => assert.rejects(request, error => error === cancel.signal.reason)));
    await new Promise(resolve => setImmediate(resolve));
    assert.equal(gateway.countRequests("/v3/kv/range"), 0);
    assert.equal(gateway.watchCount, 0);
    assert.deepEqual((await store.list(pods, undefined, undefined, { podNodeName: "worker" })).items, []);
    assert.equal(gateway.countRequests("/v3/kv/range"), 1);
  } finally { await store.close(); await gateway.close(); }
});

test("a shared Pod scan runs until its last client cancels", async () => {
  const store = new EtcdV3ObjectStore({ compactionIntervalMs: 0 });
  const watch = new AbortController(), list = new AbortController();
  let started!: (signal: AbortSignal | undefined) => void;
  const reading = new Promise<AbortSignal | undefined>(resolve => { started = resolve; });
  let finish!: () => void;
  const release = new Promise<void>(resolve => { finish = resolve; });
  store.listPage = async (_resource, _namespace, { signal }) => {
    started(signal);
    await release;
    return { items: [pod("example", "worker")], more: false, revision: "1" };
  };
  const pending = store.watch({ resource: pods, podNodeName: "worker", includeInitialState: true, signal: watch.signal });
  const other = store.list(pods, undefined, undefined, { podNodeName: "worker", signal: list.signal });
  try {
    const scan = await reading;
    assert.ok(scan);
    watch.abort();
    await assert.rejects(pending, { name: "AbortError" });
    assert.equal(scan.aborted, false);
    list.abort();
    await assert.rejects(other, { name: "AbortError" });
    assert.equal(scan.aborted, true);
  } finally {
    watch.abort();
    list.abort();
    finish();
    await Promise.allSettled([pending, other]);
    await store.close();
  }
});

test("continuation pages share a scan and retain their individual cursors", { timeout: 20_000 }, async () => {
  const gateway = new FakeEtcdGateway();
  const store = new EtcdV3ObjectStore({ endpoints: [await gateway.listen()], compactionIntervalMs: 0 });
  try {
    const objects: KubernetesObject[] = [];
    for (const [index, name] of [..."abcdefghij"].entries()) {
      objects.push(await store.create(pods, pod(name, index % 2 ? "node-b" : "node-a")));
    }
    const revision = await store.currentRevision();
    const listPage = store.listPage.bind(store);
    let pages = 0;
    store.listPage = async (resource, namespace, options) => {
      if (options.podNodeName !== undefined) return listPage(resource, namespace, options);
      const page = await listPage(resource, namespace, { ...options, limit: 2 });
      if (++pages === 1) {
        const c = objects[2]!;
        await store.update(pods, { ...c, spec: { nodeName: "node-b" } }, c.metadata.resourceVersion);
        await store.create(pods, pod("k", "node-b"));
      }
      return page;
    };
    const request = (podNodeName: string, name: string, limit: number) =>
      store.listPage(pods, "default", { podNodeName, revision, limit, after: { namespace: "default", name } });
    const pagesForNodes = await Promise.all([
      request("node-a", "a", 1), request("node-a", "e", 2),
      request("node-b", "d", 1), request("node-b", "h", 1),
    ]);
    assert.equal(pages, 5);
    assert.deepEqual(pagesForNodes.map((page) => page.items.map((item) => item.metadata.name)),
      [["c"], ["g", "i"], ["f"], ["j"]]);
    assert.deepEqual(pagesForNodes.map((page) => page.more), [true, false, true, false]);
    assert.equal(pagesForNodes.every((page) => page.revision === revision), true);
  } finally { await store.close(); await gateway.close(); }
});

test("current node scans restart after compaction and historical scans retain the error", { timeout: 20_000 }, async () => {
  const gateway = new FakeEtcdGateway();
  const store = new EtcdV3ObjectStore({ endpoints: [await gateway.listen()], compactionIntervalMs: 0 });
  try {
    const objects: KubernetesObject[] = [];
    for (const [index, name] of [..."abcd"].entries()) objects.push(await store.create(pods, pod(name, index % 2 ? "node-b" : "node-a")));
    const revision = await store.currentRevision();
    const listPage = store.listPage.bind(store);
    let calls = 0, mutate = true;
    store.listPage = async (resource, namespace, options) => {
      if (options.podNodeName !== undefined) return listPage(resource, namespace, options);
      const call = ++calls;
      const page = await listPage(resource, namespace, { ...options, limit: 3 });
      if (call === 1) {
        if (mutate) {
          for (const object of [objects[0]!, objects[2]!]) {
            await store.update(pods, { ...object, spec: { nodeName: "node-b" } }, object.metadata.resourceVersion);
          }
          await store.create(pods, pod("e", "node-a"));
        }
        gateway.failNext("/v3/kv/range", 400, { message: "etcdserver: required revision has been compacted" });
      }
      return page;
    };
    const [a, b] = await Promise.all([
      store.listPage(pods, "default", { podNodeName: "node-a", limit: 1 }),
      store.list(pods, "default", undefined, { podNodeName: "node-b" }),
    ]);
    assert.equal(calls, 4);
    assert.equal(a.revision, await store.currentRevision());
    assert.equal(b.revision, a.revision);
    assert.deepEqual(a.items.map((item) => item.metadata.name), ["e"]);
    assert.equal(a.more, false);
    assert.deepEqual(b.items.map((item) => item.metadata.name), ["a", "b", "c", "d"]);

    calls = 0;
    mutate = false;
    await assert.rejects(store.listAtRevision(pods, "default", revision, { podNodeName: "node-a" }),
      (error: unknown) => error instanceof ApiError && error.reason === "Gone");
    assert.equal(calls, 2);
  } finally { await store.close(); await gateway.close(); }
});

test("an unfiltered watch restarts its initial scan after compaction", { timeout: 20_000 }, async () => {
  const gateway = new FakeEtcdGateway();
  const store = new EtcdV3ObjectStore({ endpoints: [await gateway.listen()], compactionIntervalMs: 0 });
  let watch: Awaited<ReturnType<typeof store.watch>> | undefined;
  try {
    for (const name of "abcd") await store.create(pods, pod(name, "node-a"));
    const listPage = store.listPage.bind(store);
    let first = true;
    store.listPage = async (resource, namespace, options) => {
      const page = await listPage(resource, namespace, { ...options, limit: 2 });
      if (first) {
        first = false;
        await store.create(pods, pod("e", "node-a"));
        gateway.failNext("/v3/kv/range", 400, { message: "etcdserver: required revision has been compacted" });
      }
      return page;
    };
    watch = await store.watch({ resource: pods, namespace: "default", includeInitialState: true });
    assert.equal(watch.resourceVersion, await store.currentRevision());
    assert.deepEqual(watch.initial.map((event) => event.object.metadata.name), ["a", "b", "c", "d", "e"]);
  } finally { watch?.close(); await store.close(); await gateway.close(); }
});

const etcdEndpoint = process.env.KUBERNETES_TEST_ETCD_ENDPOINT;
test("real etcd replays changes made during a shared node snapshot", {
  skip: etcdEndpoint === undefined, timeout: 30_000,
}, async () => {
  const store = new EtcdV3ObjectStore({ endpoints: [etcdEndpoint!], prefix: `/pod-snapshot-test/${randomUUID()}`, compactionIntervalMs: 0 });
  const watches: Array<Awaited<ReturnType<typeof store.watch>>> = [];
  try {
    const a = await store.create(pods, pod("a", "node-a"));
    await store.create(pods, pod("b", "node-b"));
    const listPage = store.listPage.bind(store);
    let pages = 0;
    store.listPage = async (resource, namespace, options) => {
      const page = await listPage(resource, namespace, { ...options, limit: 1 });
      if (++pages === 1) await store.update(pods, { ...a, spec: { nodeName: "node-b" } }, a.metadata.resourceVersion);
      return page;
    };
    watches.push(...await Promise.all(["node-a", "node-b"].map((podNodeName) =>
      store.watch({ resource: pods, namespace: "default", includeInitialState: true, podNodeName }))));
    assert.equal(pages, 2);
    assert.deepEqual(watches.map((watch) => watch.initial.map((change) => change.object.metadata.name)), [["a"], ["b"]]);
    assert.equal(watches[0]?.resourceVersion, watches[1]?.resourceVersion);
    for (const watch of watches) {
      const event = (await watch.events[Symbol.asyncIterator]().next()).value;
      assert.equal(event?.type, "MODIFIED");
      assert.equal(event?.object.metadata.name, "a");
    }
    const historical = await store.listAtRevision(pods, "default", watches[0]!.resourceVersion, { podNodeName: "node-a" });
    assert.deepEqual(historical.items.map((item) => item.metadata.name), ["a"]);
    const current = await Promise.all(["node-a", "node-b"].map((podNodeName) =>
      store.list(pods, "default", undefined, { podNodeName })));
    assert.deepEqual(current.map((list) => list.items.map((item) => item.metadata.name)), [[], ["a", "b"]]);
    const projected = await store.list(pods, "default", { metadataFields: ["name"], specFields: ["nodeName"] }, { podNodeName: "node-b" });
    assert.deepEqual(projected.items.map((item) => item.spec), [{ nodeName: "node-b" }, { nodeName: "node-b" }]);
    const [afterA, afterB] = await Promise.all(["a", "b"].map((name) => store.listPage(pods, "default", {
      podNodeName: "node-b", revision: watches[0]!.resourceVersion, limit: 1, after: { namespace: "default", name },
    })));
    assert.deepEqual(afterA?.items.map((item) => item.metadata.name), ["b"]);
    assert.deepEqual(afterB?.items, []);
  } finally {
    for (const watch of watches) watch.close();
    for (const object of (await store.list(pods)).items) await store.delete(pods, object.metadata.namespace, object.metadata.name!);
    await store.close();
  }
});
