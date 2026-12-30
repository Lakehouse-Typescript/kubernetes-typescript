import assert from "node:assert/strict";
import test from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { ApiError } from "../../../src/api/errors.js";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";
import { AsyncQueue } from "../../../src/storage/async-queue.js";
import { EtcdV3ObjectStore } from "../../../src/storage/etcd-v3-object-store.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";
import { FakeEtcdGateway } from "../../helpers/fake-etcd-gateway.js";

const registry = new ResourceRegistry();
const configMaps = registry.getByPlural("configmaps")!;

function configMap(name: string, value = name): KubernetesObject {
  return { apiVersion: "v1", kind: "ConfigMap", metadata: { name, namespace: "default" }, data: { value } };
}

async function waitFor(check: () => boolean): Promise<void> {
  const deadline = Date.now() + 3_000;
  while (!check()) {
    if (Date.now() >= deadline) assert.fail("condition did not become true");
    await delay(10);
  }
}

test("watch queues release their byte budget as events are read", async () => {
  const queue = new AsyncQueue<string>({ maxBufferedBytes: 5, sizeOf: (value) => value.length });
  assert.equal(queue.push("abc"), true);
  assert.equal(queue.push("def"), false);
  assert.deepEqual(await queue[Symbol.asyncIterator]().next(), { value: "abc", done: false });
  assert.equal(queue.push("def"), true);
  queue.close();
});

test("memory history compacts oversized revisions and slow watches fail", async () => {
  assert.throws(() => new MemoryObjectStore(10, 0, -1), /history byte limit/);
  const store = new MemoryObjectStore(100, 0, 800);
  const watch = await store.watch({ resource: configMaps, namespace: "default", includeInitialState: false });
  try {
    const first = await store.create(configMaps, configMap("sample", "a".repeat(400)));
    const updated = await store.update(configMaps, configMap("sample", "b".repeat(400)), first.metadata.resourceVersion);
    await assert.rejects(store.listAtRevision(configMaps, "default", first.metadata.resourceVersion!),
      (error: unknown) => error instanceof ApiError && error.reason === "Gone");
    assert.equal((await store.get(configMaps, "default", "sample"))?.metadata.resourceVersion, updated.metadata.resourceVersion);
    const replay = await store.watch({ resource: configMaps, namespace: "default", resourceVersion: updated.metadata.resourceVersion!, includeInitialState: false });
    replay.close();
    await store.create(configMaps, configMap("large", "x".repeat(8 * 1024 * 1024)));
    const iterator = watch.events[Symbol.asyncIterator]();
    assert.equal((await iterator.next()).value?.type, "ADDED");
    assert.equal((await iterator.next()).value?.type, "MODIFIED");
    await assert.rejects(iterator.next(), (error: unknown) => error instanceof ApiError && error.reason === "Gone");
  } finally {
    watch.close();
    await store.close();
  }
});

test("etcd shares resource watches and closes failed streams before retrying", { timeout: 10_000 }, async (context) => {
  const gateway = new FakeEtcdGateway();
  const store = new EtcdV3ObjectStore({ endpoints: [await gateway.listen()], compactionIntervalMs: 0 });
  context.mock.method(console, "error", () => undefined);
  const watches = [];
  try {
    const first = await store.watch({ resource: configMaps, namespace: "default", includeInitialState: false });
    const second = await store.watch({ resource: configMaps, namespace: "default", includeInitialState: false });
    watches.push(first, second);
    await gateway.waitForWatchCount(1);
    assert.equal(gateway.activeWatchCount, 1);
    await store.create(configMaps, configMap("shared"));
    for (const watch of watches) assert.equal((await watch.events[Symbol.asyncIterator]().next()).value?.type, "ADDED");
    const replay = await store.watch({ resource: configMaps, namespace: "default", includeInitialState: false,
      resourceVersion: first.resourceVersion });
    watches.push(replay);
    const missed = await replay.events[Symbol.asyncIterator]().next();
    assert.equal(missed.value?.type === "ADDED" && missed.value.object.metadata.name, "shared");
    assert.equal(gateway.watchCount, 1);
    await store.create(configMaps, configMap("after-replay"));
    for (const watch of watches) {
      const event = await watch.events[Symbol.asyncIterator]().next();
      assert.equal(event.value?.type, "ADDED");
      if (event.value?.type !== "BOOKMARK") assert.equal(event.value?.object.metadata.name, "after-replay");
    }
    replay.close();
    await waitFor(() => gateway.activeWatchCount === 1);
    gateway.sendWatchText("{");
    await gateway.waitForWatchCount(2);
    await waitFor(() => gateway.activeWatchCount === 1);
    first.close();
    assert.equal(gateway.activeWatchCount, 1);
    second.close();
    await waitFor(() => gateway.activeWatchCount === 0);
  } finally {
    for (const watch of watches) watch.close();
    await store.close();
    await gateway.close();
  }
});

test("etcd shares a resource stream across namespaces and isolates their events", { timeout: 10_000 }, async () => {
  const gateway = new FakeEtcdGateway();
  const store = new EtcdV3ObjectStore({ endpoints: [await gateway.listen()], compactionIntervalMs: 0 });
  const watches: Awaited<ReturnType<typeof store.watch>>[] = [];
  try {
    for (const namespace of ["first", "second", undefined]) {
      watches.push(await store.watch({ resource: configMaps, namespace, includeInitialState: false }));
    }
    await gateway.waitForWatchCount(1);
    const create = (namespace: string, name: string) => store.create(configMaps, {
      ...configMap(name), metadata: { namespace, name },
    });
    await create("second", "one");
    await create("first", "two");
    await create("second", "three");
    await create("first", "four");
    const names = async (index: number, count: number) => {
      const iterator = watches[index]!.events[Symbol.asyncIterator]();
      const result: string[] = [];
      while (result.length < count) {
        let timeout: ReturnType<typeof setTimeout> | undefined;
        const event = await Promise.race([iterator.next(), new Promise<never>((_resolve, reject) => {
          timeout = setTimeout(() => reject(new Error("watch timed out")), 3_000);
        })]).finally(() => { if (timeout !== undefined) clearTimeout(timeout); });
        assert.equal(event.done, false);
        if (event.value?.type !== "BOOKMARK") result.push(event.value!.object.metadata.name!);
      }
      return result;
    };
    assert.deepEqual(await names(0, 2), ["two", "four"]);
    assert.deepEqual(await names(1, 2), ["one", "three"]);
    assert.deepEqual(await names(2, 4), ["one", "two", "three", "four"]);
    assert.equal(gateway.watchCount, 1);
    for (const watch of watches) watch.close();
    await waitFor(() => gateway.activeWatchCount === 0);
  } finally {
    for (const watch of watches) watch.close();
    await store.close();
    await gateway.close();
  }
});

test("shared node watches also respect namespace boundaries", { timeout: 10_000 }, async () => {
  const pods = registry.getByPlural("pods")!;
  const gateway = new FakeEtcdGateway();
  const store = new EtcdV3ObjectStore({ endpoints: [await gateway.listen()], compactionIntervalMs: 0 });
  const watches = [];
  try {
    for (const namespace of ["first", "second"]) {
      watches.push(await store.watch({ resource: pods, namespace, podNodeName: "node", includeInitialState: false }));
    }
    await gateway.waitForWatchCount(1);
    for (const namespace of ["second", "first"]) {
      await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "sample", namespace }, spec: { nodeName: "node" } });
    }
    for (const [index, namespace] of ["first", "second"].entries()) {
      let timeout: ReturnType<typeof setTimeout> | undefined;
      const event = await Promise.race([watches[index]!.events[Symbol.asyncIterator]().next(), new Promise<never>((_resolve, reject) => {
        timeout = setTimeout(() => reject(new Error("watch timed out")), 3_000);
      })]).finally(() => { if (timeout !== undefined) clearTimeout(timeout); });
      assert.equal(event.value?.type, "ADDED");
      if (event.value?.type !== "BOOKMARK") assert.equal(event.value?.object.metadata.namespace, namespace);
    }
    assert.equal(gateway.watchCount, 1);
  } finally {
    for (const watch of watches) watch.close();
    await store.close();
    await gateway.close();
  }
});

test("etcd reports storage quota failures", async () => {
  const gateway = new FakeEtcdGateway();
  const store = new EtcdV3ObjectStore({ endpoints: [await gateway.listen()], compactionIntervalMs: 0 });
  try {
    gateway.failNext("/v3/kv/txn", 503, { message: "etcdserver: mvcc: database space exceeded" });
    await assert.rejects(store.create(configMaps, configMap("sample")),
      (error: unknown) => error instanceof ApiError && error.code === 503 && /storage quota exceeded/.test(error.message));
  } finally {
    await store.close();
    await gateway.close();
  }
});

class SlowReadinessStore extends MemoryObjectStore {
  blocked = false;
  aborted = false;

  override currentRevision(signal?: AbortSignal): Promise<string> {
    if (!this.blocked) return super.currentRevision(signal);
    return new Promise((_resolve, reject) => {
      signal?.addEventListener("abort", () => {
        this.aborted = true;
        reject(signal.reason);
      }, { once: true });
    });
  }
}

test("API writes handle Unicode warnings, null Node specs and controller templates", { timeout: 20_000 }, async () => {
  const store = new SlowReadinessStore();
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, store, bearerToken: "test-token",
    shutdownGracePeriodMs: 0, shutdownWatchTerminationGracePeriodMs: 0 });
  await server.listen();
  const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
  const base = "http://127.0.0.1:" + port;
  const headers = { authorization: "Bearer test-token", "content-type": "application/json" };
  const post = (path: string, body: unknown) => fetch(base + path, { method: "POST", headers, body: JSON.stringify(body) });
  try {
    const collection = "/api/v1/namespaces/default/configmaps";
    const warning = await post(collection, { ...configMap("unicode"), 日本: 1 });
    assert.equal(warning.status, 201, await warning.clone().text());
    assert.match(warning.headers.get("warning") ?? "", /unknown field \\"\\u65e5\\u672c\\"/);
    assert.equal(Object.hasOwn(await warning.json() as object, "日本"), false);
    const strict = await post(collection + "?fieldValidation=Strict", { ...configMap("strict"), 日本: 1 });
    assert.equal(strict.status, 400);

    const node = { apiVersion: "v1", kind: "Node", metadata: { name: "null-spec" }, spec: null };
    const apply = () => fetch(base + "/api/v1/nodes/null-spec?fieldManager=example", {
      method: "PATCH", headers: { ...headers, "content-type": "application/apply-patch+yaml" }, body: JSON.stringify(node),
    });
    const createdNode = await apply();
    assert.equal(createdNode.status, 201, await createdNode.clone().text());
    const updatedNode = await apply();
    assert.equal(updatedNode.status, 200, await updatedNode.clone().text());
    assert.deepEqual((await updatedNode.json() as KubernetesObject).spec, {});

    for (const [path, apiVersion, kind] of [
      ["/apis/apps/v1/namespaces/default/replicasets", "apps/v1", "ReplicaSet"],
      ["/api/v1/namespaces/default/replicationcontrollers", "v1", "ReplicationController"],
    ]) {
      const selector = kind === "ReplicaSet" ? { matchLabels: { app: "worker" } } : { app: "worker" };
      const invalid = await post(path!, { apiVersion, kind, metadata: { name: "missing" }, spec: { selector } });
      assert.equal(invalid.status, 422, await invalid.clone().text());
      const valid = await post(path!, { apiVersion, kind, metadata: { name: "valid" }, spec: {
        ...(kind === "ReplicaSet" ? { selector } : {}),
        template: { metadata: { labels: { app: "worker" } }, spec: { containers: [{ name: "worker", image: "example" }] } },
      } });
      assert.equal(valid.status, 201, await valid.clone().text());
    }

    store.blocked = true;
    const started = Date.now();
    const ready = await fetch(base + "/readyz", { headers });
    assert.equal(ready.status, 503);
    assert.ok(Date.now() - started < 3_000);
    assert.equal(store.aborted, true);
  } finally {
    store.blocked = false;
    await server.close();
    await store.close();
  }
});

test("large limited lists return a continuation when the byte budget is reached", { timeout: 20_000 }, async () => {
  const store = new MemoryObjectStore(0);
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, store, bearerToken: "test-token",
    shutdownGracePeriodMs: 0, shutdownWatchTerminationGracePeriodMs: 0 });
  await server.listen();
  const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
  try {
    for (let i = 0; i < 10; i++) await store.create(configMaps, configMap("item-" + i, "x".repeat(900 * 1024)));
    const url = "http://127.0.0.1:" + port + "/api/v1/namespaces/default/configmaps?limit=20";
    const headers = { authorization: "Bearer test-token" };
    const first = await fetch(url, { headers });
    assert.equal(first.status, 200);
    const page = await first.json() as { items: KubernetesObject[]; metadata: { continue: string } };
    assert.equal(page.items.length, 9);
    assert.ok(page.metadata.continue);
    const second = await fetch(url + "&continue=" + encodeURIComponent(page.metadata.continue), { headers });
    const rest = await second.json() as { items: KubernetesObject[]; metadata: { continue: string } };
    assert.deepEqual(rest.items.map((item) => item.metadata.name), ["item-9"]);
    assert.equal(rest.metadata.continue, "");
  } finally {
    await server.close();
    await store.close();
  }
});
