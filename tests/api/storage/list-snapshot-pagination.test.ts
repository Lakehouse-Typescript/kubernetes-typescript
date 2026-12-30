import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { KubernetesApiClient } from "../../../src/client/index.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

type List = { metadata: { resourceVersion: string; continue: string; remainingItemCount?: number }; items: KubernetesObject[] };

test("filtered list continuations retain their snapshot across changes and scan sparse matches", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const maps = registry.getByPlural("configmaps", "", "v1")!;
  const create = (name: string, app: string, namespace = "one") => store.create(maps, {
    apiVersion: "v1", kind: "ConfigMap", metadata: { name, namespace, labels: { app } }, data: { value: name },
  });
  for (let index = 0; index < 130; index++) {
    await create("item-" + String(index).padStart(3, "0"), index % 40 === 0 ? "web" : "other");
  }
  await create("item-000", "web", "two");
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, bearerToken: "test-token" });
  await server.listen();
  const revision = await store.currentRevision();
  const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
  const base = "http://127.0.0.1:" + port;
  const path = "/api/v1/namespaces/one/configmaps";
  const get = (url: string, query: Record<string, string>) => fetch(base + url + "?" + new URLSearchParams(query), {
    headers: { authorization: "Bearer test-token" },
  });
  const list = async (url: string, query: Record<string, string>): Promise<List> => {
    const response = await get(url, query);
    assert.equal(response.status, 200, await response.clone().text());
    return await response.json() as List;
  };
  const names = (page: List) => page.items.map((item) => item.metadata.namespace + "/" + item.metadata.name);
  try {
    const query = { limit: "2", labelSelector: "app=web" };
    const first = await list(path, query);
    assert.deepEqual(names(first), ["one/item-000", "one/item-040"]);
    assert.equal(first.metadata.resourceVersion, revision);
    assert.ok(first.metadata.continue);
    assert.equal(first.metadata.remainingItemCount, undefined);
    await store.delete(maps, "one", "item-080");
    const changed = (await store.get(maps, "one", "item-120"))!;
    await store.update(maps, { ...changed, metadata: { ...changed.metadata, labels: { app: "other" } } });
    await create("item-005a", "web");
    const second = await list(path, { ...query, continue: first.metadata.continue });
    assert.deepEqual(names(second), ["one/item-080", "one/item-120"]);
    assert.equal(second.metadata.resourceVersion, revision);
    assert.equal(second.metadata.continue, "");
    assert.equal((await get(path, { ...query, labelSelector: "app=other", continue: first.metadata.continue })).status, 400);
    assert.equal((await get(path, { ...query, resourceVersion: revision, continue: first.metadata.continue })).status, 400);
    const client = new KubernetesApiClient(base, "test-token");
    const versions = [], matched = [];
    const params = new URLSearchParams({ ...query, resourceVersion: revision, resourceVersionMatch: "Exact" });
    for await (const page of client.listPages(path + "?" + params)) {
      versions.push(page.metadata?.resourceVersion);
      matched.push(...page.items.map((item) => item.metadata.name));
    }
    assert.deepEqual(versions, [revision, revision]);
    assert.deepEqual(matched, ["item-000", "item-040", "item-080", "item-120"]);
    params.set("continue", first.metadata.continue);
    const resumed = await client.listPages(path + "?" + params).next();
    assert.ok(!resumed.done);
    assert.equal(resumed.value.metadata?.resourceVersion, revision);
    assert.deepEqual(resumed.value.items.map(item => item.metadata.name), ["item-080", "item-120"]);
    const exact = await list(path, { resourceVersion: revision, resourceVersionMatch: "Exact", labelSelector: "app=web" });
    assert.deepEqual(names(exact), ["one/item-000", "one/item-040", "one/item-080", "one/item-120"]);
    const latest = await list(path, { limit: "0", resourceVersion: revision, resourceVersionMatch: "NotOlderThan", labelSelector: "app=web" });
    assert.deepEqual(names(latest), ["one/item-000", "one/item-005a", "one/item-040"]);
    const byField = await list("/api/v1/configmaps", { fieldSelector: "metadata.name=item-000", labelSelector: "app=web" });
    assert.deepEqual(names(byField), ["one/item-000", "two/item-000"]);
    const count = await store.count(maps);
    const all = await list("/api/v1/configmaps", { limit: "3" });
    assert.equal(all.metadata.remainingItemCount, count - 3);
    const next = await list("/api/v1/configmaps", { limit: "3", continue: all.metadata.continue });
    assert.equal(next.metadata.remainingItemCount, count - 6);
    assert.equal((await get(path, { resourceVersion: "999999", resourceVersionMatch: "Exact" })).status, 504);
    assert.equal((await get(path, { limit: "-1" })).status, 400);
  } finally {
    await server.close();
    await store.close();
  }
});

test("listAndWatch catches filtered changes between the snapshot and watch", async (context) => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const maps = registry.getByPlural("configmaps", "", "v1")!;
  const create = (name: string, app: string) => store.create(maps, {
    apiVersion: "v1", kind: "ConfigMap", metadata: { name, namespace: "one", labels: { app } },
  });
  await create("a", "web");
  await create("b", "web");
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, bearerToken: "test-token",
    shutdownGracePeriodMs: 0, shutdownWatchTerminationGracePeriodMs: 0 });
  await server.listen();
  context.after(async () => { await server.close(); await store.close(); });
  const client = new KubernetesApiClient("http://127.0.0.1:" + server.address!.port, "test-token");
  const controller = new AbortController();
  const signal = AbortSignal.any([controller.signal, AbortSignal.timeout(15_000)]);
  const events: string[] = [];
  try {
    for await (const change of client.listAndWatch("/api/v1/namespaces/one/configmaps?labelSelector=app%3Dweb&limit=1", signal)) {
      if (change.type === "SNAPSHOT") {
        assert.deepEqual(change.items.map(item => item.metadata.name), ["a", "b"]);
        await create("unrelated", "other");
        await store.delete(maps, "one", "a");
        await create("c", "web");
      } else if (change.type !== "BOOKMARK") {
        events.push(change.type + " " + change.object.metadata.name);
        if (events.length === 2) break;
      }
    }
    assert.deepEqual(events, ["DELETED a", "ADDED c"]);
  } finally { controller.abort(); }
});
