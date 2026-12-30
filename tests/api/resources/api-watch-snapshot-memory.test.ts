import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry, type ResourceDefinition } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";
import type { StoreChange, WatchSubscription } from "../../../src/storage/object-store.js";

function watchReader(response: Response) {
  const reader = response.body?.getReader();
  assert.ok(reader);
  const decoder = new TextDecoder();
  let pending = "";
  return async (): Promise<{ type: string; object: KubernetesObject }> => {
    while (!pending.includes("\n")) {
      const part = await reader.read();
      assert.equal(part.done, false);
      pending += decoder.decode(part.value, { stream: true });
    }
    const end = pending.indexOf("\n");
    const event = JSON.parse(pending.slice(0, end)) as { type: string; object: KubernetesObject };
    pending = pending.slice(end + 1);
    return event;
  };
}

test("initial API watch batches conversion and releases the snapshot before the bookmark", { timeout: 60_000 }, async () => {
  const registry = new ResourceRegistry();
  const resource = registry.getByPlural("configmaps", "", "v1");
  assert.ok(resource);
  const store = new MemoryObjectStore(0);
  for (let i = 0; i < 300; i++) {
    await store.create(resource, {
      apiVersion: "v1", kind: "ConfigMap",
      metadata: { name: `item-${String(i).padStart(3, "0")}`, namespace: "default", labels: { app: i % 2 ? "drop" : "keep" } },
      data: { value: "payload" },
    });
  }
  let initial: StoreChange[] | undefined;
  let subscription: WatchSubscription | undefined;
  const watch = store.watch.bind(store);
  store.watch = async (options) => {
    const result = await watch(options);
    if (options.resource.plural === "configmaps" && options.includeInitialState) {
      initial = result.initial;
      subscription = result;
    }
    return result;
  };
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, bearerToken: "admin-token", shutdownGracePeriodMs: 0 });
  const internal = server as unknown as {
    server: { address(): { port: number } | string | null };
    objectsForRequest(objects: KubernetesObject[], resource: ResourceDefinition, namespace: string | undefined): Promise<KubernetesObject[]>;
  };
  const convert = internal.objectsForRequest.bind(server);
  const batches: number[] = [];
  internal.objectsForRequest = async (objects, definition, namespace) => {
    if (definition.plural === "configmaps") batches.push(objects.length);
    return convert(objects, definition, namespace);
  };
  const controller = new AbortController();
  try {
    await server.listen();
    const address = internal.server.address();
    assert.ok(address !== null && typeof address !== "string");
    const response = await fetch(`http://127.0.0.1:${address.port}/api/v1/namespaces/default/configmaps` +
      "?watch=true&sendInitialEvents=true&resourceVersionMatch=NotOlderThan&allowWatchBookmarks=true&labelSelector=app%3Dkeep", {
      headers: { authorization: "Bearer admin-token" }, signal: controller.signal,
    });
    assert.equal(response.status, 200);
    const nextEvent = watchReader(response);
    for (let i = 0; i < 150; i++) {
      const event = await nextEvent();
      assert.equal(event.type, "ADDED");
      assert.equal(event.object.metadata.name, `item-${String(i * 2).padStart(3, "0")}`);
    }
    assert.equal((await nextEvent()).type, "BOOKMARK");
    assert.ok(batches.length > 1 && batches.every((size) => size <= 128));
    assert.equal(initial?.length, 0);
    assert.equal(subscription?.initial.length, 0);
    await store.create(resource, {
      apiVersion: "v1", kind: "ConfigMap", metadata: { name: "new", namespace: "default", labels: { app: "keep" } },
    });
    const live = await nextEvent();
    assert.equal(live.type, "ADDED");
    assert.equal(live.object.metadata.name, "new");
  } finally {
    controller.abort();
    await server.close();
    await store.close();
  }
});

test("HTTP watch filters a large replay and continues live with memory watch metrics", { timeout: 30_000 }, async () => {
  const registry = new ResourceRegistry();
  const resource = registry.getByPlural("configmaps")!;
  const store = new MemoryObjectStore(10_000);
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, bearerToken: "admin-token", shutdownGracePeriodMs: 0 });
  const controller = new AbortController();
  const headers = { authorization: "Bearer admin-token" };
  const create = (name: string, app: string) => store.create(resource, {
    apiVersion: "v1", kind: "ConfigMap", metadata: { name, namespace: "default", labels: { app } },
  });
  try {
    await server.listen();
    const base = `http://127.0.0.1:${server.address!.port}`;
    const start = await create("before", "keep");
    for (let i = 0; i < 4097; i++) await create(`item-${i}`, i === 0 || i === 4096 ? "keep" : "drop");
    const response = await fetch(`${base}/api/v1/namespaces/default/configmaps?watch=true` +
      `&resourceVersion=${start.metadata.resourceVersion}&labelSelector=app%3Dkeep`, {
      headers, signal: AbortSignal.any([controller.signal, AbortSignal.timeout(15_000)]),
    });
    assert.equal(response.status, 200);
    const nextEvent = watchReader(response);
    await create("live", "keep");
    for (const name of ["item-0", "item-4096", "live"]) {
      const event = await nextEvent();
      assert.equal(event.type, "ADDED");
      assert.equal(event.object.metadata.name, name);
    }
    const metrics = await (await fetch(`${base}/metrics`, { headers })).text();
    assert.match(metrics, /^api_server_memory_watch_active [1-9]\d*$/m);
    assert.match(metrics, /^api_server_memory_watch_replayed_events_total [1-9]\d*$/m);
    assert.match(metrics, /^api_server_memory_watch_replay_duration_seconds_count [1-9]\d*$/m);
    assert.match(metrics, /^api_server_memory_watch_pending_history_entries 0$/m);
    assert.match(metrics, /^api_server_memory_watch_relists_total\{reason="overflow"\} 0$/m);
    assert.match(metrics, /^api_server_memory_watch_relists_total\{reason="expired"\} 0$/m);
  } finally {
    controller.abort();
    await server.close();
    await store.close();
  }
});

test("unrelated writes cannot fill a named HTTP watch queue", { timeout: 15_000 }, async () => {
  const registry = new ResourceRegistry();
  const resource = registry.getByPlural("configmaps")!;
  const store = new MemoryObjectStore(100, undefined, undefined, { maxBufferedEvents: 1 });
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, bearerToken: "test",
    shutdownGracePeriodMs: 0, shutdownWatchTerminationGracePeriodMs: 0 });
  const controller = new AbortController();
  const map = (name: string, app = "web"): KubernetesObject => ({
    apiVersion: "v1", kind: "ConfigMap", metadata: { name, namespace: "default", labels: { app } },
  });
  try {
    await store.create(resource, map("before"));
    const selected = await store.create(resource, map("target"));
    await server.listen();
    const query = new URLSearchParams({ watch: "true", allowWatchBookmarks: "true",
      fieldSelector: "metadata.name=target", labelSelector: "app=web" });
    const response = await fetch(`http://127.0.0.1:${server.address!.port}/api/v1/namespaces/default/configmaps?${query}`, {
      headers: { authorization: "Bearer test" }, signal: controller.signal,
    });
    assert.equal(response.status, 200);
    const next = watchReader(response);
    assert.equal((await next()).object.metadata.name, "target");
    assert.equal((await next()).type, "BOOKMARK");

    // All four writes are published before a reader can consume a single event.
    const [changed] = await store.transact([
      { type: "update", resource, object: map("target", "other"), expectedResourceVersion: selected.metadata.resourceVersion! },
      ...["a", "b", "c"].map(name => ({ type: "create" as const, resource, object: map(name) })),
    ]);
    const left = await next();
    assert.equal(left.type, "DELETED");
    assert.equal(left.object.metadata.labels?.app, "web");
    assert.equal(left.object.metadata.resourceVersion, changed!.metadata.resourceVersion);
    assert.equal(store.watchMetrics().overflows, 0);
    await store.update(resource, map("target"));
    assert.equal((await next()).type, "ADDED");
  } finally {
    controller.abort();
    await server.close();
    await store.close();
  }
});
