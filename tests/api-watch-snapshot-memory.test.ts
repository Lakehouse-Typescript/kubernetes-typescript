import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry, type ResourceDefinition } from "../src/api/resources.js";
import type { KubernetesObject } from "../src/api/types.js";
import { KubeApiServer } from "../src/server/kube-api-server.js";
import { MemoryObjectStore } from "../src/storage/memory-object-store.js";
import type { StoreChange, WatchSubscription } from "../src/storage/object-store.js";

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
    const reader = response.body?.getReader();
    assert.ok(reader);
    const decoder = new TextDecoder();
    let pending = "";
    const nextEvent = async (): Promise<{ type: string; object: KubernetesObject }> => {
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
