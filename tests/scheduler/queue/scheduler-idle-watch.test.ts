import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry, type ResourceDefinition } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { DefaultScheduler } from "../../../src/scheduler/default-scheduler.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";
import type { StoreList, StoreListProjection, WatchOptions, WatchSubscription } from "../../../src/storage/object-store.js";

const registry = new ResourceRegistry();
const pods = registry.getByPlural("pods")!;

function pod(name: string, spec: Record<string, unknown>): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "default", uid: name }, spec };
}

async function until(condition: () => boolean, message: string): Promise<void> {
  const deadline = Date.now() + 5_000;
  while (!condition()) {
    if (Date.now() > deadline) assert.fail(message);
    await new Promise<void>((resolve) => setTimeout(resolve, 10));
  }
}

test("idle scheduler skips Pod lists and restores pending work after a watch reconnect", { timeout: 10_000 }, async () => {
  class ObservedStore extends MemoryObjectStore {
    podLists = 0;
    podWatches: WatchSubscription[] = [];
    override async list(resource: ResourceDefinition, namespace?: string, projection?: StoreListProjection): Promise<StoreList> {
      if (resource.plural === "pods") this.podLists++;
      return super.list(resource, namespace, projection);
    }
    override async watch(options: WatchOptions): Promise<WatchSubscription> {
      const subscription = await super.watch(options);
      if (options.resource.plural === "pods") this.podWatches.push(subscription);
      return subscription;
    }
  }
  const store = new ObservedStore(), stop = new AbortController(), errors: unknown[] = [];
  const scheduler = new DefaultScheduler(store, registry, { onError: (error) => errors.push(error) });
  const internal = scheduler as unknown as {
    live?: { snapshot?: unknown; waiting: Map<string, KubernetesObject> }; reconcile(): Promise<void>;
  };
  await store.create(pods, pod("assigned", { nodeName: "node" }));
  await store.create(pods, pod("gated", { schedulingGates: [{ name: "example" }] }));
  await store.create(pods, pod("other", { schedulerName: "other-scheduler" }));
  const running = scheduler.run(stop.signal);
  try {
    await until(() => internal.live?.snapshot !== undefined && store.podWatches.length === 1, "Pod watch did not initialize");
    assert.equal(internal.live?.waiting.size, 0);
    const before = store.podLists;
    for (let index = 0; index < 3; index++) await internal.reconcile();
    assert.equal(store.podLists, before);

    store.podWatches[0]!.close();
    await store.create(pods, pod("pending", { containers: [{ name: "web", image: "example" }] }));
    await until(() => store.podWatches.length >= 2 && internal.live?.waiting.has("default/pending") === true,
      "reconnected Pod watch did not recover pending work");
    await until(() => store.podLists > before, "pending work did not trigger a Pod list");
    assert.deepEqual(errors, []);
  } finally {
    stop.abort();
    await running;
    await store.close();
  }
});

test("a failed initial watch snapshot releases its registration", async () => {
  class FailingStore extends MemoryObjectStore {
    override async list(): Promise<StoreList> { throw new Error("snapshot failed"); }
  }
  const store = new FailingStore();
  try {
    await assert.rejects(store.watch({ resource: pods, includeInitialState: true }), /snapshot failed/);
    const state = store as unknown as { watchers: Set<unknown>; watchersByResource: Map<string, unknown> };
    assert.equal(state.watchers.size, 0);
    assert.equal(state.watchersByResource.size, 0);
  } finally { await store.close(); }
});
