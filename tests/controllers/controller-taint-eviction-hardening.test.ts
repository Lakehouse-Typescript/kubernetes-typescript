import assert from "node:assert/strict";
import test from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { ResourceRegistry, type ResourceDefinition } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { TaintEvictionController } from "../../src/cluster/taint-eviction-controller.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

const registry = new ResourceRegistry();
const nodes = registry.getByPlural("nodes")!, pods = registry.getByPlural("pods")!;

class CountingStore extends MemoryObjectStore {
  podLists = 0;

  override async list(...args: Parameters<MemoryObjectStore["list"]>): ReturnType<MemoryObjectStore["list"]> {
    if ((args[0] as ResourceDefinition) === pods) this.podLists += 1;
    return super.list(...args);
  }
}

function node(name: string, taints: unknown[] = []): KubernetesObject {
  return { apiVersion: "v1", kind: "Node", metadata: { name, uid: `${name}-uid` }, spec: { taints } };
}

function pod(name: string, nodeName: string): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "default", uid: `${name}-uid` }, spec: { nodeName } };
}

test("a Pod that cannot be evicted does not hold up the others", { timeout: 5_000 }, async () => {
  const store = new MemoryObjectStore(), errors: unknown[] = [], evicted: string[] = [], stop = new AbortController();
  let refused = 0;
  try {
    await store.create(nodes, node("node-a", [{ key: "gone", effect: "NoExecute" }]));
    for (const name of ["a-refused", "b", "c", "d"]) await store.create(pods, pod(name, "node-a"));
    const controller = new TaintEvictionController(store, registry, { onError: (error) => errors.push(error), evict: async (item) => {
      if (item.metadata.name === "a-refused") {
        refused += 1;
        throw new Error("webhook rejected the eviction");
      }
      evicted.push(item.metadata.name!);
      await store.delete(pods, "default", item.metadata.name!);
    } });
    const running = controller.run(stop.signal);
    await delay(600);
    assert.deepEqual(evicted, ["b", "c", "d"]);
    // The first retry follows after 250 ms and the second one only after another 500 ms.
    assert.equal(refused, 2);
    assert.equal(errors.length, 2);
    stop.abort();
    await running;
  } finally { stop.abort(); await store.close(); }
});

test("Pod changes are ignored until their Node has a NoExecute taint", { timeout: 5_000 }, async () => {
  const store = new CountingStore(), evicted: string[] = [], stop = new AbortController();
  try {
    await store.create(nodes, node("node-a", [{ key: "busy", effect: "NoSchedule" }]));
    const controller = new TaintEvictionController(store, registry, { evict: async (item) => {
      evicted.push(item.metadata.name!);
      await store.delete(pods, "default", item.metadata.name!);
    } });
    const running = controller.run(stop.signal);
    await delay(50);
    store.podLists = 0;
    for (let index = 0; index < 20; index += 1) {
      await store.create(pods, pod(`pod-${index}`, "node-a"));
      await delay(1);
    }
    await delay(20);
    assert.equal(store.podLists, 0);
    const current = (await store.get(nodes, undefined, "node-a"))!;
    await store.update(nodes, { ...current, spec: { taints: [{ key: "gone", effect: "NoExecute" }] } }, current.metadata.resourceVersion);
    while (evicted.length < 20) await delay(5);
    await store.create(pods, pod("late", "node-a"));
    while (!evicted.includes("late")) await delay(5);
    stop.abort();
    await running;
  } finally { stop.abort(); await store.close(); }
});
