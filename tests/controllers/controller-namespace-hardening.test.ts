import assert from "node:assert/strict";
import test from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { ResourceRegistry, type ResourceDefinition } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { NamespaceController } from "../../src/cluster/namespace-controller.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

const registry = new ResourceRegistry();
const namespaces = registry.getByPlural("namespaces")!, configMaps = registry.getByPlural("configmaps")!;

class CountingStore extends MemoryObjectStore {
  namespaceLists = 0;
  initialStates = 0;
  hidden = new Set<string>();

  override async list(...args: Parameters<MemoryObjectStore["list"]>): ReturnType<MemoryObjectStore["list"]> {
    if (args[0] === namespaces) this.namespaceLists += 1;
    return super.list(...args);
  }

  override watch(...args: Parameters<MemoryObjectStore["watch"]>): ReturnType<MemoryObjectStore["watch"]> {
    if (args[0].resource !== namespaces && args[0].includeInitialState === true) this.initialStates += 1;
    return super.watch(...args);
  }
}

function namespace(name: string, terminating = false): KubernetesObject {
  return { apiVersion: "v1", kind: "Namespace", metadata: { name, uid: `${name}-uid`,
    ...(terminating ? { deletionTimestamp: new Date().toISOString() } : {}) }, spec: { finalizers: ["kubernetes"] } };
}

function configMap(name: string, namespaceName: string, metadata: Record<string, unknown> = {}): KubernetesObject {
  return { apiVersion: "v1", kind: "ConfigMap", metadata: { name, namespace: namespaceName, uid: `${name}-uid`, ...metadata }, data: {} };
}

test("changes in live namespaces do not start namespace passes", { timeout: 5_000 }, async () => {
  const store = new CountingStore(), stop = new AbortController();
  try {
    await store.create(namespaces, namespace("live"));
    const controller = new NamespaceController(store, registry, async () => undefined, async () => undefined);
    const running = controller.run(stop.signal);
    await delay(50);
    assert.equal(store.initialStates, 0);
    store.namespaceLists = 0;
    for (let index = 0; index < 20; index += 1) {
      await store.create(configMaps, configMap(`map-${index}`, "live"));
      await delay(1);
    }
    await delay(20);
    assert.equal(store.namespaceLists, 0);
    stop.abort();
    await running;
  } finally { stop.abort(); await store.close(); }
});

test("a namespace is finalized soon after a failed deletion works again", { timeout: 5_000 }, async () => {
  const store = new CountingStore(), stop = new AbortController(), finalized: string[] = [];
  let failures = 2;
  try {
    await store.create(namespaces, namespace("ending", true));
    await store.create(configMaps, configMap("map", "ending"));
    const controller = new NamespaceController(store, registry, async (resource: ResourceDefinition, object: KubernetesObject) => {
      if (failures-- > 0) throw new Error("webhook unavailable");
      await store.delete(resource, object.metadata.namespace, object.metadata.name!);
    }, async (object) => {
      finalized.push(object.metadata.name!);
      const current = (await store.get(namespaces, undefined, object.metadata.name!))!;
      await store.update(namespaces, { ...current, spec: { finalizers: [] } }, current.metadata.resourceVersion);
    }, { onError: () => undefined });
    const running = controller.run(stop.signal);
    const deadline = performance.now() + 3_000;
    while (finalized.length === 0) {
      assert.ok(performance.now() < deadline, "the namespace waited for the periodic resync");
      await delay(10);
    }
    stop.abort();
    await running;
  } finally { stop.abort(); await store.close(); }
});

test("terminating objects are not deleted again and the others are deleted in parallel", async () => {
  const store = new CountingStore(), deleted: string[] = [];
  let active = 0, peak = 0;
  try {
    await store.create(namespaces, namespace("ending", true));
    await store.create(configMaps, configMap("already", "ending", { deletionTimestamp: new Date().toISOString(), finalizers: ["example.com/hold"] }));
    for (let index = 0; index < 32; index += 1) await store.create(configMaps, configMap(`map-${index}`, "ending"));
    const controller = new NamespaceController(store, registry, async (resource, object) => {
      active += 1;
      peak = Math.max(peak, active);
      await delay(2);
      active -= 1;
      deleted.push(object.metadata.name!);
      await store.delete(resource, object.metadata.namespace, object.metadata.name!);
    }, async () => undefined) as unknown as { reconcile(resource: ResourceDefinition, signal: AbortSignal): Promise<void> };
    await controller.reconcile(namespaces, AbortSignal.abort());
    assert.equal(deleted.length, 32);
    assert.ok(!deleted.includes("already"));
    assert.equal(peak, 16);
  } finally { await store.close(); }
});
