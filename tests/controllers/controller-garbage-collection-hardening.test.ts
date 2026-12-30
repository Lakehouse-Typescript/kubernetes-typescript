import assert from "node:assert/strict";
import test, { mock } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { ResourceRegistry, type ResourceDefinition } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { GarbageCollectorController } from "../../src/cluster/garbage-collector.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

const registry = new ResourceRegistry();
const configMaps = registry.getByPlural("configmaps")!, secrets = registry.getByPlural("secrets")!;

class TestStore extends MemoryObjectStore {
  unwatchable: ResourceDefinition | undefined;
  latencyMs = 0;

  override watch(...args: Parameters<MemoryObjectStore["watch"]>): ReturnType<MemoryObjectStore["watch"]> {
    if (args[0].resource === this.unwatchable) throw new Error("conversion webhook unavailable");
    return super.watch(...args);
  }

  override async get(...args: Parameters<MemoryObjectStore["get"]>): ReturnType<MemoryObjectStore["get"]> {
    if (this.latencyMs > 0) await delay(this.latencyMs);
    return super.get(...args);
  }
}

function dangling(name: string): KubernetesObject {
  return { apiVersion: "v1", kind: "ConfigMap", metadata: { name, namespace: "default", uid: `${name}-uid`,
    ownerReferences: [{ apiVersion: "v1", kind: "Secret", name: "gone", uid: "gone-uid" }] }, data: {} };
}

async function until(condition: () => boolean | Promise<boolean>, timeoutMs: number, message: string): Promise<void> {
  const deadline = performance.now() + timeoutMs;
  while (!(await condition())) {
    assert.ok(performance.now() < deadline, message);
    await delay(10);
  }
}

test("a resource that cannot be watched does not stop garbage collection but holds back orphaning", { timeout: 15_000 }, async () => {
  const logged = mock.method(console, "error", () => undefined);
  const store = new TestStore(), stop = new AbortController();
  store.unwatchable = registry.getByPlural("deployments", "apps", "v1");
  try {
    await store.create(configMaps, dangling("orphaned"));
    await store.create(secrets, { apiVersion: "v1", kind: "Secret", metadata: { name: "owner", namespace: "default", uid: "owner-uid",
      deletionTimestamp: new Date().toISOString(), finalizers: ["orphan"] } });
    const updates: string[] = [];
    const running = new GarbageCollectorController(store, registry, async (_resource, object) => { updates.push(object.metadata.name!); },
      async (resource, object) => { await store.delete(resource, object.metadata.namespace, object.metadata.name!); },
      { syncTimeoutMs: 200 }).run(stop.signal);
    await until(async () => await store.get(configMaps, "default", "orphaned") === undefined, 6_000, "the dangling object was kept");
    assert.deepEqual(updates, []);
    stop.abort();
    await running;
  } finally { stop.abort(); logged.mock.restore(); await store.close(); }
});

test("an object that cannot be collected is retried with growing delays", { timeout: 15_000 }, async () => {
  const logged = mock.method(console, "error", () => undefined);
  const store = new TestStore(), stop = new AbortController(), attempts: number[] = [];
  try {
    await store.create(configMaps, dangling("protected"));
    const running = new GarbageCollectorController(store, registry, async () => undefined, async () => {
      attempts.push(performance.now());
      throw new Error("admission webhook denied the request");
    }).run(stop.signal);
    await until(() => attempts.length >= 1, 4_000, "the object was not collected");
    await delay(4_500);
    // Retries follow after about one, two and four seconds.
    assert.ok(attempts.length >= 2 && attempts.length <= 3, `${attempts.length} attempts`);
    stop.abort();
    await running;
  } finally { stop.abort(); logged.mock.restore(); await store.close(); }
});

test("dangling objects are collected in parallel", { timeout: 15_000 }, async () => {
  const store = new TestStore(), stop = new AbortController(), deleted: string[] = [];
  let active = 0, peak = 0;
  try {
    for (let index = 0; index < 60; index += 1) await store.create(configMaps, dangling(`map-${index}`));
    store.latencyMs = 5;
    const running = new GarbageCollectorController(store, registry, async () => undefined, async (resource, object) => {
      active += 1;
      peak = Math.max(peak, active);
      await delay(5);
      active -= 1;
      deleted.push(object.metadata.name!);
      await store.delete(resource, object.metadata.namespace, object.metadata.name!);
    }).run(stop.signal);
    await until(() => deleted.length >= 60, 8_000, "objects were kept");
    assert.ok(peak > 10 && peak <= 20, `${peak} deletions at a time`);
    assert.equal(new Set(deleted).size, deleted.length);
    stop.abort();
    await running;
  } finally { stop.abort(); await store.close(); }
});
