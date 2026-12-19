import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../src/api/resources.js";
import type { KubernetesObject } from "../src/api/types.js";
import { orphanDependentsFinalizer } from "../src/api/finalizers.js";
import { GarbageCollectorController } from "../src/cluster/garbage-collector.js";
import { MemoryObjectStore } from "../src/storage/memory-object-store.js";
import { ApiError } from "../src/api/errors.js";

test("orphan propagation clears owner references and preserves dependents", async () => {
  const registry = new ResourceRegistry();
  const configMaps = registry.getByPlural("configmaps");
  const secrets = registry.getByPlural("secrets");
  assert.ok(configMaps);
  assert.ok(secrets);
  const store = new MemoryObjectStore();
  await store.create(configMaps, {
    apiVersion: "v1",
    kind: "ConfigMap",
    metadata: {
      name: "owner",
      namespace: "default",
      uid: "owner-uid",
      deletionTimestamp: "2026-12-14T00:00:00.000Z",
      finalizers: [orphanDependentsFinalizer],
    },
  });
  await store.create(secrets, {
    apiVersion: "v1",
    kind: "Secret",
    metadata: {
      name: "dependent",
      namespace: "default",
      ownerReferences: [{ apiVersion: "v1", kind: "ConfigMap", name: "owner", uid: "owner-uid", controller: true }],
    },
  });

  const controller = new GarbageCollectorController(
    store,
    registry,
    async (resource, object) => {
      await store.update(resource, object, object.metadata.resourceVersion);
    },
    async (resource, object) => {
      const name = object.metadata.name;
      if (typeof name === "string") {
        await store.delete(resource, resource.namespaced ? object.metadata.namespace : undefined, name, object.metadata.resourceVersion);
      }
    },
  );
  const abort = new AbortController();
  const running = controller.run(abort.signal);

  try {
    const deadline = Date.now() + 3_000;
    let owner: KubernetesObject | undefined;
    let dependent: KubernetesObject | undefined;
    while (Date.now() < deadline) {
      [owner, dependent] = await Promise.all([
        store.get(configMaps, "default", "owner"),
        store.get(secrets, "default", "dependent"),
      ]);
      const ownerFinalizers = owner?.metadata.finalizers ?? [];
      const ownerReferences = dependent?.metadata.ownerReferences ?? [];
      if (!ownerFinalizers.includes(orphanDependentsFinalizer) && ownerReferences.length === 0) break;
      await new Promise((resolve) => setTimeout(resolve, 10));
    }

    assert.ok(owner);
    assert.ok(dependent);
    assert.equal(owner.metadata.finalizers?.includes(orphanDependentsFinalizer) ?? false, false);
    assert.equal(dependent.metadata.ownerReferences?.length ?? 0, 0);
    assert.equal(await store.get(secrets, "default", "dependent") !== undefined, true);
  } finally {
    abort.abort();
    await running;
  }
});

test("garbage collection retries a concurrent deletion conflict", { timeout: 8000 }, async () => {
  const registry = new ResourceRegistry();
  const resource = registry.getByPlural("configmaps")!;
  const store = new MemoryObjectStore();
  await store.create(resource, { apiVersion: "v1", kind: "ConfigMap", metadata: {
    name: "child", namespace: "default",
    ownerReferences: [{ apiVersion: "v1", kind: "ConfigMap", name: "missing", uid: "missing", controller: true }],
  } });
  let attempts = 0;
  const controller = new GarbageCollectorController(store, registry,
    async (target, object) => { await store.update(target, object, object.metadata.resourceVersion); },
    async (target, object) => {
      attempts += 1;
      if (attempts === 1) throw new ApiError("Conflict", "object changed");
      await store.delete(target, object.metadata.namespace, object.metadata.name!, object.metadata.resourceVersion);
    });
  const stop = new AbortController();
  const running = controller.run(stop.signal);
  try {
    const deadline = Date.now() + 6000;
    while (await store.get(resource, "default", "child") !== undefined) {
      if (Date.now() > deadline) assert.fail("garbage collection did not retry");
      await new Promise<void>((resolve) => setTimeout(resolve, 20));
    }
    assert.ok(attempts >= 2);
  } finally {
    stop.abort();
    await running;
  }
});
