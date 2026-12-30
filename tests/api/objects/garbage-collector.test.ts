import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { foregroundDeletionFinalizer, orphanDependentsFinalizer } from "../../../src/api/finalizers.js";
import { GarbageCollectorController } from "../../../src/cluster/garbage-collector.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";
import { ApiError } from "../../../src/api/errors.js";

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

test("garbage collection removes dangling owner references while retaining solid owners", async () => {
  const registry = new ResourceRegistry();
  const owners = registry.getByPlural("configmaps")!, dependents = registry.getByPlural("secrets")!;
  const store = new MemoryObjectStore();
  const ownerReference = { apiVersion: "v1", kind: "ConfigMap", name: "owner", uid: "owner-uid", controller: true };
  await store.create(owners, { apiVersion: "v1", kind: "ConfigMap", metadata: {
    name: "owner", namespace: "default", uid: "owner-uid",
  } });
  await store.create(dependents, { apiVersion: "v1", kind: "Secret", metadata: {
    name: "dependent", namespace: "default", ownerReferences: [ownerReference,
      { apiVersion: "v1", kind: "ConfigMap", name: "missing", uid: "missing-uid" }],
  } });
  const controller = new GarbageCollectorController(store, registry,
    async (resource, object) => { await store.update(resource, object, object.metadata.resourceVersion); },
    async (resource, object) => {
      const name = object.metadata.name;
      if (typeof name === "string") {
        await store.delete(resource, resource.namespaced ? object.metadata.namespace : undefined, name, object.metadata.resourceVersion);
      }
    });
  const stop = new AbortController(), running = controller.run(stop.signal);
  try {
    const deadline = Date.now() + 3_000;
    let current: KubernetesObject | undefined;
    while (Date.now() < deadline) {
      current = await store.get(dependents, "default", "dependent");
      if (current?.metadata.ownerReferences?.length === 1) break;
      await new Promise<void>((resolve) => setTimeout(resolve, 10));
    }
    assert.deepEqual(current?.metadata.ownerReferences, [ownerReference]);
    assert.ok(await store.get(owners, "default", "owner"));
  } finally {
    stop.abort();
    await running;
  }
});

test("garbage collection reads owner metadata and preserves full objects for updates", async () => {
  class ObservedStore extends MemoryObjectStore {
    ownerProjections = 0;
    override async get(...args: Parameters<MemoryObjectStore["get"]>) {
      const [resource, , name, options] = args;
      if (resource.plural === "configmaps" && name === "owner" && options?.projection !== undefined) this.ownerProjections++;
      return super.get(...args);
    }
  }
  const registry = new ResourceRegistry(), store = new ObservedStore(0);
  const owners = registry.getByPlural("configmaps")!, secrets = registry.getByPlural("secrets")!;
  const owner = { apiVersion: "v1", kind: "ConfigMap", name: "owner", uid: "owner-uid" };
  await store.create(owners, { apiVersion: "v1", kind: "ConfigMap", metadata: { namespace: "ns", name: "owner", uid: "owner-uid" },
    data: { large: "value" } });
  await store.create(secrets, { apiVersion: "v1", kind: "Secret", metadata: { namespace: "ns", name: "child", uid: "child",
    ownerReferences: [owner, { ...owner, name: "missing", uid: "missing" }] }, data: { key: "preserved" } });
  const controller = new GarbageCollectorController(store, registry,
    async (resource, object) => { await store.update(resource, object, object.metadata.resourceVersion); },
    async (resource, object) => { await store.delete(resource, object.metadata.namespace, object.metadata.name!, object.metadata.resourceVersion); });
  const stop = new AbortController(), running = controller.run(stop.signal);
  try {
    const deadline = Date.now() + 5_000;
    for (;;) {
      const child = await store.get(secrets, "ns", "child");
      if (child?.metadata.ownerReferences?.length === 1) {
        assert.deepEqual(child.data, { key: "preserved" });
        assert.deepEqual(child.metadata.ownerReferences, [owner]);
        break;
      }
      if (Date.now() > deadline) assert.fail("garbage collection did not update the child");
      await new Promise<void>((resolve) => setTimeout(resolve, 10));
    }
    assert.ok(store.ownerProjections > 0);
  } finally { stop.abort(); await running; await store.close(); }
});

test("garbage collection skips healthy dependents during sweeps and handles owner changes", { timeout: 8_000 }, async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore(0);
  const resource = registry.getByPlural("configmaps")!;
  const owner = await store.create(resource, { apiVersion: "v1", kind: "ConfigMap", metadata: {
    namespace: "ns", name: "owner", uid: "owner-uid",
  } });
  await store.create(resource, { apiVersion: "v1", kind: "ConfigMap", metadata: {
    namespace: "ns", name: "child", ownerReferences: [{ apiVersion: "v1", kind: "ConfigMap", name: "owner", uid: "owner-uid", blockOwnerDeletion: true }],
  } });
  const controller = new GarbageCollectorController(store, registry,
    async (target, object) => { await store.update(target, object, object.metadata.resourceVersion); },
    async (target, object) => { await store.delete(target, object.metadata.namespace, object.metadata.name!, object.metadata.resourceVersion); });
  const internal = controller as unknown as { synced: boolean; pending: Set<string>; reconcilePromise?: Promise<void>; enqueueAll(): void };
  const stop = new AbortController(), running = controller.run(stop.signal);
  const deadline = Date.now() + 5_000;
  try {
    while (!internal.synced) {
      if (Date.now() > deadline) assert.fail("garbage collector did not sync");
      await new Promise<void>((resolve) => setTimeout(resolve, 10));
    }
    await internal.reconcilePromise;
    internal.enqueueAll();
    assert.equal(internal.pending.size, 0);
    assert.equal(internal.reconcilePromise, undefined);
    await store.update(resource, { ...owner, metadata: { ...owner.metadata,
      deletionTimestamp: "2026-12-21T00:00:00Z", finalizers: [foregroundDeletionFinalizer],
    } }, owner.metadata.resourceVersion);
    for (;;) {
      const [currentOwner, child] = await Promise.all([store.get(resource, "ns", "owner"), store.get(resource, "ns", "child")]);
      if (child === undefined && !currentOwner?.metadata.finalizers?.includes(foregroundDeletionFinalizer)) break;
      if (Date.now() > deadline) assert.fail("foreground owner change did not reach its dependent");
      await new Promise<void>((resolve) => setTimeout(resolve, 10));
    }
  } finally { stop.abort(); await running; await store.close(); }
});

test("garbage collection retires watchers when a custom resource is removed", { timeout: 5_000 }, async () => {
  const registry = new ResourceRegistry();
  registry.registerCustomResourceDefinition({
    apiVersion: "apiextensions.k8s.io/v1", kind: "CustomResourceDefinition",
    metadata: { name: "widgets.example.com" }, spec: {
      group: "example.com", scope: "Namespaced",
      names: { plural: "widgets", singular: "widget", kind: "Widget" },
      versions: [{ name: "v1", served: true, storage: true,
        schema: { openAPIV3Schema: { type: "object" } } }],
    },
  });
  const controller = new GarbageCollectorController(new MemoryObjectStore(), registry, async () => {}, async () => {});
  const internal = controller as unknown as { registryRevision: number };
  const stop = new AbortController(), running = controller.run(stop.signal);
  try {
    const deadline = Date.now() + 2_000;
    while (internal.registryRevision !== registry.openApiV3Revision) {
      if (Date.now() > deadline) assert.fail("garbage collector did not register the custom resource watcher");
      await new Promise<void>((resolve) => setTimeout(resolve, 10));
    }
    await new Promise<void>((resolve) => setTimeout(resolve, 20));
    registry.removeCustomResourceDefinition("widgets.example.com");
    while (internal.registryRevision !== registry.openApiV3Revision) {
      if (Date.now() > deadline) assert.fail("garbage collector did not observe custom resource removal");
      await new Promise<void>((resolve) => setTimeout(resolve, 10));
    }
    await new Promise<void>((resolve) => setTimeout(resolve, 20));
  } finally {
    stop.abort();
    await running;
  }
});
