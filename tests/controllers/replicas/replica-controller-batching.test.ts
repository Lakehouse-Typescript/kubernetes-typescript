import assert from "node:assert/strict";
import test from "node:test";
import { ApiError, namespaceTerminating } from "../../../src/api/errors.js";
import { ResourceRegistry, type ResourceDefinition } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { ReplicaController } from "../../../src/cluster/replica-controller.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

for (const terminating of [true, false]) {
  test(`replica creation handles ${terminating ? "a terminating namespace" : "other forbidden requests"}`, { timeout: 10_000 }, async () => {
    const registry = new ResourceRegistry();
    const replicaSets = registry.getByPlural("replicasets", "apps", "v1")!;
    let attempts = 0;
    class RejectingStore extends MemoryObjectStore {
      override async create(resource: ResourceDefinition, object: KubernetesObject): Promise<KubernetesObject> {
        if (resource.plural === "pods") {
          attempts += 1;
          throw terminating ? namespaceTerminating("retiring") : new ApiError("Forbidden", "creation denied");
        }
        return super.create(resource, object);
      }
    }
    const store = new RejectingStore();
    await store.create(replicaSets, {
      apiVersion: "apps/v1", kind: "ReplicaSet", metadata: { name: "web", namespace: "retiring", uid: "web-uid" },
      spec: { replicas: 2, selector: { matchLabels: { app: "web" } }, template: {
        metadata: { labels: { app: "web" } }, spec: { containers: [{ name: "web", image: "example" }] },
      } },
    });
    const errors: unknown[] = [];
    const stop = new AbortController();
    const running = new ReplicaController(store, registry, { onError: (error) => errors.push(error) }).run(stop.signal);
    try {
      const deadline = Date.now() + 5_000;
      for (;;) {
        const current = await store.get(replicaSets, "retiring", "web");
        if (attempts > 0 && current?.status !== undefined) {
          const conditions = current.status.conditions as Array<{ type: string; reason: string }> | undefined;
          assert.equal(conditions?.some((condition) => condition.type === "ReplicaFailure") ?? false, !terminating);
          assert.equal(errors.length > 0, !terminating);
          break;
        }
        if (Date.now() > deadline) assert.fail("ReplicaSet status was not updated");
        await new Promise<void>((resolve) => setTimeout(resolve, 10));
      }
    } finally {
      stop.abort();
      await running;
    }
  });
}

test("a large replica scale-up yields to changes to its controller", { timeout: 10_000 }, async () => {
  const registry = new ResourceRegistry();
  const replicaSets = registry.getByPlural("replicasets", "apps", "v1")!;
  const pods = registry.getByPlural("pods")!;
  let created = 0;
  let scaleDown!: () => void;
  let scaleDownFailed!: (error: unknown) => void;
  const scaledDown = new Promise<void>((resolve, reject) => {
    scaleDown = resolve;
    scaleDownFailed = reject;
  });
  class ScalingStore extends MemoryObjectStore {
    override async create(resource: ResourceDefinition, object: KubernetesObject): Promise<KubernetesObject> {
      const result = await super.create(resource, object);
      if (resource.plural === "pods" && ++created === 1) {
        setImmediate(() => {
          void (async () => {
            const current = (await this.get(replicaSets, "default", "web"))!;
            current.spec = { ...current.spec, replicas: 0 };
            await this.update(replicaSets, current, current.metadata.resourceVersion);
            scaleDown();
          })().catch(scaleDownFailed);
        });
      }
      return result;
    }
  }
  const store = new ScalingStore();
  await store.create(replicaSets, {
    apiVersion: "apps/v1", kind: "ReplicaSet",
    metadata: { name: "web", namespace: "default", uid: "web-uid" },
    spec: {
      replicas: 80, selector: { matchLabels: { app: "web" } },
      template: { metadata: { labels: { app: "web" } }, spec: { containers: [{ name: "web", image: "example" }] } },
    },
  });
  const stop = new AbortController();
  const errors: unknown[] = [];
  const controller = new ReplicaController(store, registry, { onError: (error) => errors.push(error) }).run(stop.signal);
  try {
    await scaledDown;
    const deadline = Date.now() + 5_000;
    while ((await store.list(pods, "default")).items.length !== 0) {
      if (Date.now() > deadline) assert.fail("Pods were not removed after scaling down");
      await new Promise<void>((resolve) => setTimeout(resolve, 10));
    }
    assert.ok(created > 0 && created < 80, `Created ${created} Pods before observing the scale-down`);
    assert.deepEqual(errors, []);
  } finally {
    stop.abort();
    await controller;
  }
});

test("ReplicaSet selectors validate and evaluate all supported match expressions", async () => {
  const registry = new ResourceRegistry();
  const replicaSets = registry.getByPlural("replicasets", "apps", "v1")!;
  const store = new MemoryObjectStore();
  const controller = new ReplicaController(store, registry) as unknown as {
    reconcile(namespace?: string): Promise<void>;
  };
  try {
    await store.create(replicaSets, {
      apiVersion: "apps/v1", kind: "ReplicaSet", metadata: { name: "web", namespace: "ns", uid: "web-uid" },
      spec: { replicas: 0, selector: { matchLabels: { app: "web" }, matchExpressions: [
        { key: "tier", operator: "In", values: ["backend"] },
        { key: "zone", operator: "NotIn", values: ["west"] },
        { key: "app", operator: "Exists" },
        { key: "missing", operator: "DoesNotExist" },
      ] }, template: { metadata: { labels: { app: "web", tier: "backend", zone: "east" } },
        spec: { containers: [{ name: "web", image: "example" }] } } },
    });
    await controller.reconcile("ns");
    assert.equal((await store.get(replicaSets, "ns", "web"))?.status?.replicas, 0);
  } finally { await store.close(); }
});
