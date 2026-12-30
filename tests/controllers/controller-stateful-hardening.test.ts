import assert from "node:assert/strict";
import test from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { ApiError } from "../../src/api/errors.js";
import { ResourceRegistry, type ResourceDefinition } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { StatefulSetController } from "../../src/cluster/stateful-set-controller.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

const registry = new ResourceRegistry();
const resources = {
  statefulSets: registry.getByPlural("statefulsets", "apps", "v1")!, pods: registry.getByPlural("pods")!,
  claims: registry.getByPlural("persistentvolumeclaims")!, revisions: registry.getByPlural("controllerrevisions", "apps", "v1")!,
};

class TestStore extends MemoryObjectStore {
  rejected: string | undefined;
  lists = 0;

  override async list(...args: Parameters<MemoryObjectStore["list"]>): ReturnType<MemoryObjectStore["list"]> {
    this.lists += 1;
    return super.list(...args);
  }

  override async create(resource: ResourceDefinition, object: KubernetesObject): Promise<KubernetesObject> {
    if (resource === resources.pods && object.metadata.name === this.rejected) throw new ApiError("Forbidden", "exceeded quota");
    const metadata = { ...object.metadata, uid: object.metadata.uid ?? `${resource.plural}-${object.metadata.name}` };
    return super.create(resource, { ...object, metadata });
  }
}

function statefulSet(name: string, spec: Record<string, unknown> = {}): KubernetesObject {
  return { apiVersion: "apps/v1", kind: "StatefulSet", metadata: { name, namespace: "default", generation: 1 }, spec: {
    replicas: 3, serviceName: name, selector: { matchLabels: { app: name } },
    template: { metadata: { labels: { app: name } }, spec: { containers: [{ name: "main", image: "image" }] } },
    volumeClaimTemplates: [{ metadata: { name: "data" }, spec: { accessModes: ["ReadWriteOnce"] } }], ...spec } };
}

function reconciler(store: MemoryObjectStore, errors: unknown[]): () => Promise<void> {
  const controller = new StatefulSetController(store, registry, { onError: (error) => errors.push(error) }) as unknown as {
    reconcile(signal: AbortSignal, resources: unknown, namespace?: string): Promise<void>;
  };
  return () => controller.reconcile(new AbortController().signal, resources, "default");
}

test("an ordered StatefulSet creates the claims of a Pod together with that Pod", async () => {
  const store = new TestStore(), errors: unknown[] = [];
  try {
    await store.create(resources.statefulSets, statefulSet("web"));
    const reconcile = reconciler(store, errors);
    await reconcile();
    await reconcile();
    assert.deepEqual((await store.list(resources.claims)).items.map((claim) => claim.metadata.name), ["data-web-0"]);
    // The claim of a Pod that has not started comes back.
    await store.delete(resources.claims, "default", "data-web-0");
    await reconcile();
    assert.deepEqual((await store.list(resources.claims)).items.map((claim) => claim.metadata.name), ["data-web-0"]);
    assert.deepEqual(errors, []);
  } finally { await store.close(); }
});

test("a rejected Pod does not keep the status of a StatefulSet stale", async () => {
  const store = new TestStore(), errors: unknown[] = [];
  try {
    store.rejected = "web-2";
    await store.create(resources.statefulSets, statefulSet("web", { podManagementPolicy: "Parallel" }));
    await reconciler(store, errors)();
    const status = (await store.get(resources.statefulSets, "default", "web"))?.status;
    assert.equal(status?.observedGeneration, 1);
    assert.equal(status?.replicas, 2);
    assert.equal(errors.length, 1);
  } finally { await store.close(); }
});

test("the first pass over many StatefulSets does not list the namespace for each of them", async () => {
  const store = new TestStore(), errors: unknown[] = [];
  try {
    for (let index = 0; index < 20; index += 1) await store.create(resources.statefulSets, statefulSet(`set-${index}`));
    store.lists = 0;
    await reconciler(store, errors)();
    assert.equal(store.lists, 4);
    assert.deepEqual(errors, []);
  } finally { await store.close(); }
});

test("a Pod becomes available as soon as minReadySeconds have passed", { timeout: 10_000 }, async () => {
  const store = new TestStore(), errors: unknown[] = [], stop = new AbortController();
  try {
    await store.create(resources.statefulSets, statefulSet("web", { replicas: 1, minReadySeconds: 1 }));
    const controller = new StatefulSetController(store, registry, { onError: (error) => errors.push(error) });
    const running = controller.run(stop.signal);
    const deadline = performance.now() + 4_000;
    let pod: KubernetesObject | undefined;
    while ((pod = await store.get(resources.pods, "default", "web-0")) === undefined) await delay(10);
    await store.update(resources.pods, { ...pod, status: { phase: "Running",
      conditions: [{ type: "Ready", status: "True", lastTransitionTime: new Date().toISOString() }] } }, pod.metadata.resourceVersion);
    while ((await store.get(resources.statefulSets, "default", "web"))?.status?.availableReplicas !== 1) {
      assert.ok(performance.now() < deadline, "the Pod did not become available in time");
      await delay(20);
    }
    stop.abort();
    await running;
    assert.deepEqual(errors, []);
  } finally { stop.abort(); await store.close(); }
});
