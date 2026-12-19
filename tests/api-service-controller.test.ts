import assert from "node:assert/strict";
import { setTimeout as delay } from "node:timers/promises";
import test from "node:test";
import { ApiError } from "../src/api/errors.js";
import { ResourceRegistry, type ResourceDefinition } from "../src/api/resources.js";
import type { KubernetesObject } from "../src/api/types.js";
import { ApiServiceAvailabilityController } from "../src/cluster/api-service-controller.js";
import { MemoryObjectStore } from "../src/storage/memory-object-store.js";

test("APIService availability retries conflicts and preserves transition times", async () => {
  class ConflictStore extends MemoryObjectStore {
    conflict = false;
    override async update(resource: ResourceDefinition, object: KubernetesObject, version?: string): Promise<KubernetesObject> {
      if (this.conflict) { this.conflict = false; throw new ApiError("Conflict", "changed"); }
      return super.update(resource, object, version);
    }
  }
  const registry = new ResourceRegistry(), store = new ConflictStore();
  const resource = registry.getByPlural("apiservices", "apiregistration.k8s.io", "v1")!;
  const apiService = await store.create(resource, { apiVersion: "apiregistration.k8s.io/v1", kind: "APIService",
    metadata: { name: "v1.example.com" }, spec: { group: "example.com", version: "v1" },
    status: { conditions: [{ type: "Other", status: "True" }] } });
  const controller = new ApiServiceAvailabilityController(store, registry, async () => ({ available: true, reason: "Passed", message: "ready" }));
  const reconcile = (controller as unknown as { reconcileStatus(resource: ResourceDefinition, service: KubernetesObject,
    result: { available: boolean; reason: string; message: string }): Promise<void> }).reconcileStatus.bind(controller);
  const result = { available: true, reason: "Passed", message: "ready" };
  try {
    store.conflict = true;
    await reconcile(resource, apiService, result);
    const current = (await store.get(resource, undefined, "v1.example.com"))!;
    const conditions = current.status?.conditions as Array<{ type: string; status: string; lastTransitionTime?: string }>;
    assert.equal(conditions[0]?.type, "Other");
    assert.equal(conditions[1]?.status, "True");
    await reconcile(resource, current, { ...result, message: "still ready" });
    const updated = (await store.get(resource, undefined, "v1.example.com"))!;
    assert.equal((updated.status?.conditions as typeof conditions)[1]?.lastTransitionTime, conditions[1]?.lastTransitionTime);
    await store.update(resource, { ...updated, spec: { group: "changed.example.com", version: "v1" } });
    await reconcile(resource, updated, { available: false, reason: "Failed", message: "old result" });
    assert.equal((await store.get(resource, undefined, "v1.example.com"))?.status?.conditions instanceof Array, true);
    assert.equal((await store.get(resource, undefined, "v1.example.com"))?.metadata.resourceVersion, String(Number(updated.metadata.resourceVersion) + 1));
  } finally { await store.close(); }
});

test("APIService probes publish failures and recover on resync", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore(), stop = new AbortController();
  const resource = registry.getByPlural("apiservices", "apiregistration.k8s.io", "v1")!;
  await store.create(resource, { apiVersion: "apiregistration.k8s.io/v1", kind: "APIService", metadata: { name: "v1.example.com" }, spec: {} });
  let probes = 0;
  const errors: unknown[] = [];
  const running = new ApiServiceAvailabilityController(store, registry, async () => {
    if (probes++ === 0) throw new Error("discovery unavailable");
    return { available: true, reason: "Passed", message: "ready" };
  }, { resyncIntervalMs: 20, onError: (error) => errors.push(error) }).run(stop.signal);
  const waitFor = async (status: string) => {
    const deadline = Date.now() + 5000;
    while (true) {
      const conditions = (await store.get(resource, undefined, "v1.example.com"))?.status?.conditions as Array<{ status: string }> | undefined;
      if (conditions?.[0]?.status === status) return;
      if (Date.now() > deadline) assert.fail("APIService status did not converge");
      await delay(5);
    }
  };
  try {
    await waitFor("False");
    await waitFor("True");
    assert.equal(errors.length, 1);
  } finally { stop.abort(); await running; await store.close(); }
});
