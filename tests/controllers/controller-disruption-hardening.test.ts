import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../src/api/errors.js";
import { ResourceRegistry, type ResourceDefinition } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { DisruptionBudgetController } from "../../src/cluster/disruption-budget-controller.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

const registry = new ResourceRegistry();
const budgets = registry.getByPlural("poddisruptionbudgets", "policy", "v1")!;
const pods = registry.getByPlural("pods")!;

function budget(name: string, spec: Record<string, unknown>): KubernetesObject {
  return { apiVersion: "policy/v1", kind: "PodDisruptionBudget", metadata: { name, namespace: "default", generation: 1 },
    spec: { selector: { matchLabels: { app: name } }, ...spec } };
}

function pod(app: string, ownerReferences: KubernetesObject["metadata"]["ownerReferences"] = []): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { name: app, namespace: "default", labels: { app }, ownerReferences }, spec: {},
    status: { phase: "Running", conditions: [{ type: "Ready", status: "True" }] } };
}

function controllerFor(store: MemoryObjectStore, errors: unknown[]): () => Promise<void> {
  const controller = new DisruptionBudgetController(store, registry, { onError: (error) => errors.push(error) }) as unknown as {
    reconcile(resource: ResourceDefinition, namespace?: string): Promise<void>;
  };
  return () => controller.reconcile(budgets, "default");
}

test("a budget whose scale cannot be found is written once", async () => {
  const store = new MemoryObjectStore(), errors: unknown[] = [];
  try {
    await store.create(budgets, budget("web", { maxUnavailable: 1 }));
    await store.create(pods, pod("web", [{ apiVersion: "example.com/v1", kind: "Unknown", name: "web", uid: "web-uid", controller: true }]));
    const reconcile = controllerFor(store, errors);
    await reconcile();
    const failed = (await store.get(budgets, "default", "web"))!;
    assert.equal(failed.status?.disruptionsAllowed, 0);
    await reconcile();
    await reconcile();
    assert.equal((await store.get(budgets, "default", "web"))?.metadata.resourceVersion, failed.metadata.resourceVersion);
    assert.equal(errors.length, 3);
  } finally { await store.close(); }
});

test("a conflicting budget is retried without closing it or skipping the next budget", async () => {
  class RacingStore extends MemoryObjectStore {
    conflicts = 1;
    override async update(resource: ResourceDefinition, object: KubernetesObject, version?: string): Promise<KubernetesObject> {
      if (resource === budgets && object.metadata.name === "first" && this.conflicts-- > 0) throw new ApiError("Conflict", "evicted meanwhile");
      return super.update(resource, object, version);
    }
  }
  const store = new RacingStore(), errors: unknown[] = [];
  try {
    for (const name of ["first", "second"]) {
      await store.create(budgets, budget(name, { minAvailable: 0 }));
      await store.create(pods, pod(name));
    }
    const reconcile = controllerFor(store, errors);
    await assert.rejects(reconcile(), /evicted meanwhile/);
    assert.equal((await store.get(budgets, "default", "first"))?.status, undefined);
    assert.equal((await store.get(budgets, "default", "second"))?.status?.disruptionsAllowed, 1);
    await reconcile();
    assert.equal((await store.get(budgets, "default", "first"))?.status?.disruptionsAllowed, 1);
    assert.deepEqual(errors, []);
  } finally { await store.close(); }
});
