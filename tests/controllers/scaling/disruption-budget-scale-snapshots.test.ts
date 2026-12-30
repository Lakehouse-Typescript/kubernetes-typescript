import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry, type ResourceDefinition } from "../../../src/api/resources.js";
import { DisruptionBudgetController } from "../../../src/cluster/disruption-budget-controller.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

class CountingStore extends MemoryObjectStore {
  gets: Record<string, number> = {};
  failDeployments = false;

  override async get(resource: ResourceDefinition, namespace: string | undefined, name: string) {
    this.gets[resource.plural] = (this.gets[resource.plural] ?? 0) + 1;
    if (this.failDeployments && resource.plural === "deployments") throw new Error("scale unavailable");
    return super.get(resource, namespace, name);
  }
}

function fixture() {
  const registry = new ResourceRegistry(), store = new CountingStore(0), errors: unknown[] = [];
  const budgets = registry.getByPlural("poddisruptionbudgets", "policy", "v1")!;
  const pods = registry.getByPlural("pods")!;
  const sets = registry.getByPlural("replicasets", "apps", "v1")!;
  const deployments = registry.getByPlural("deployments", "apps", "v1")!;
  const controller = new DisruptionBudgetController(store, registry, { onError: (error) => errors.push(error) }) as unknown as {
    reconcile(resource: ResourceDefinition, namespace?: string): Promise<void>;
  };
  const reference = (kind: string, name: string, uid: string) => ({ apiVersion: "apps/v1", kind, name, uid, controller: true });
  async function addNamespace(namespace: string) {
    await store.create(deployments, { apiVersion: "apps/v1", kind: "Deployment",
      metadata: { namespace, name: "web", uid: `${namespace}-web` }, spec: { replicas: 6 } });
    for (const name of ["old", "new"]) {
      await store.create(sets, { apiVersion: "apps/v1", kind: "ReplicaSet",
        metadata: { namespace, name, uid: `${namespace}-${name}`, ownerReferences: [reference("Deployment", "web", `${namespace}-web`)] },
        spec: { replicas: 3 } });
    }
    for (let index = 0; index < 6; index++) {
      const name = index < 3 ? "old" : "new";
      await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { namespace, name: `pod-${index}`, labels: { app: "web" },
        ownerReferences: [reference("ReplicaSet", name, `${namespace}-${name}`)] },
      status: { phase: "Running", conditions: [{ type: "Ready", status: "True" }] } });
    }
    for (const name of ["first", "second"]) {
      await store.create(budgets, { apiVersion: "policy/v1", kind: "PodDisruptionBudget", metadata: { namespace, name },
        spec: { maxUnavailable: "50%", selector: { matchLabels: { app: "web" } } } });
    }
  }
  return { store, errors, budgets, pods, sets, deployments, controller, reference, addNamespace };
}

test("disruption budgets share controller scales within each pass and refresh them on the next pass", async () => {
  const f = fixture();
  try {
    await f.addNamespace("one");
    await f.addNamespace("two");
    await f.controller.reconcile(f.budgets);
    assert.deepEqual(f.errors, []);
    assert.equal(f.store.gets.replicasets, 4);
    assert.equal(f.store.gets.deployments, 2);
    const deployment = (await f.store.get(f.deployments, "one", "web"))!;
    await f.store.update(f.deployments, { ...deployment, spec: { replicas: 8 } }, deployment.metadata.resourceVersion);
    f.store.gets = {};
    await f.controller.reconcile(f.budgets);
    assert.equal(f.store.gets.replicasets, 4);
    assert.equal(f.store.gets.deployments, 2);
    for (const name of ["first", "second"]) {
      assert.equal((await f.store.get(f.budgets, "one", name))?.status?.expectedPods, 8);
      assert.equal((await f.store.get(f.budgets, "two", name))?.status?.expectedPods, 6);
    }
  } finally { await f.store.close(); }
});

test("disruption budget scale failures and mismatched owners remain fail-closed and recover", async () => {
  const f = fixture();
  try {
    await f.addNamespace("ns");
    f.store.failDeployments = true;
    await f.controller.reconcile(f.budgets, "ns");
    assert.equal(f.store.gets.deployments, 1);
    assert.equal(f.errors.length, 2);
    for (const name of ["first", "second"]) {
      const budget = (await f.store.get(f.budgets, "ns", name))!;
      assert.equal(budget.status?.disruptionsAllowed, 0);
      assert.equal((budget.status?.conditions as Array<{ reason: string }>)[0]?.reason, "SyncFailed");
    }
    f.store.failDeployments = false;
    const bad = await f.store.create(f.pods, { apiVersion: "v1", kind: "Pod", metadata: { namespace: "ns", name: "bad",
      labels: { app: "bad" }, ownerReferences: [f.reference("ReplicaSet", "old", "wrong-uid")] } });
    assert.ok(bad);
    await f.store.create(f.budgets, { apiVersion: "policy/v1", kind: "PodDisruptionBudget", metadata: { namespace: "ns", name: "bad" },
      spec: { maxUnavailable: "50%", selector: { matchLabels: { app: "bad" } } } });
    f.errors.length = 0;
    await f.controller.reconcile(f.budgets, "ns");
    assert.equal(f.errors.length, 1);
    assert.match(String(f.errors[0]), /could not determine the scale/);
    assert.equal((await f.store.get(f.budgets, "ns", "first"))?.status?.expectedPods, 6);
    assert.equal((await f.store.get(f.budgets, "ns", "bad"))?.status?.disruptionsAllowed, 0);
  } finally { await f.store.close(); }
});
