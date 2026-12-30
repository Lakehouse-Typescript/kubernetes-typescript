import assert from "node:assert/strict";
import test from "node:test";
import { record } from "../../../src/api/json.js";
import { ResourceRegistry, type ResourceDefinition } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { DisruptionBudgetController } from "../../../src/cluster/disruption-budget-controller.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";
import type { WatchOptions, WatchSubscription } from "../../../src/storage/object-store.js";

class CountingMemoryObjectStore extends MemoryObjectStore {
  listCalls = 0;
  watchCalls = 0;

  override list(resource: ResourceDefinition, namespace?: string) {
    this.listCalls += 1;
    return super.list(resource, namespace);
  }

  override watch(options: WatchOptions): Promise<WatchSubscription> {
    this.watchCalls += 1;
    return super.watch(options);
  }
}

async function waitUntil(predicate: () => boolean | Promise<boolean>): Promise<void> {
  const deadline = Date.now() + 1_000;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
  assert.fail("condition was not met before timeout");
}

function readyPod(resource: ResourceDefinition, name: string): KubernetesObject {
  return {
    apiVersion: resource.apiVersion,
    kind: resource.kind,
    metadata: { name, namespace: "default", labels: { app: "web" } },
    status: { phase: "Running", conditions: [{ type: "Ready", status: "True" }] },
  };
}

test("disruption budgets recalculate from Pod watches without one-second polling", async () => {
  const registry = new ResourceRegistry();
  const budgetResource = registry.getByPlural("poddisruptionbudgets", "policy", "v1");
  const podResource = registry.getByPlural("pods");
  assert.ok(budgetResource);
  assert.ok(podResource);

  const store = new CountingMemoryObjectStore();
  await store.create(budgetResource, {
    apiVersion: budgetResource.apiVersion,
    kind: budgetResource.kind,
    metadata: { name: "web", namespace: "default" },
    spec: { minAvailable: 1, selector: { matchLabels: { app: "web" } } },
  });
  await store.create(podResource, readyPod(podResource, "web-0"));
  await store.create(podResource, readyPod(podResource, "web-1"));

  const controller = new DisruptionBudgetController(store, registry);
  const abortController = new AbortController();
  const running = controller.run(abortController.signal);
  try {
    await waitUntil(async () => {
      const budget = await store.get(budgetResource, "default", "web");
      return record(budget?.status)?.disruptionsAllowed === 1;
    });
    assert.ok(store.watchCalls >= 2);
    await new Promise((resolve) => setTimeout(resolve, 30));
    const stableListCount = store.listCalls;
    await new Promise((resolve) => setTimeout(resolve, 1_050));
    assert.equal(store.listCalls, stableListCount);
    const listsAfterInitialReconcile = store.listCalls;

    const pod = await store.get(podResource, "default", "web-1");
    assert.ok(pod);
    const unreadyPod = structuredClone(pod);
    unreadyPod.status = { phase: "Running", conditions: [{ type: "Ready", status: "False" }] };
    await store.update(podResource, unreadyPod, pod.metadata.resourceVersion);

    await waitUntil(async () => {
      const budget = await store.get(budgetResource, "default", "web");
      return record(budget?.status)?.disruptionsAllowed === 0;
    });
    assert.ok(store.listCalls > listsAfterInitialReconcile);
  } finally {
    abortController.abort();
    await running;
  }
});

test("percentage budgets use the owning Deployment scale and expire old disruptions", async (context) => {
  const now = Date.now();
  context.mock.method(Date, "now", () => now);
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const budgets = registry.getByPlural("poddisruptionbudgets", "policy", "v1")!, pods = registry.getByPlural("pods")!;
  const deployments = registry.getByPlural("deployments", "apps", "v1")!, sets = registry.getByPlural("replicasets", "apps", "v1")!;
  const controller = new DisruptionBudgetController(store, registry) as unknown as {
    reconcile(resource: ResourceDefinition, namespace?: string): Promise<void>;
  };
  try {
    await store.create(deployments, { apiVersion: "apps/v1", kind: "Deployment", metadata: { name: "web", namespace: "default", uid: "deployment" },
      spec: { replicas: 4 } });
    for (const name of ["old", "new"]) {
      await store.create(sets, { apiVersion: "apps/v1", kind: "ReplicaSet", metadata: { name, namespace: "default", uid: name,
        ownerReferences: [{ apiVersion: "apps/v1", kind: "Deployment", name: "web", uid: "deployment", controller: true }] }, spec: { replicas: 2 } });
    }
    for (let index = 0; index < 4; index++) {
      const owner = index < 2 ? "old" : "new";
      const pod = readyPod(pods, "web-" + index);
      pod.metadata.ownerReferences = [{ apiVersion: "apps/v1", kind: "ReplicaSet", name: owner, uid: owner, controller: true }];
      if (index === 0) (pod.status!.conditions as unknown[]).push({ type: "DisruptionTarget", status: "True",
        reason: "EvictionByEvictionAPI", lastTransitionTime: new Date(now - 121_000).toISOString() });
      await store.create(pods, pod);
    }
    await store.create(budgets, { apiVersion: "policy/v1", kind: "PodDisruptionBudget", metadata: { name: "web", namespace: "default" },
      spec: { maxUnavailable: "25%", selector: { matchExpressions: [{ key: "app", operator: "In", values: ["web"] }] } },
      status: { disruptedPods: { "web-1": new Date(now - 121_000).toISOString(), "web-2": new Date(now - 10_000).toISOString() } } });
    await controller.reconcile(budgets, "default");
    const budget = (await store.get(budgets, "default", "web"))!;
    assert.equal(budget.status?.expectedPods, 4);
    assert.equal(budget.status?.desiredHealthy, 3);
    assert.equal(budget.status?.currentHealthy, 3);
    assert.equal(budget.status?.disruptionsAllowed, 0);
    assert.deepEqual(budget.status?.disruptedPods, { "web-2": new Date(now - 10_000).toISOString() });
    const pod = (await store.get(pods, "default", "web-0"))!;
    assert.equal((pod.status?.conditions as Array<{ type: string; status: string }>).find((entry) => entry.type === "DisruptionTarget")?.status, "False");
  } finally { await store.close(); }
});

test("invalid budgets fail closed and recover when their specification changes", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore(), errors: unknown[] = [];
  const budgets = registry.getByPlural("poddisruptionbudgets", "policy", "v1")!, pods = registry.getByPlural("pods")!;
  const controller = new DisruptionBudgetController(store, registry, { onError: (error) => errors.push(error) }) as unknown as {
    reconcile(resource: ResourceDefinition, namespace?: string): Promise<void>;
  };
  try {
    await store.create(pods, readyPod(pods, "web-0"));
    await store.create(budgets, { apiVersion: "policy/v1", kind: "PodDisruptionBudget", metadata: { name: "web", namespace: "default" },
      spec: { minAvailable: 1, maxUnavailable: 1, selector: { matchLabels: { app: "web" } } } });
    await controller.reconcile(budgets);
    const failed = (await store.get(budgets, "default", "web"))!;
    assert.equal(failed.status?.disruptionsAllowed, 0);
    assert.equal((failed.status?.conditions as Array<{ reason: string }>)[0]?.reason, "SyncFailed");
    assert.match(String(errors[0]), /cannot both be set/);
    await store.update(budgets, { ...failed, spec: { minAvailable: 0, selector: { matchLabels: { app: "web" } } } });
    await controller.reconcile(budgets);
    const recovered = (await store.get(budgets, "default", "web"))!;
    assert.equal(recovered.status?.disruptionsAllowed, 1);
    assert.equal((recovered.status?.conditions as Array<{ reason: string }>)[0]?.reason, "SufficientPods");
  } finally { await store.close(); }
});

test("disruption budget reconciliation uses its default error reporter", async (context) => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const errors: unknown[][] = [];
  context.mock.method(console, "error", (...args: unknown[]) => { errors.push(args); });
  const controller = new DisruptionBudgetController(store, registry) as unknown as {
    reportError(error: unknown): void;
  };
  const failure = new Error("reconciliation failed");
  try {
    controller.reportError(failure);
    assert.deepEqual(errors, [["PodDisruptionBudget reconciliation failed", failure]]);
  } finally { await store.close(); }
});
