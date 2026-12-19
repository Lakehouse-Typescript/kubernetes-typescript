import assert from "node:assert/strict";
import test from "node:test";
import { record } from "../src/api/json.js";
import { ResourceRegistry, type ResourceDefinition } from "../src/api/resources.js";
import type { KubernetesObject } from "../src/api/types.js";
import { DisruptionBudgetController } from "../src/cluster/disruption-budget-controller.js";
import { MemoryObjectStore } from "../src/storage/memory-object-store.js";
import type { WatchOptions, WatchSubscription } from "../src/storage/object-store.js";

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
