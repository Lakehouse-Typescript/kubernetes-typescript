import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry, type ResourceDefinition } from "../src/api/resources.js";
import type { KubernetesObject } from "../src/api/types.js";
import { DisruptionBudgetController } from "../src/cluster/disruption-budget-controller.js";
import { MemoryObjectStore } from "../src/storage/memory-object-store.js";
import type { StoreChange, WatchOptions, WatchSubscription } from "../src/storage/object-store.js";

function privateController(controller: DisruptionBudgetController) {
  return controller as unknown as {
    reconcile(resource: ResourceDefinition, namespace?: string): Promise<void>;
    reportError(error: unknown): void;
    budgetSpecChanged(change: StoreChange, knownSpecs: Map<string, unknown>): boolean;
    failClosed(resource: ResourceDefinition, budget: KubernetesObject, error: unknown): Promise<void>;
    reconcileBudget(resource: ResourceDefinition, budget: KubernetesObject, pods: KubernetesObject[]): Promise<void>;
    calculateDesiredHealthy(budget: KubernetesObject, spec: Record<string, unknown>, pods: KubernetesObject[]): Promise<{ expectedPods: number; desiredHealthy: number }>;
    watchResource(
      resource: ResourceDefinition,
      budgetsResource: ResourceDefinition,
      queue: { requestInitial(changes: StoreChange[]): void; requestChange(change: StoreChange): void; request(): void },
      signal: AbortSignal,
    ): Promise<void>;
  };
}

function pod(
  name: string,
  namespace: string,
  labels: unknown,
  ready: boolean,
  phase = "Running",
  ownerReferences?: unknown,
): KubernetesObject {
  return {
    apiVersion: "v1", kind: "Pod",
    metadata: { name, namespace, labels, ...(ownerReferences === undefined ? {} : { ownerReferences }) },
    status: { phase, conditions: [{ type: "Ready", status: ready ? "True" : "False" }] },
  };
}

test("disruption budget selectors cover labels and expression operators", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const budgets = registry.getByPlural("poddisruptionbudgets", "policy", "v1")!;
  const pods = registry.getByPlural("pods")!;
  const controller = privateController(new DisruptionBudgetController(store, registry));
  const selectors: Array<{ value: unknown; healthy: number }> = [
    { value: undefined, healthy: 0 },
    { value: null, healthy: 0 },
    { value: "invalid", healthy: 0 },
    { value: {}, healthy: 3 },
    { value: { matchLabels: "invalid" }, healthy: 3 },
    { value: { matchLabels: { app: "web" } }, healthy: 1 },
    { value: { matchLabels: { app: 1 } }, healthy: 0 },
    { value: { matchExpressions: {} }, healthy: 3 },
    { value: { matchExpressions: [null] }, healthy: 0 },
    { value: { matchExpressions: [{ operator: "Exists" }] }, healthy: 0 },
    { value: { matchExpressions: [{ key: "app", operator: "In", values: ["web", 1] }] }, healthy: 1 },
    { value: { matchExpressions: [{ key: "missing", operator: "In", values: ["web"] }] }, healthy: 0 },
    { value: { matchExpressions: [{ key: "app", operator: "NotIn", values: ["web"] }] }, healthy: 2 },
    { value: { matchExpressions: [{ key: "app", operator: "NotIn", values: ["client"] }] }, healthy: 3 },
    { value: { matchExpressions: [{ key: "app", operator: "Exists" }] }, healthy: 1 },
    { value: { matchExpressions: [{ key: "missing", operator: "Exists" }] }, healthy: 0 },
    { value: { matchExpressions: [{ key: "app", operator: "DoesNotExist" }] }, healthy: 2 },
    { value: { matchExpressions: [{ key: "app", operator: "DoesNotExist" }] }, healthy: 2 },
    { value: { matchExpressions: [{ key: "app", operator: "Unsupported" }] }, healthy: 0 },
  ];
  try {
    for (const [index, selector] of selectors.entries()) {
      const namespace = `selector-${index}`;
      await store.create(pods, pod("ready-web", namespace, { app: "web" }, true));
      await store.create(pods, pod("unready-client", namespace, { app: "client" }, false));
      await store.create(pods, pod("terminal-web", namespace, { app: "web" }, true, "Succeeded"));
      await store.create(pods, pod("ready-unlabeled", namespace, "invalid", true));
      await store.create(pods, pod("ready-nonstring-label", namespace, { app: 7 }, true));
      await store.create(budgets, {
        apiVersion: "policy/v1", kind: "PodDisruptionBudget", metadata: { name: "web", namespace, generation: 2 },
        spec: { ...(selector.value === undefined ? {} : { selector: selector.value }) },
      });
      await controller.reconcile(budgets, namespace);
      const result = await store.get(budgets, namespace, "web");
      assert.equal(result?.status?.currentHealthy, selector.healthy, `selector case ${index}`);
    }
  } finally {
    await store.close();
  }
});

test("disruption budgets clear stale targets and retain protected conditions", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const budgets = registry.getByPlural("poddisruptionbudgets", "policy", "v1")!;
  const pods = registry.getByPlural("pods")!;
  const controller = privateController(new DisruptionBudgetController(store, registry));
  const staleTime = "2000-01-01T00:00:00Z";
  const futureTime = "2099-01-01T00:00:00Z";
  const target = (status: string, reason: string, time: string) => ({
    type: "DisruptionTarget", status, reason, message: "pending", lastTransitionTime: time,
  });
  try {
    const cases: Array<{ name: string; phase?: string; deleting?: boolean; condition: Record<string, unknown>; cleared: boolean }> = [
      { name: "stale", condition: target("True", "EvictionByEvictionAPI", staleTime), cleared: true },
      { name: "invalid-time", condition: target("True", "EvictionByEvictionAPI", "invalid"), cleared: true },
      { name: "future", condition: target("True", "EvictionByEvictionAPI", futureTime), cleared: false },
      { name: "kubelet", condition: target("True", "TerminationByKubelet", staleTime), cleared: false },
      { name: "false", condition: target("False", "", staleTime), cleared: false },
      { name: "terminal", phase: "Failed", condition: target("True", "EvictionByEvictionAPI", staleTime), cleared: false },
      { name: "succeeded", phase: "Succeeded", condition: target("True", "EvictionByEvictionAPI", staleTime), cleared: false },
      { name: "deleting", deleting: true, condition: target("True", "EvictionByEvictionAPI", staleTime), cleared: false },
    ];
    for (const entry of cases) {
      const value = pod(entry.name, "default", { app: "web" }, true, entry.phase ?? "Running");
      if (entry.deleting) value.metadata.deletionTimestamp = new Date().toISOString();
      value.metadata.generation = 4;
      value.status = { phase: entry.phase ?? "Running", conditions: entry.name === "stale" ? [null, entry.condition] : [entry.condition] };
      await store.create(pods, value);
    }
    await store.create(budgets, { apiVersion: "policy/v1", kind: "PodDisruptionBudget", metadata: { name: "web", namespace: "default" },
      spec: { minAvailable: 0, selector: { matchLabels: { app: "web" } } } });
    await controller.reconcile(budgets, "default");
    for (const entry of cases) {
      const value = await store.get(pods, "default", entry.name);
      const condition = (value?.status?.conditions as Array<Record<string, unknown>> | undefined)?.[0];
      assert.equal(condition?.status === "False" && condition.message === "", entry.cleared, entry.name);
      if (entry.cleared) assert.equal(condition?.observedGeneration, 4);
    }
  } finally {
    await store.close();
  }
});

test("disruption budget percentages use controller scales and reject malformed values", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore(), errors: unknown[] = [];
  const budgets = registry.getByPlural("poddisruptionbudgets", "policy", "v1")!;
  const pods = registry.getByPlural("pods")!;
  const deployments = registry.getByPlural("deployments", "apps", "v1")!;
  const sets = registry.getByPlural("statefulsets", "apps", "v1")!;
  const jobs = registry.getByPlural("jobs", "batch", "v1")!;
  const daemonSets = registry.getByPlural("daemonsets", "apps", "v1")!;
  const replicationControllers = registry.getByPlural("replicationcontrollers")!;
  const controller = privateController(new DisruptionBudgetController(store, registry, { onError: (error) => errors.push(error) }));
  try {
    const scales: Array<{ resource: ResourceDefinition; object: KubernetesObject; owner: Record<string, unknown> }> = [
      { resource: deployments, object: { apiVersion: "apps/v1", kind: "Deployment", metadata: { name: "deployment", namespace: "default", uid: "deployment" }, spec: { replicas: 3 } },
        owner: { apiVersion: "apps/v1", kind: "Deployment", name: "deployment", uid: "deployment", controller: true } },
      { resource: sets, object: { apiVersion: "apps/v1", kind: "StatefulSet", metadata: { name: "stateful", namespace: "default" }, spec: {} },
        owner: { apiVersion: "apps/v1", kind: "StatefulSet", name: "stateful", controller: true } },
      { resource: jobs, object: { apiVersion: "batch/v1", kind: "Job", metadata: { name: "job", namespace: "default" }, spec: {} },
        owner: { apiVersion: "batch/v1", kind: "Job", name: "job", controller: true } },
      { resource: daemonSets, object: { apiVersion: "apps/v1", kind: "DaemonSet", metadata: { name: "daemon", namespace: "default" }, status: { desiredNumberScheduled: 2 } },
        owner: { apiVersion: "apps/v1", kind: "DaemonSet", name: "daemon", controller: true } },
      { resource: replicationControllers, object: { apiVersion: "v1", kind: "ReplicationController", metadata: { name: "legacy", namespace: "default", uid: "legacy" }, spec: { replicas: 1 } },
        owner: { kind: "ReplicationController", name: "legacy", uid: "legacy", controller: true } },
    ];
    for (const scale of scales) {
      await store.create(scale.resource, scale.object);
      await store.create(pods, pod(String(scale.owner.name), "default", { app: "web" }, true, "Running", [scale.owner]));
    }
    await store.create(budgets, { apiVersion: "policy/v1", kind: "PodDisruptionBudget", metadata: { name: "scaled", namespace: "default", generation: 3 },
      spec: { maxUnavailable: "0%", selector: { matchLabels: { app: "web" } } } });
    await controller.reconcile(budgets, "default");
    const scaled = await store.get(budgets, "default", "scaled");
    assert.equal(scaled?.status?.expectedPods, 8);
    assert.equal(scaled?.status?.desiredHealthy, 8);

    const unownedNamespace = "unowned";
    await store.create(pods, pod("one", unownedNamespace, { app: "web" }, true));
    await store.create(budgets, { apiVersion: "policy/v1", kind: "PodDisruptionBudget", metadata: { name: "percentage", namespace: unownedNamespace },
      spec: { minAvailable: "50%", selector: {} } });
    await controller.reconcile(budgets, unownedNamespace);
    assert.equal((await store.get(budgets, unownedNamespace, "percentage"))?.status?.expectedPods, 0);

    await store.create(budgets, { apiVersion: "policy/v1", kind: "PodDisruptionBudget", metadata: { name: "numeric", namespace: "numeric" },
      spec: { maxUnavailable: 1, selector: {} } });
    await controller.reconcile(budgets, "numeric");
    assert.equal((await store.get(budgets, "numeric", "numeric"))?.status?.desiredHealthy, 0);

    const malformedValues: unknown[] = ["101%", "1.5%", "bad", -1, 1.5, Number.MAX_SAFE_INTEGER + 1];
    for (const [index, value] of malformedValues.entries()) {
      const namespace = `invalid-${index}`;
      await store.create(budgets, { apiVersion: "policy/v1", kind: "PodDisruptionBudget", metadata: { name: "budget", namespace },
        spec: { maxUnavailable: value, selector: {} } });
      await controller.reconcile(budgets, namespace);
      const failed = await store.get(budgets, namespace, "budget");
      assert.equal(failed?.status?.disruptionsAllowed, 0);
      assert.equal((failed?.status?.conditions as Array<{ reason: string }> | undefined)?.[0]?.reason, "SyncFailed");
    }
    for (const [index, value] of ["101%", "bad", -1].entries()) {
      const namespace = `invalid-min-${index}`;
      await store.create(budgets, { apiVersion: "policy/v1", kind: "PodDisruptionBudget", metadata: { name: "budget", namespace },
        spec: { minAvailable: value, selector: {} } });
      await controller.reconcile(budgets, namespace);
      assert.equal((await store.get(budgets, namespace, "budget"))?.status?.disruptionsAllowed, 0);
    }
    assert.equal(errors.length, malformedValues.length + 3);
  } finally {
    await store.close();
  }
});

test("disruption budget reports controller errors even when its error handler throws", async (context) => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const controller = new DisruptionBudgetController(store, registry, { onError: () => { throw new Error("reporting failed"); } });
  context.mock.method(console, "error", () => undefined);
  try {
    privateController(controller).reportError(new Error("reconcile failed"));
  } finally {
    await store.close();
  }
});

test("disruption budget scale lookup fails closed for unresolved owners", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore(), errors: unknown[] = [];
  const budgets = registry.getByPlural("poddisruptionbudgets", "policy", "v1")!;
  const pods = registry.getByPlural("pods")!;
  const deployments = registry.getByPlural("deployments", "apps", "v1")!;
  const controller = privateController(new DisruptionBudgetController(store, registry, { onError: (error) => errors.push(error) }));
  const references: unknown[] = [
    [{ apiVersion: "apps/v1", kind: "Deployment", controller: true }],
    [{ apiVersion: "apps/v1", kind: "MissingController", name: "missing", controller: true }],
    [{ apiVersion: "apps/v1", kind: "Deployment", name: "absent", controller: true }],
    [{ apiVersion: "apps/v1", kind: "Deployment", name: "deployment", uid: "wrong", controller: true }],
    [{ apiVersion: "apps/v1", kind: "Deployment", name: "invalid-scale", uid: "invalid-scale", controller: true }],
  ];
  try {
    await store.create(deployments, { apiVersion: "apps/v1", kind: "Deployment", metadata: { name: "deployment", namespace: "owner-3", uid: "deployment" }, spec: { replicas: 2 } });
    await store.create(deployments, { apiVersion: "apps/v1", kind: "Deployment", metadata: { name: "invalid-scale", namespace: "owner-4", uid: "invalid-scale" }, spec: { replicas: "2" } });
    for (const [index, ownerReferences] of references.entries()) {
      const namespace = `owner-${index}`;
      await store.create(pods, pod("owned", namespace, { app: "web" }, true, "Running", ownerReferences));
      await store.create(budgets, { apiVersion: "policy/v1", kind: "PodDisruptionBudget", metadata: { name: "budget", namespace },
        spec: { minAvailable: "50%", selector: {} } });
      await controller.reconcile(budgets, namespace);
      const budget = await store.get(budgets, namespace, "budget");
      assert.equal((budget?.status?.conditions as Array<{ reason: string }> | undefined)?.[0]?.reason, "SyncFailed");
    }
    assert.equal(errors.length, references.length);
  } finally {
    await store.close();
  }
});

test("disruption budget ReplicaSets fall back to their own scale when the parent is absent", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const budgets = registry.getByPlural("poddisruptionbudgets", "policy", "v1")!;
  const pods = registry.getByPlural("pods")!;
  const sets = registry.getByPlural("replicasets", "apps", "v1")!;
  const controller = privateController(new DisruptionBudgetController(store, registry));
  try {
    await store.create(sets, { apiVersion: "apps/v1", kind: "ReplicaSet", metadata: { name: "web", namespace: "default", uid: "web",
      ownerReferences: [{ apiVersion: "apps/v1", kind: "Deployment", name: "absent-parent", controller: true }] }, spec: { replicas: 4 } });
    await store.create(pods, pod("web-0", "default", { app: "web" }, true, "Running", [
      { apiVersion: "apps/v1", kind: "ReplicaSet", name: "web", uid: "web", controller: true },
    ]));
    await store.create(budgets, { apiVersion: "policy/v1", kind: "PodDisruptionBudget", metadata: { name: "budget", namespace: "default" },
      spec: { maxUnavailable: "0%", selector: {} } });
    await controller.reconcile(budgets, "default");
    assert.equal((await store.get(budgets, "default", "budget"))?.status?.expectedPods, 4);
  } finally {
    await store.close();
  }
});

test("disruption budget spec watch ignores status updates and tracks spec changes", () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const controller = privateController(new DisruptionBudgetController(store, registry));
  const oldObject: KubernetesObject = { apiVersion: "policy/v1", kind: "PodDisruptionBudget", metadata: { name: "web", namespace: "default" }, spec: { minAvailable: 1 } };
  const changed = { ...oldObject, status: { currentHealthy: 1 } };
  const known = new Map<string, unknown>([["default/web", oldObject.spec]]);
  try {
    const statusOnly = { type: "MODIFIED", object: changed } as StoreChange;
    assert.equal(controller.budgetSpecChanged(statusOnly, known), false);
    assert.equal(controller.budgetSpecChanged({ ...statusOnly, previous: oldObject } as StoreChange, new Map()), false);
    assert.equal(controller.budgetSpecChanged({ ...statusOnly, object: { ...oldObject, spec: { minAvailable: 2 } } } as StoreChange, known), true);
    assert.equal(controller.budgetSpecChanged({ ...statusOnly, type: "DELETED" } as StoreChange, known), true);
    assert.equal(known.has("default/web"), false);
    assert.equal(controller.budgetSpecChanged({ ...statusOnly, object: { ...oldObject, metadata: { namespace: "default" } } } as StoreChange, known), true);
    assert.equal(controller.budgetSpecChanged({ ...statusOnly, object: { ...oldObject, metadata: { name: "web" } } } as StoreChange, known), true);
    assert.equal(controller.budgetSpecChanged({ ...statusOnly, object: { ...oldObject, metadata: { name: "unknown", namespace: "default" } } } as StoreChange, new Map()), true);
  } finally {
    void store.close();
  }
});

test("disruption budget keeps matching condition timestamps and rejects missing controllers", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const budgets = registry.getByPlural("poddisruptionbudgets", "policy", "v1")!;
  const pods = registry.getByPlural("pods")!;
  const controller = privateController(new DisruptionBudgetController(store, registry));
  try {
    const timestamp = "2024-01-01T00:00:00Z";
    const condition = { type: "DisruptionAllowed", status: "False", reason: "InsufficientPods", lastTransitionTime: timestamp };
    await store.create(pods, pod("ready", "default", { app: "web" }, true));
    await store.create(budgets, { apiVersion: "policy/v1", kind: "PodDisruptionBudget", metadata: { name: "budget", namespace: "default", generation: 2 },
      spec: { minAvailable: 2, selector: {} },
      status: { currentHealthy: 1, desiredHealthy: 2, expectedPods: 1, disruptionsAllowed: 0, disruptedPods: {}, observedGeneration: 2,
        conditions: [condition] } });
    await store.create(budgets, { apiVersion: "policy/v1", kind: "PodDisruptionBudget", metadata: { name: "current-condition", namespace: "default", generation: 2 },
      spec: { minAvailable: 2, selector: {} },
      status: { currentHealthy: 1, desiredHealthy: 2, expectedPods: 1, disruptionsAllowed: 0, disruptedPods: {}, observedGeneration: 2,
        conditions: [{ ...condition, lastTransitionTime: 1 }] } });
    await store.create(budgets, { apiVersion: "policy/v1", kind: "PodDisruptionBudget", metadata: { name: "missing-condition-list", namespace: "default", generation: 2 },
      spec: { minAvailable: 2, selector: {} },
      status: { currentHealthy: 1, desiredHealthy: 2, expectedPods: 1, disruptionsAllowed: 0, disruptedPods: {}, observedGeneration: 2,
        conditions: "invalid" } });
    await store.create(budgets, { apiVersion: "policy/v1", kind: "PodDisruptionBudget", metadata: { name: "wrong-condition-reason", namespace: "default", generation: 2 },
      spec: { minAvailable: 2, selector: {} },
      status: { currentHealthy: 1, desiredHealthy: 2, expectedPods: 1, disruptionsAllowed: 0, disruptedPods: {}, observedGeneration: 2,
        conditions: [{ ...condition, reason: "Unexpected" }] } });
    await store.create(budgets, { apiVersion: "policy/v1", kind: "PodDisruptionBudget", metadata: { name: "positive-condition", namespace: "default", generation: 2 },
      spec: { minAvailable: 0, selector: {} },
      status: { currentHealthy: 1, desiredHealthy: 0, expectedPods: 1, disruptionsAllowed: 1, disruptedPods: {}, observedGeneration: 2,
        conditions: [{ type: "DisruptionAllowed", status: "True", reason: "SufficientPods", lastTransitionTime: 1 }] } });
    await controller.reconcile(budgets, "default");
    const updated = await store.get(budgets, "default", "budget");
    assert.equal((updated?.status?.conditions as Array<{ lastTransitionTime: string }> | undefined)?.[0]?.lastTransitionTime, timestamp);
    const currentCondition = await store.get(budgets, "default", "current-condition");
    assert.equal((currentCondition?.status?.conditions as Array<{ lastTransitionTime: unknown }> | undefined)?.[0]?.lastTransitionTime, 1);
  } finally {
    await store.close();
  }
});

test("disruption budget handles unnamed Pods, scoped controllers, and malformed disruption timestamps", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const budgets = registry.getByPlural("poddisruptionbudgets", "policy", "v1")!;
  const nodes = registry.getByPlural("nodes")!;
  const controller = privateController(new DisruptionBudgetController(store, registry));
  try {
    const unnamedPod: KubernetesObject = {
      apiVersion: "v1", kind: "Pod", metadata: { namespace: "default", labels: { app: "web" } },
      status: { phase: "Running", conditions: [{ type: "Ready", status: "True" }] },
    };
    const namedBudget: KubernetesObject = { apiVersion: "policy/v1", kind: "PodDisruptionBudget",
      metadata: { name: "unnamed-pod", namespace: "default" }, spec: { minAvailable: 0, selector: {} } };
    await store.create(budgets, namedBudget);
    await controller.reconcileBudget(budgets, namedBudget, [unnamedPod]);
    assert.equal((await store.get(budgets, "default", "unnamed-pod"))?.status?.currentHealthy, 1);
    await controller.reconcileBudget(budgets, { ...namedBudget, metadata: { namespace: "default" } }, [unnamedPod]);

    await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "worker" }, spec: {} });
    const nodeOwnedPod = pod("node-owned", "default", { app: "node" }, true, "Running", [
      { apiVersion: "v1", kind: "Node", name: "worker", controller: true },
    ]);
    const nodeBudget = { apiVersion: "policy/v1", kind: "PodDisruptionBudget",
      metadata: { name: "node-owner", namespace: "default" }, spec: { maxUnavailable: "0%" } } as KubernetesObject;
    assert.deepEqual(await controller.calculateDesiredHealthy(nodeBudget, nodeBudget.spec as Record<string, unknown>, [nodeOwnedPod]),
      { expectedPods: 1, desiredHealthy: 1 });

    const missingNamespacePod = pod("missing-namespace", "default", { app: "web" }, true, "Running", [
      { apiVersion: "apps/v1", kind: "Deployment", name: "missing", controller: true },
    ]);
    delete missingNamespacePod.metadata.namespace;
    await assert.rejects(controller.calculateDesiredHealthy(nodeBudget, { maxUnavailable: "0%" }, [missingNamespacePod]), /could not determine the scale/);

    const malformedDisruptionBudget: KubernetesObject = { apiVersion: "policy/v1", kind: "PodDisruptionBudget",
      metadata: { name: "malformed-disruption", namespace: "default" },
      spec: { maxUnavailable: "0%", selector: {} }, status: { disruptedPods: { "node-owned": 123 } } };
    await store.create(budgets, malformedDisruptionBudget);
    await controller.reconcileBudget(budgets, malformedDisruptionBudget, [nodeOwnedPod]);
    assert.deepEqual((await store.get(budgets, "default", "malformed-disruption"))?.status?.disruptedPods, {});
  } finally {
    await store.close();
  }
});

test("disruption budget run exits when required resources are unavailable", async () => {
  const registry = new ResourceRegistry();
  const budgets = registry.getByPlural("poddisruptionbudgets", "policy", "v1")!;
  const absentBudgets = { getByPlural: () => undefined } as unknown as ResourceRegistry;
  const absentPods = { getByPlural: (plural: string) => plural === "poddisruptionbudgets" ? budgets : undefined } as unknown as ResourceRegistry;
  const signal = new AbortController().signal;
  const store = new MemoryObjectStore();
  try {
    await new DisruptionBudgetController(store, absentBudgets).run(signal);
    await new DisruptionBudgetController(store, absentPods).run(signal);
  } finally {
    await store.close();
  }
});

test("disruption budget resyncs active watches and tolerates incomplete initial metadata", async () => {
  class CountingStore extends MemoryObjectStore {
    listCalls = 0;

    override async list(resource: ResourceDefinition, namespace?: string) {
      this.listCalls += 1;
      return super.list(resource, namespace);
    }
  }
  const registry = new ResourceRegistry(), store = new CountingStore();
  const budgets = registry.getByPlural("poddisruptionbudgets", "policy", "v1")!;
  const abort = new AbortController();
  const running = new DisruptionBudgetController(store, registry, { resyncIntervalMs: 2 }).run(abort.signal);
  try {
    await new Promise((resolve) => setTimeout(resolve, 30));
    assert.ok(store.listCalls >= 2);
  } finally {
    abort.abort();
    await running;
    await store.close();
  }

  const malformedInitial: StoreChange = {
    type: "ADDED", revision: "1",
    object: { apiVersion: "policy/v1", kind: "PodDisruptionBudget", metadata: {}, spec: {} },
  };
  class InitialStore extends MemoryObjectStore {
    override watch(options: WatchOptions): Promise<WatchSubscription> {
      return Promise.resolve({
        initial: options.resource.plural === budgets.plural ? [malformedInitial] : [],
        resourceVersion: "1",
        events: (async function* () {})(),
        close: () => undefined,
      });
    }
  }
  const initialStore = new InitialStore(), initialAbort = new AbortController();
  const initialController = privateController(new DisruptionBudgetController(initialStore, registry));
  const queue = { requestInitial: () => initialAbort.abort(), requestChange: () => undefined, request: () => undefined };
  try {
    await initialController.watchResource(budgets, budgets, queue, initialAbort.signal);
  } finally {
    await initialStore.close();
  }
});

test("disruption budget reconciliation tolerates a registry without Pods", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const budgets = registry.getByPlural("poddisruptionbudgets", "policy", "v1")!;
  const registryWithoutPods = { getByPlural: (plural: string) => plural === budgets.plural ? budgets : undefined } as unknown as ResourceRegistry;
  try {
    await privateController(new DisruptionBudgetController(store, registryWithoutPods)).reconcile(budgets);
  } finally {
    await store.close();
  }
});

test("disruption budget skips malformed and terminating objects during reconciliation", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const budgets = registry.getByPlural("poddisruptionbudgets", "policy", "v1")!;
  const pods = registry.getByPlural("pods")!;
  const controller = privateController(new DisruptionBudgetController(store, registry));
  try {
    await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "no-namespace" }, status: { conditions: "invalid" } });
    await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "bad-conditions", namespace: "default" }, status: { conditions: "invalid" } });
    await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "ready", namespace: "default" }, spec: "invalid", status: { conditions: [] } });
    await store.create(budgets, { apiVersion: "policy/v1", kind: "PodDisruptionBudget", metadata: { name: "deleted", namespace: "default", deletionTimestamp: new Date().toISOString() }, spec: "invalid" });
    await store.create(budgets, { apiVersion: "policy/v1", kind: "PodDisruptionBudget", metadata: { name: "no-namespace" }, spec: {} });
    await store.create(budgets, { apiVersion: "policy/v1", kind: "PodDisruptionBudget", metadata: { name: "invalid-spec", namespace: "default" }, spec: "invalid" });
    await controller.reconcile(budgets);
    assert.equal(await store.get(budgets, "default", "deleted")?.then((value) => value?.status), undefined);
    assert.ok((await store.get(budgets, "default", "invalid-spec"))?.status);
    const noNamespace = await store.get(budgets, undefined, "no-namespace");
    assert.equal(noNamespace?.status, undefined);
  } finally {
    await store.close();
  }
});

test("disruption budget fail-closed updates preserve failure conditions and report storage errors", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore(), errors: unknown[] = [];
  const budgets = registry.getByPlural("poddisruptionbudgets", "policy", "v1")!;
  const controller = privateController(new DisruptionBudgetController(store, registry, { onError: (error) => errors.push(error) }));
  const oldTransition = "2024-01-01T00:00:00Z";
  try {
    const existing = await store.create(budgets, { apiVersion: "policy/v1", kind: "PodDisruptionBudget", metadata: { name: "budget", namespace: "default" },
      status: { observedGeneration: 5, conditions: [{ type: "DisruptionAllowed", status: "False", lastTransitionTime: oldTransition }] } });
    await controller.failClosed(budgets, existing, "string failure");
    const updated = await store.get(budgets, "default", "budget");
    const condition = (updated?.status?.conditions as Array<Record<string, unknown>> | undefined)?.[0];
    assert.equal(condition?.message, "string failure");
    assert.equal(condition?.lastTransitionTime, oldTransition);

    await controller.failClosed(budgets, { ...existing, metadata: {} }, new Error("unnamed budget"));
    assert.equal(errors.length, 0);
  } finally {
    await store.close();
  }

  class RejectBudgetUpdateStore extends MemoryObjectStore {
    override async update(resource: ResourceDefinition, object: KubernetesObject, expectedResourceVersion?: string): Promise<KubernetesObject> {
      if (resource.plural === "poddisruptionbudgets") throw new Error("budget status write failed");
      return super.update(resource, object, expectedResourceVersion);
    }
  }
  const rejectedStore = new RejectBudgetUpdateStore(), rejectedErrors: unknown[] = [];
  try {
    const budget = await rejectedStore.create(budgets, { apiVersion: "policy/v1", kind: "PodDisruptionBudget",
      metadata: { name: "rejected", namespace: "default" } });
    const rejectedController = privateController(new DisruptionBudgetController(rejectedStore, registry,
      { onError: (error) => rejectedErrors.push(error) }));
    await rejectedController.failClosed(budgets, budget, new Error("reconciliation failed"));
    assert.match(String(rejectedErrors[0]), /budget status write failed/);
  } finally {
    await rejectedStore.close();
  }
});

test("disruption budget reports stale Pod update conflicts", async () => {
  class RejectPodUpdateStore extends MemoryObjectStore {
    override async update(resource: ResourceDefinition, object: KubernetesObject, expectedResourceVersion?: string): Promise<KubernetesObject> {
      if (resource.plural === "pods") throw new Error("Pod changed during cleanup");
      return super.update(resource, object, expectedResourceVersion);
    }
  }
  const registry = new ResourceRegistry(), store = new RejectPodUpdateStore(), errors: unknown[] = [];
  const budgets = registry.getByPlural("poddisruptionbudgets", "policy", "v1")!;
  const pods = registry.getByPlural("pods")!;
  const controller = privateController(new DisruptionBudgetController(store, registry, { onError: (error) => errors.push(error) }));
  try {
    const stale = pod("stale", "default", { app: "web" }, true);
    stale.status = { conditions: [{ type: "DisruptionTarget", status: "True", reason: "EvictionByEvictionAPI" }] };
    await store.create(pods, stale);
    await store.create(budgets, { apiVersion: "policy/v1", kind: "PodDisruptionBudget", metadata: { name: "budget", namespace: "default" },
      spec: { minAvailable: 0, selector: {} } });
    await controller.reconcile(budgets, "default");
    assert.match(String(errors[0]), /Pod changed during cleanup/);
  } finally {
    await store.close();
  }
});
