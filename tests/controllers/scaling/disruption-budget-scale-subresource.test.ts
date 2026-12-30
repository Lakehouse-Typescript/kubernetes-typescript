import assert from "node:assert/strict";
import test from "node:test";
import { records } from "../../../src/api/json.js";
import { ResourceRegistry, type ResourceDefinition } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { DisruptionBudgetController } from "../../../src/cluster/disruption-budget-controller.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

type Value = Record<string, unknown>;

class CountingStore extends MemoryObjectStore {
  gets: Record<string, number> = {};
  override async get(...args: Parameters<MemoryObjectStore["get"]>) {
    this.gets[args[0].plural] = (this.gets[args[0].plural] ?? 0) + 1;
    return super.get(...args);
  }
}

function version(name: string, specReplicasPath?: string, storage = true): Value {
  return {
    name, served: true, storage,
    schema: { openAPIV3Schema: { type: "object", "x-kubernetes-preserve-unknown-fields": true } },
    ...(specReplicasPath === undefined ? {} : {
      subresources: { scale: { specReplicasPath, statusReplicasPath: ".status.replicas" } },
    }),
  };
}

function fixture() {
  const registry = new ResourceRegistry(), store = new CountingStore(), errors: unknown[] = [];
  const budgets = registry.getByPlural("poddisruptionbudgets", "policy", "v1")!, pods = registry.getByPlural("pods")!;
  const controller = new DisruptionBudgetController(store, registry, { onError: (error) => errors.push(error) }) as unknown as {
    reconcile(resource: ResourceDefinition, namespace?: string): Promise<void>;
  };
  const define = (kind: string, versions: Value[]) => {
    const plural = kind.toLowerCase() + "s";
    registry.registerCustomResourceDefinition({
      apiVersion: "apiextensions.k8s.io/v1", kind: "CustomResourceDefinition", metadata: { name: plural + ".example.com" },
      spec: { group: "example.com", scope: "Namespaced", names: { plural, singular: kind.toLowerCase(), kind }, versions },
    });
    return registry.getByPlural(plural, "example.com", String(versions.at(-1)!.name))!;
  };
  // Creates an owner with ready Pods and a PodDisruptionBudget that selects them, then syncs once.
  const budgetFor = async (resource: ResourceDefinition, owner: Value, podCount: number, spec: Value, reference: Value = {}) => {
    const name = "web", namespace = "ns";
    const object = await store.create(resource, { apiVersion: resource.apiVersion, kind: resource.kind,
      metadata: { name, namespace, uid: "owner" }, ...owner } as KubernetesObject);
    for (let index = 0; index < podCount; index++) {
      await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: `web-${index}`, namespace, labels: { app: "web" },
        ownerReferences: [{ apiVersion: resource.apiVersion, kind: resource.kind, name, uid: object.metadata.uid!, controller: true, ...reference }] },
      status: { phase: "Running", conditions: [{ type: "Ready", status: "True" }] } });
    }
    await store.create(budgets, { apiVersion: "policy/v1", kind: "PodDisruptionBudget", metadata: { name, namespace, generation: 1 },
      spec: { selector: { matchLabels: { app: "web" } }, ...spec } });
    store.gets = {};
    await controller.reconcile(budgets, namespace);
    return (await store.get(budgets, namespace, name))!.status!;
  };
  return { registry, store, errors, define, budgetFor };
}

function assertSyncFailed(status: Value, message: string): void {
  assert.equal(status.disruptionsAllowed, 0);
  const condition = records(status.conditions).find((entry) => entry.type === "DisruptionAllowed");
  assert.equal(condition?.status, "False");
  assert.equal(condition?.reason, "SyncFailed");
  assert.equal(condition?.message, message);
}

test("disruption budgets count custom workloads through their scale subresource", async () => {
  const f = fixture();
  try {
    const status = await f.budgetFor(f.define("Widget", [version("v1", ".spec.size")]), { spec: { size: 5 } }, 5, { maxUnavailable: 1 });
    assert.deepEqual(f.errors, []);
    assert.equal(status.expectedPods, 5);
    assert.equal(status.desiredHealthy, 4);
    assert.equal(status.disruptionsAllowed, 1);
    assert.equal(f.store.gets.widgets, 1);
  } finally { await f.store.close(); }
});

test("disruption budgets read custom replicas with the path of the stored version", async () => {
  const f = fixture();
  try {
    const stored = f.define("Widget", [version("v1alpha1", ".spec.size", false), version("v1", ".spec.pool.members")]);
    const status = await f.budgetFor(stored, { spec: { pool: { members: 4 } } }, 4, { maxUnavailable: "25%" },
      { apiVersion: "example.com/v1alpha1" });
    assert.deepEqual(f.errors, []);
    assert.equal(status.expectedPods, 4);
    assert.equal(status.desiredHealthy, 3);
  } finally { await f.store.close(); }
});

test("disruption budgets fail closed for owners without a scale subresource", async (context) => {
  const cases: Array<{ name: string; message: string; owner: Value; resource: (f: ReturnType<typeof fixture>) => ResourceDefinition }> = [
    { name: "custom resource", message: "widgets.example.com does not implement the scale subresource", owner: { spec: { replicas: 3 } },
      resource: (f) => f.define("Widget", [version("v1")]) },
    { name: "DaemonSet", message: "daemonsets.apps does not implement the scale subresource", owner: { status: { desiredNumberScheduled: 3 } },
      resource: (f) => f.registry.getByPlural("daemonsets", "apps", "v1")! },
    { name: "Job", message: "jobs.batch does not implement the scale subresource", owner: { spec: { parallelism: 3 } },
      resource: (f) => f.registry.getByPlural("jobs", "batch", "v1")! },
    { name: "missing replicas field", message: 'the spec replicas field ".spec.size" does not exist', owner: { spec: {} },
      resource: (f) => f.define("Widget", [version("v1", ".spec.size")]) },
  ];
  for (const entry of cases) await context.test(entry.name, async () => {
    const f = fixture();
    try {
      assertSyncFailed(await f.budgetFor(entry.resource(f), entry.owner, 3, { maxUnavailable: 1 }), entry.message);
      assert.equal(f.errors.length, 1);
    } finally { await f.store.close(); }
  });
});

test("an integer minAvailable does not need the owner's scale", async () => {
  const f = fixture();
  try {
    const status = await f.budgetFor(f.registry.getByPlural("daemonsets", "apps", "v1")!, {}, 3, { minAvailable: 2 });
    assert.deepEqual(f.errors, []);
    assert.equal(status.expectedPods, 3);
    assert.equal(status.disruptionsAllowed, 1);
  } finally { await f.store.close(); }
});

test("a ReplicaSet controlled by a custom Deployment kind keeps its own scale", async () => {
  const f = fixture();
  try {
    const custom = f.define("Deployment", [version("v1")]);
    await f.store.create(custom, { apiVersion: "example.com/v1", kind: "Deployment", metadata: { name: "parent", namespace: "ns", uid: "parent" } });
    const status = await f.budgetFor(f.registry.getByPlural("replicasets", "apps", "v1")!, {
      metadata: { name: "web", namespace: "ns", uid: "owner",
        ownerReferences: [{ apiVersion: "example.com/v1", kind: "Deployment", name: "parent", uid: "parent", controller: true }] },
      spec: { replicas: 3 },
    }, 3, { maxUnavailable: 1 });
    assert.deepEqual(f.errors, []);
    assert.equal(status.expectedPods, 3);
  } finally { await f.store.close(); }
});
