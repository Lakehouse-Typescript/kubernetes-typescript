import assert from "node:assert/strict";
import { setTimeout as delay } from "node:timers/promises";
import test from "node:test";
import { ApiError } from "../../src/api/errors.js";
import { ResourceRegistry, type ResourceDefinition } from "../../src/api/resources.js";
import type { ObjectStore } from "../../src/storage/object-store.js";
import { ClusterRoleAggregationController } from "../../src/cluster/cluster-role-aggregation-controller.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

test("ClusterRole aggregation combines matching rules and follows changes", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const roles = registry.getByPlural("clusterroles", "rbac.authorization.k8s.io", "v1")!;
  const rule = (resource: string) => ({ apiGroups: [""], resources: [resource], verbs: ["get"] });
  const add = (name: string, labels: Record<string, string>, rules: unknown[]) => store.create(roles, {
    apiVersion: "rbac.authorization.k8s.io/v1", kind: "ClusterRole", metadata: { name, labels }, rules,
  });
  await add("a", { team: "blue", tier: "one" }, [rule("pods")]);
  await add("b", { team: "blue", tier: "two" }, [rule("pods"), rule("services")]);
  await add("c", { team: "red", tier: "three" }, [rule("nodes")]);
  await store.create(roles, { apiVersion: "rbac.authorization.k8s.io/v1", kind: "ClusterRole",
    metadata: { name: "aggregate" }, rules: [], aggregationRule: { clusterRoleSelectors: [
      { matchLabels: { team: "blue" } },
      { matchExpressions: [{ key: "tier", operator: "In", values: ["one"] }, { key: "missing", operator: "DoesNotExist" }] },
      { matchExpressions: [{ key: "team", operator: "NotIn", values: ["blue"] }, { key: "missing", operator: "Exists" }] },
    ] } });
  const controller = new ClusterRoleAggregationController(store, registry), stop = new AbortController();
  const running = controller.run(stop.signal);
  const waitForRules = async (expected: unknown[]) => {
    const deadline = Date.now() + 5000;
    while (JSON.stringify((await store.get(roles, undefined, "aggregate"))?.rules) !== JSON.stringify(expected)) {
      if (Date.now() > deadline) assert.fail("ClusterRole aggregation did not converge");
      await delay(10);
    }
  };
  try {
    await waitForRules([rule("pods"), rule("services")]);
    const b = (await store.get(roles, undefined, "b"))!;
    await store.update(roles, { ...b, metadata: { ...b.metadata, labels: { team: "red" } } });
    await waitForRules([rule("pods")]);
    await add("d", { team: "blue" }, [rule("configmaps")]);
    await waitForRules([rule("pods"), rule("configmaps")]);
  } finally { stop.abort(); await running; await store.close(); }
});

test("ClusterRole aggregation reports invalid selectors while reconciling other roles", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const roles = registry.getByPlural("clusterroles", "rbac.authorization.k8s.io", "v1")!;
  const controller = new ClusterRoleAggregationController(store, registry);
  const reconcile = (controller as unknown as { reconcile(resource: ResourceDefinition): Promise<void> }).reconcile.bind(controller);
  try {
    await store.create(roles, { apiVersion: "rbac.authorization.k8s.io/v1", kind: "ClusterRole", metadata: { name: "bad" },
      aggregationRule: { clusterRoleSelectors: [{ matchExpressions: [{ key: "team", operator: "In", values: [] }] }] } });
    await store.create(roles, { apiVersion: "rbac.authorization.k8s.io/v1", kind: "ClusterRole", metadata: { name: "source", labels: { team: "blue" } },
      rules: [{ apiGroups: [""], resources: ["pods"], verbs: ["get"] }] });
    await store.create(roles, { apiVersion: "rbac.authorization.k8s.io/v1", kind: "ClusterRole", metadata: { name: "valid" },
      aggregationRule: { clusterRoleSelectors: [{ matchLabels: { team: "blue" } }] }, rules: [] });
    await assert.rejects(reconcile(roles), /require values/);
    assert.equal(((await store.get(roles, undefined, "valid"))?.rules as unknown[]).length, 1);
  } finally { await store.close(); }
});

test("ClusterRole aggregation rejects malformed selector shapes and operators", async (context) => {
  const scenarios: Array<{ name: string; selector: unknown; message: RegExp }> = [
    { name: "selector is not an object", selector: null, message: /selector must be an object/ },
    { name: "matchLabels is not an object", selector: { matchLabels: [] }, message: /matchLabels must be an object/ },
    { name: "matchLabels values must be strings", selector: { matchLabels: { team: 1 } }, message: /values must be strings/ },
    { name: "matchExpressions is not an array", selector: { matchExpressions: {} }, message: /matchExpressions must be an array/ },
    { name: "expression is not an object", selector: { matchExpressions: [null] }, message: /entries must be objects/ },
    { name: "expression needs key and operator", selector: { matchExpressions: [{ key: "", operator: "In" }] }, message: /need a key and operator/ },
    { name: "values must be an array", selector: { matchExpressions: [{ key: "team", operator: "In", values: "blue" }] }, message: /values must be strings/ },
    { name: "value entries must be strings", selector: { matchExpressions: [{ key: "team", operator: "In", values: ["blue", 1] }] }, message: /values must be strings/ },
    { name: "Exists cannot have values", selector: { matchExpressions: [{ key: "team", operator: "Exists", values: ["blue"] }] }, message: /have no values/ },
    { name: "unsupported operator", selector: { matchExpressions: [{ key: "team", operator: "Matches" }] }, message: /unsupported.*operator/ },
  ];
  for (const scenario of scenarios) await context.test(scenario.name, async () => {
    const registry = new ResourceRegistry(), store = new MemoryObjectStore();
    const roles = registry.getByPlural("clusterroles", "rbac.authorization.k8s.io", "v1")!;
    const controller = new ClusterRoleAggregationController(store, registry) as unknown as {
      reconcile(resource: ResourceDefinition): Promise<void>;
    };
    try {
      await store.create(roles, { apiVersion: "rbac.authorization.k8s.io/v1", kind: "ClusterRole",
        metadata: { name: "source", labels: { team: "blue" } }, rules: [{ resources: ["pods"] }] });
      await store.create(roles, { apiVersion: "rbac.authorization.k8s.io/v1", kind: "ClusterRole",
        metadata: { name: "aggregate" }, rules: [], aggregationRule: { clusterRoleSelectors: [scenario.selector] } });
      await assert.rejects(controller.reconcile(roles), scenario.message);
    } finally { await store.close(); }
  });
});

test("ClusterRole aggregation retries conflicts, reports unexpected errors, and skips unavailable APIs", async (context) => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const roles = registry.getByPlural("clusterroles", "rbac.authorization.k8s.io", "v1")!;
  const controller = new ClusterRoleAggregationController(store, registry) as unknown as {
    reconcileUntilCurrent(resource: ResourceDefinition, signal: AbortSignal): Promise<void>;
    logError(stage: string, error: unknown): void;
  };
  const logs: unknown[][] = [];
  context.mock.method(console, "error", (...args: unknown[]) => { logs.push(args); });
  try {
    const rule = { apiGroups: [""], resources: ["pods"], verbs: ["get"] };
    await store.create(roles, { apiVersion: "rbac.authorization.k8s.io/v1", kind: "ClusterRole",
      metadata: { name: "source", labels: { team: "blue" } }, rules: [rule] });
    for (const name of ["aggregate-one", "aggregate-two"]) {
      await store.create(roles, { apiVersion: "rbac.authorization.k8s.io/v1", kind: "ClusterRole",
        metadata: { name }, rules: [], aggregationRule: { clusterRoleSelectors: [{ matchLabels: { team: "blue" } }] } });
    }
    const originalUpdate = store.update.bind(store);
    let conflicts = 2;
    context.mock.method(store, "update", (...args: Parameters<typeof store.update>) => {
      if (args[1].metadata.name?.startsWith("aggregate-") && conflicts > 0) {
        conflicts--;
        throw new ApiError("Conflict", "concurrent ClusterRole update");
      }
      return originalUpdate(...args);
    });
    await controller.reconcileUntilCurrent(roles, new AbortController().signal);
    assert.deepEqual((await store.get(roles, undefined, "aggregate-one"))?.rules, [rule]);
    assert.deepEqual((await store.get(roles, undefined, "aggregate-two"))?.rules, [rule]);
    assert.equal(logs.length, 1);
    assert.match(String(logs[0]?.[1]), /concurrent ClusterRole update/);

    controller.logError("test", "unexpected value");
    assert.match(String(logs[1]?.[1]), /unexpected reconciliation error/);

    const missingRegistry = new ResourceRegistry();
    context.mock.method(missingRegistry, "getByPlural", () => undefined);
    await new ClusterRoleAggregationController(store, missingRegistry).run(new AbortController().signal);
  } finally { await store.close(); }
});

test("ClusterRole aggregation handles absent selector arrays and malformed candidate rules", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const roles = registry.getByPlural("clusterroles", "rbac.authorization.k8s.io", "v1")!;
  const controller = new ClusterRoleAggregationController(store, registry) as unknown as {
    reconcile(resource: ResourceDefinition): Promise<void>;
  };
  try {
    await store.create(roles, { apiVersion: "rbac.authorization.k8s.io/v1", kind: "ClusterRole",
      metadata: { name: "source", labels: { team: "blue" } }, rules: "malformed" as unknown as unknown[] });
    await store.create(roles, { apiVersion: "rbac.authorization.k8s.io/v1", kind: "ClusterRole",
      metadata: { name: "aggregate-malformed-rules" }, rules: [], aggregationRule: {
        clusterRoleSelectors: [{ matchLabels: { team: "blue" } }],
      } });
    await store.create(roles, { apiVersion: "rbac.authorization.k8s.io/v1", kind: "ClusterRole",
      metadata: { name: "empty-selectors" }, rules: [], aggregationRule: {} });
    await controller.reconcile(roles);
    await store.create(roles, { apiVersion: "rbac.authorization.k8s.io/v1", kind: "ClusterRole",
      metadata: { name: "bad-selectors" }, rules: [], aggregationRule: { clusterRoleSelectors: {} } });
    await assert.rejects(controller.reconcile(roles), /clusterRoleSelectors must be an array/);
  } finally { await store.close(); }
});

test("ClusterRole aggregation validates missing names after sorting sparse roles", async () => {
  const registry = new ResourceRegistry();
  const roles = registry.getByPlural("clusterroles", "rbac.authorization.k8s.io", "v1")!;
  const sparseRole = (name?: string, aggregationRule?: unknown) => ({
    apiVersion: "rbac.authorization.k8s.io/v1", kind: "ClusterRole",
    metadata: { ...(name === undefined ? {} : { name }) },
    ...(aggregationRule === undefined ? {} : { aggregationRule }),
  });
  const runWith = async (items: ReturnType<typeof sparseRole>[]) => {
    const store = { list: async () => ({ revision: "1", items }) } as unknown as ObjectStore;
    const controller = new ClusterRoleAggregationController(store, registry) as unknown as {
      reconcile(resource: ResourceDefinition): Promise<void>;
    };
    return controller.reconcile(roles);
  };
  await runWith([sparseRole("named"), sparseRole()]);
  await runWith([sparseRole(), sparseRole("named")]);
  await assert.rejects(runWith([sparseRole(undefined, {})]), /aggregated ClusterRole requires metadata.name/);
});
