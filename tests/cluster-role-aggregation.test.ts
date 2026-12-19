import assert from "node:assert/strict";
import { setTimeout as delay } from "node:timers/promises";
import test from "node:test";
import { ResourceRegistry, type ResourceDefinition } from "../src/api/resources.js";
import { ClusterRoleAggregationController } from "../src/cluster/cluster-role-aggregation-controller.js";
import { MemoryObjectStore } from "../src/storage/memory-object-store.js";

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
