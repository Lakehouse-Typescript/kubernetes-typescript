import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

test("Pod eviction applies safe defaults and rejects excessive pending entries", async () => {
  const registry = new ResourceRegistry();
  const pods = registry.getByPlural("pods")!;
  const budgets = registry.getByPlural("poddisruptionbudgets", "policy", "v1")!;
  const store = new MemoryObjectStore();
  const names = ["missing-status", "missing-counts", "too-many-pending"];
  for (const name of names) {
    await store.create(pods, {
      apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "default", labels: { app: name } },
      spec: { nodeName: "worker", terminationGracePeriodSeconds: 0 },
      status: { phase: "Running", conditions: [{ type: "Ready", status: "True" }] },
    });
    await store.create(budgets, {
      apiVersion: "policy/v1", kind: "PodDisruptionBudget",
      metadata: { name: "budget-" + name, namespace: "default", generation: 1 },
      spec: { selector: { matchLabels: { app: name } } },
      ...(name === "missing-counts"
        ? { status: { observedGeneration: 1, disruptedPods: "invalid" } }
        : name === "too-many-pending"
          ? { status: { observedGeneration: 1, disruptionsAllowed: 1,
              disruptedPods: Object.fromEntries(Array.from({ length: 2_001 }, (_, index) => ["pod-" + index, "old"])) } }
        : {}),
    });
  }

  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, bearerToken: "test-token" });
  await server.listen();
  const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
  try {
    for (const [name, expectedStatus] of [["missing-status", 429], ["missing-counts", 429], ["too-many-pending", 403]] as const) {
      const response = await fetch(`http://127.0.0.1:${port}/api/v1/namespaces/default/pods/${name}/eviction`, {
        method: "POST",
        headers: { authorization: "Bearer test-token", "content-type": "application/json" },
        body: JSON.stringify({ apiVersion: "policy/v1", kind: "Eviction", metadata: { name, namespace: "default" } }),
      });
      assert.equal(response.status, expectedStatus, await response.text());
    }
    for (const name of names) assert.ok(await store.get(pods, "default", name));
  } finally {
    await server.close();
    await store.close();
  }
});

test("PDB consumption creates a sufficient-disruptions condition when capacity remains", async () => {
  const registry = new ResourceRegistry();
  const budgets = registry.getByPlural("poddisruptionbudgets", "policy", "v1")!;
  const store = new MemoryObjectStore();
  await store.create(budgets, {
    apiVersion: "policy/v1",
    kind: "PodDisruptionBudget",
    metadata: { name: "web", namespace: "default", generation: 3 },
    spec: { selector: { matchLabels: { app: "web" } } },
    status: { observedGeneration: 3, currentHealthy: 3, desiredHealthy: 1, disruptionsAllowed: 2, disruptedPods: {} },
  });
  const server = new KubeApiServer({ registry, store });
  const internal = server as unknown as {
    consumeDisruptionBudget(resource: typeof budgets, namespace: string, budgetName: string, podName: string,
      dryRun: boolean): Promise<void>;
  };

  try {
    await internal.consumeDisruptionBudget(budgets, "default", "web", "web-1", false);

    const status = (await store.get(budgets, "default", "web"))?.status as {
      disruptionsAllowed?: number;
      conditions?: Array<Record<string, unknown>>;
    } | undefined;
    assert.equal(status?.disruptionsAllowed, 1);
    const conditions = status?.conditions ?? [];
    assert.equal(conditions.length, 1);
    assert.equal(conditions[0]?.type, "DisruptionAllowed");
    assert.equal(conditions[0]?.status, "True");
    assert.equal(conditions[0]?.observedGeneration, 3);
    assert.equal(conditions[0]?.reason, "SufficientPods");
    assert.equal(conditions[0]?.message, "there are enough healthy pods to allow a disruption");
    assert.equal(typeof conditions[0]?.lastTransitionTime, "string");
  } finally {
    await store.close();
  }
});
