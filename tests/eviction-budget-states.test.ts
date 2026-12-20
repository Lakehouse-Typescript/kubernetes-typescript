import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../src/api/resources.js";
import { KubeApiServer } from "../src/server/kube-api-server.js";
import { MemoryObjectStore } from "../src/storage/memory-object-store.js";

test("evictions respect budget freshness, invalid counts and dry runs", { timeout: 20_000 }, async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const pods = registry.getByPlural("pods")!, budgets = registry.getByPlural("poddisruptionbudgets", "policy", "v1")!;
  const cases = [
    { name: "stale", status: { observedGeneration: 1, disruptionsAllowed: 1 }, expected: 429 },
    { name: "negative", status: { observedGeneration: 2, disruptionsAllowed: -1 }, expected: 403 },
    { name: "pending", status: { observedGeneration: 2, disruptionsAllowed: 1,
      disruptedPods: Object.fromEntries(Array.from({ length: 2_001 }, (_, index) => [`pod-${index}`, "2020-01-01T00:00:00Z"])) }, expected: 403 },
    { name: "dry-run", status: { observedGeneration: 2, disruptionsAllowed: 1, disruptedPods: {} }, expected: 201 },
  ];
  for (const item of cases) {
    await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: item.name, namespace: "default", labels: { app: item.name } },
      spec: { nodeName: "node", terminationGracePeriodSeconds: 0 },
      status: { phase: "Running", conditions: [{ type: "Ready", status: "True" }] } });
    await store.create(budgets, { apiVersion: "policy/v1", kind: "PodDisruptionBudget",
      metadata: { name: item.name, namespace: "default", generation: 2 },
      spec: { minAvailable: 1, selector: { matchLabels: { app: item.name } } }, status: item.status });
  }
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, bearerToken: "test" });
  await server.listen();
  const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
  try {
    for (const item of cases) {
      const response = await fetch(`http://127.0.0.1:${port}/api/v1/namespaces/default/pods/${item.name}/eviction`, {
        method: "POST", headers: { authorization: "Bearer test", "content-type": "application/json" },
        body: JSON.stringify({ apiVersion: "policy/v1", kind: "Eviction", metadata: { name: item.name },
          ...(item.name === "dry-run" ? { deleteOptions: { dryRun: ["All"] } } : {}) }),
      });
      assert.equal(response.status, item.expected, await response.text());
      assert.ok(await store.get(pods, "default", item.name));
      assert.deepEqual((await store.get(budgets, "default", item.name))?.status, item.status);
    }
  } finally { await server.close(); await store.close(); }
});
