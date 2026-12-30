import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import { ReplicaController } from "../../../src/cluster/replica-controller.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

test("scale-down updates related Pod matches after each deletion and honors expressions", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore(0), errors: unknown[] = [];
  const sets = registry.getByPlural("replicasets", "apps", "v1")!, pods = registry.getByPlural("pods")!;
  const controller = new ReplicaController(store, registry, { onError: (error) => errors.push(error) }) as unknown as {
    reconcile(namespace: string): Promise<void>;
  };
  const parent = { apiVersion: "apps/v1", kind: "Deployment", name: "parent", uid: "parent", controller: true };
  const labels = { app: "shared", tier: "front" };
  const expressions = [{ key: "tier", operator: "In", values: ["front"] }];
  try {
    for (const name of ["a", "b"]) {
      await store.create(sets, { apiVersion: "apps/v1", kind: "ReplicaSet", metadata: {
        namespace: "ns", name, uid: name, ownerReferences: [parent],
      }, spec: { replicas: 1, selector: { ...(name === "a" ? { matchLabels: { app: "shared" } } : {}), matchExpressions: expressions },
        template: { metadata: { labels }, spec: {} } } });
    }
    for (const [name, owner, node, created] of [
      ["a-old", "a", "node-a", "2020-01-01T00:00:00Z"], ["a-new", "a", "node-b", "2026-12-20T00:00:00Z"],
      ["b-old", "b", "node-a", "2020-01-01T00:00:00Z"], ["b-new", "b", "node-b", "2026-12-20T00:00:00Z"],
    ] as const) {
      await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { namespace: "ns", name, uid: name,
        labels, creationTimestamp: created, ownerReferences: [{ apiVersion: "apps/v1", kind: "ReplicaSet", name: owner, uid: owner, controller: true }] },
      spec: { nodeName: node }, status: { phase: "Running", conditions: [{ type: "Ready", status: "True" }] } });
    }
    await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { namespace: "ns", name: "unrelated", uid: "unrelated",
      labels: { app: "shared", tier: "back" }, ownerReferences: [{ apiVersion: "batch/v1", kind: "Job", name: "job", uid: "job", controller: true }] },
    spec: { nodeName: "node-b" }, status: { phase: "Running" } });
    await controller.reconcile("ns");
    assert.deepEqual(errors, []);
    const remaining = (await store.list(pods, "ns")).items.map((pod) => pod.metadata.name).sort();
    assert.deepEqual(remaining, ["a-old", "b-new", "unrelated"]);
  } finally { await store.close(); }
});
