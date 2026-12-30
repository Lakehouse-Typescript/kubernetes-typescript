import assert from "node:assert/strict";
import test from "node:test";
import { normalizeObject, ResourceRegistry, type ResourceDefinition } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { DeploymentController } from "../../../src/cluster/deployment-controller.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

test("a template that a Go client wrote back keeps its ReplicaSet", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore(), errors: unknown[] = [];
  const deployments = registry.getByPlural("deployments", "apps", "v1")!;
  const replicaSets = registry.getByPlural("replicasets", "apps", "v1")!;
  const pods = registry.getByPlural("pods")!;
  const controller = new DeploymentController(store, registry, { onError: (error) => errors.push(error) }) as unknown as {
    reconcile(resources: { deployments: ResourceDefinition; replicaSets: ResourceDefinition; pods: ResourceDefinition }, namespace: string): Promise<void>;
  };
  const deployment = (template: Record<string, unknown>, container: Record<string, unknown>) => normalizeObject({
    apiVersion: "apps/v1", kind: "Deployment", metadata: { name: "web", namespace: "ns", uid: "deployment", generation: 1 },
    spec: { replicas: 1, selector: { matchLabels: { app: "web" } }, template: {
      metadata: { labels: { app: "web" }, ...template }, spec: { containers: [{ name: "web", image: "example/web", ...container }] } } },
  }, deployments, "ns");
  const rollOut = async (next: KubernetesObject): Promise<number> => {
    const current = await store.get(deployments, "ns", "web");
    if (current === undefined) await store.create(deployments, next);
    else await store.update(deployments, { ...current, spec: next.spec! });
    await controller.reconcile({ deployments, replicaSets, pods }, "ns");
    assert.deepEqual(errors, []);
    return (await store.list(replicaSets, "ns")).items.length;
  };
  try {
    // Also covers ReplicaSets stored before quantities were canonicalised.
    const stored = deployment({}, {});
    (stored.spec!.template as { spec: { containers: Array<Record<string, unknown>> } }).spec.containers[0]!.resources = { requests: { cpu: "1000m" } };
    assert.equal(await rollOut(stored), 1);
    assert.equal(await rollOut(deployment({ creationTimestamp: null }, { resources: { limits: {}, requests: { cpu: 1 } }, tty: false })), 1);
    assert.equal(await rollOut(deployment({}, { resources: { requests: { cpu: "2" } } })), 2);
  } finally {
    await store.close();
  }
});
