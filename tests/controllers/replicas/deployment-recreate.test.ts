import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry, type ResourceDefinition } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { DeploymentController } from "../../../src/cluster/deployment-controller.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

test("Recreate deployments wait for old Pods to stop before scaling the new revision", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const deployments = registry.getByPlural("deployments", "apps", "v1")!;
  const replicaSets = registry.getByPlural("replicasets", "apps", "v1")!;
  const pods = registry.getByPlural("pods")!;
  const selector = { matchLabels: { app: "web" } };
  const template = (image: string) => ({ metadata: { labels: { app: "web" } }, spec: { containers: [{ name: "web", image }] } });
  const deployment: KubernetesObject = { apiVersion: "apps/v1", kind: "Deployment", metadata: {
    name: "web", namespace: "ns", uid: "deployment-uid",
  }, spec: { replicas: 2, selector, strategy: { type: "Recreate" }, template: template("new") } };
  const owner = { apiVersion: "apps/v1", kind: "Deployment", name: "web", uid: "deployment-uid", controller: true };
  const controller = new DeploymentController(store, registry) as unknown as {
    reconcile(resources: { deployments: ResourceDefinition; replicaSets: ResourceDefinition; pods: ResourceDefinition }, namespace?: string): Promise<void>;
  };
  try {
    await store.create(deployments, deployment);
    for (const [name, image, replicas] of [["old", "old", 2], ["new", "new", 0]] as const) {
      await store.create(replicaSets, { apiVersion: "apps/v1", kind: "ReplicaSet", metadata: {
        name, namespace: "ns", uid: name + "-uid", labels: { app: "web" }, ownerReferences: [owner],
      }, spec: { replicas, selector, template: template(image) } });
    }
    let oldPod = await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "old-pod", namespace: "ns", uid: "pod-uid",
      labels: { app: "web" }, ownerReferences: [{ apiVersion: "apps/v1", kind: "ReplicaSet", name: "old", uid: "old-uid", controller: true }] },
      status: { phase: "Running" } });
    const sync = () => controller.reconcile({ deployments, replicaSets, pods }, "ns");
    await sync();
    assert.equal((await store.get(replicaSets, "ns", "old"))?.spec?.replicas, 0);
    await sync();
    assert.equal((await store.get(replicaSets, "ns", "new"))?.spec?.replicas, 0);
    oldPod = await store.update(pods, { ...oldPod, status: { phase: "Succeeded" } }, oldPod.metadata.resourceVersion);
    await sync();
    assert.equal((await store.get(replicaSets, "ns", "new"))?.spec?.replicas, 2);
    assert.equal(oldPod.status?.phase, "Succeeded");
  } finally { await store.close(); }
});
