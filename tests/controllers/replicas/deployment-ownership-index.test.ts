import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry, type ResourceDefinition } from "../../../src/api/resources.js";
import type { KubernetesObject, OwnerReference } from "../../../src/api/types.js";
import { DeploymentController } from "../../../src/cluster/deployment-controller.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

test("a released ReplicaSet can be adopted in the same pass and terminating Pods follow its owner", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore(), errors: unknown[] = [];
  const deployments = registry.getByPlural("deployments", "apps", "v1")!;
  const replicaSets = registry.getByPlural("replicasets", "apps", "v1")!;
  const pods = registry.getByPlural("pods")!;
  const controller = new DeploymentController(store, registry, { onError: (error) => errors.push(error) }) as unknown as {
    reconcile(resources: { deployments: ResourceDefinition; replicaSets: ResourceDefinition; pods: ResourceDefinition }, namespace: string): Promise<void>;
  };
  const owner = (name: string): OwnerReference => ({ apiVersion: "apps/v1", kind: "Deployment", name, uid: name, controller: true });
  const template = (app: string) => ({ metadata: { labels: { app } }, spec: { containers: [{ name: "web", image: "example" }] } });
  const deployment = (name: string, app: string): KubernetesObject => ({
    apiVersion: "apps/v1", kind: "Deployment", metadata: { name, namespace: "ns", uid: name },
    spec: { paused: true, replicas: 1, selector: { matchLabels: { app } }, template: template(app) },
  });
  try {
    await store.create(deployments, deployment("a", "blue"));
    await store.create(deployments, deployment("b", "red"));
    await store.create(replicaSets, {
      apiVersion: "apps/v1", kind: "ReplicaSet", metadata: {
        name: "set", namespace: "ns", uid: "set", labels: { app: "red" }, ownerReferences: [owner("a")],
      }, spec: { replicas: 1, selector: { matchLabels: { app: "red" } }, template: template("red") }, status: { replicas: 1 },
    });
    for (const [name, uid, phase, terminating] of [
      ["terminating", "set", "Running", true], ["finished", "set", "Succeeded", true],
      ["running", "set", "Running", false], ["foreign", "other", "Running", true],
    ] as const) {
      await store.create(pods, {
        apiVersion: "v1", kind: "Pod", metadata: {
          name, namespace: "ns", uid: name, ...(terminating ? { deletionTimestamp: "2026-01-01T00:00:00Z" } : {}),
          ownerReferences: [{ apiVersion: "apps/v1", kind: "ReplicaSet", name: uid, uid, controller: true }],
        }, status: { phase },
      });
    }
    await controller.reconcile({ deployments, replicaSets, pods }, "ns");
    assert.deepEqual(errors, []);
    assert.equal((await store.get(replicaSets, "ns", "set"))?.metadata.ownerReferences?.[0]?.uid, "b");
    assert.equal((await store.get(deployments, "ns", "a"))?.status?.terminatingReplicas, undefined);
    assert.equal((await store.get(deployments, "ns", "b"))?.status?.terminatingReplicas, 1);
  } finally { await store.close(); }
});

test("Deployment ReplicaSet cleanup waits for finalizers and deletes after they clear", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const replicaSets = registry.getByPlural("replicasets", "apps", "v1")!;
  const controller = new DeploymentController(store, registry) as unknown as {
    deleteReplicaSet(replicaSet: KubernetesObject, resource: ResourceDefinition): Promise<void>;
  };
  try {
    const set = await store.create(replicaSets, { apiVersion: "apps/v1", kind: "ReplicaSet", metadata: {
      name: "held", namespace: "ns", uid: "held-uid", finalizers: ["example.test/hold"],
    }, spec: { replicas: 0 } });

    await controller.deleteReplicaSet(set, replicaSets);
    const deleting = await store.get(replicaSets, "ns", "held");
    assert.ok(deleting?.metadata.deletionTimestamp);
    assert.equal(deleting?.metadata.deletionGracePeriodSeconds, 0);

    await controller.deleteReplicaSet(deleting!, replicaSets);
    const held = await store.get(replicaSets, "ns", "held");
    assert.equal(held?.metadata.deletionTimestamp, deleting?.metadata.deletionTimestamp);

    const released = await store.update(replicaSets, { ...held!, metadata: { ...held!.metadata, finalizers: [] } }, held!.metadata.resourceVersion);
    await controller.deleteReplicaSet(released, replicaSets);
    assert.equal(await store.get(replicaSets, "ns", "held"), undefined);
  } finally { await store.close(); }
});
