import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry, type ResourceDefinition } from "../src/api/resources.js";
import { DeploymentController } from "../src/cluster/deployment-controller.js";
import { MemoryObjectStore } from "../src/storage/memory-object-store.js";

test("stable Deployments retain templates and detect changes beyond the revision hash", async () => {
  class CountingStore extends MemoryObjectStore {
    updates = 0;
    override async update(...args: Parameters<MemoryObjectStore["update"]>) {
      this.updates++;
      return super.update(...args);
    }
  }
  const registry = new ResourceRegistry(), store = new CountingStore(0), errors: unknown[] = [];
  const resources = { deployments: registry.getByPlural("deployments", "apps", "v1")!,
    replicaSets: registry.getByPlural("replicasets", "apps", "v1")!, pods: registry.getByPlural("pods")! };
  const controller = new DeploymentController(store, registry, { onError: (error) => errors.push(error) }) as unknown as {
    reconcile(resources: { deployments: ResourceDefinition; replicaSets: ResourceDefinition; pods: ResourceDefinition }, namespace: string): Promise<void>;
  };
  const labels = { app: "web", tier: "frontend" }, selector = { matchLabels: { app: "web" } };
  const template = (value: string) => ({ metadata: { labels, annotations: { checksum: "one" } },
    spec: { containers: [{ name: "web", image: "example", env: [{ name: "CONFIG", value }] }] } });
  try {
    await store.create(resources.deployments, { apiVersion: "apps/v1", kind: "Deployment", metadata: {
      namespace: "ns", name: "web", uid: "deployment", generation: 1,
    }, spec: { replicas: 1, selector, template: template("old") } });
    await store.create(resources.replicaSets, { apiVersion: "apps/v1", kind: "ReplicaSet", metadata: {
      namespace: "ns", name: "web-old", uid: "replica", labels, ownerReferences: [{ apiVersion: "apps/v1", kind: "Deployment",
        name: "web", uid: "deployment", controller: true }], annotations: { "deployment.kubernetes.io/revision": "1" },
    }, spec: { replicas: 1, minReadySeconds: 0, selector, template: {
      ...template("old"), metadata: { labels: { ...labels, "pod-template-hash": "abc" }, annotations: { checksum: "one" } },
    } }, status: { replicas: 1, readyReplicas: 1, availableReplicas: 1 } });
    const sync = () => controller.reconcile(resources, "ns");
    await sync();
    store.updates = 0;
    await sync();
    assert.equal(store.updates, 0);
    const existing = (await store.get(resources.replicaSets, "ns", "web-old"))!;
    assert.equal((existing.spec?.template as ReturnType<typeof template>).metadata.labels.tier, "frontend");
    assert.equal(((existing.spec?.template as ReturnType<typeof template>).metadata.labels as Record<string, string>)["pod-template-hash"], "abc");
    const deployment = (await store.get(resources.deployments, "ns", "web"))!;
    await store.update(resources.deployments, { ...deployment, spec: { ...deployment.spec, template: template("new") } }, deployment.metadata.resourceVersion);
    await sync();
    const sets = (await store.list(resources.replicaSets, "ns")).items;
    assert.equal(sets.length, 2);
    assert.ok(sets.some((set) => (set.spec?.template as ReturnType<typeof template>).spec.containers[0]?.env[0]?.value === "new"));
    assert.deepEqual(errors, []);
  } finally { await store.close(); }
});
