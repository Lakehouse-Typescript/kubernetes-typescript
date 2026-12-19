import assert from "node:assert/strict";
import { setTimeout as delay } from "node:timers/promises";
import test from "node:test";
import { ApiError } from "../src/api/errors.js";
import { ResourceRegistry, type ResourceDefinition } from "../src/api/resources.js";
import type { KubernetesObject } from "../src/api/types.js";
import { ResourceClaimController } from "../src/cluster/resource-claim-controller.js";
import { MemoryObjectStore } from "../src/storage/memory-object-store.js";

test("resource claims are generated once and shared through PodGroups", async () => {
  class CollisionStore extends MemoryObjectStore {
    collisions = 2;
    override async create(resource: ResourceDefinition, object: KubernetesObject): Promise<KubernetesObject> {
      if (resource.plural === "resourceclaims" && this.collisions-- > 0) throw new ApiError("AlreadyExists", "name collision");
      return super.create(resource, object);
    }
  }
  const registry = new ResourceRegistry(), store = new CollisionStore();
  const pods = registry.getByPlural("pods")!, claims = registry.getByPlural("resourceclaims", "resource.k8s.io", "v1")!;
  const templates = registry.getByPlural("resourceclaimtemplates", "resource.k8s.io", "v1")!;
  const groups = registry.getByPlural("podgroups", "scheduling.k8s.io", "v1beta1")!;
  const template = await store.create(templates, { apiVersion: "resource.k8s.io/v1", kind: "ResourceClaimTemplate",
    metadata: { name: "device", namespace: "test" }, spec: { metadata: { labels: { app: "example" }, annotations: { note: "keep" } },
      spec: { devices: { requests: [{ name: "device", exactly: { deviceClassName: "example" } }] } } } });
  const group = await store.create(groups, { apiVersion: "scheduling.k8s.io/v1beta1", kind: "PodGroup",
    metadata: { name: "group", namespace: "test", uid: "group-uid" },
    spec: { resourceClaims: [{ name: "shared", resourceClaimTemplateName: "device" }] } });
  const pod = await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "pod", namespace: "test", uid: "pod-uid" },
    spec: { schedulingGroup: { podGroupName: "group" }, resourceClaims: [
      { name: "shared", resourceClaimTemplateName: "device" }, { name: "local", resourceClaimTemplateName: "device" },
      { name: "existing", resourceClaimName: "already-created" }, { name: "missing", resourceClaimTemplateName: "absent" },
    ] } });
  const errors: unknown[] = [];
  const controller = new ResourceClaimController(store, registry, { onError: (error) => errors.push(error) });
  const reconcile = (controller as unknown as { reconcileOnce(namespace?: string): Promise<void> }).reconcileOnce.bind(controller);
  try {
    await reconcile("test");
    const generated = (await store.list(claims, "test")).items;
    assert.equal(generated.length, 2);
    const shared = generated.find((claim) => claim.metadata.ownerReferences?.[0]?.uid === "group-uid")!;
    const local = generated.find((claim) => claim.metadata.ownerReferences?.[0]?.uid === "pod-uid")!;
    assert.deepEqual(shared.spec, (template.spec?.spec));
    assert.deepEqual(shared.metadata.labels, { app: "example" });
    assert.deepEqual(local.metadata.annotations, { note: "keep", "resource.kubernetes.io/pod-claim-name": "local" });
    assert.deepEqual((await store.get(groups, "test", group.metadata.name!))?.status?.resourceClaimStatuses,
      [{ name: "shared", resourceClaimName: shared.metadata.name }]);
    const currentPod = (await store.get(pods, "test", pod.metadata.name!))!;
    assert.deepEqual(currentPod.status?.resourceClaimStatuses, [
      { name: "shared", resourceClaimName: shared.metadata.name }, { name: "local", resourceClaimName: local.metadata.name },
    ]);
    await reconcile("test");
    assert.equal((await store.list(claims, "test")).items.length, 2);
    assert.equal((await store.get(pods, "test", "pod"))?.metadata.resourceVersion, currentPod.metadata.resourceVersion);
    assert.deepEqual(errors, []);
  } finally { await store.close(); }
});

test("resource claim watches reconcile templates added after a Pod", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const pods = registry.getByPlural("pods")!, claims = registry.getByPlural("resourceclaims", "resource.k8s.io", "v1")!;
  const templates = registry.getByPlural("resourceclaimtemplates", "resource.k8s.io", "v1")!;
  await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "pod", namespace: "test", uid: "pod" },
    spec: { resourceClaims: [{ name: "device", resourceClaimTemplateName: "template" }] } });
  const errors: unknown[] = [], stop = new AbortController();
  const running = new ResourceClaimController(store, registry, { onError: (error) => errors.push(error) }).run(stop.signal);
  try {
    await store.create(templates, { apiVersion: "resource.k8s.io/v1", kind: "ResourceClaimTemplate",
      metadata: { name: "template", namespace: "test" }, spec: { spec: { devices: { requests: [] } } } });
    const deadline = Date.now() + 5000;
    while ((await store.list(claims, "test")).items.length !== 1) {
      if (Date.now() > deadline) assert.fail("ResourceClaim was not generated");
      await delay(10);
    }
    assert.deepEqual(errors, []);
  } finally { stop.abort(); await running; await store.close(); }
});
