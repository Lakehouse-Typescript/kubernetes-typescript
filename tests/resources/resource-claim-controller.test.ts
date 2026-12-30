import assert from "node:assert/strict";
import { setTimeout as delay } from "node:timers/promises";
import test from "node:test";
import { ApiError } from "../../src/api/errors.js";
import { ResourceRegistry, type ResourceDefinition } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { ResourceClaimController } from "../../src/cluster/resource-claim-controller.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";
import type { WatchOptions, WatchSubscription } from "../../src/storage/object-store.js";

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

test("resource claim reconciliation exits when APIs are missing and skips incomplete owners", async () => {
  const store = new MemoryObjectStore();
  const unavailable = new ResourceClaimController(store, new ResourceRegistry([]));
  await unavailable.run(new AbortController().signal);
  await (unavailable as unknown as { reconcileOnce(namespace?: string): Promise<void> }).reconcileOnce("ns");

  const fullRegistry = new ResourceRegistry();
  const pods = fullRegistry.getByPlural("pods")!, claims = fullRegistry.getByPlural("resourceclaims", "resource.k8s.io", "v1")!;
  const templates = fullRegistry.getByPlural("resourceclaimtemplates", "resource.k8s.io", "v1")!;
  const partialRegistry = new ResourceRegistry([pods, claims, templates]);
  const groupResource = fullRegistry.getByPlural("podgroups", "scheduling.k8s.io", "v1beta1")!;
  const podGroups = await store.create(groupResource, { apiVersion: groupResource.apiVersion, kind: groupResource.kind,
    metadata: { name: "group", namespace: "ns", uid: "group" },
    spec: { resourceClaims: [null, {}, { name: 7, resourceClaimTemplateName: "template" },
      { name: "missing", resourceClaimTemplateName: "absent" }] } });
  await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "no-uid", namespace: "ns", uid: "" },
    spec: { resourceClaims: [{ name: "device", resourceClaimTemplateName: "template" }] } });
  await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "deleting", namespace: "ns", uid: "pod", deletionTimestamp: "2026-12-01T00:00:00Z" },
    spec: { resourceClaims: [{ name: "device", resourceClaimTemplateName: "template" }] } });
  await (new ResourceClaimController(store, partialRegistry) as unknown as { reconcileOnce(namespace?: string): Promise<void> }).reconcileOnce("ns");
  assert.equal((await store.list(claims, "ns")).items.length, 0);
  assert.equal((await store.get(groupResource, "ns", podGroups.metadata.name!))?.status, undefined);
  await store.close();
});

test("resource claim allocation caps generated-name retries and reports create failures", async () => {
  class CollisionStore extends MemoryObjectStore {
    attempts = 0;
    override async create(resource: ResourceDefinition, object: KubernetesObject): Promise<KubernetesObject> {
      if (resource.plural === "resourceclaims") {
        this.attempts++;
        throw new ApiError("AlreadyExists", "generated claim name collided");
      }
      return super.create(resource, object);
    }
  }
  const registry = new ResourceRegistry(), store = new CollisionStore();
  const pods = registry.getByPlural("pods")!, claims = registry.getByPlural("resourceclaims", "resource.k8s.io", "v1")!;
  const templates = registry.getByPlural("resourceclaimtemplates", "resource.k8s.io", "v1")!;
  await store.create(templates, { apiVersion: templates.apiVersion, kind: templates.kind,
    metadata: { name: "device", namespace: "ns" }, spec: { spec: { devices: { requests: [] } } } });
  await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "pod", namespace: "ns", uid: "pod" },
    spec: { resourceClaims: [{ name: "device", resourceClaimTemplateName: "device" }] } });
  const errors: unknown[] = [];
  const controller = new ResourceClaimController(store, registry, { onError: (error) => errors.push(error) });
  await (controller as unknown as { reconcileOnce(namespace?: string): Promise<void> }).reconcileOnce("ns");
  assert.equal(store.attempts, 5);
  assert.equal(errors.length, 1);
  assert.match(String(errors[0]), /could not create a ResourceClaim/);
  assert.equal((await store.list(claims, "ns")).items.length, 0);
  await store.close();
});

test("resource claim reconciliation reports PodGroup and Pod creation failures", async () => {
  class SelectedFailureStore extends MemoryObjectStore {
    failOwnerKind: "PodGroup" | "Pod" | undefined = "PodGroup";
    override async create(resource: ResourceDefinition, object: KubernetesObject): Promise<KubernetesObject> {
      if (resource.plural === "resourceclaims" && object.metadata.ownerReferences?.[0]?.kind === this.failOwnerKind) {
        const ownerKind = this.failOwnerKind;
        this.failOwnerKind = undefined;
        throw new Error(ownerKind + " claim write failed");
      }
      return super.create(resource, object);
    }
  }
  const registry = new ResourceRegistry(), store = new SelectedFailureStore();
  const pods = registry.getByPlural("pods")!, claims = registry.getByPlural("resourceclaims", "resource.k8s.io", "v1")!;
  const templates = registry.getByPlural("resourceclaimtemplates", "resource.k8s.io", "v1")!;
  const groups = registry.getByPlural("podgroups", "scheduling.k8s.io", "v1beta1")!;
  await store.create(templates, { apiVersion: templates.apiVersion, kind: templates.kind,
    metadata: { name: "template", namespace: "ns" }, spec: { spec: { devices: { requests: [] } } } });
  const group = await store.create(groups, { apiVersion: groups.apiVersion, kind: groups.kind,
    metadata: { name: "group", namespace: "ns", uid: "group" },
    spec: { resourceClaims: [{ name: "shared", resourceClaimTemplateName: "template" }] } });
  const pod = await store.create(pods, { apiVersion: pods.apiVersion, kind: pods.kind,
    metadata: { name: "pod", namespace: "ns", uid: "pod" },
    spec: { resourceClaims: [{ name: "private", resourceClaimTemplateName: "template" }] } });
  const errors: unknown[] = [];
  const controller = new ResourceClaimController(store, registry, { onError: (error) => errors.push(error) });
  await (controller as unknown as { reconcileOnce(namespace?: string): Promise<void> }).reconcileOnce("ns");
  assert.equal(errors.length, 1);
  assert.match(String(errors[0]), /PodGroup claim write failed/);
  assert.equal((await store.get(groups, "ns", group.metadata.name!))?.status, undefined);
  const podStatuses = (await store.get(pods, "ns", pod.metadata.name!))?.status?.resourceClaimStatuses as Array<Record<string, unknown>> | undefined;
  assert.equal(podStatuses?.length, 1);
  assert.equal(podStatuses?.[0]?.name, "private");
  assert.match(String(podStatuses?.[0]?.resourceClaimName), /^pod-private-/);

  store.failOwnerKind = "Pod";
  const anotherPod = await store.create(pods, { apiVersion: pods.apiVersion, kind: pods.kind,
    metadata: { name: "another", namespace: "ns", uid: "another" },
    spec: { resourceClaims: [{ name: "private", resourceClaimTemplateName: "template" }] } });
  await (controller as unknown as { reconcileOnce(namespace?: string): Promise<void> }).reconcileOnce("ns");
  assert.equal(errors.length, 2);
  assert.match(String(errors[1]), /Pod claim write failed/);
  assert.equal((await store.get(pods, "ns", anotherPod.metadata.name!))?.status?.resourceClaimStatuses, undefined);
  assert.equal((await store.list(claims, "ns")).items.length, 2);
  await store.close();
});

test("resource claim controller reports a watch failure and shuts down cleanly", async () => {
  class WatchFailureStore extends MemoryObjectStore {
    failed = false;
    override async watch(options: WatchOptions): Promise<WatchSubscription> {
      if (!this.failed) {
        this.failed = true;
        throw new Error("watch unavailable");
      }
      return super.watch(options);
    }
  }
  const registry = new ResourceRegistry(), store = new WatchFailureStore();
  const errors: unknown[] = [], stop = new AbortController();
  const running = new ResourceClaimController(store, registry, { onError: (error) => errors.push(error) }).run(stop.signal);
  try {
    const deadline = Date.now() + 1000;
    while (errors.length === 0) {
      if (Date.now() > deadline) assert.fail("watch failure was not reported");
      await delay(5);
    }
    assert.match(String(errors[0]), /watch unavailable/);
  } finally {
    stop.abort();
    await running;
    await store.close();
  }
});
