import assert from "node:assert/strict";
import test from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { ResourceRegistry, type ResourceDefinition } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { ResourceClaimController } from "../../src/cluster/resource-claim-controller.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

const protection = "resource.kubernetes.io/delete-protection";
const allocation = { devices: { results: [{ request: "gpu", driver: "gpu.example", pool: "node", device: "gpu-0" }] } };

function fixture() {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const pods = registry.getByPlural("pods")!;
  const claims = registry.getByPlural("resourceclaims", "resource.k8s.io", "v1")!;
  const templates = registry.getByPlural("resourceclaimtemplates", "resource.k8s.io", "v1")!;
  const groups = registry.getByPlural("podgroups", "scheduling.k8s.io", "v1beta1")!;
  const errors: unknown[] = [];
  const controller = new ResourceClaimController(store, registry, { onError: (error) => errors.push(error) });
  const reconcile = (): Promise<void> => (controller as unknown as { reconcileOnce(namespace?: string): Promise<void> }).reconcileOnce("test");
  const pod = (name: string, options: { nodeName?: string; phase?: string; deleting?: boolean; claims?: unknown[]; uid?: string } = {}):
  Promise<KubernetesObject> => store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "test", uid: options.uid ?? name + "-uid",
    ...(options.deleting === true ? { deletionTimestamp: "2026-12-01T00:00:00Z" } : {}) },
  spec: { ...(options.nodeName === undefined ? {} : { nodeName: options.nodeName }), resourceClaims: options.claims ?? [{ name: "gpu", resourceClaimName: "shared" }] },
  status: { phase: options.phase ?? "Pending" } });
  const claim = (name: string, reservedBy: string[], metadata: Partial<KubernetesObject["metadata"]> = {}): Promise<KubernetesObject> =>
    store.create(claims, { apiVersion: "resource.k8s.io/v1", kind: "ResourceClaim", metadata: { name, namespace: "test", uid: name + "-claim", ...metadata },
      spec: { devices: { requests: [] } }, status: { allocation, devices: [{ driver: "gpu.example", pool: "node", device: "gpu-0" }],
        ...(reservedBy.length === 0 ? {} : { reservedFor: reservedBy.map((consumer) => ({ resource: "pods", name: consumer, uid: consumer + "-uid" })) }) } });
  const read = (resource: ResourceDefinition, name: string): Promise<KubernetesObject | undefined> => store.get(resource, "test", name);
  return { registry, store, pods, claims, templates, groups, errors, controller, reconcile, pod, claim, read };
}

function reservations(claim: KubernetesObject | undefined): unknown[] {
  return ((claim?.status?.reservedFor ?? []) as Array<{ name: string }>).map((entry) => entry.name);
}

test("a claim keeps live consumers and loses finished, deleted and replaced ones", async () => {
  const f = fixture();
  try {
    await f.pod("running", { nodeName: "node", phase: "Running" });
    await f.pod("stopping", { nodeName: "node", phase: "Running", deleting: true });
    await f.pod("succeeded", { nodeName: "node", phase: "Succeeded" });
    await f.pod("failed", { nodeName: "node", phase: "Failed" });
    await f.pod("never-scheduled", { deleting: true });
    await f.pod("replaced", { uid: "another-uid" });
    const created = await f.claim("shared", ["running", "stopping", "succeeded", "failed", "never-scheduled", "replaced", "gone"],
      { finalizers: [protection] });
    const foreign = { apiGroup: "example.com", resource: "widgets", name: "widget", uid: "widget-uid" };
    (created.status!.reservedFor as unknown[]).push(foreign);
    await f.store.update(f.claims, created, created.metadata.resourceVersion);
    await f.reconcile();
    const claim = (await f.read(f.claims, "shared"))!;
    assert.deepEqual(reservations(claim), ["running", "stopping", "widget"]);
    assert.deepEqual(claim.status?.allocation, allocation);
    assert.deepEqual(claim.metadata.finalizers, [protection]);
    await f.reconcile();
    assert.equal((await f.read(f.claims, "shared"))?.metadata.resourceVersion, claim.metadata.resourceVersion);
    assert.deepEqual(f.errors, []);
  } finally { await f.store.close(); }
});

test("the last consumer frees the devices of a claim and an unused allocation stays", async () => {
  const f = fixture();
  try {
    await f.claim("shared", ["gone"], { finalizers: [protection, "example.com/keep"] });
    const unused = await f.claim("unused", []);
    await f.reconcile();
    const released = (await f.read(f.claims, "shared"))!;
    assert.deepEqual(released.status, {});
    assert.deepEqual(released.metadata.finalizers, ["example.com/keep"]);
    // Drivers may allocate before they reserve.
    assert.deepEqual(await f.read(f.claims, "unused"), unused);
  } finally { await f.store.close(); }
});

test("a reservation made after the Pods were listed is checked against the store", async () => {
  const f = fixture();
  try {
    const list = f.store.list.bind(f.store);
    f.store.list = async (resource, namespace, projection, options) => {
      const result = await list(resource, namespace, projection, options);
      if (resource.plural === "pods") {
        await f.pod("newer", { nodeName: "node" });
        await f.claim("shared", ["newer"]);
      }
      if (resource.plural !== "resourceclaims") return result;
      while (await f.read(f.claims, "shared") === undefined) await delay(1);
      return list(resource, namespace, projection, options);
    };
    await f.reconcile();
    assert.deepEqual(reservations(await f.read(f.claims, "shared")), ["newer"]);
  } finally { await f.store.close(); }
});

test("generated claims of finished Pods are deleted and not created again", async () => {
  const f = fixture();
  try {
    await f.store.create(f.templates, { apiVersion: f.templates.apiVersion, kind: f.templates.kind,
      metadata: { name: "gpu", namespace: "test" }, spec: { spec: { devices: { requests: [] } } } });
    const pod = await f.pod("job", { claims: [{ name: "gpu", resourceClaimTemplateName: "gpu" }] });
    await f.reconcile();
    const generated = (await f.store.list(f.claims, "test")).items[0]!;
    const reserved = await f.store.update(f.claims, { ...generated, metadata: { ...generated.metadata, finalizers: [protection] },
      status: { allocation, reservedFor: [{ resource: "pods", name: "job", uid: pod.metadata.uid }] } }, generated.metadata.resourceVersion);
    await f.reconcile();
    assert.deepEqual(await f.read(f.claims, reserved.metadata.name!), reserved);
    const running = (await f.read(f.pods, "job"))!;
    await f.store.update(f.pods, { ...running, status: { ...running.status, phase: "Succeeded" } }, running.metadata.resourceVersion);
    await f.reconcile();
    await f.reconcile();
    assert.deepEqual((await f.store.list(f.claims, "test")).items, []);
    assert.deepEqual(f.errors, []);
  } finally { await f.store.close(); }
});

test("a deleted claim waits for its consumers and then loses the protection finalizer", async () => {
  const f = fixture();
  try {
    const pod = await f.pod("user", { nodeName: "node", phase: "Running" });
    await f.claim("shared", ["user"], { finalizers: [protection], deletionTimestamp: "2026-12-01T00:00:00Z" });
    await f.claim("idle", [], { finalizers: [protection], deletionTimestamp: "2026-12-01T00:00:00Z" });
    await f.reconcile();
    assert.deepEqual(reservations(await f.read(f.claims, "shared")), ["user"]);
    assert.equal(await f.read(f.claims, "idle"), undefined);
    await f.store.delete(f.pods, "test", "user", pod.metadata.resourceVersion);
    await f.reconcile();
    assert.equal(await f.read(f.claims, "shared"), undefined);
  } finally { await f.store.close(); }
});

test("an allocated claim is reserved for a Pod that was bound without the scheduler", async () => {
  const f = fixture();
  try {
    await f.claim("shared", []);
    await f.pod("bound", { nodeName: "node" });
    await f.pod("waiting");
    await f.reconcile();
    const claim = (await f.read(f.claims, "shared"))!;
    assert.deepEqual(claim.status?.reservedFor, [{ resource: "pods", name: "bound", uid: "bound-uid" }]);
    await f.reconcile();
    assert.equal((await f.read(f.claims, "shared"))?.metadata.resourceVersion, claim.metadata.resourceVersion);
  } finally { await f.store.close(); }
});

test("reservations of a missing PodGroup are released", async () => {
  const f = fixture();
  try {
    await f.store.create(f.groups, { apiVersion: f.groups.apiVersion, kind: f.groups.kind, metadata: { name: "live", namespace: "test", uid: "live-uid" }, spec: {} });
    const claim = await f.claim("shared", []);
    const reservation = (name: string) => ({ apiGroup: "scheduling.k8s.io", resource: "podgroups", name, uid: name + "-uid" });
    await f.store.update(f.claims, { ...claim, status: { ...claim.status, reservedFor: [reservation("live"), reservation("gone")] } },
      claim.metadata.resourceVersion);
    await f.reconcile();
    assert.deepEqual(reservations(await f.read(f.claims, "shared")), ["live"]);
  } finally { await f.store.close(); }
});

test("deleting the Pod that used a claim releases it, and Pods without claims cause no work", async () => {
  const f = fixture();
  let lists = 0;
  const list = f.store.list.bind(f.store);
  f.store.list = (...values) => { lists += 1; return list(...values); };
  const stop = new AbortController();
  const pod = await f.pod("user", { nodeName: "node", phase: "Running" });
  await f.claim("shared", ["user"]);
  const running = f.controller.run(stop.signal);
  try {
    await delay(200);
    assert.deepEqual(reservations(await f.read(f.claims, "shared")), ["user"]);
    const before = lists;
    await f.pod("plain", { claims: [] });
    await delay(50);
    assert.equal(lists, before);
    await f.store.delete(f.pods, "test", "user", pod.metadata.resourceVersion);
    const deadline = Date.now() + 5_000;
    while ((await f.read(f.claims, "shared"))?.status?.allocation !== undefined) {
      if (Date.now() > deadline) assert.fail("the claim was not deallocated");
      await delay(10);
    }
    assert.deepEqual(f.errors, []);
  } finally {
    stop.abort();
    await running;
    await f.store.close();
  }
});

test("an allocated claim in use gets the protection finalizer, so deleting it waits for the Pod", async () => {
  const f = fixture();
  try {
    const pod = await f.pod("user", { nodeName: "node", phase: "Running" });
    await f.claim("shared", ["user"], { finalizers: ["example.com/keep"] });
    const unused = await f.claim("unused", []);
    await f.reconcile();
    const claim = (await f.read(f.claims, "shared"))!;
    assert.deepEqual(claim.metadata.finalizers, ["example.com/keep", protection]);
    assert.deepEqual(claim.status?.allocation, allocation);
    // A claim that nobody uses is left as it is, and one write is enough.
    assert.deepEqual(await f.read(f.claims, "unused"), unused);
    await f.reconcile();
    assert.equal((await f.read(f.claims, "shared"))?.metadata.resourceVersion, claim.metadata.resourceVersion);

    const deleting = await f.store.update(f.claims, { ...claim, metadata: { ...claim.metadata, finalizers: [protection],
      deletionTimestamp: "2026-12-01T00:00:00Z" } }, claim.metadata.resourceVersion);
    await f.reconcile();
    assert.deepEqual(await f.read(f.claims, "shared"), deleting);
    const stopped = await f.store.update(f.pods, { ...pod, status: { phase: "Succeeded" } }, pod.metadata.resourceVersion);
    assert.equal(stopped.status?.phase, "Succeeded");
    await f.reconcile();
    assert.equal(await f.read(f.claims, "shared"), undefined);
    assert.deepEqual(f.errors, []);
  } finally { await f.store.close(); }
});

test("no finalizer is added to a claim that is already being deleted", async () => {
  const f = fixture();
  try {
    await f.pod("user", { nodeName: "node", phase: "Running" });
    const claim = await f.claim("shared", ["user"], { finalizers: ["example.com/keep"], deletionTimestamp: "2026-12-01T00:00:00Z" });
    await f.reconcile();
    assert.deepEqual(await f.read(f.claims, "shared"), claim);
  } finally { await f.store.close(); }
});

test("a reservation the scheduler makes during the release is kept together with the allocation", async () => {
  const f = fixture();
  await f.pod("next", { nodeName: "node", phase: "Running" });
  await f.claim("shared", ["gone"], { finalizers: [protection] });
  const update = f.store.update.bind(f.store);
  let raced = false;
  f.store.update = async (resource, object, version) => {
    if (!raced && resource.plural === "resourceclaims") {
      raced = true;
      const latest = (await f.read(f.claims, "shared"))!;
      await update(f.claims, { ...latest, status: { ...latest.status, reservedFor: [
        ...latest.status!.reservedFor as unknown[], { resource: "pods", name: "next", uid: "next-uid" }] } }, latest.metadata.resourceVersion);
    }
    return update(resource, object, version);
  };
  const stop = new AbortController(), running = f.controller.run(stop.signal);
  try {
    const deadline = Date.now() + 5_000;
    while (reservations(await f.read(f.claims, "shared")).join() !== "next") {
      if (Date.now() > deadline) assert.fail("the finished consumer was not released");
      await delay(10);
    }
    const claim = (await f.read(f.claims, "shared"))!;
    assert.equal(raced, true);
    assert.deepEqual(claim.status?.allocation, allocation);
    assert.deepEqual(claim.metadata.finalizers, [protection]);
    assert.deepEqual(f.errors, []);
  } finally {
    stop.abort();
    await running;
    await f.store.close();
  }
});
