import assert from "node:assert/strict";
import test from "node:test";
import { setImmediate as yieldToEventLoop } from "node:timers/promises";
import { ApiError } from "../../src/api/errors.js";
import { record } from "../../src/api/json.js";
import { ResourceRegistry, type ResourceDefinition } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { AdmissionEnforcingObjectStore } from "../../src/cluster/admission-enforcing-object-store.js";
import { LimitRangeAdmission } from "../../src/cluster/limit-range-admission.js";
import { PriorityAdmission } from "../../src/cluster/priority-admission.js";
import { ResourceQuotaController } from "../../src/cluster/resource-quota-controller.js";
import { RuntimeClassAdmission } from "../../src/cluster/runtime-class-admission.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";
import type { WatchOptions, WatchSubscription } from "../../src/storage/object-store.js";

class CountingMemoryObjectStore extends MemoryObjectStore {
  namespaceObjectListCalls = 0;
  watchCalls = 0;
  watchedResources = new Set<string>();

  override list(resource: ResourceDefinition, namespace?: string) {
    if (namespace !== undefined && resource.kind !== "ResourceQuota") this.namespaceObjectListCalls += 1;
    return super.list(resource, namespace);
  }

  override watch(options: WatchOptions): Promise<WatchSubscription> {
    this.watchCalls += 1;
    this.watchedResources.add(options.resource.group + "/" + options.resource.plural);
    return super.watch(options);
  }
}

async function waitUntil(predicate: () => boolean | Promise<boolean>): Promise<void> {
  const deadline = Date.now() + 5_000;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
  assert.fail("condition was not met before timeout");
}

function pod(resource: ResourceDefinition, name: string, cpu: string): KubernetesObject {
  return {
    apiVersion: resource.apiVersion,
    kind: resource.kind,
    metadata: { name, namespace: "default" },
    spec: {
      containers: [{ name: "app", resources: { requests: { cpu } } }],
    },
  };
}

test("quota admission applies write deltas without listing namespace objects", async () => {
  const registry = new ResourceRegistry();
  const quotaResource = registry.getByPlural("resourcequotas");
  const podResource = registry.getByPlural("pods");
  assert.ok(quotaResource);
  assert.ok(podResource);

  const store = new CountingMemoryObjectStore();
  await store.create(quotaResource, {
    apiVersion: quotaResource.apiVersion,
    kind: quotaResource.kind,
    metadata: { name: "cpu", namespace: "default" },
    spec: { hard: { "requests.cpu": "1" } },
    status: { hard: { "requests.cpu": "1" }, used: { "requests.cpu": "100m" } },
  });
  await store.create(podResource, pod(podResource, "existing", "100m"));

  const controller = new ResourceQuotaController(store, registry);
  await controller.initialize();
  store.namespaceObjectListCalls = 0;
  const reservations = await controller.reserveWrites([{
    operation: "create",
    resource: podResource,
    object: pod(podResource, "new", "200m"),
  }]);

  assert.equal(store.namespaceObjectListCalls, 0);
  assert.equal(reservations.length, 1);
  assert.equal(record(record(reservations[0]?.object.status)?.used)?.["requests.cpu"], "300m");
});

test("storage class quota admission applies PVC write deltas without a namespace scan", async () => {
  const registry = new ResourceRegistry();
  const quotaResource = registry.getByPlural("resourcequotas");
  const claimResource = registry.getByPlural("persistentvolumeclaims");
  assert.ok(quotaResource);
  assert.ok(claimResource);

  const store = new CountingMemoryObjectStore();
  await store.create(quotaResource, {
    apiVersion: quotaResource.apiVersion,
    kind: quotaResource.kind,
    metadata: { name: "fast-storage", namespace: "default" },
    spec: { hard: { "fast.storageclass.storage.k8s.io/requests.storage": "1Gi" } },
    status: {
      hard: { "fast.storageclass.storage.k8s.io/requests.storage": "1Gi" },
      used: { "fast.storageclass.storage.k8s.io/requests.storage": "100Mi" },
    },
  });
  await store.create(claimResource, {
    apiVersion: claimResource.apiVersion,
    kind: claimResource.kind,
    metadata: { name: "existing", namespace: "default" },
    spec: { storageClassName: "fast", resources: { requests: { storage: "100Mi" } } },
  });

  const controller = new ResourceQuotaController(store, registry);
  await controller.initialize();
  store.namespaceObjectListCalls = 0;
  const reservations = await controller.reserveWrites([{
    operation: "create",
    resource: claimResource,
    object: {
      apiVersion: claimResource.apiVersion,
      kind: claimResource.kind,
      metadata: { name: "new", namespace: "default" },
      spec: { storageClassName: "fast", resources: { requests: { storage: "200Mi" } } },
    },
  }]);

  assert.equal(store.namespaceObjectListCalls, 0);
  assert.equal(reservations.length, 1);
});

test("quota initialization repairs persisted usage before incremental admission", async () => {
  const registry = new ResourceRegistry();
  const quotaResource = registry.getByPlural("resourcequotas");
  const podResource = registry.getByPlural("pods");
  assert.ok(quotaResource);
  assert.ok(podResource);

  const store = new CountingMemoryObjectStore();
  await store.create(quotaResource, {
    apiVersion: quotaResource.apiVersion,
    kind: quotaResource.kind,
    metadata: { name: "cpu", namespace: "default" },
    spec: { hard: { "requests.cpu": "1" } },
    status: { hard: { "requests.cpu": "1" }, used: { "requests.cpu": "0m" } },
  });
  await store.create(podResource, pod(podResource, "existing", "100m"));

  const controller = new ResourceQuotaController(store, registry);
  await controller.initialize();
  const quota = await store.get(quotaResource, "default", "cpu");
  assert.equal(record(record(quota?.status)?.used)?.["requests.cpu"], "100m");

  await assert.rejects(controller.reserveWrites([{
    operation: "create",
    resource: podResource,
    object: pod(podResource, "too-large", "950m"),
  }]), (error: unknown) => error instanceof ApiError && error.reason === "Forbidden");
});

test("quota watch reconciles spec changes and ignores status-only writes", async () => {
  const registry = new ResourceRegistry();
  const quotaResource = registry.getByPlural("resourcequotas");
  const podResource = registry.getByPlural("pods");
  assert.ok(quotaResource);
  assert.ok(podResource);

  const store = new CountingMemoryObjectStore();
  await store.create(quotaResource, {
    apiVersion: quotaResource.apiVersion,
    kind: quotaResource.kind,
    metadata: { name: "cpu", namespace: "default" },
    spec: { hard: { "requests.cpu": "1" } },
    status: { hard: { "requests.cpu": "1" }, used: { "requests.cpu": "100m" } },
  });
  await store.create(podResource, pod(podResource, "existing", "100m"));

  const controller = new ResourceQuotaController(store, registry);
  await controller.initialize();
  const abortController = new AbortController();
  const running = controller.run(abortController.signal);
  try {
    await waitUntil(() => store.watchCalls >= 3 && store.namespaceObjectListCalls > 0);
    await yieldToEventLoop();
    await yieldToEventLoop();
    store.namespaceObjectListCalls = 0;

    const quota = await store.get(quotaResource, "default", "cpu");
    assert.ok(quota);
    const statusOnlyUpdate = structuredClone(quota);
    statusOnlyUpdate.status = { hard: { "requests.cpu": "1" }, used: { "requests.cpu": "100m" }, observedGeneration: 1 };
    await store.update(quotaResource, statusOnlyUpdate, quota.metadata.resourceVersion);
    await yieldToEventLoop();
    assert.equal(store.namespaceObjectListCalls, 0);

    const latestQuota = await store.get(quotaResource, "default", "cpu");
    assert.ok(latestQuota);
    const specUpdate = structuredClone(latestQuota);
    specUpdate.spec = { hard: { "requests.cpu": "2" } };
    await store.update(quotaResource, specUpdate, latestQuota.metadata.resourceVersion);
    await waitUntil(async () => {
      const current = await store.get(quotaResource, "default", "cpu");
      return record(record(current?.status)?.hard)?.["requests.cpu"] === "2";
    });
    assert.ok(store.namespaceObjectListCalls > 0);
  } finally {
    abortController.abort();
    await running;
  }
});

test("quota watches replenish usage after stored Pods change or disappear", async () => {
  const registry = new ResourceRegistry(), store = new CountingMemoryObjectStore();
  const quotas = registry.getByPlural("resourcequotas")!, pods = registry.getByPlural("pods")!;
  await store.create(quotas, { apiVersion: "v1", kind: "ResourceQuota", metadata: { name: "compute", namespace: "default" },
    spec: { hard: { "requests.cpu": "1", pods: "3", "count/pods": "4" } } });
  const controller = new ResourceQuotaController(store, registry, { resyncIntervalMs: 60_000 });
  await controller.initialize();
  const stop = new AbortController(), running = controller.run(stop.signal);
  const used = async (name: string) => record(record((await store.get(quotas, "default", "compute"))?.status)?.used)?.[name];
  try {
    await waitUntil(() => store.watchedResources.has("/pods"));
    const created = await store.create(pods, pod(pods, "app", "100m"));
    await waitUntil(async () => await used("requests.cpu") === "100m" && await used("pods") === "1");
    await yieldToEventLoop();
    await yieldToEventLoop();
    store.namespaceObjectListCalls = 0;
    const ready = await store.update(pods, { ...created, status: {
      conditions: [{ type: "Ready", status: "True" }],
    } }, created.metadata.resourceVersion);
    await yieldToEventLoop();
    await yieldToEventLoop();
    assert.equal(store.namespaceObjectListCalls, 0);
    await store.update(pods, { ...ready, status: { phase: "Succeeded" } }, ready.metadata.resourceVersion);
    await waitUntil(async () => await used("pods") === "0" && await used("count/pods") === "1");
    await store.delete(pods, "default", "app");
    await waitUntil(async () => await used("count/pods") === "0");
  } finally { stop.abort(); await running; }
});

test("quota watches reconcile changes made before a resource watch opens", async () => {
  let releasePodWatch!: () => void;
  const podWatchGate = new Promise<void>((resolve) => { releasePodWatch = resolve; });
  class DelayedPodWatchStore extends CountingMemoryObjectStore {
    podWatchStarted = false;

    override async watch(options: WatchOptions): Promise<WatchSubscription> {
      if (options.resource.group === "" && options.resource.plural === "pods") {
        this.podWatchStarted = true;
        await podWatchGate;
      }
      return super.watch(options);
    }
  }
  const registry = new ResourceRegistry(), store = new DelayedPodWatchStore();
  const quotas = registry.getByPlural("resourcequotas")!, pods = registry.getByPlural("pods")!;
  await store.create(quotas, { apiVersion: "v1", kind: "ResourceQuota", metadata: { name: "cpu", namespace: "default" },
    spec: { hard: { "requests.cpu": "1" } } });
  const controller = new ResourceQuotaController(store, registry, { resyncIntervalMs: 60_000 });
  await controller.initialize();
  const stop = new AbortController(), running = controller.run(stop.signal);
  try {
    await waitUntil(() => store.podWatchStarted && store.watchedResources.has("/resourcequotas"));
    await new Promise((resolve) => setTimeout(resolve, 25));
    await store.create(pods, pod(pods, "app", "100m"));
    releasePodWatch();
    await waitUntil(async () => record(record((await store.get(quotas, "default", "cpu"))?.status)?.used)?.["requests.cpu"] === "100m");
  } finally { releasePodWatch(); stop.abort(); await running; }
});

test("quota watches discover new custom resources and ignore Events", async () => {
  const registry = new ResourceRegistry(), store = new CountingMemoryObjectStore();
  const quotas = registry.getByPlural("resourcequotas")!, events = registry.getByPlural("events")!;
  await store.create(quotas, { apiVersion: "v1", kind: "ResourceQuota", metadata: { name: "objects", namespace: "default" },
    spec: { hard: { "count/widgets.example.com": "3", "count/events": "1" } } });
  await store.create(events, { apiVersion: "v1", kind: "Event", metadata: { name: "notice", namespace: "default" } });
  const controller = new ResourceQuotaController(store, registry, { resyncIntervalMs: 100 });
  await controller.initialize();
  const stop = new AbortController(), running = controller.run(stop.signal);
  try {
    const [widgets] = registry.registerCustomResourceDefinition({ apiVersion: "apiextensions.k8s.io/v1", kind: "CustomResourceDefinition",
      metadata: { name: "widgets.example.com" }, spec: { group: "example.com", scope: "Namespaced",
        names: { plural: "widgets", singular: "widget", kind: "Widget" }, versions: [{ name: "v1", served: true, storage: true,
          schema: { openAPIV3Schema: { type: "object" } } }] } });
    assert.ok(widgets);
    await waitUntil(() => store.watchedResources.has("example.com/widgets"));
    await store.create(widgets, { apiVersion: "example.com/v1", kind: "Widget", metadata: { name: "one", namespace: "default" } });
    await waitUntil(async () => record(record((await store.get(quotas, "default", "objects"))?.status)?.used)?.["count/widgets.example.com"] === "1");
    assert.equal(record(record((await store.get(quotas, "default", "objects"))?.status)?.used)?.["count/events"], "0");
    assert.equal(store.watchedResources.has("/events"), false);
    registry.removeCustomResourceDefinition("widgets.example.com");
  } finally { stop.abort(); await running; }
});

test("quota admission rebuilds usage when stored status is unavailable", async () => {
  const registry = new ResourceRegistry();
  const quotaResource = registry.getByPlural("resourcequotas");
  const podResource = registry.getByPlural("pods");
  assert.ok(quotaResource);
  assert.ok(podResource);

  const store = new CountingMemoryObjectStore();
  await store.create(quotaResource, {
    apiVersion: quotaResource.apiVersion,
    kind: quotaResource.kind,
    metadata: { name: "cpu", namespace: "default" },
    spec: { hard: { "requests.cpu": "1" } },
  });
  await store.create(podResource, pod(podResource, "existing", "100m"));

  const controller = new ResourceQuotaController(store, registry);
  const reservations = await controller.reserveWrites([{
    operation: "create",
    resource: podResource,
    object: pod(podResource, "new", "200m"),
  }]);

  assert.ok(store.namespaceObjectListCalls > 0);
  assert.equal(record(record(reservations[0]?.object.status)?.used)?.["requests.cpu"], "300m");
});

test("quota admission rebuilds an inconsistent usage status before writing negative usage", async () => {
  const registry = new ResourceRegistry();
  const quotaResource = registry.getByPlural("resourcequotas");
  const podResource = registry.getByPlural("pods");
  assert.ok(quotaResource);
  assert.ok(podResource);

  const store = new CountingMemoryObjectStore();
  await store.create(quotaResource, {
    apiVersion: quotaResource.apiVersion,
    kind: quotaResource.kind,
    metadata: { name: "cpu", namespace: "default" },
    spec: { hard: { "requests.cpu": "1" } },
    status: { hard: { "requests.cpu": "1" }, used: { "requests.cpu": "0m" } },
  });
  const existing = await store.create(podResource, pod(podResource, "existing", "100m"));

  const controller = new ResourceQuotaController(store, registry);
  const reservations = await controller.reserveWrites([{
    operation: "delete",
    resource: podResource,
    object: existing,
    previous: existing,
  }]);

  assert.ok(store.namespaceObjectListCalls > 0);
  assert.equal(reservations.length, 0);
});

test("deleting a Pod releases quota usage in the same transaction", async () => {
  const registry = new ResourceRegistry();
  const quotaResource = registry.getByPlural("resourcequotas");
  const podResource = registry.getByPlural("pods");
  assert.ok(quotaResource);
  assert.ok(podResource);

  const store = new CountingMemoryObjectStore();
  await store.create(quotaResource, {
    apiVersion: quotaResource.apiVersion,
    kind: quotaResource.kind,
    metadata: { name: "cpu", namespace: "default" },
    spec: { hard: { "requests.cpu": "1" } },
    status: { hard: { "requests.cpu": "1" }, used: { "requests.cpu": "100m" } },
  });
  await store.create(podResource, pod(podResource, "existing", "100m"));

  const quotas = new ResourceQuotaController(store, registry);
  const admissions = new AdmissionEnforcingObjectStore(
    store,
    quotas,
    new LimitRangeAdmission(store, registry),
    new PriorityAdmission(store, registry),
    new RuntimeClassAdmission(store, registry),
  );
  await quotas.initialize();
  await admissions.delete(podResource, "default", "existing");

  const quota = await store.get(quotaResource, "default", "cpu");
  assert.equal(record(record(quota?.status)?.used)?.["requests.cpu"], "0");
  assert.equal(await store.get(podResource, "default", "existing"), undefined);
});

test("batch writes reserve quota against the final namespace contents", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const quotas = registry.getByPlural("resourcequotas")!, pods = registry.getByPlural("pods")!;
  const controller = new ResourceQuotaController(store, registry);
  const admissions = new AdmissionEnforcingObjectStore(store, controller, new LimitRangeAdmission(store, registry),
    new PriorityAdmission(store, registry), new RuntimeClassAdmission(store, registry));
  const quota = (namespace: string, cpu: string): KubernetesObject => ({ apiVersion: "v1", kind: "ResourceQuota",
    metadata: { name: "compute", namespace }, spec: { hard: { "requests.cpu": cpu } } });
  const workload = (namespace: string, name: string, cpu: string): KubernetesObject => ({
    ...pod(pods, name, cpu), metadata: { name, namespace },
  });
  const used = async (namespace: string) => record(record((await store.get(quotas, namespace, "compute"))?.status)?.used)?.["requests.cpu"];
  try {
    await controller.initialize();
    await admissions.transact([
      { type: "create", resource: pods, object: workload("b", "one", "500m") },
      { type: "create", resource: quotas, object: quota("a", "1") },
      { type: "create", resource: pods, object: workload("a", "one", "400m") },
      { type: "create", resource: quotas, object: quota("b", "2") },
      { type: "create", resource: pods, object: workload("a", "two", "200m") },
    ]);
    assert.equal(await used("a"), "600m");
    assert.equal(await used("b"), "500m");

    const first = (await store.get(pods, "a", "one"))!;
    const aQuota = (await store.get(quotas, "a", "compute"))!;
    await assert.rejects(admissions.transact([
      { type: "update", resource: quotas, object: { ...aQuota, spec: { hard: { "requests.cpu": "700m" } } },
        expectedResourceVersion: aQuota.metadata.resourceVersion! },
      { type: "create", resource: pods, object: workload("a", "too-large", "200m") },
    ]), (error: unknown) => error instanceof ApiError && error.reason === "Forbidden");
    assert.equal(await store.get(pods, "a", "too-large"), undefined);
    assert.deepEqual((await store.get(quotas, "a", "compute"))?.spec, aQuota.spec);
    assert.equal(await used("a"), "600m");

    await admissions.transact([
      { type: "delete", resource: pods, object: first, expectedResourceVersion: first.metadata.resourceVersion! },
      { type: "create", resource: pods, object: workload("a", "replacement", "700m") },
    ]);
    assert.equal(await used("a"), "900m");
    const bQuota = (await store.get(quotas, "b", "compute"))!;
    await admissions.transact([
      { type: "delete", resource: quotas, object: bQuota, expectedResourceVersion: bQuota.metadata.resourceVersion! },
      { type: "create", resource: pods, object: workload("b", "unlimited", "3") },
    ]);
    assert.equal(await used("b"), undefined);
    assert.ok(await store.get(pods, "b", "unlimited"));
  } finally { await store.close(); }
});

test("quota-free writes overlap and a queued quota fences later writes", async () => {
  const registry = new ResourceRegistry();
  const pods = registry.getByPlural("pods")!;
  const quotas = registry.getByPlural("resourcequotas")!;
  const store = new MemoryObjectStore();
  const controller = new ResourceQuotaController(store, registry);
  const events: string[] = [];
  let release!: () => void;
  const barrier = new Promise<void>((resolve) => { release = resolve; });
  const write = (id: string) => controller.withWriteLock(pods, "default", async () => {
    events.push(id);
    await barrier;
    events.push(id + " done");
  });
  const first = write("a");
  const second = write("b");
  const quota = controller.withWriteLock(quotas, "default", async () => {
    events.push("quota");
    await store.create(quotas, {
      apiVersion: quotas.apiVersion, kind: quotas.kind,
      metadata: { name: "limit", namespace: "default" }, spec: { hard: { pods: "2" } },
    });
  });
  const third = write("c");
  const fourth = write("d");
  await yieldToEventLoop();
  assert.deepEqual(events, ["a", "b"]);
  release();
  await Promise.all([first, second, quota, third, fourth]);
  assert.deepEqual(events, ["a", "b", "a done", "b done", "quota", "c", "c done", "d", "d done"]);
});

test("a rejected write leaves sibling writes and the next namespace lock usable", async () => {
  const registry = new ResourceRegistry();
  const pods = registry.getByPlural("pods")!;
  const controller = new ResourceQuotaController(new MemoryObjectStore(), registry);
  const failed = controller.withWriteLock(pods, "default", async () => { throw new Error("denied"); });
  const sibling = controller.withWriteLock(pods, "default", async () => {
    await yieldToEventLoop();
    return "stored";
  });
  const results: string[] = [];
  const next = controller.withNamespaceLock("default", async () => { results.push("exclusive"); });
  await Promise.all([
    assert.rejects(failed, /denied/),
    sibling.then((value) => results.push(value)),
    next,
  ]);
  assert.deepEqual(results, ["stored", "exclusive"]);
});
