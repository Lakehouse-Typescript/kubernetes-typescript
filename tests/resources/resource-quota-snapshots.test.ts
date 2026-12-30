import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry, type ResourceDefinition } from "../../src/api/resources.js";
import { ResourceQuotaController } from "../../src/cluster/resource-quota-controller.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";
import type { StoreListOptions, StoreListProjection, WatchOptions, WatchSubscription } from "../../src/storage/object-store.js";

class CountingStore extends MemoryObjectStore {
  lists: string[] = [];
  override async list(resource: ResourceDefinition, namespace?: string, projection?: StoreListProjection, options?: StoreListOptions) {
    this.lists.push(`${namespace ?? "*"}/${resource.group}/${resource.plural}`);
    return super.list(resource, namespace, projection, options);
  }
}

test("quota snapshots include the union of tracked types for each namespace", async () => {
  const registry = new ResourceRegistry(), store = new CountingStore(0);
  const quotas = registry.getByPlural("resourcequotas")!, pods = registry.getByPlural("pods")!;
  const services = registry.getByPlural("services")!, maps = registry.getByPlural("configmaps")!;
  const controller = new ResourceQuotaController(store, registry);
  try {
    for (const [namespace, name, hard] of [
      ["one", "pods", { pods: "10" }], ["one", "services", { services: "10" }], ["two", "maps", { "count/configmaps": "10" }],
    ] as const) {
      await store.create(quotas, { apiVersion: "v1", kind: "ResourceQuota", metadata: { namespace, name }, spec: { hard } });
    }
    await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { namespace: "one", name: "pod" }, status: { phase: "Running" } });
    await store.create(services, { apiVersion: "v1", kind: "Service", metadata: { namespace: "one", name: "service" } });
    await store.create(maps, { apiVersion: "v1", kind: "ConfigMap", metadata: { namespace: "two", name: "map" } });
    await controller.initialize();
    assert.deepEqual(new Set(store.lists.filter((key) => !key.endsWith("/resourcequotas"))), new Set(["one//pods", "one//services", "two//configmaps"]));
    assert.equal(((await store.get(quotas, "one", "pods"))?.status?.used as Record<string, string>).pods, "1");
    assert.equal(((await store.get(quotas, "one", "services"))?.status?.used as Record<string, string>).services, "1");
    assert.equal(((await store.get(quotas, "two", "maps"))?.status?.used as Record<string, string>)["count/configmaps"], "1");
  } finally { await store.close(); }
});

test("quota admission rebuilds usage for every tracked type in a namespace", async () => {
  const registry = new ResourceRegistry(), store = new CountingStore(0);
  const quotas = registry.getByPlural("resourcequotas")!, pods = registry.getByPlural("pods")!, services = registry.getByPlural("services")!;
  const controller = new ResourceQuotaController(store, registry);
  try {
    for (const name of ["pods", "services"]) await store.create(quotas, { apiVersion: "v1", kind: "ResourceQuota",
      metadata: { namespace: "ns", name }, spec: { hard: { [name]: "10" } } });
    const reservations = await controller.reserveWrites([
      { operation: "create", resource: pods, object: { apiVersion: "v1", kind: "Pod", metadata: { namespace: "ns", name: "pod" } } },
      { operation: "create", resource: services, object: { apiVersion: "v1", kind: "Service", metadata: { namespace: "ns", name: "service" } } },
    ]);
    assert.equal(reservations.length, 2);
    for (const reservation of reservations) {
      const name = reservation.object.metadata.name!;
      assert.equal((reservation.object.status?.used as Record<string, string>)[name], "1");
    }
    assert.deepEqual(new Set(store.lists.filter((key) => !key.endsWith("/resourcequotas"))), new Set(["ns//pods", "ns//services"]));
  } finally { await store.close(); }
});

test("quota accounting refreshes shared request and limit vectors after Pod changes", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore(0);
  const quotas = registry.getByPlural("resourcequotas")!, pods = registry.getByPlural("pods")!;
  const controller = new ResourceQuotaController(store, registry);
  const spec = (large: boolean) => ({
    containers: [{ name: "app", resources: {
      requests: { cpu: large ? "500m" : "100m", memory: large ? "128Mi" : "64Mi" },
      limits: { cpu: large ? "600m" : "200m", memory: large ? "256Mi" : "128Mi" },
    } }],
    initContainers: [
      { name: "sidecar", restartPolicy: "Always", resources: { requests: { cpu: "10m", memory: "8Mi" }, limits: { cpu: "20m", memory: "16Mi" } } },
      { name: "init", resources: { requests: { cpu: "200m", memory: "32Mi" }, limits: { cpu: "300m", memory: "64Mi" } } },
    ], overhead: { cpu: "5m", memory: "4Mi" },
  });
  const used = async (name: string) => (await store.get(quotas, "ns", name))?.status?.used;
  const bytes = (mi: number) => String(mi * 1024 * 1024);
  try {
    await store.create(quotas, { apiVersion: "v1", kind: "ResourceQuota", metadata: { namespace: "ns", name: "compute" },
      spec: { hard: { cpu: "10", "requests.cpu": "10", "limits.cpu": "10", "requests.memory": "10Gi", "limits.memory": "10Gi" } } });
    await store.create(quotas, { apiVersion: "v1", kind: "ResourceQuota", metadata: { namespace: "ns", name: "cpu" },
      spec: { hard: { "requests.cpu": "10" } } });
    const pod = await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { namespace: "ns", name: "pod" },
      spec: spec(false), status: { phase: "Running" } });
    await controller.initialize();
    assert.deepEqual(await used("compute"), { cpu: "215m", "requests.cpu": "215m", "limits.cpu": "325m",
      "requests.memory": bytes(76), "limits.memory": bytes(148) });
    await store.update(pods, { ...pod, spec: spec(true) }, pod.metadata.resourceVersion);
    await controller.initialize();
    assert.deepEqual(await used("compute"), { cpu: "515m", "requests.cpu": "515m", "limits.cpu": "625m",
      "requests.memory": bytes(140), "limits.memory": bytes(276) });
    assert.deepEqual(await used("cpu"), { "requests.cpu": "515m" });
    const candidate = { apiVersion: "v1", kind: "Pod", metadata: { namespace: "ns", name: "candidate" }, spec: spec(false),
      status: { phase: "Running", containerStatuses: [{ name: "app", allocatedResources: { cpu: "300m", memory: "96Mi" },
        resources: { requests: { cpu: "250m", memory: "80Mi" }, limits: { cpu: "400m", memory: "256Mi" } } }] } };
    const original = structuredClone(candidate);
    await controller.reserveWrites([{ operation: "create", resource: pods, object: candidate }]);
    assert.deepEqual(candidate, original);
  } finally { await store.close(); }
});

test("quota watches follow changes to tracked resource types", async () => {
  class WatchingStore extends MemoryObjectStore {
    active = new Map<string, Set<symbol>>();
    override async watch(options: WatchOptions): Promise<WatchSubscription> {
      const subscription = await super.watch(options);
      const key = options.resource.plural, token = Symbol();
      const watches = this.active.get(key) ?? new Set<symbol>();
      watches.add(token);
      this.active.set(key, watches);
      return { ...subscription, close: () => { watches.delete(token); subscription.close(); } };
    }
    watching(resource: string): boolean { return (this.active.get(resource)?.size ?? 0) > 0; }
  }
  const registry = new ResourceRegistry(), store = new WatchingStore(0);
  const quotas = registry.getByPlural("resourcequotas")!, pods = registry.getByPlural("pods")!, services = registry.getByPlural("services")!;
  const controller = new ResourceQuotaController(store, registry, { resyncIntervalMs: 60_000 });
  const stop = new AbortController(), running = controller.run(stop.signal);
  const waitUntil = async (condition: () => boolean | Promise<boolean>) => {
    const deadline = Date.now() + 5_000;
    while (Date.now() < deadline) {
      if (await condition()) return;
      await new Promise((resolve) => setTimeout(resolve, 5));
    }
    assert.fail("quota watch did not reach the expected state");
  };
  try {
    await waitUntil(() => store.watching("resourcequotas"));
    assert.equal(store.watching("pods"), false);
    assert.equal(store.watching("services"), false);
    const quota = await store.create(quotas, { apiVersion: "v1", kind: "ResourceQuota", metadata: { namespace: "ns", name: "quota" },
      spec: { hard: { pods: "10" } } });
    await waitUntil(() => store.watching("pods"));
    await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { namespace: "ns", name: "pod" } });
    await waitUntil(async () => ((await store.get(quotas, "ns", "quota"))?.status?.used as Record<string, string> | undefined)?.pods === "1");
    const current = (await store.get(quotas, "ns", "quota")) ?? quota;
    await store.update(quotas, { ...current, spec: { hard: { services: "10" } } }, current.metadata.resourceVersion);
    await waitUntil(() => store.watching("services") && !store.watching("pods"));
    await store.create(services, { apiVersion: "v1", kind: "Service", metadata: { namespace: "ns", name: "service" } });
    await waitUntil(async () => ((await store.get(quotas, "ns", "quota"))?.status?.used as Record<string, string> | undefined)?.services === "1");
    await store.delete(quotas, "ns", "quota");
    await waitUntil(() => !store.watching("services"));
  } finally { stop.abort(); await running; await store.close(); }
});
