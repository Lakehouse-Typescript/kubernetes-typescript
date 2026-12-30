import assert from "node:assert/strict";
import test from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { ApiError } from "../../src/api/errors.js";
import { ipAddressFamilyLabel, ipAddressManagedByLabel, ipAllocatorName, serviceIPAddress } from "../../src/api/service-cidr.js";
import { ResourceRegistry } from "../../src/api/resources.js";
import { record } from "../../src/api/json.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { ServiceIPRepair } from "../../src/cluster/service-ip-repair.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

test("Service IP repair restores references, reports conflicts and releases old orphans", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const services = registry.getByPlural("services")!, addresses = registry.getByPlural("ipaddresses", "networking.k8s.io", "v1")!;
  const ranges = registry.getByPlural("servicecidrs", "networking.k8s.io", "v1")!, events = registry.getByPlural("events")!;
  const repair = new ServiceIPRepair(store, registry);
  const old = new Date(Date.now() - 120_000).toISOString();
  const service = (name: string, ip: string): KubernetesObject => ({ apiVersion: "v1", kind: "Service",
    metadata: { name, namespace: "ns", uid: name }, spec: { type: "ClusterIP", clusterIP: ip } });
  const createAddress = (ip: string, owner: KubernetesObject, metadata: Record<string, unknown> = {}) => {
    const address = serviceIPAddress(ip, owner);
    return store.create(addresses, { ...address, metadata: { ...address.metadata, creationTimestamp: old, ...metadata } });
  };
  try {
    await store.create(ranges, { apiVersion: "networking.k8s.io/v1", kind: "ServiceCIDR", metadata: { name: "default" },
      spec: { cidrs: ["10.96.0.0/25"] } });
    const missing = await store.create(services, service("missing", "10.96.0.10"));
    const labels = await store.create(services, service("labels", "10.96.0.11"));
    const owner = await store.create(services, service("owner", "10.96.0.12"));
    await store.create(services, service("conflict", "10.96.0.12"));
    const replacement = await store.create(services, service("replacement", "10.96.0.13"));
    await store.create(services, service("outside", "10.96.0.200"));
    const orphan = service("deleted", "10.96.0.14");
    await createAddress("10.96.0.11", labels, { labels: { custom: "kept" } });
    await createAddress("10.96.0.12", owner);
    await createAddress("10.96.0.13", orphan);
    await createAddress("10.96.0.14", orphan);
    await createAddress("10.96.0.15", orphan, { creationTimestamp: new Date().toISOString() });
    await createAddress("10.96.0.16", orphan, { finalizers: ["example.com/hold"] });
    await createAddress("10.96.0.17", orphan, { labels: { [ipAddressManagedByLabel]: "other" } });

    await repair.reconcileAll();
    assert.deepEqual((await store.get(addresses, undefined, "10.96.0.10"))?.spec, serviceIPAddress("10.96.0.10", missing).spec);
    assert.deepEqual((await store.get(addresses, undefined, "10.96.0.11"))?.metadata.labels,
      { custom: "kept", [ipAddressFamilyLabel]: "IPv4", [ipAddressManagedByLabel]: ipAllocatorName });
    assert.deepEqual((await store.get(addresses, undefined, "10.96.0.12"))?.spec, serviceIPAddress("10.96.0.12", owner).spec);
    assert.deepEqual((await store.get(addresses, undefined, "10.96.0.13"))?.spec, serviceIPAddress("10.96.0.13", replacement).spec);
    assert.equal(await store.get(addresses, undefined, "10.96.0.14"), undefined);
    assert.ok(await store.get(addresses, undefined, "10.96.0.15"));
    assert.ok((await store.get(addresses, undefined, "10.96.0.16"))?.metadata.deletionTimestamp);
    assert.ok(await store.get(addresses, undefined, "10.96.0.17"));
    assert.equal(await store.get(addresses, undefined, "10.96.0.200"), undefined);
    const reasons = (await store.list(events, "ns")).items.map((event) => event.reason);
    for (const reason of ["ClusterIPNotAllocated", "ClusterIPAlreadyAllocated", "ClusterIPOutOfRange"]) assert.ok(reasons.includes(reason));
  } finally { await store.close(); }
});

test("orphaned Service IP addresses created after their Service observe reference grace", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const services = registry.getByPlural("services")!;
  const addresses = registry.getByPlural("ipaddresses", "networking.k8s.io", "v1")!;
  const ranges = registry.getByPlural("servicecidrs", "networking.k8s.io", "v1")!;
  const repair = new ServiceIPRepair(store, registry);
  try {
    await store.create(ranges, { apiVersion: "networking.k8s.io/v1", kind: "ServiceCIDR", metadata: { name: "default" },
      spec: { cidrs: ["10.96.0.0/24"] } });
    const service = await store.create(services, { apiVersion: "v1", kind: "Service", metadata: {
      name: "web", namespace: "ns", uid: "web", creationTimestamp: "2020-01-01T00:00:00Z",
    }, spec: { type: "ClusterIP", clusterIP: "10.96.0.20" } });
    const address = serviceIPAddress("10.96.0.21", service);
    await store.create(addresses, { ...address, metadata: {
      ...address.metadata, creationTimestamp: new Date().toISOString(),
    } });
    await repair.reconcileAll();
    assert.ok(await store.get(addresses, undefined, "10.96.0.21"));
  } finally { await store.close(); }
});

test("Service IP repair watches changes and releases an orphan after its grace period", { timeout: 10_000 }, async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const services = registry.getByPlural("services")!, addresses = registry.getByPlural("ipaddresses", "networking.k8s.io", "v1")!;
  const ranges = registry.getByPlural("servicecidrs", "networking.k8s.io", "v1")!;
  const errors: unknown[] = [], stop = new AbortController();
  const repair = new ServiceIPRepair(store, registry, (error) => errors.push(error));
  const waitFor = async (check: () => Promise<boolean>) => {
    const deadline = Date.now() + 5_000;
    while (!(await check())) {
      if (Date.now() > deadline) assert.fail("Service IP repair did not reconcile");
      await delay(20);
    }
  };
  await store.create(ranges, { apiVersion: "networking.k8s.io/v1", kind: "ServiceCIDR", metadata: { name: "default" },
    spec: { cidrs: ["10.96.0.0/24"] } });
  const task = repair.run(stop.signal);
  try {
    const service = await store.create(services, { apiVersion: "v1", kind: "Service",
      metadata: { name: "web", namespace: "ns", uid: "web" }, spec: { clusterIP: "10.96.0.20" } });
    await waitFor(async () => (await store.get(addresses, undefined, "10.96.0.20")) !== undefined);
    const address = (await store.get(addresses, undefined, "10.96.0.20"))!;
    await store.update(addresses, { ...address, metadata: { ...address.metadata,
      creationTimestamp: new Date(Date.now() - 120_000).toISOString() } });
    await store.delete(services, "ns", "web", service.metadata.resourceVersion);
    await waitFor(async () => (await store.get(addresses, undefined, "10.96.0.20")) === undefined);
    assert.deepEqual(errors, []);
  } finally {
    stop.abort();
    await task;
    await store.close();
  }
});

test("Service IP repair skips invalid Service IPs and releases obsolete parent references", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const services = registry.getByPlural("services")!;
  const addresses = registry.getByPlural("ipaddresses", "networking.k8s.io", "v1")!;
  const ranges = registry.getByPlural("servicecidrs", "networking.k8s.io", "v1")!;
  const repair = new ServiceIPRepair(store, registry);
  const old = new Date(Date.now() - 120_000).toISOString();
  try {
    await store.create(ranges, { apiVersion: "networking.k8s.io/v1", kind: "ServiceCIDR", metadata: { name: "default" },
      spec: { cidrs: ["10.96.0.0/24"] } });
    const external = await store.create(services, { apiVersion: "v1", kind: "Service", metadata: {
      name: "external", namespace: "ns", uid: "external",
    }, spec: { type: "ExternalName", externalName: "example.test", clusterIP: "10.96.0.30" } });
    await store.create(services, { apiVersion: "v1", kind: "Service", metadata: {
      name: "invalid", namespace: "ns", uid: "invalid",
    }, spec: { type: "ClusterIP", clusterIP: "not-an-address" } });
    await store.create(services, { apiVersion: "v1", kind: "Service", metadata: {
      name: "repair", namespace: "ns", uid: "repair",
    }, spec: { type: "ClusterIP", clusterIP: "10.96.0.32" } });
    const externalAddress = serviceIPAddress("10.96.0.30", external);
    await store.create(addresses, { ...externalAddress, metadata: { ...externalAddress.metadata, creationTimestamp: old } });
    const stale = serviceIPAddress("10.96.0.31", external);
    await store.create(addresses, { ...stale, metadata: { ...stale.metadata, creationTimestamp: old },
      spec: { parentRef: { group: "example.test", resource: "widgets", namespace: "ns", name: "old" } } });
    const occupied = serviceIPAddress("10.96.0.32", external);
    await store.create(addresses, { ...occupied, metadata: { ...occupied.metadata, creationTimestamp: old },
      spec: { parentRef: { group: "", resource: "pods", namespace: "ns", name: "old" } } });
    const unreferenced = serviceIPAddress("10.96.0.33", external);
    delete unreferenced.spec!.parentRef;
    await store.create(addresses, { ...unreferenced, metadata: { ...unreferenced.metadata, name: "10.96.0.33", creationTimestamp: old } });
    await repair.reconcileAll();
    assert.equal(await store.get(addresses, undefined, "10.96.0.30"), undefined);
    assert.equal(await store.get(addresses, undefined, "10.96.0.31"), undefined);
    assert.equal(record((await store.get(addresses, undefined, "10.96.0.32"))?.spec?.parentRef)?.name, "repair");
    assert.equal(await store.get(addresses, undefined, "10.96.0.33"), undefined);
  } finally {
    await store.close();
  }
});

test("Service IP repair keeps ownerless claims during grace and exercises retry helpers", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const services = registry.getByPlural("services")!;
  const addresses = registry.getByPlural("ipaddresses", "networking.k8s.io", "v1")!;
  const ranges = registry.getByPlural("servicecidrs", "networking.k8s.io", "v1")!;
  const repair = new ServiceIPRepair(store, registry);
  try {
    await store.create(ranges, { apiVersion: "networking.k8s.io/v1", kind: "ServiceCIDR", metadata: { name: "default" },
      spec: { cidrs: ["10.96.0.0/24"] } });
    const service = await store.create(services, { apiVersion: "v1", kind: "Service", metadata: {
      name: "web", namespace: "ns", uid: "web",
    }, spec: { type: "ClusterIP", clusterIP: "10.96.0.40" } });
    const address = serviceIPAddress("10.96.0.40", { ...service, metadata: { ...service.metadata, name: "missing-owner" } });
    await store.create(addresses, { ...address, metadata: { ...address.metadata, creationTimestamp: new Date().toISOString() } });
    await repair.reconcileAll();
    assert.ok(await store.get(addresses, undefined, "10.96.0.40"));

    const internals = repair as unknown as {
      schedule(key: string, delayMs: number): void;
      timers: Map<string, { due: number; timer: NodeJS.Timeout }>;
      queue?: { request(key?: string): Promise<void> };
      ignoreRaces(operation: () => Promise<void>): Promise<void>;
      release(address: KubernetesObject): Promise<boolean>;
      age(address: KubernetesObject): number;
      createdAfter(address: KubernetesObject, service: KubernetesObject): boolean;
    };
    assert.equal(await internals.release({ apiVersion: "networking.k8s.io/v1", kind: "IPAddress", metadata: {} }), false);
    assert.equal(internals.age({ apiVersion: "networking.k8s.io/v1", kind: "IPAddress", metadata: { uid: "unknown-time" } }) >= 0, true);
    assert.equal(internals.age({ apiVersion: "networking.k8s.io/v1", kind: "IPAddress", metadata: { name: "named-time" } }) >= 0, true);
    assert.equal(internals.createdAfter({ apiVersion: "networking.k8s.io/v1", kind: "IPAddress", metadata: {
      creationTimestamp: "2026-01-02T00:00:00Z",
    } }, { apiVersion: "v1", kind: "Service", metadata: { creationTimestamp: "2026-01-01T00:00:00Z" } }), true);
    assert.equal(internals.createdAfter({ apiVersion: "networking.k8s.io/v1", kind: "IPAddress", metadata: {
      creationTimestamp: "2025-12-31T00:00:00Z",
    } }, { apiVersion: "v1", kind: "Service", metadata: { creationTimestamp: "2026-01-01T00:00:00Z" } }), false);
    await assert.doesNotReject(internals.ignoreRaces(async () => { throw new ApiError("AlreadyExists", "created elsewhere"); }));
    await assert.doesNotReject(internals.ignoreRaces(async () => { throw new ApiError("Conflict", "updated elsewhere"); }));
    await assert.doesNotReject(internals.ignoreRaces(async () => { throw new ApiError("NotFound", "removed elsewhere"); }));
    await assert.rejects(internals.ignoreRaces(async () => { throw new Error("unexpected"); }), /unexpected/);

    let requests = 0;
    internals.queue = { request: async () => { requests += 1; } };
    internals.schedule("address:10.96.0.40", 100);
    const earlier = internals.timers.get("address:10.96.0.40")?.timer;
    internals.schedule("address:10.96.0.40", 200);
    assert.equal(internals.timers.get("address:10.96.0.40")?.timer, earlier);
    internals.schedule("address:10.96.0.40", 5);
    await delay(20);
    assert.equal(internals.timers.has("address:10.96.0.40"), false);
    assert.equal(requests, 1);
  } finally {
    await store.close();
  }
});

test("Service IP repair requires ServiceCIDR, Service, and IPAddress APIs", () => {
  const store = new MemoryObjectStore();
  const missingRegistry = { getByPlural: () => undefined } as unknown as ResourceRegistry;
  assert.throws(() => new ServiceIPRepair(store, missingRegistry), /Service, ServiceCIDR and IPAddress APIs are required/);
});

test("Service IP repair reports event write failures and rechecks incorrect address labels", async () => {
  class FailingEventStore extends MemoryObjectStore {
    override async create(...args: Parameters<MemoryObjectStore["create"]>): ReturnType<MemoryObjectStore["create"]> {
      if (args[0].plural === "events") throw new Error("event storage unavailable");
      return super.create(...args);
    }
  }
  const registry = new ResourceRegistry(), store = new FailingEventStore();
  const services = registry.getByPlural("services")!;
  const addresses = registry.getByPlural("ipaddresses", "networking.k8s.io", "v1")!;
  const ranges = registry.getByPlural("servicecidrs", "networking.k8s.io", "v1")!;
  const errors: unknown[] = [];
  const repair = new ServiceIPRepair(store, registry, (error) => errors.push(error));
  try {
    await store.create(ranges, { apiVersion: "networking.k8s.io/v1", kind: "ServiceCIDR", metadata: { name: "default" },
      spec: { cidrs: ["10.96.0.0/24"] } });
    await store.create(services, { apiVersion: "v1", kind: "Service", metadata: {
      name: "external", namespace: "ns", uid: "external",
    }, spec: { type: "ExternalName", externalName: "example.test" } });
    await store.create(services, { apiVersion: "v1", kind: "Service", metadata: { name: "new", namespace: "ns", uid: "new" },
      spec: { type: "ClusterIP", clusterIP: "10.96.0.10" } });
    const addressOwner = await store.create(services, { apiVersion: "v1", kind: "Service", metadata: {
      name: "labels", namespace: "ns", uid: "labels",
    }, spec: { type: "ClusterIP", clusterIP: "10.96.0.11" } });
    const wrongLabels = serviceIPAddress("10.96.0.11", addressOwner);
    await store.create(addresses, { ...wrongLabels, metadata: { ...wrongLabels.metadata,
      labels: { ...wrongLabels.metadata.labels, [ipAddressFamilyLabel]: "IPv6" } } });
    const internals = repair as unknown as {
      syncService(namespace: string, name: string): Promise<void>;
      syncAddress(ip: string): Promise<void>;
    };
    await internals.syncService("ns", "external");
    await internals.syncAddress("10.96.0.11");
    await repair.reconcileAll();
    assert.ok(errors.some((error) => error instanceof Error && error.message === "event storage unavailable"));
    assert.equal((await store.get(addresses, undefined, "10.96.0.11"))?.metadata.labels?.[ipAddressFamilyLabel], "IPv4");
  } finally {
    await store.close();
  }
});

test("Service IP repair skips unchanged Service updates and clears scheduled grace timers", { timeout: 10_000 }, async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const services = registry.getByPlural("services")!;
  const addresses = registry.getByPlural("ipaddresses", "networking.k8s.io", "v1")!;
  const ranges = registry.getByPlural("servicecidrs", "networking.k8s.io", "v1")!;
  const repair = new ServiceIPRepair(store, registry);
  const stop = new AbortController();
  try {
    await store.create(ranges, { apiVersion: "networking.k8s.io/v1", kind: "ServiceCIDR", metadata: { name: "default" },
      spec: { cidrs: ["10.96.0.0/24"] } });
    const service = await store.create(services, { apiVersion: "v1", kind: "Service", metadata: {
      name: "web", namespace: "ns", uid: "web",
    }, spec: { type: "ClusterIP", clusterIP: "10.96.0.20" } });
    const staleOwner = { ...service, metadata: { ...service.metadata, name: "missing" } };
    const address = serviceIPAddress("10.96.0.20", staleOwner);
    await store.create(addresses, { ...address, metadata: { ...address.metadata, creationTimestamp: new Date().toISOString() } });
    const internals = repair as unknown as { timers: Map<string, unknown> };
    const running = repair.run(stop.signal);
    const deadline = Date.now() + 5_000;
    while (internals.timers.size === 0) {
      if (Date.now() > deadline) assert.fail("grace-period repair timer was not scheduled");
      await delay(10);
    }
    const current = (await store.get(services, "ns", "web"))!;
    current.metadata.annotations = { unchangedClusterIP: "yes" };
    await store.update(services, current, current.metadata.resourceVersion);
    await delay(30);
    stop.abort();
    await running;
    assert.equal(internals.timers.size, 0);
  } finally {
    stop.abort();
    await store.close();
  }
});
