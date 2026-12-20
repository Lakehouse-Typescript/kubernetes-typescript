import assert from "node:assert/strict";
import test from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { ipAddressFamilyLabel, ipAddressManagedByLabel, ipAllocatorName, serviceIPAddress } from "../src/api/service-cidr.js";
import { ResourceRegistry } from "../src/api/resources.js";
import type { KubernetesObject } from "../src/api/types.js";
import { ServiceIPRepair } from "../src/cluster/service-ip-repair.js";
import { MemoryObjectStore } from "../src/storage/memory-object-store.js";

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
