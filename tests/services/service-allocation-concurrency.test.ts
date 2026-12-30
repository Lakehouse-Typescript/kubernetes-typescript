import assert from "node:assert/strict";
import test from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { record, records } from "../../src/api/json.js";
import { ResourceRegistry } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { ServiceAllocator } from "../../src/cluster/service-allocation.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";
import type { StoreTransactionOperation } from "../../src/storage/object-store.js";

function service(name: string, port = 80): KubernetesObject {
  return { apiVersion: "v1", kind: "Service", metadata: { name, namespace: "test" },
    spec: { type: "NodePort", ports: [{ port, protocol: "TCP" }] } };
}

class DelayedTransactionStore extends MemoryObjectStore {
  active = 0;
  maximumActive = 0;

  override async transact(operations: StoreTransactionOperation[]): Promise<KubernetesObject[]> {
    this.active += 1;
    this.maximumActive = Math.max(this.maximumActive, this.active);
    try {
      await delay(2);
      return await super.transact(operations);
    } finally {
      this.active -= 1;
    }
  }
}

test("parallel Service requests allocate unique addresses and ports through one allocator", async () => {
  const store = new DelayedTransactionStore();
  const allocator = new ServiceAllocator(store, new ResourceRegistry());
  await allocator.initialize();
  store.maximumActive = 0;
  try {
    const failed = allocator.create(service("invalid", 0));
    const created = Array.from({ length: 50 }, (_, index) => allocator.create(service(`service-${index}`)));
    await assert.rejects(failed);
    const services = await Promise.all(created);
    assert.equal(store.maximumActive, 1);
    assert.equal(new Set(services.map((item) => record(item.spec)?.clusterIP)).size, services.length);
    assert.equal(new Set(services.map((item) => records(record(item.spec)?.ports)[0]?.nodePort)).size, services.length);
    await Promise.all(services.map((item) => allocator.delete(item)));
    const previous = record(services[0]?.spec)!;
    const request = service("replacement");
    request.spec = { ...request.spec, clusterIP: previous.clusterIP,
      ports: [{ port: 80, protocol: "TCP", nodePort: records(previous.ports)[0]?.nodePort }] };
    const replacement = await allocator.create(request);
    assert.equal(record(replacement.spec)?.clusterIP, previous.clusterIP);
    assert.equal(records(record(replacement.spec)?.ports)[0]?.nodePort, records(previous.ports)[0]?.nodePort);
  } finally {
    await store.close();
  }
});

test("separate API server allocators retry shared storage conflicts", { timeout: 15_000 }, async () => {
  const store = new DelayedTransactionStore();
  const registry = new ResourceRegistry();
  const allocators = [new ServiceAllocator(store, registry), new ServiceAllocator(store, registry)];
  for (const allocator of allocators) await allocator.initialize();
  store.maximumActive = 0;
  try {
    const services = await Promise.all(Array.from({ length: 60 }, (_, index) =>
      allocators[index % allocators.length]!.create(service(`shared-${index}`))));
    assert.equal(store.maximumActive, 2);
    assert.equal(new Set(services.map((item) => record(item.spec)?.clusterIP)).size, services.length);
    assert.equal(new Set(services.map((item) => records(record(item.spec)?.ports)[0]?.nodePort)).size, services.length);
    const listed = await store.list(registry.getByPlural("services")!, "test");
    assert.equal(listed.items.length, services.length);
  } finally {
    await store.close();
  }
});
