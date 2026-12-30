import assert from "node:assert/strict";
import test from "node:test";
import { ipAddressManagedByLabel, ipAllocatorName, serviceCIDRFinalizer } from "../../src/api/service-cidr.js";
import { ResourceRegistry, type ResourceDefinition } from "../../src/api/resources.js";
import { ServiceCIDRController } from "../../src/cluster/service-cidr-controller.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

test("ServiceCIDR finalization waits for allocated addresses and overlapping ranges", async (context) => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const ranges = registry.getByPlural("servicecidrs", "networking.k8s.io", "v1")!;
  const addresses = registry.getByPlural("ipaddresses", "networking.k8s.io", "v1")!;
  let now = Date.now();
  context.mock.method(Date, "now", () => now);
  const controller = new ServiceCIDRController(store, registry, async (resource, object) => {
    await store.update(resource, object, object.metadata.resourceVersion);
  });
  const reconcile = (controller as unknown as {
    reconcile(ranges: ResourceDefinition, addresses: ResourceDefinition, signal: AbortSignal): Promise<void>;
  }).reconcile.bind(controller);
  const signal = new AbortController().signal;
  const createRange = (name: string) => store.create(ranges, { apiVersion: "networking.k8s.io/v1", kind: "ServiceCIDR",
    metadata: { name }, spec: { cidrs: ["10.96.0.0/24"] } });
  const ready = async (name: string) => ((await store.get(ranges, undefined, name))?.status?.conditions as
    Array<{ type: string; status: string }> | undefined)?.find((condition) => condition.type === "Ready")?.status;
  try {
    await createRange("original");
    await reconcile(ranges, addresses, signal);
    assert.deepEqual((await store.get(ranges, undefined, "original"))?.metadata.finalizers, [serviceCIDRFinalizer]);
    await reconcile(ranges, addresses, signal);
    assert.equal(await ready("original"), "True");
    await store.create(addresses, { apiVersion: "networking.k8s.io/v1", kind: "IPAddress", metadata: {
      name: "10.96.0.10", labels: { [ipAddressManagedByLabel]: ipAllocatorName },
    }, spec: { parentRef: { resource: "services", namespace: "test", name: "web" } } });
    const original = (await store.get(ranges, undefined, "original"))!;
    await store.update(ranges, { ...original, metadata: { ...original.metadata, deletionTimestamp: new Date(now - 20_000).toISOString() } });
    await reconcile(ranges, addresses, signal);
    assert.equal(await ready("original"), "False");
    assert.ok((await store.get(ranges, undefined, "original"))?.metadata.finalizers?.includes(serviceCIDRFinalizer));

    await createRange("replacement");
    await reconcile(ranges, addresses, signal);
    await reconcile(ranges, addresses, signal);
    assert.equal(await ready("replacement"), "True");
    await reconcile(ranges, addresses, signal);
    assert.equal((await store.get(ranges, undefined, "original"))?.metadata.finalizers, undefined);

    const replacement = (await store.get(ranges, undefined, "replacement"))!;
    await store.update(ranges, { ...replacement, metadata: { ...replacement.metadata, deletionTimestamp: new Date(now).toISOString() } });
    await store.delete(addresses, undefined, "10.96.0.10");
    await reconcile(ranges, addresses, signal);
    assert.ok((await store.get(ranges, undefined, "replacement"))?.metadata.finalizers?.includes(serviceCIDRFinalizer));
    now += 10_001;
    await reconcile(ranges, addresses, signal);
    assert.equal((await store.get(ranges, undefined, "replacement"))?.metadata.finalizers, undefined);
  } finally { await store.close(); }
});
