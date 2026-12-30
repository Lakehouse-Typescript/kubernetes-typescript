import assert from "node:assert/strict";
import { setTimeout as delay } from "node:timers/promises";
import test from "node:test";
import { ApiError } from "../../src/api/errors.js";
import { ResourceRegistry, type ResourceDefinition } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { EndpointSliceMirroringController } from "../../src/cluster/endpoint-slice-mirroring.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

const serviceLabel = "kubernetes.io/service-name";
const managedLabel = "endpointslice.kubernetes.io/managed-by";
const manager = "endpointslicemirroring-controller.k8s.io";

function fixture(store = new MemoryObjectStore()) {
  const registry = new ResourceRegistry();
  const services = registry.getByPlural("services")!;
  const endpoints = registry.getByPlural("endpoints")!;
  const slices = registry.getByPlural("endpointslices", "discovery.k8s.io", "v1")!;
  const events = registry.getByPlural("events")!;
  const errors: unknown[] = [];
  const controller = new EndpointSliceMirroringController(store, registry, async (resource, slice) => {
    await store.delete(resource, slice.metadata.namespace, slice.metadata.name!, slice.metadata.resourceVersion);
  }, (error) => errors.push(error));
  const internal = controller as unknown as {
    reconcile(endpoints: ResourceDefinition, services: ResourceDefinition, slices: ResourceDefinition,
      namespace: string, name: string, signal: AbortSignal): Promise<void>;
  };
  const reconcile = (signal = new AbortController().signal) => internal.reconcile(endpoints, services, slices, "test", "web", signal);
  const list = async () => (await store.list(slices, "test")).items;
  const service = (): KubernetesObject => ({ apiVersion: "v1", kind: "Service", metadata: { name: "web", namespace: "test" }, spec: {} });
  const endpoint = (): KubernetesObject => ({ apiVersion: "v1", kind: "Endpoints", metadata: {
    name: "web", namespace: "test", uid: "endpoints-uid",
    labels: { app: "web", [serviceLabel]: "old", [managedLabel]: "old" },
    annotations: { note: "keep", "kubectl.kubernetes.io/last-applied-configuration": "omit",
      "endpoints.kubernetes.io/last-change-trigger-time": "omit" },
  }, subsets: [] });
  return { store, registry, services, endpoints, slices, events, errors, controller, reconcile, list, service, endpoint };
}

test("mirroring reconciles ports, address families, readiness and metadata", async () => {
  const f = fixture();
  const service = await f.store.create(f.services, f.service());
  const endpoint = await f.store.create(f.endpoints, { ...f.endpoint(), subsets: [
    { ports: [{ name: "http", port: 8080, appProtocol: "http" }], addresses: [
      { ip: "010.002.003.004", nodeName: "worker", hostname: "one", targetRef: { namespace: "test", name: "pod", uid: "pod-uid" } },
      { ip: "2001:0DB8:0:0::1" }, { ip: "invalid" },
    ], notReadyAddresses: [{ ip: "192.0.2.2" }] },
    { ports: [{ name: "dns", protocol: "UDP", port: 53 }], addresses: [{ ip: "192.0.2.3" }] },
    { addresses: [{ ip: "::ffff:192.0.2.4" }] },
  ] });
  const foreign = await f.store.create(f.slices, { apiVersion: "discovery.k8s.io/v1", kind: "EndpointSlice",
    metadata: { name: "foreign", namespace: "test", labels: { [serviceLabel]: "web", [managedLabel]: "other" } },
    addressType: "IPv4", endpoints: [] });
  try {
    await f.reconcile();
    const managed = (await f.list()).filter((slice) => slice.metadata.labels?.[managedLabel] === manager);
    assert.equal(managed.length, 4);
    for (const slice of managed) {
      assert.deepEqual(slice.metadata.labels, { app: "web", [serviceLabel]: "web", [managedLabel]: manager });
      assert.deepEqual(slice.metadata.annotations, { note: "keep" });
      assert.deepEqual(slice.metadata.ownerReferences, [{ apiVersion: "v1", kind: "Endpoints", name: "web",
        uid: "endpoints-uid", controller: true, blockOwnerDeletion: true }]);
    }
    const values = managed.flatMap((slice) => slice.endpoints as Array<{ addresses: string[]; conditions: { ready: boolean } }>);
    assert.deepEqual(values.map((value) => value.addresses[0]).sort(), ["10.2.3.4", "192.0.2.2", "192.0.2.3", "192.0.2.4", "2001:db8::1"]);
    assert.equal(values.find((value) => value.addresses[0] === "192.0.2.2")?.conditions.ready, false);
    assert.equal(managed.find((slice) => slice.addressType === "IPv6")?.addressType, "IPv6");
    assert.equal((await f.store.list(f.events, "test")).items[0]?.reason, "InvalidIPAddress");
    const versions = managed.map((slice) => [slice.metadata.name, slice.metadata.resourceVersion]);
    await f.reconcile();
    assert.deepEqual((await f.list()).filter((slice) => slice.metadata.labels?.[managedLabel] === manager)
      .map((slice) => [slice.metadata.name, slice.metadata.resourceVersion]), versions);

    await f.store.update(f.endpoints, { ...endpoint, subsets: [
      { ports: [{ name: "http", port: 9090, protocol: "TCP" }], addresses: [{ ip: "192.0.2.2" }] },
    ] });
    await f.reconcile();
    const updated = (await f.list()).filter((slice) => slice.metadata.labels?.[managedLabel] === manager);
    assert.equal(updated.length, 1);
    assert.deepEqual(updated[0]?.ports, [{ name: "http", protocol: "TCP", port: 9090 }]);
    assert.deepEqual(updated[0]?.endpoints, [{ addresses: ["192.0.2.2"], conditions: { ready: true } }]);
    await f.store.update(f.services, { ...service, spec: { selector: { app: "web" } } });
    await f.reconcile();
    assert.deepEqual(await f.list(), [foreign]);
    assert.match(f.controller.metrics(), /changes\{operation="create"\} 4/);
    assert.match(f.controller.metrics(), /changes\{operation="update"\} [1-9]/);
    assert.match(f.controller.metrics(), /changes\{operation="delete"\} 4/);
    assert.deepEqual(f.errors, []);
  } finally { await f.store.close(); }
});

test("mirroring reports excess addresses and respects skip and ownership metadata", async () => {
  const f = fixture();
  await f.store.create(f.services, f.service());
  const addresses = Array.from({ length: 1001 }, (_, index) => ({ ip: `10.0.${Math.floor(index / 256)}.${index % 256}` }));
  const endpoint = await f.store.create(f.endpoints, { ...f.endpoint(), subsets: [{ addresses: [{ ip: "!" }, ...addresses] }] });
  try {
    await f.reconcile();
    assert.equal(((await f.list())[0]?.endpoints as unknown[]).length, 1000);
    const reasons = (await f.store.list(f.events, "test")).items.map((event) => event.reason);
    assert.deepEqual(reasons.sort(), ["InvalidIPAddress", "TooManyAddressesToMirror"]);
    await f.store.update(f.endpoints, { ...endpoint, metadata: { ...endpoint.metadata,
      labels: { "endpointslice.kubernetes.io/skip-mirror": "true" } } });
    await f.reconcile();
    assert.deepEqual(await f.list(), []);
    const current = (await f.store.get(f.endpoints, "test", "web"))!;
    await f.store.update(f.endpoints, { ...current, metadata: { ...current.metadata, labels: {},
      annotations: { "control-plane.alpha.kubernetes.io/leader": "record" } } });
    await f.reconcile();
    assert.deepEqual(await f.list(), []);
  } finally { await f.store.close(); }
});

test("mirroring handles terminating namespaces and propagates other creation errors", async () => {
  class ForbiddenStore extends MemoryObjectStore {
    override async create(resource: ResourceDefinition, object: KubernetesObject): Promise<KubernetesObject> {
      if (resource.plural === "endpointslices") throw new ApiError("Forbidden", "creation forbidden");
      return super.create(resource, object);
    }
  }
  const f = fixture(new ForbiddenStore());
  const namespaces = f.registry.getByPlural("namespaces")!;
  const ns = await f.store.create(namespaces, { apiVersion: "v1", kind: "Namespace", metadata: { name: "test" },
    status: { phase: "Terminating" } });
  await f.store.create(f.services, f.service());
  await f.store.create(f.endpoints, { ...f.endpoint(), subsets: [{ addresses: [{ ip: "192.0.2.1" }] }] });
  try {
    await f.reconcile();
    await f.store.update(namespaces, { ...ns, status: { phase: "Active" } });
    await assert.rejects(f.reconcile(), /creation forbidden/);
    const stopped = new AbortController();
    stopped.abort();
    await f.reconcile(stopped.signal);
  } finally { await f.store.close(); }
});

test("mirroring watches reconcile initial state and service changes", async () => {
  const f = fixture();
  const service = await f.store.create(f.services, f.service());
  await f.store.create(f.endpoints, { ...f.endpoint(), subsets: [{ addresses: [{ ip: "192.0.2.1" }] }] });
  const stop = new AbortController();
  const running = f.controller.run(stop.signal);
  const waitFor = async (count: number) => {
    const deadline = Date.now() + 5000;
    while ((await f.list()).length !== count) {
      if (Date.now() > deadline) assert.fail("mirroring did not settle: " + f.errors.map(String).join(", "));
      await delay(10);
    }
  };
  try {
    await waitFor(1);
    await f.store.update(f.services, { ...service, spec: { selector: { app: "web" } } });
    await waitFor(0);
    assert.deepEqual(f.errors, []);
  } finally {
    stop.abort();
    await running;
    await f.store.close();
  }
});
