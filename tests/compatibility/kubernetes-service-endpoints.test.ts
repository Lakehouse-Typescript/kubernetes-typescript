import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../src/api/errors.js";
import { ResourceRegistry } from "../../src/api/resources.js";
import type { ResourceDefinition } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { KubernetesServiceEndpoints } from "../../src/cluster/kubernetes-service-endpoints.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

const leaseResource: ResourceDefinition = {
  apiVersion: "internal.kubernetes.typescript/v1",
  group: "internal.kubernetes.typescript",
  version: "v1",
  plural: "apiserverendpoints",
  singularName: "apiserverendpoint",
  kind: "ApiServerEndpoint",
  namespaced: false,
  verbs: ["get", "list", "create", "update", "delete"],
};

function deferred() {
  let resolve!: () => void;
  const promise = new Promise<void>((done) => { resolve = done; });
  return { promise, resolve };
}

function reconcile(endpoints: KubernetesServiceEndpoints): Promise<void> {
  return (endpoints as unknown as { reconcile(signal: AbortSignal): Promise<void> })
    .reconcile(new AbortController().signal);
}

function upsert(
  endpoints: KubernetesServiceEndpoints,
  resource: ResourceDefinition,
  desired: KubernetesObject,
  projection: "subsets" | "slice",
): Promise<void> {
  return (endpoints as unknown as {
    upsert(resource: ResourceDefinition, desired: KubernetesObject, projection: "subsets" | "slice", signal: AbortSignal): Promise<void>;
  }).upsert(resource, desired, projection, new AbortController().signal);
}

test("API service endpoint leases refresh and report periodic storage failures", async (context) => {
  context.mock.timers.enable({ apis: ["setInterval"] });
  const store = new MemoryObjectStore();
  const registry = new ResourceRegistry();
  const serviceResource = registry.getByPlural("services")!;
  const endpointsResource = registry.getByPlural("endpoints")!;
  await store.create(serviceResource, {
    apiVersion: serviceResource.apiVersion,
    kind: serviceResource.kind,
    metadata: { name: "kubernetes", namespace: "default", uid: "service-uid" },
  });
  await store.create(endpointsResource, {
    apiVersion: endpointsResource.apiVersion,
    kind: endpointsResource.kind,
    metadata: { name: "kubernetes", namespace: "default", labels: { "endpoints.kubernetes.io/managed-by": "kube-apiserver" } },
    subsets: [],
  });
  const endpoints = new KubernetesServiceEndpoints(store, registry, "127.0.0.1", 6443);
  const failure = new Error("storage unavailable");
  let failNextGet = false;
  let leaseUpdates = 0;
  let endpointUpdates = 0;
  const leaseUpdated = deferred();
  const get = store.get.bind(store);
  const update = store.update.bind(store);
  const reported = deferred();
  const errors: unknown[][] = [];

  context.mock.method(store, "get", async (...args: Parameters<typeof store.get>) => {
    if (failNextGet) {
      failNextGet = false;
      throw failure;
    }
    return get(...args);
  });
  context.mock.method(store, "update", async (...args: Parameters<typeof store.update>) => {
    const result = await update(...args);
    if (args[0].plural === "apiserverendpoints") {
      leaseUpdates++;
      leaseUpdated.resolve();
    }
    if (args[0].plural === "endpoints") endpointUpdates++;
    return result;
  });
  context.mock.method(console, "error", (...values: unknown[]) => {
    errors.push(values);
    if (values[0] === "API service endpoint reconciliation failed") reported.resolve();
  });

  try {
    await endpoints.start();
    assert.equal(endpointUpdates, 1);
    context.mock.timers.tick(10_000);
    await leaseUpdated.promise;
    const refresh = (endpoints as unknown as { refreshPromise?: Promise<void> }).refreshPromise;
    assert.ok(refresh);
    await refresh;
    assert.equal(leaseUpdates, 1);

    failNextGet = true;
    context.mock.timers.tick(10_000);
    await reported.promise;
    assert.equal(errors.length, 1);
    assert.equal(errors[0]?.[1], failure);
  } finally {
    await endpoints.close();
    await store.close();
  }
});

test("API endpoint configuration rejects wildcard addresses and out-of-range ports", () => {
  const store = new MemoryObjectStore(), registry = new ResourceRegistry();
  for (const address of ["host.example", "0.0.0.0", "::"]) {
    assert.throws(() => new KubernetesServiceEndpoints(store, registry, address, 6443), /concrete IP address/);
  }
  for (const port of [Number.NaN, 1.5, 0, 65_536]) {
    assert.throws(() => new KubernetesServiceEndpoints(store, registry, "127.0.0.1", port), /port is invalid/);
  }
});

test("endpoint reconciliation removes stale leases, skips invalid addresses, and groups IPv4 and IPv6", async (context) => {
  const store = new MemoryObjectStore(), registry = new ResourceRegistry();
  const serviceResource = registry.getByPlural("services")!;
  const endpointsResource = registry.getByPlural("endpoints")!;
  const sliceResource = registry.getByPlural("endpointslices", "discovery.k8s.io", "v1")!;
  const service = await store.create(serviceResource, {
    apiVersion: serviceResource.apiVersion, kind: serviceResource.kind,
    metadata: { name: "kubernetes", namespace: "default", uid: "service-uid" },
  });
  const expiration = Date.now() + 30_000;
  const leases: Array<[string, Record<string, unknown>]> = [
    ["expired", { address: "192.0.2.1", port: 6443, expiresAt: 0 }],
    ["invalid-expiry", { address: "192.0.2.2", port: 6443, expiresAt: "later" }],
    ["ipv4", { address: "127.0.0.1", port: 6443, expiresAt: expiration }],
    ["ipv4-alt-port", { address: "127.0.0.1", port: 7443, expiresAt: expiration }],
    ["ipv6", { address: "::1", port: 6443, expiresAt: expiration }],
    ["bad-address", { address: "not-an-ip", port: 6443, expiresAt: expiration }],
    ["bad-port-type", { address: "127.0.0.2", port: "6443", expiresAt: expiration }],
    ["fractional-port", { address: "127.0.0.3", port: 6443.5, expiresAt: expiration }],
    ["low-port", { address: "127.0.0.4", port: 0, expiresAt: expiration }],
    ["high-port", { address: "127.0.0.5", port: 65_536, expiresAt: expiration }],
  ];
  for (const [name, spec] of leases) {
    await store.create(leaseResource, {
      apiVersion: leaseResource.apiVersion, kind: leaseResource.kind, metadata: { name }, spec,
    });
  }
  for (const [name, manager] of [["obsolete", "kube-apiserver"], ["foreign", "other"]] as const) {
    await store.create(sliceResource, {
      apiVersion: sliceResource.apiVersion, kind: sliceResource.kind,
      metadata: { name, namespace: "default", labels: {
        "endpointslice.kubernetes.io/managed-by": manager,
        "kubernetes.io/service-name": "kubernetes",
      } },
      addressType: "IPv4", ports: [], endpoints: [],
    });
  }

  const originalList = store.list.bind(store);
  const originalGet = store.get.bind(store);
  const originalDelete = store.delete.bind(store);
  const conflict = new ApiError("Conflict", "lease changed during cleanup");
  context.mock.method(store, "list", async (...args: Parameters<typeof store.list>) => {
    const result = await originalList(...args);
    if (args[0].plural === leaseResource.plural) {
      const nameless: KubernetesObject = {
        apiVersion: leaseResource.apiVersion, kind: leaseResource.kind, metadata: {}, spec: {},
      };
      return { ...result, items: [...result.items, nameless] };
    }
    return result;
  });
  context.mock.method(store, "get", async (...args: Parameters<typeof store.get>) => {
    const current = await originalGet(...args);
    if (args[0].plural !== "services" || current === undefined) return current;
    const metadata = { ...current.metadata };
    delete metadata.uid;
    return { ...current, metadata };
  });
  context.mock.method(store, "delete", async (...args: Parameters<typeof store.delete>) => {
    if ((args[0].plural === leaseResource.plural && args[2] === "expired") ||
        (args[0].plural === sliceResource.plural && args[2] === "obsolete")) throw conflict;
    return originalDelete(...args);
  });

  const endpoints = new KubernetesServiceEndpoints(store, registry, "127.0.0.1", 6443);
  await (endpoints as unknown as { reconcile(signal: AbortSignal): Promise<void> })
    .reconcile(new AbortController().signal);
  const stored = await store.get(endpointsResource, "default", "kubernetes");
  assert.deepEqual(stored?.subsets, [{
    addresses: ["127.0.0.1", "::1"].sort((left, right) => left.localeCompare(right)).map((ip) => ({ ip })),
    ports: [{ name: "https", port: 6443, protocol: "TCP" }],
  }, {
    addresses: [{ ip: "127.0.0.1" }],
    ports: [{ name: "https", port: 7443, protocol: "TCP" }],
  }]);
  assert.equal((await store.get(leaseResource, undefined, "invalid-expiry")), undefined);
  assert.equal((await store.get(leaseResource, undefined, "expired")) !== undefined, true);
  const slices = (await originalList(sliceResource, "default")).items;
  assert.equal(slices.length, 5);
  assert.deepEqual(new Set(slices.map((slice) => slice.addressType)), new Set(["IPv4", "IPv6"]));
  assert.equal(slices.some((slice) => slice.metadata.name === "foreign"), true);
  assert.equal(slices.some((slice) => slice.metadata.name === "obsolete"), true);
  assert.equal(service.metadata.uid, "service-uid");
});

test("endpoint cleanup ignores lease conflicts and reports storage failures", async (context) => {
  const conflictStore = new MemoryObjectStore();
  const conflicted = new KubernetesServiceEndpoints(conflictStore, new ResourceRegistry(), "127.0.0.1", 6443);
  await conflicted.start();
  const remove = conflictStore.delete.bind(conflictStore);
  context.mock.method(conflictStore, "delete", async (...args: Parameters<typeof conflictStore.delete>) => {
    if (args[0].plural === leaseResource.plural) throw new ApiError("Conflict", "lease already changed");
    return remove(...args);
  });
  await assert.doesNotReject(conflicted.close());
  await conflictStore.close();

  const failingStore = new MemoryObjectStore();
  const failing = new KubernetesServiceEndpoints(failingStore, new ResourceRegistry(), "127.0.0.1", 6443);
  await failing.start();
  const failure = new Error("storage unavailable during cleanup");
  const get = failingStore.get.bind(failingStore);
  context.mock.method(failingStore, "get", async (...args: Parameters<typeof failingStore.get>) => {
    if (args[0].plural === leaseResource.plural) throw failure;
    return get(...args);
  });
  await assert.rejects(failing.close(), failure);
  await failingStore.close();

  const failingDeleteStore = new MemoryObjectStore();
  const failingDelete = new KubernetesServiceEndpoints(failingDeleteStore, new ResourceRegistry(), "127.0.0.1", 6443);
  await failingDelete.start();
  const deleteFailure = new Error("storage unavailable during lease deletion");
  const removeFailingDelete = failingDeleteStore.delete.bind(failingDeleteStore);
  context.mock.method(failingDeleteStore, "delete", async (...args: Parameters<typeof failingDeleteStore.delete>) => {
    if (args[0].plural === leaseResource.plural) throw deleteFailure;
    return removeFailingDelete(...args);
  });
  await assert.rejects(failingDelete.close(), deleteFailure);
  await failingDeleteStore.close();
});

test("closing as the initial endpoint refresh finishes prevents a periodic timer", async (context) => {
  const store = new MemoryObjectStore();
  const endpoints = new KubernetesServiceEndpoints(store, new ResourceRegistry(), "127.0.0.1", 6443);
  const intervals = context.mock.method(globalThis, "setInterval");
  const starting = endpoints.start();
  const initial = (endpoints as unknown as { refreshPromise?: Promise<void> }).refreshPromise;
  assert.ok(initial);
  await initial;
  await Promise.all([endpoints.close(), starting]);
  assert.equal(intervals.mock.callCount(), 0);
  assert.equal((await store.list(leaseResource)).items.length, 0);
  await store.close();
});

test("closing an endpoint controller joins an active refresh and later refreshes stay stopped", async (context) => {
  const store = new MemoryObjectStore();
  const endpoints = new KubernetesServiceEndpoints(store, new ResourceRegistry(), "127.0.0.1", 6443);
  const pending = deferred();
  const get = store.get.bind(store);
  let holdGet = true;
  context.mock.method(store, "get", async (...args: Parameters<typeof store.get>) => {
    if (holdGet) {
      holdGet = false;
      await pending.promise;
    }
    return get(...args);
  });
  const internals = endpoints as unknown as { refresh(): Promise<void> };
  const first = internals.refresh().catch(() => undefined);
  const shared = internals.refresh().catch(() => undefined);
  await new Promise<void>((resolve) => setImmediate(resolve));
  await endpoints.close();
  pending.resolve();
  await Promise.all([first, shared]);
  await internals.refresh();
  await store.close();
});

test("endpoint reconciliation tolerates registries without service endpoint resources", async () => {
  const store = new MemoryObjectStore();
  const resources = new ResourceRegistry();
  const serviceResource = resources.getByPlural("services")!;
  const endpointsResource = resources.getByPlural("endpoints")!;
  const registry = (available: Record<string, ResourceDefinition | undefined>) => ({
    getByPlural: (plural: string) => available[plural],
  }) as unknown as ResourceRegistry;
  await reconcile(new KubernetesServiceEndpoints(store, registry({}), "127.0.0.1", 6443));
  await reconcile(new KubernetesServiceEndpoints(store, registry({ services: serviceResource }), "127.0.0.1", 6443));

  await store.create(serviceResource, {
    apiVersion: serviceResource.apiVersion, kind: serviceResource.kind,
    metadata: { name: "kubernetes", namespace: "default" },
  });
  await reconcile(new KubernetesServiceEndpoints(store, registry({
    services: serviceResource, endpoints: endpointsResource,
  }), "127.0.0.1", 6443));
  assert.ok(await store.get(endpointsResource, "default", "kubernetes"));
  await store.close();
});

test("endpoint upserts swallow conflicts and surface other storage failures", async (context) => {
  const registry = new ResourceRegistry();
  const resource = registry.getByPlural("endpoints")!;
  const desired: KubernetesObject = {
    apiVersion: resource.apiVersion, kind: resource.kind,
    metadata: { name: "kubernetes", namespace: "default", labels: {} },
    subsets: [{ addresses: [{ ip: "127.0.0.1" }], ports: [{ name: "https", port: 6443, protocol: "TCP" }] }],
  };

  const createStore = new MemoryObjectStore();
  const createEndpointManager = new KubernetesServiceEndpoints(createStore, registry, "127.0.0.1", 6443);
  let createFailure: Error | undefined = new ApiError("AlreadyExists", "another controller created the endpoints");
  const create = createStore.create.bind(createStore);
  context.mock.method(createStore, "create", async (...args: Parameters<typeof createStore.create>) => {
    if (args[0].plural === resource.plural && createFailure !== undefined) throw createFailure;
    return create(...args);
  });
  await upsert(createEndpointManager, resource, desired, "subsets");
  createFailure = new Error("endpoint storage failed");
  await assert.rejects(upsert(createEndpointManager, resource, desired, "subsets"), createFailure);
  await createStore.close();

  const updateStore = new MemoryObjectStore();
  const updateEndpointManager = new KubernetesServiceEndpoints(updateStore, registry, "127.0.0.1", 6443);
  await updateStore.create(resource, { ...desired, subsets: [] });
  let updateFailure: Error | undefined = new ApiError("Conflict", "another controller updated the endpoints");
  const update = updateStore.update.bind(updateStore);
  context.mock.method(updateStore, "update", async (...args: Parameters<typeof updateStore.update>) => {
    if (args[0].plural === resource.plural && updateFailure !== undefined) throw updateFailure;
    return update(...args);
  });
  await upsert(updateEndpointManager, resource, desired, "subsets");
  updateFailure = new Error("endpoint update failed");
  await assert.rejects(upsert(updateEndpointManager, resource, desired, "subsets"), updateFailure);
  await updateStore.close();
});

test("endpoint reconciliation surfaces non-conflict lease and slice cleanup failures", async (context) => {
  const registry = new ResourceRegistry();
  const serviceResource = registry.getByPlural("services")!;
  const sliceResource = registry.getByPlural("endpointslices", "discovery.k8s.io", "v1")!;
  const store = new MemoryObjectStore();
  await store.create(serviceResource, {
    apiVersion: serviceResource.apiVersion, kind: serviceResource.kind,
    metadata: { name: "kubernetes", namespace: "default" },
  });
  await store.create(leaseResource, {
    apiVersion: leaseResource.apiVersion, kind: leaseResource.kind,
    metadata: { name: "expired" }, spec: { expiresAt: 0 },
  });
  const failure = new Error("cleanup storage failure");
  const remove = store.delete.bind(store);
  context.mock.method(store, "delete", async (...args: Parameters<typeof store.delete>) => {
    if (args[0].plural === leaseResource.plural) throw failure;
    return remove(...args);
  });
  const endpoints = new KubernetesServiceEndpoints(store, registry, "127.0.0.1", 6443);
  await assert.rejects(reconcile(endpoints), failure);
  await store.close();

  const sliceStore = new MemoryObjectStore();
  await sliceStore.create(serviceResource, {
    apiVersion: serviceResource.apiVersion, kind: serviceResource.kind,
    metadata: { name: "kubernetes", namespace: "default" },
  });
  await sliceStore.create(sliceResource, {
    apiVersion: sliceResource.apiVersion, kind: sliceResource.kind,
    metadata: { name: "obsolete", namespace: "default", labels: {
      "endpointslice.kubernetes.io/managed-by": "kube-apiserver",
      "kubernetes.io/service-name": "kubernetes",
    } },
    addressType: "IPv4", ports: [], endpoints: [],
  });
  const sliceFailure = new Error("endpoint slice cleanup failed");
  const removeSlice = sliceStore.delete.bind(sliceStore);
  context.mock.method(sliceStore, "delete", async (...args: Parameters<typeof sliceStore.delete>) => {
    if (args[0].plural === sliceResource.plural) throw sliceFailure;
    return removeSlice(...args);
  });
  const sliceEndpoints = new KubernetesServiceEndpoints(sliceStore, registry, "127.0.0.1", 6443);
  await assert.rejects(reconcile(sliceEndpoints), sliceFailure);
  await sliceStore.close();
});
