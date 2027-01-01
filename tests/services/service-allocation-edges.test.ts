import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../src/api/errors.js";
import { ResourceRegistry } from "../../src/api/resources.js";
import { ipAddressManagedByLabel, serviceCIDRFinalizer } from "../../src/api/service-cidr.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { ServiceAllocator } from "../../src/cluster/service-allocation.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";
import type { StoreTransactionOperation } from "../../src/storage/object-store.js";

function service(name: string, spec: Record<string, unknown>): KubernetesObject {
  return { apiVersion: "v1", kind: "Service", metadata: { name, namespace: "test" }, spec };
}

test("Service allocator validates network configuration and handles tiny ranges", async () => {
  const store = new MemoryObjectStore(), registry = new ResourceRegistry();
  try {
    assert.throws(() => new ServiceAllocator(store, new ResourceRegistry([])), /Service, ServiceCIDR and IPAddress APIs are required/);
    for (const clusterIPRanges of [[], ["10.0.0.0/24", "fd00::/112", "10.1.0.0/24"]]) {
      assert.throws(() => new ServiceAllocator(store, registry, { clusterIPRanges }), /one or two/);
    }
    for (const [range, message] of [
      ["10.0.0.0", /CIDR notation/], ["bad/24", /invalid IP address/],
      ["10.0.0.0/33", /prefix length/], ["fd00::/63", /at least 64/],
      ["10.0.0.0/31", /no allocatable addresses/],
    ] as const) {
      assert.throws(() => new ServiceAllocator(store, registry, { clusterIPRanges: [range] }), message);
    }
    assert.throws(() => new ServiceAllocator(store, registry, { clusterIPRanges: ["10.0.0.0/24", "10.1.0.0/24"] }), /different address families/);
    for (const nodePortRange of ["30000", "0-10", "30001-30000", "65535-65536"]) {
      assert.throws(() => new ServiceAllocator(store, registry, { nodePortRange }), /NodePort range/);
    }
    const allocator = new ServiceAllocator(store, registry, { clusterIPRanges: ["10.0.0.0/30"], nodePortRange: "30000-30000" });
    await allocator.initialize();
    assert.equal(allocator.kubernetesServiceClusterIP(), "10.0.0.1");
    const first = await allocator.create(service("first", { type: "NodePort", ports: [{ port: 80 }] }));
    assert.equal(first.spec?.clusterIP, "10.0.0.2");
    await assert.rejects(allocator.create(service("full", { ports: [{ port: 80 }] })), /failed to allocate a ClusterIP/);
    await allocator.delete(first);
    const replacement = await allocator.create(service("replacement", { type: "NodePort", ports: [{ port: 80 }] }));
    assert.equal(replacement.spec?.clusterIP, first.spec?.clusterIP);
    assert.deepEqual(replacement.spec?.ports, first.spec?.ports);
  } finally { await store.close(); }
});

test("Service allocation follows ready additional CIDRs and preserves held IPAddress objects", async () => {
  const store = new MemoryObjectStore(), registry = new ResourceRegistry();
  const ranges = registry.getByPlural("servicecidrs", "networking.k8s.io")!;
  const addresses = registry.getByPlural("ipaddresses", "networking.k8s.io")!;
  const allocator = new ServiceAllocator(store, registry, { clusterIPRanges: ["10.96.0.0/24"] });
  try {
    await allocator.initialize();
    const range = await store.create(ranges, {
      apiVersion: ranges.apiVersion, kind: ranges.kind,
      metadata: { name: "additional", finalizers: [serviceCIDRFinalizer] },
      spec: { cidrs: ["10.97.0.0/24"] },
      status: { conditions: [{ type: "Ready", status: "False" }] },
    });
    await assert.rejects(allocator.create(service("extra", { clusterIP: "10.97.0.10", ports: [{ port: 80 }] })), /ready ServiceCIDR/);
    await store.update(ranges, { ...range, status: { conditions: [{ type: "Ready", status: "True" }] } });
    const created = await allocator.create(service("extra", { clusterIP: "10.97.0.10", ports: [{ port: 80 }] }));
    const address = (await store.get(addresses, undefined, "10.97.0.10"))!;
    await store.update(addresses, { ...address, metadata: { ...address.metadata, finalizers: ["example.com/hold"] } });
    await allocator.delete(created);
    const held = (await store.get(addresses, undefined, "10.97.0.10"))!;
    assert.ok(held.metadata.deletionTimestamp);
    assert.equal(held.metadata.deletionGracePeriodSeconds, 0);
    await assert.rejects(allocator.create(service("reuse", { clusterIP: "10.97.0.10", ports: [{ port: 80 }] })), /already allocated/);
  } finally { await store.close(); }
});

test("Service deletion leaves IPAddresses owned by another manager untouched", async () => {
  const store = new MemoryObjectStore(), registry = new ResourceRegistry();
  const addresses = registry.getByPlural("ipaddresses", "networking.k8s.io")!;
  const allocator = new ServiceAllocator(store, registry, { clusterIPRanges: ["10.96.0.0/24"] });
  try {
    await allocator.initialize();
    const created = await allocator.create(service("owned", { clusterIP: "10.96.0.10", ports: [{ port: 80 }] }));
    const address = (await store.get(addresses, undefined, "10.96.0.10"))!;
    await store.update(addresses, { ...address, metadata: { ...address.metadata, labels: { [ipAddressManagedByLabel]: "other" } } });
    await allocator.delete(created);
    const retained = (await store.get(addresses, undefined, "10.96.0.10"))!;
    assert.equal(retained.metadata.labels?.[ipAddressManagedByLabel], "other");
    assert.equal(retained.metadata.deletionTimestamp, undefined);
  } finally { await store.close(); }
});

test("NodePort and health check updates validate ranges and release previous allocations", async () => {
  const store = new MemoryObjectStore(), allocator = new ServiceAllocator(store, new ResourceRegistry(), {
    clusterIPRanges: ["10.96.0.0/24"], nodePortRange: "30000-30003",
  });
  try {
    await allocator.initialize();
    const invalid: Array<[Record<string, unknown>, RegExp]> = [
      [{ type: "ClusterIP", ports: [{ port: 80, nodePort: 30000 }] }, /only supported/],
      [{ type: "NodePort", ports: [{ port: 80, nodePort: -1 }] }, /integer between/],
      [{ type: "NodePort", ports: [{ port: 80, nodePort: 29999 }] }, /30000-30003/],
      [{ type: "NodePort", ports: [{ port: 0 }] }, /integer between/],
      [{ type: "ClusterIP", healthCheckNodePort: 30000, ports: [{ port: 80 }] }, /only applies/],
      [{ type: "LoadBalancer", externalTrafficPolicy: "Local", healthCheckNodePort: 29999, ports: [{ port: 80 }] }, /30000-30003/],
      [{ type: "LoadBalancer", externalTrafficPolicy: "Local", healthCheckNodePort: "bad", ports: [{ port: 80 }] }, /integer between/],
    ];
    for (const [spec, message] of invalid) await assert.rejects(allocator.create(service("invalid", spec)), message);
    const lb = await allocator.create(service("lb", { type: "LoadBalancer", externalTrafficPolicy: "Local",
      healthCheckNodePort: 30003, ports: [{ name: "http", port: 80, nodePort: 30001 }] }));
    const updated = await allocator.update({ ...lb, spec: { ...lb.spec, ports: [{ name: "http", port: 81 }] } }, lb);
    assert.deepEqual(updated.spec?.ports, [{ name: "http", port: 81, nodePort: 30001 }]);
    assert.equal(updated.spec?.healthCheckNodePort, 30003);
    const internal = await allocator.update({ ...updated, spec: { ...updated.spec, type: "ClusterIP" } }, updated);
    assert.deepEqual(internal.spec?.ports, [{ name: "http", port: 81 }]);
    assert.equal(internal.spec?.healthCheckNodePort, undefined);
    const reuse = await allocator.create(service("reuse", { type: "LoadBalancer", externalTrafficPolicy: "Local",
      healthCheckNodePort: 30003, ports: [{ port: 80, nodePort: 30001 }] }));
    assert.equal(reuse.spec?.healthCheckNodePort, 30003);
    await allocator.create(service("occupied-port", { type: "NodePort", ports: [{ port: 82, nodePort: 30002 }] }));
    await assert.rejects(allocator.create(service("occupied-health-port", { type: "LoadBalancer", externalTrafficPolicy: "Local",
      healthCheckNodePort: 30002, ports: [{ port: 83 }] })), /already allocated/);
    const duplicateStore = new MemoryObjectStore();
    const duplicateAllocator = new ServiceAllocator(duplicateStore, new ResourceRegistry(), {
      clusterIPRanges: ["10.97.0.0/24"], nodePortRange: "30000-30003",
    });
    try {
      await duplicateAllocator.initialize();
      await assert.rejects(duplicateAllocator.create(service("duplicate-protocol", { type: "NodePort", ports: [
        { port: 80, protocol: "TCP", nodePort: 30002 },
        { port: 81, protocol: "TCP", nodePort: 30002 },
      ] })), /duplicated for protocol TCP/);
    } finally { await duplicateStore.close(); }
    const exhaustedStore = new MemoryObjectStore();
    const fullPorts = new ServiceAllocator(exhaustedStore, new ResourceRegistry(), {
      clusterIPRanges: ["10.97.0.0/24"], nodePortRange: "31000-31000",
    });
    try {
      await fullPorts.initialize();
      await assert.rejects(fullPorts.create(service("health-port-exhausted", {
        type: "LoadBalancer", externalTrafficPolicy: "Local", ports: [{ port: 80, nodePort: 31000 }],
      })), /failed to allocate a health check NodePort/);
    } finally { await exhaustedStore.close(); }
  } finally { await store.close(); }
});

test("Service allocation retries after a concurrent IPAddress claim", async () => {
  class RacingAddressStore extends MemoryObjectStore {
    injectAddressConflict = false;
    conflictedAddress?: string;

    override async transact(operations: StoreTransactionOperation[]) {
      const address = operations.find((operation) => operation.type === "create" && operation.resource.kind === "IPAddress");
      if (this.injectAddressConflict && address?.type === "create") {
        this.injectAddressConflict = false;
        this.conflictedAddress = address.object.metadata.name;
        const foreign = structuredClone(address.object);
        foreign.metadata.labels = { ...foreign.metadata.labels, [ipAddressManagedByLabel]: "other" };
        await this.create(address.resource, foreign);
      }
      return super.transact(operations);
    }
  }

  const store = new RacingAddressStore(), registry = new ResourceRegistry();
  const allocator = new ServiceAllocator(store, registry, { clusterIPRanges: ["10.96.0.0/24"] });
  try {
    await allocator.initialize();
    store.injectAddressConflict = true;
    const allocated = await allocator.create(service("raced", { ports: [{ port: 80 }] }));
    assert.ok(store.conflictedAddress);
    assert.notEqual(allocated.spec?.clusterIP, store.conflictedAddress);
    assert.equal((await store.get(registry.getByPlural("ipaddresses", "networking.k8s.io")!, undefined,
      store.conflictedAddress!))?.metadata.labels?.[ipAddressManagedByLabel], "other");
    assert.ok(await store.get(registry.getByPlural("ipaddresses", "networking.k8s.io")!, undefined,
      String(allocated.spec?.clusterIP)));
  } finally { await store.close(); }
});

test("Service allocation retries conflicts and propagates unrelated transaction failures", async () => {
  class FaultInjectingStore extends MemoryObjectStore {
    nextFailure: "create-error" | "update-conflict" | "delete-conflict" | "update-error" | "delete-error" | undefined;

    override async transact(operations: StoreTransactionOperation[]) {
      const failure = this.nextFailure;
      const serviceOperation = operations.find((operation) => operation.resource.kind === "Service" &&
        ((failure?.startsWith("create") && operation.type === "create") ||
          (failure?.startsWith("update") && operation.type === "update") ||
          (failure?.startsWith("delete") && operation.type === "delete")));
      if (failure !== undefined && serviceOperation !== undefined) {
        this.nextFailure = undefined;
        if (failure.endsWith("conflict")) {
          throw new ApiError("Conflict", "injected concurrent address change", { kind: "IPAddress", name: "10.96.0.20" });
        }
        throw new Error("injected storage failure");
      }
      return super.transact(operations);
    }
  }

  const store = new FaultInjectingStore(), registry = new ResourceRegistry();
  const allocator = new ServiceAllocator(store, registry);
  try {
    await allocator.initialize();
    const created = await allocator.create(service("retry-update", { ports: [{ port: 80 }] }));
    store.nextFailure = "update-conflict";
    const external = await allocator.update({ ...created, spec: { type: "ExternalName", externalName: "example.test" } }, created);
    assert.equal(external.spec?.type, "ExternalName");
    store.nextFailure = "delete-conflict";
    await allocator.delete(external);
    assert.equal(await store.get(registry.getByPlural("services")!, "test", "retry-update"), undefined);

    const failingUpdate = await allocator.create(service("failed-update", { ports: [{ port: 81 }] }));
    store.nextFailure = "update-error";
    await assert.rejects(allocator.update({ ...failingUpdate, spec: { type: "ExternalName", externalName: "example.test" } }, failingUpdate),
      /injected storage failure/);
    store.nextFailure = "delete-error";
    await assert.rejects(allocator.delete(failingUpdate), /injected storage failure/);
    store.nextFailure = "create-error";
    await assert.rejects(allocator.create(service("failed-create", { ports: [{ port: 82 }] })), /injected storage failure/);
  } finally {
    await store.close();
  }
});

test("startup Service repair and ledger rebuild recover from storage conflicts", async () => {
  class ReconcileConflictStore extends MemoryObjectStore {
    failServiceUpdate = true;
    failLedgerUpdate = false;

    override async transact(operations: StoreTransactionOperation[]) {
      if (this.failServiceUpdate && operations.some((operation) => operation.type === "update" && operation.resource.kind === "Service")) {
        this.failServiceUpdate = false;
        throw new ApiError("Conflict", "injected stale Service", { kind: "Service", name: "legacy" });
      }
      if (this.failLedgerUpdate && operations.some((operation) => operation.type === "update" && operation.resource.kind === "ServiceAllocation")) {
        this.failLedgerUpdate = false;
        throw new ApiError("Conflict", "injected stale ledger", { kind: "ServiceAllocation", name: "cluster" });
      }
      return super.transact(operations);
    }
  }

  const store = new ReconcileConflictStore(), registry = new ResourceRegistry();
  const services = registry.getByPlural("services")!;
  const allocator = new ServiceAllocator(store, registry);
  const internal = allocator as unknown as { rebuildLedgerFromServices(): Promise<void> };
  try {
    await store.create(services, { apiVersion: "v1", kind: "Service", metadata: { name: "legacy", namespace: "test" },
      spec: { ports: [{ port: 80 }] } });
    await allocator.initialize();
    const repaired = (await store.get(services, "test", "legacy"))!;
    assert.ok(Array.isArray(repaired.spec?.clusterIPs));
    assert.equal(store.failServiceUpdate, false);

    await store.create(services, service("untracked", { clusterIP: "10.96.0.20", clusterIPs: ["10.96.0.20"],
      ipFamilyPolicy: "SingleStack", ipFamilies: ["IPv4"], ports: [{ port: 81 }] }));
    store.failLedgerUpdate = true;
    await internal.rebuildLedgerFromServices();
    assert.equal(store.failLedgerUpdate, false);
  } finally {
    await store.close();
  }
});

test("Service create, update, and delete stop after repeated allocation conflicts", async () => {
  class AlwaysConflictingStore extends MemoryObjectStore {
    conflictOperation: "create" | "update" | "delete" | undefined;

    override async transact(operations: StoreTransactionOperation[]) {
      if (this.conflictOperation !== undefined && operations.some((operation) =>
        operation.resource.kind === "Service" && operation.type === this.conflictOperation)) {
        throw new ApiError("Conflict", "injected concurrent address claim", { kind: "IPAddress", name: "10.96.0.20" });
      }
      return super.transact(operations);
    }
  }

  const store = new AlwaysConflictingStore(), registry = new ResourceRegistry();
  const services = registry.getByPlural("services")!;
  const allocator = new ServiceAllocator(store, registry);
  const internal = allocator as unknown as { waitForAllocationRetry(attempt: number): Promise<void> };
  internal.waitForAllocationRetry = async () => {};

  try {
    await allocator.initialize();
    store.conflictOperation = "create";
    await assert.rejects(allocator.create(service("create-conflict", { ports: [{ port: 80 }] })),
      /service allocations are changing concurrently/);

    store.conflictOperation = undefined;
    const original = await allocator.create(service("update-conflict", { ports: [{ port: 81 }] }));
    store.conflictOperation = "update";
    await assert.rejects(allocator.update({ ...original, spec: { ...original.spec, selector: { app: "web" } } }, original),
      /service allocations are changing concurrently/);

    store.conflictOperation = "delete";
    await assert.rejects(allocator.delete(original), /service allocations are changing concurrently/);
    assert.ok(await store.get(services, "test", "update-conflict"));
  } finally {
    await store.close();
  }
});

test("NodePort allocation uses its reserved band before reporting exhaustion", async () => {
  const store = new MemoryObjectStore();
  const allocator = new ServiceAllocator(store, new ResourceRegistry(), {
    clusterIPRanges: ["10.96.0.0/24"], nodePortRange: "30000-30016",
  });
  try {
    await allocator.initialize();
    const dynamic = await allocator.create(service("dynamic", { type: "NodePort", ports: [{ port: 80 }] }));
    const reservedBand = await allocator.create(service("reserved-band", { type: "NodePort", ports: [{ port: 81 }] }));
    assert.equal(((dynamic.spec?.ports as Array<{ nodePort: number }>)[0])?.nodePort, 30016);
    assert.equal(((reservedBand.spec?.ports as Array<{ nodePort: number }>)[0])?.nodePort, 30000);
  } finally {
    await store.close();
  }

  const exhaustedStore = new MemoryObjectStore();
  const exhausted = new ServiceAllocator(exhaustedStore, new ResourceRegistry(), {
    clusterIPRanges: ["10.97.0.0/24"], nodePortRange: "31000-31000",
  });
  try {
    await exhausted.initialize();
    await exhausted.create(service("only-port", { type: "NodePort", ports: [{ port: 80 }] }));
    await assert.rejects(exhausted.create(service("no-port", { type: "NodePort", ports: [{ port: 81 }] })), /failed to allocate a NodePort/);
  } finally {
    await exhaustedStore.close();
  }
});

test("allocator rejects malformed ledgers and inapplicable ExternalName fields", async () => {
  const store = new MemoryObjectStore(), registry = new ResourceRegistry();
  const allocator = new ServiceAllocator(store, registry, {
    clusterIPRanges: ["10.96.0.0/24"], nodePortRange: "30000-30003",
  });
  const internal = allocator as unknown as { readLedgerState(ledger: KubernetesObject): unknown };
  try {
    assert.throws(() => internal.readLedgerState({ apiVersion: "internal.kubernetes.typescript/v1",
      kind: "ServiceAllocation", metadata: { name: "cluster" },
      spec: { schemaVersion: 1, clusterIPRanges: ["10.96.0.0/24"], nodePortRange: "30000-30003" } }), /invalid reserved ClusterIPs/);
    await allocator.initialize();
    await assert.rejects(allocator.create(service("external-name", { type: "ExternalName", externalName: "example.test",
      allocateLoadBalancerNodePorts: false })), /only applies to LoadBalancer Services/);
  } finally {
    await store.close();
  }
});

test("Service allocation maintenance logs a failed default repair and stops on cancellation", async (context) => {
  context.mock.timers.enable({ apis: ["setTimeout"] });
  const store = new MemoryObjectStore();
  const allocator = new ServiceAllocator(store, new ResourceRegistry());
  const internal = allocator as unknown as { ensureDefaultCIDR(): Promise<void> };
  const errors: unknown[] = [];
  let attempts = 0;
  internal.ensureDefaultCIDR = async () => {
    attempts += 1;
    throw new Error("temporary default CIDR failure");
  };
  context.mock.method(console, "error", (...values: unknown[]) => {
    if (values[0] === "Default ServiceCIDR reconciliation failed") errors.push(values[0]);
  });
  const controller = new AbortController();
  const maintenance = allocator.runMaintenance(controller.signal);
  try {
    await new Promise<void>((resolve) => setImmediate(resolve));
    context.mock.timers.tick(10_000);
    await new Promise<void>((resolve) => setImmediate(resolve));
    assert.equal(attempts, 1);
    assert.equal(errors.length, 1);
    controller.abort();
    await maintenance;
  } finally {
    controller.abort();
    await maintenance;
    await store.close();
  }
});

test("allocator rejects a mismatched default ServiceCIDR and skips unusable additional ranges", async () => {
  const registry = new ResourceRegistry();
  const ranges = registry.getByPlural("servicecidrs", "networking.k8s.io")!;
  const services = registry.getByPlural("services")!;
  const mismatchedStore = new MemoryObjectStore();
  try {
    await mismatchedStore.create(ranges, {
      apiVersion: ranges.apiVersion, kind: ranges.kind,
      metadata: { name: "kubernetes", finalizers: [serviceCIDRFinalizer] },
      spec: { cidrs: ["10.99.0.0/24"] },
      status: { conditions: [{ type: "Ready", status: "True" }] },
    });
    await assert.rejects(
      new ServiceAllocator(mismatchedStore, registry, { clusterIPRanges: ["10.96.0.0/24"] }).initialize(),
      /default ServiceCIDR does not match/,
    );
  } finally { await mismatchedStore.close(); }

  const store = new MemoryObjectStore();
  try {
    const allocator = new ServiceAllocator(store, registry, { clusterIPRanges: ["10.96.0.0/24"] });
    await allocator.initialize();
    await store.create(ranges, {
      apiVersion: ranges.apiVersion, kind: ranges.kind,
      metadata: { name: "too-small", finalizers: [serviceCIDRFinalizer] },
      spec: { cidrs: ["10.97.0.0/31"] },
      status: { conditions: [{ type: "Ready", status: "True" }] },
    });
    const created = await allocator.create(service("usable", { ports: [{ port: 80 }] }));
    assert.equal(typeof created.spec?.clusterIP, "string");
    assert.equal(String(created.spec?.clusterIP).startsWith("10.97.0."), false);
    assert.ok(await store.get(services, "test", "usable"));
  } finally { await store.close(); }
});

test("stored Service repair detects each legacy allocation shape", async () => {
  const store = new MemoryObjectStore();
  const allocator = new ServiceAllocator(store, new ResourceRegistry());
  const internal = allocator as unknown as { serviceNeedsReconciliation(service: KubernetesObject): boolean };
  const valid: KubernetesObject = { apiVersion: "v1", kind: "Service", metadata: { name: "valid", namespace: "test" },
    spec: { type: "ClusterIP", clusterIP: "10.96.0.10", clusterIPs: ["10.96.0.10"],
      ipFamilyPolicy: "SingleStack", ipFamilies: ["IPv4"], ports: [{ port: 80 }] } };
  const cases: Array<[string, KubernetesObject, boolean]> = [
    ["ExternalName", { ...valid, spec: { type: "ExternalName" } }, false],
    ["missing type", { ...valid, spec: { clusterIPs: ["10.96.0.10"] } }, true],
    ["missing clusterIPs", { ...valid, spec: { ...valid.spec, clusterIPs: undefined } }, true],
    ["missing load balancer allocation policy", { ...valid, spec: { ...valid.spec, type: "LoadBalancer",
      allocateLoadBalancerNodePorts: undefined } }, true],
    ["missing external traffic policy", { ...valid, spec: { ...valid.spec, type: "NodePort",
      externalTrafficPolicy: undefined } }, true],
    ["missing IP family policy", { ...valid, spec: { ...valid.spec, ipFamilyPolicy: undefined } }, true],
    ["missing IP families", { ...valid, spec: { ...valid.spec, ipFamilies: undefined } }, true],
    ["missing allocated IP", { ...valid, spec: { type: "ClusterIP", clusterIPs: [],
      ipFamilyPolicy: "SingleStack", ipFamilies: ["IPv4"] } }, true],
    ["mismatched primary IP", { ...valid, spec: { ...valid.spec, clusterIP: "10.96.0.11" } }, true],
    ["empty allocated IP", { ...valid, spec: { ...valid.spec, clusterIP: "", clusterIPs: [""] } }, true],
    ["missing NodePort", { ...valid, spec: { ...valid.spec, type: "NodePort", ports: [{ port: 80, nodePort: 0 }] } }, true],
    ["missing health check port", { ...valid, spec: { ...valid.spec, type: "LoadBalancer", externalTrafficPolicy: "Local",
      ports: [{ port: 80, nodePort: 30000 }], healthCheckNodePort: 0 } }, true],
    ["complete allocation", valid, false],
  ];
  try {
    for (const [name, object, expected] of cases) {
      assert.equal(internal.serviceNeedsReconciliation(object), expected, name);
    }
  } finally {
    await store.close();
  }
});

test("a new first port leaves later explicit and restored NodePorts available", async () => {
  for (const explicit of [true, false]) {
    const store = new MemoryObjectStore();
    try {
      const allocator = new ServiceAllocator(store, new ResourceRegistry(), { clusterIPRanges: ["10.96.0.0/24"] });
      await allocator.initialize();
      const http = { name: "http", port: 80, protocol: "TCP" };
      const old = await allocator.create(service("web", { type: "NodePort", ports: [http] }));
      const [original] = old.spec?.ports as Array<{ nodePort: number }>;
      const updated = await allocator.update({ ...old, spec: { ...old.spec, ports: [
        { name: "metrics", port: 8080, protocol: "TCP" }, { ...http, ...(explicit ? { nodePort: original!.nodePort } : {}) },
      ] } }, old);
      const ports = updated.spec?.ports as Array<{ nodePort: number }>;
      assert.equal(ports[1]?.nodePort, original!.nodePort);
      assert.notEqual(ports[0]?.nodePort, original!.nodePort);
    } finally { await store.close(); }
  }
});
