import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry, type ResourceDefinition } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { ServiceAllocator } from "../../src/cluster/service-allocation.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

function service(name: string, spec: Record<string, unknown>): KubernetesObject {
  return { apiVersion: "v1", kind: "Service", metadata: { name, namespace: "team" }, spec };
}

test("dual-stack Services release secondary addresses and NodePorts through type changes", async () => {
  const store = new MemoryObjectStore();
  const registry = new ResourceRegistry();
  const allocator = new ServiceAllocator(store, registry, { clusterIPRanges: ["10.96.0.0/24", "fd00:10:96::/112"],
    nodePortRange: "30000-30010" });
  try {
    await allocator.initialize();
    const request = service("web", { type: "LoadBalancer", externalTrafficPolicy: "Local", ipFamilyPolicy: "RequireDualStack",
      ipFamilies: ["IPv4", "IPv6"], clusterIP: "10.96.0.10", clusterIPs: ["10.96.0.10", "fd00:10:96::10"],
      ports: [{ name: "http", port: 80, protocol: "TCP", nodePort: 30001 }] });
    const preview = await allocator.previewCreate(request);
    assert.equal(preview.spec?.clusterIP, "10.96.0.10");
    assert.equal((await store.list(registry.getByPlural("services")!, "team")).items.length, 0);
    const created = await allocator.create(request);
    assert.deepEqual(created.spec?.clusterIPs, ["10.96.0.10", "fd00:10:96::10"]);
    assert.equal(created.spec?.allocateLoadBalancerNodePorts, true);
    const healthPort = created.spec?.healthCheckNodePort;
    assert.equal(typeof healthPort, "number");
    assert.notEqual(healthPort, 30001);
    await assert.rejects(allocator.create(service("duplicate", { clusterIP: "10.96.0.10", ports: [{ port: 80 }] })), /already allocated/);

    const single = structuredClone(created);
    single.spec!.ipFamilyPolicy = "SingleStack";
    single.spec!.externalTrafficPolicy = "Cluster";
    const updated = await allocator.update(single, created);
    assert.deepEqual(updated.spec?.clusterIPs, ["10.96.0.10"]);
    assert.deepEqual(updated.spec?.ipFamilies, ["IPv4"]);
    assert.equal(updated.spec?.healthCheckNodePort, undefined);
    const reused = await allocator.create(service("reused", { type: "NodePort", ipFamilyPolicy: "RequireDualStack",
      ipFamilies: ["IPv4", "IPv6"], clusterIP: "10.96.0.11", clusterIPs: ["10.96.0.11", "fd00:10:96::10"],
      ports: [{ port: 81, nodePort: healthPort }] }));
    assert.deepEqual(reused.spec?.clusterIPs, ["10.96.0.11", "fd00:10:96::10"]);

    const external = structuredClone(updated);
    external.spec = { ...external.spec, type: "ExternalName", externalName: "example.com" };
    const converted = await allocator.update(external, updated);
    assert.equal(converted.spec?.clusterIP, undefined);
    assert.equal(converted.spec?.ipFamilies, undefined);
    assert.deepEqual(converted.spec?.ports, [{ name: "http", port: 80, protocol: "TCP" }]);
    const replacement = await allocator.create(service("replacement", { type: "NodePort", clusterIP: "10.96.0.10",
      ports: [{ port: 80, nodePort: 30001 }] }));
    assert.equal(replacement.spec?.clusterIP, "10.96.0.10");
    await allocator.delete(reused);
    await allocator.delete(replacement);
    await allocator.delete(converted);
  } finally { await store.close(); }
});

test("headless and external Services retain their allocation rules", async () => {
  const store = new MemoryObjectStore();
  const allocator = new ServiceAllocator(store, new ResourceRegistry());
  try {
    await allocator.initialize();
    const headless = await allocator.create(service("headless", { clusterIP: "None", selector: { app: "web" }, ports: [{ port: 80 }] }));
    assert.deepEqual(headless.spec?.clusterIPs, ["None"]);
    const changed = structuredClone(headless);
    changed.spec = { ...changed.spec, clusterIP: "10.96.0.20", clusterIPs: ["10.96.0.20"] };
    await assert.rejects(allocator.update(changed, headless), /immutable/);
    await assert.rejects(allocator.create(service("dual", { ipFamilyPolicy: "RequireDualStack", ports: [{ port: 80 }] })), /dual-stack/);
    await assert.rejects(allocator.create(service("external", { type: "ExternalName", externalName: "example.com", clusterIP: "10.96.0.20" })), /ExternalName/);
    const external = await allocator.create(service("external", { type: "ExternalName", externalName: "example.com" }));
    assert.equal(external.spec?.clusterIP, undefined);
  } finally { await store.close(); }
});

test("startup repairs legacy Services and rebuilds the allocation ledger", async () => {
  class LedgerStore extends MemoryObjectStore {
    ledger?: ResourceDefinition;
    override async create(resource: ResourceDefinition, object: KubernetesObject) {
      if (resource.kind === "ServiceAllocation") this.ledger = resource;
      return super.create(resource, object);
    }
  }
  const store = new LedgerStore(), registry = new ResourceRegistry();
  const services = registry.getByPlural("services")!;
  const options = { clusterIPRanges: ["10.96.0.0/24"], nodePortRange: "30000-30010" };
  try {
    await store.create(services, service("legacy", { type: "NodePort", clusterIP: "10.96.0.10", ports: [{ port: 80 }] }));
    const allocator = new ServiceAllocator(store, registry, options);
    await allocator.initialize();
    const repaired = (await store.get(services, "team", "legacy"))!;
    assert.deepEqual(repaired.spec?.clusterIPs, ["10.96.0.10"]);
    const nodePort = (repaired.spec?.ports as Array<{ nodePort: number }>)[0]!.nodePort;
    assert.ok(nodePort >= 30000 && nodePort <= 30010);
    assert.ok(store.ledger);
    const ledger = (await store.get(store.ledger, undefined, "cluster"))!;
    await store.update(store.ledger, { ...ledger, spec: { ...ledger.spec, allocatedClusterIPs: [], allocatedNodePorts: [] } });
    const restarted = new ServiceAllocator(store, registry, options);
    await restarted.initialize();
    const rebuilt = (await store.get(store.ledger, undefined, "cluster"))!;
    assert.deepEqual(rebuilt.spec?.allocatedClusterIPs, ["10.96.0.10"]);
    assert.deepEqual(rebuilt.spec?.allocatedNodePorts, [nodePort]);
    const preview = await restarted.previewUpdate({ ...repaired, spec: { ...repaired.spec, type: "ClusterIP" } }, repaired);
    assert.equal((preview.spec?.ports as Array<{ nodePort?: number }>)[0]?.nodePort, undefined);
    assert.equal((await store.get(services, "team", "legacy"))?.spec?.type, "NodePort");
  } finally { await store.close(); }
});

test("an existing primary Service range can gain a secondary family on restart", async () => {
  const store = new MemoryObjectStore(), registry = new ResourceRegistry();
  const options = { clusterIPRanges: ["10.96.0.0/24"], nodePortRange: "30000-30010" };
  try {
    const first = new ServiceAllocator(store, registry, options);
    await first.initialize();
    await first.create(service("existing", { clusterIP: "10.96.0.10", ports: [{ port: 80 }] }));
    const dual = new ServiceAllocator(store, registry, { ...options, clusterIPRanges: [...options.clusterIPRanges, "fd00:96::/112"] });
    await dual.initialize();
    const created = await dual.create(service("dual", { ipFamilyPolicy: "RequireDualStack", ports: [{ port: 80 }] }));
    assert.equal((created.spec?.clusterIPs as string[]).length, 2);
    assert.deepEqual(created.spec?.ipFamilies, ["IPv4", "IPv6"]);
    await assert.rejects(new ServiceAllocator(store, registry, { ...options, nodePortRange: "31000-31010" }).initialize());
  } finally { await store.close(); }
});

test("startup rejects invalid allocation ledgers before allocating Services", async () => {
  class LedgerStore extends MemoryObjectStore {
    ledger?: ResourceDefinition;
    override async create(resource: ResourceDefinition, object: KubernetesObject) {
      if (resource.kind === "ServiceAllocation") this.ledger = resource;
      return super.create(resource, object);
    }
  }
  const store = new LedgerStore(), registry = new ResourceRegistry();
  const options = { clusterIPRanges: ["10.96.0.0/24"], nodePortRange: "30000-30010" };
  const allocator = new ServiceAllocator(store, registry, options);
  try {
    await assert.rejects(allocator.create(service("early", { ports: [{ port: 80 }] })), /has not been initialized/);
    await allocator.initialize();
    assert.ok(store.ledger);
    const resource = store.ledger;
    const original = (await store.get(resource, undefined, "cluster"))!;
    const setSpec = async (spec: Record<string, unknown> | undefined) => {
      const current = (await store.get(resource, undefined, "cluster"))!;
      await store.update(resource, { ...current, spec });
    };
    const cases: Array<[Record<string, unknown>, RegExp]> = [
      [{ schemaVersion: 2 }, /unsupported format/],
      [{ reservedClusterIPs: [] }, /invalid reserved ClusterIPs/],
      [{ allocatedClusterIPs: ["invalid"] }, /invalid allocated ClusterIP/],
      [{ allocatedClusterIPs: ["fd00::1"] }, /invalid allocated ClusterIP/],
      [{ allocatedClusterIPs: ["10.96.0.1"] }, /invalid allocated ClusterIP/],
      [{ allocatedNodePorts: [29999] }, /invalid allocated NodePort/],
    ];
    for (const [changes, message] of cases) {
      await setSpec({ ...original.spec, ...changes });
      await assert.rejects(new ServiceAllocator(store, registry, options).initialize(), message);
    }
    await setSpec(original.spec);
    await new ServiceAllocator(store, registry, options).initialize();
    await store.delete(resource, undefined, "cluster");
    await assert.rejects(allocator.create(service("missing", { ports: [{ port: 80 }] })), /does not exist/);
  } finally { await store.close(); }
});

test("Service type changes validate allocation-specific fields", async () => {
  const store = new MemoryObjectStore(), registry = new ResourceRegistry(), allocator = new ServiceAllocator(store, registry, {
    clusterIPRanges: ["10.96.0.0/24", "fd00:96::/112"],
  });
  try {
    await allocator.initialize();
    const cases: Array<[Record<string, unknown>, RegExp]> = [
      [{ type: "ClusterIP", allocateLoadBalancerNodePorts: false }, /only applies to LoadBalancer/],
      [{ type: "ClusterIP", loadBalancerClass: "example.com/lb" }, /only applies to LoadBalancer/],
      [{ type: "LoadBalancer", loadBalancerClass: "bad class" }, /valid qualified name/],
      [{ type: "ClusterIP", externalTrafficPolicy: "Local" }, /externally accessible/],
      [{ type: "ExternalName", ipFamilies: ["IPv4"] }, /do not use IP families/],
      [{ type: "ExternalName", ipFamilyPolicy: "SingleStack" }, /do not use an IP family policy/],
      [{ clusterIP: "None", ipFamilyPolicy: "SingleStack", ipFamilies: ["IPv4", "IPv6"] }, /dual-stack policy/],
    ];
    for (const [spec, message] of cases) await assert.rejects(allocator.create(service("invalid", { ...spec, ports: [{ port: 80 }] })), message);
    const lb = await allocator.create(service("lb", { type: "LoadBalancer", loadBalancerClass: "example.com/lb",
      allocateLoadBalancerNodePorts: false, externalTrafficPolicy: "Local", ports: [{ port: 80 }] }));
    const internal = await allocator.update({ ...lb, spec: { ...lb.spec, type: "ClusterIP" } }, lb);
    assert.equal(internal.spec?.loadBalancerClass, undefined);
    assert.equal(internal.spec?.allocateLoadBalancerNodePorts, undefined);
    assert.equal(internal.spec?.externalTrafficPolicy, undefined);
    assert.equal(internal.spec?.healthCheckNodePort, undefined);
    const externalLb = await allocator.create(service("lb-external", { type: "LoadBalancer", externalTrafficPolicy: "Local",
      healthCheckNodePort: 30002, ports: [{ port: 82, nodePort: 30000 }] }));
    const external = await allocator.update({ ...externalLb,
      spec: { ...externalLb.spec, type: "ExternalName", externalName: "example.com" } }, externalLb);
    assert.equal(external.spec?.clusterIP, undefined);
    assert.equal(external.spec?.clusterIPs, undefined);
    assert.equal(external.spec?.loadBalancerClass, undefined);
    assert.equal(external.spec?.allocateLoadBalancerNodePorts, undefined);
    assert.equal(external.spec?.externalTrafficPolicy, undefined);
    assert.equal(external.spec?.healthCheckNodePort, undefined);

    const legacyResource = registry.getByPlural("services")!;
    const legacy = await store.create(legacyResource, service("legacy-lb", { type: "LoadBalancer", clusterIP: "10.96.0.50",
      ipFamilyPolicy: "SingleStack", ipFamilies: ["IPv4"], allocateLoadBalancerNodePorts: true,
      ports: [{ port: 80, nodePort: 30005 }] }));
    const legacyExternal = await allocator.previewUpdate({ ...legacy,
      spec: { ...legacy.spec, type: "ExternalName", externalName: "example.net" } }, legacy);
    assert.equal(legacyExternal.spec?.clusterIP, undefined);
    assert.equal(legacyExternal.spec?.clusterIPs, undefined);
    assert.equal(legacyExternal.spec?.allocateLoadBalancerNodePorts, undefined);
  } finally { await store.close(); }
});

test("startup reports conflicting allocations in stored Services", async () => {
  const cases: Array<[Record<string, unknown>[], RegExp]> = [
    [[{ clusterIP: "invalid" }], /invalid cluster IP/],
    [[{ clusterIP: "fd00::10" }], /unconfigured family/],
    [[{ clusterIPs: ["10.96.0.10", "10.96.0.10"] }], /repeats ClusterIP/],
    [[{ clusterIP: "10.96.0.1" }], /reserved ClusterIP/],
    [[{ clusterIP: "10.96.0.10" }, { clusterIP: "10.96.0.10" }], /share ClusterIP/],
    [[{ type: "ExternalName", clusterIP: "10.96.0.10" }], /ExternalName Service/],
    [[{ type: "ExternalName", ipFamilies: ["IPv4"] }], /ExternalName Service/],
    [[{ type: "ExternalName", ports: [{ port: 80, nodePort: 30001 }] }], /ExternalName Service/],
    [[{ ports: [{ port: 80, nodePort: 30001 }], healthCheckNodePort: 30001 }], /both a Service port and health check/],
    [[{ ports: [{ port: 80, nodePort: 31000 }] }], /outside the configured NodePort range/],
    [[{ ports: [{ port: 80, nodePort: 30001 }] }, { ports: [{ port: 81, nodePort: 30001 }] }], /share NodePort/],
  ];
  for (const [specs, message] of cases) {
    const store = new MemoryObjectStore(), registry = new ResourceRegistry();
    try {
      const resource = registry.getByPlural("services")!;
      for (const [index, spec] of specs.entries()) await store.create(resource, service(`stored-${index}`, spec));
      const allocator = new ServiceAllocator(store, registry, { clusterIPRanges: ["10.96.0.0/24"], nodePortRange: "30000-30010" });
      await assert.rejects(allocator.initialize(), message);
    } finally { await store.close(); }
  }
});
