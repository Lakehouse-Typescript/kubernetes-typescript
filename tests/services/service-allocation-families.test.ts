import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { ServiceAllocator, type ServiceAllocationOptions } from "../../src/cluster/service-allocation.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

function service(name: string, spec: Record<string, unknown>): KubernetesObject {
  return { apiVersion: "v1", kind: "Service", metadata: { name, namespace: "test" }, spec };
}

async function fixture(options: ServiceAllocationOptions = {}) {
  const store = new MemoryObjectStore();
  const allocator = new ServiceAllocator(store, new ResourceRegistry(), options);
  await allocator.initialize();
  return { store, allocator };
}

test("dual-stack allocations preserve the primary family through updates", async () => {
  const { store, allocator } = await fixture({ clusterIPRanges: ["10.96.0.0/24", "fd00:96::/112"] });
  try {
    const original = await allocator.create(service("web", { ipFamilyPolicy: "PreferDualStack", ipFamilies: ["IPv6", "IPv4"],
      clusterIP: "fd00:96:0:0:0:0:0:10", clusterIPs: ["fd00:96:0:0:0:0:0:10", "10.96.0.10"], ports: [{ port: 80 }] }));
    assert.deepEqual(original.spec?.clusterIPs, ["fd00:96::10", "10.96.0.10"]);
    const single = await allocator.update({ ...original, spec: { ...original.spec, ipFamilyPolicy: "SingleStack" } }, original);
    assert.deepEqual(single.spec?.clusterIPs, ["fd00:96::10"]);
    assert.deepEqual(single.spec?.ipFamilies, ["IPv6"]);
    const expanded = await allocator.update({ ...single, spec: { ...single.spec, ipFamilyPolicy: "RequireDualStack" } }, single);
    assert.equal((expanded.spec?.clusterIPs as string[])[0], "fd00:96::10");
    assert.deepEqual(expanded.spec?.ipFamilies, ["IPv6", "IPv4"]);
    await assert.rejects(allocator.update({ ...expanded, spec: { ...expanded.spec, clusterIP: "fd00:96::11",
      clusterIPs: ["fd00:96::11", (expanded.spec?.clusterIPs as string[])[1]] } }, expanded), /immutable/);
    const reused = await allocator.create(service("reuse", { clusterIP: "10.96.0.10", ports: [{ port: 80 }] }));
    assert.equal(reused.spec?.clusterIP, "10.96.0.10");
  } finally { await store.close(); }
});

test("Service CIDRs and requested IPv6 addresses use canonical forms", async () => {
  const store = new MemoryObjectStore(), registry = new ResourceRegistry();
  try {
    for (const [range, expected] of [
      ["::/64", "::1"], ["fd00:0096:0:0:0:0:0:0/112", "fd00:96::1"],
      ["::ffff:192.0.2.0/120", "::ffff:c000:201"],
      ["2001:db8:1:2:3:4:5:10/124", "2001:db8:1:2:3:4:5:11"],
    ]) {
      assert.equal(new ServiceAllocator(store, registry, { clusterIPRanges: [range!] }).kubernetesServiceClusterIP(), expected);
    }
    const allocator = new ServiceAllocator(store, registry, { clusterIPRanges: ["2001:db8:0:1::/112"] });
    await allocator.initialize();
    const created = await allocator.create(service("canonical", { clusterIP: "2001:0db8:0000:0001:0000:0000:0000:000a", ports: [{ port: 80 }] }));
    assert.equal(created.spec?.clusterIP, "2001:db8:0:1::a");
    await assert.rejects(allocator.create(service("duplicate", { clusterIP: "2001:db8:0:1::a", ports: [{ port: 80 }] })), /already allocated/);
  } finally { await store.close(); }
});

test("headless Services honor selector-dependent family policies", async () => {
  const { store, allocator } = await fixture({ clusterIPRanges: ["10.96.0.0/24"] });
  try {
    const selectorless = await allocator.create(service("manual", { clusterIP: "None", ports: [{ port: 80 }] }));
    assert.equal(selectorless.spec?.ipFamilyPolicy, "RequireDualStack");
    assert.deepEqual(selectorless.spec?.ipFamilies, ["IPv4", "IPv6"]);
    await assert.rejects(allocator.create(service("selected", { clusterIP: "None", selector: { app: "web" },
      ipFamilyPolicy: "RequireDualStack", ports: [{ port: 80 }] })), /dual-stack/);
    const selected = await allocator.create(service("selected", { clusterIP: "None", selector: { app: "web" }, ports: [{ port: 80 }] }));
    assert.deepEqual(selected.spec?.ipFamilies, ["IPv4"]);
    await assert.rejects(allocator.create(service("wrong-family", { clusterIP: "None", selector: { app: "web" },
      ipFamilies: ["IPv6"], ports: [{ port: 80 }] })), /not configured/);
    await assert.rejects(allocator.create(service("mixed", { clusterIP: "None", clusterIPs: ["None", "10.96.0.20"],
      ports: [{ port: 80 }] })), /headless Services/);
  } finally { await store.close(); }
});

test("Service allocation validates requested addresses and family policies", async () => {
  const { store, allocator } = await fixture({ clusterIPRanges: ["10.96.0.0/24", "fd00:96::/112"] });
  try {
    const cases: Array<[Record<string, unknown>, RegExp]> = [
      [{ clusterIP: "10.96.0.10", clusterIPs: ["10.96.0.11"] }, /first entry/],
      [{ clusterIP: "not-an-address" }, /valid IPv4 or IPv6/],
      [{ clusterIP: "10.97.0.10" }, /inside a ready ServiceCIDR/],
      [{ ipFamilies: ["IPv4", "IPv4"] }, /must be unique/],
      [{ ipFamilies: ["IPv7"] }, /IPv4 or IPv6/],
      [{ ipFamilyPolicy: "SingleStack", ipFamilies: ["IPv4", "IPv6"] }, /multiple ClusterIPs/],
      [{ ipFamilyPolicy: "RequireDualStack", ipFamilies: ["IPv6", "IPv4"], clusterIP: "10.96.0.10" }, /must match ipFamilies/],
      [{ ipFamilyPolicy: "Other" }, /must be SingleStack/],
      [{ ipFamilyPolicy: "PreferDualStack", ipFamilies: ["IPv4", "IPv6"],
        clusterIPs: ["10.96.0.30", "fd00:96::30", "10.96.0.31"] }, /more addresses than ipFamilies/],
    ];
    for (const [spec, message] of cases) await assert.rejects(allocator.create(service("invalid", { ...spec, ports: [{ port: 80 }] })), message);
    const created = await allocator.create(service("valid", { clusterIP: "10.96.0.10", ports: [{ port: 80 }] }));
    assert.equal(created.spec?.clusterIP, "10.96.0.10");
    const singleStack = await fixture({ clusterIPRanges: ["10.97.0.0/24"] });
    try {
      await assert.rejects(singleStack.allocator.create(service("wrong-family", {
        ipFamilyPolicy: "SingleStack", ipFamilies: ["IPv6"], ports: [{ port: 80 }],
      })), /not configured/);
    } finally {
      await singleStack.store.close();
    }
  } finally { await store.close(); }
});

test("dual-stack updates preserve immutable addresses and headless family transitions", async () => {
  const { store, allocator } = await fixture({ clusterIPRanges: ["10.96.0.0/24", "fd00:96::/112"] });
  try {
    const dual = await allocator.create(service("dual", { ipFamilyPolicy: "RequireDualStack",
      ipFamilies: ["IPv4", "IPv6"], ports: [{ port: 80 }] }));
    const dualIPs = dual.spec?.clusterIPs as string[];
    await assert.rejects(allocator.update({ ...dual, spec: { ...dual.spec,
      clusterIPs: [dualIPs[0], "fd00:96::99"] } }, dual), /allocated ClusterIP values are immutable/);

    const headless = await allocator.create(service("headless", { clusterIP: "None",
      ipFamilyPolicy: "RequireDualStack", ipFamilies: ["IPv4", "IPv6"], ports: [{ port: 81 }] }));
    const single = await allocator.update({ ...headless, spec: { ...headless.spec, ipFamilyPolicy: "SingleStack" } }, headless);
    assert.deepEqual(single.spec?.ipFamilies, ["IPv4"]);

    const placeholder = await allocator.create(service("placeholder", { clusterIPs: [""], ipFamilyPolicy: "SingleStack",
      ipFamilies: ["IPv4"], ports: [{ port: 82 }] }));
    assert.match(String(placeholder.spec?.clusterIP), /^10\.96\.0\./);

    const preferred = await allocator.create(service("preferred", { ipFamilyPolicy: "PreferDualStack",
      ipFamilies: ["IPv4"], ports: [{ port: 83 }] }));
    assert.deepEqual(preferred.spec?.ipFamilies, ["IPv4", "IPv6"]);
    assert.equal((preferred.spec?.clusterIPs as string[]).length, 2);
  } finally { await store.close(); }
});

test("Service updates retain omitted allocations and reject unsafe family releases", async () => {
  const { store, allocator } = await fixture({ clusterIPRanges: ["10.96.0.0/24", "fd00:96::/112"] });
  try {
    const original = await allocator.create(service("retained", { ports: [{ port: 80 }] }));
    const omitted = await allocator.update({ ...original, spec: { ports: [{ port: 80 }] } }, original);
    assert.equal(omitted.spec?.clusterIP, original.spec?.clusterIP);
    assert.deepEqual(omitted.spec?.clusterIPs, original.spec?.clusterIPs);
    const primaryOnly = await allocator.update({ ...omitted, spec: {
      clusterIP: omitted.spec?.clusterIP,
      ports: [{ port: 80 }],
    } }, omitted);
    assert.equal(primaryOnly.spec?.clusterIP, omitted.spec?.clusterIP);
    assert.deepEqual(primaryOnly.spec?.clusterIPs, omitted.spec?.clusterIPs);

    await assert.rejects(allocator.update({ ...original, spec: { ...original.spec,
      clusterIP: "None", clusterIPs: ["None"] } }, original), /clusterIP is immutable/);

    const dual = await allocator.create(service("release-secondary", { ipFamilyPolicy: "RequireDualStack",
      ipFamilies: ["IPv4", "IPv6"], ports: [{ port: 81 }] }));
    const dualIPs = dual.spec?.clusterIPs as string[];
    await assert.rejects(allocator.update({ ...dual, spec: { ...dual.spec, clusterIP: dualIPs[0],
      clusterIPs: [dualIPs[0]], ipFamilyPolicy: "PreferDualStack", ipFamilies: ["IPv4"] } }, dual),
    /must be SingleStack to release the secondary ClusterIP/);

    const headless = await allocator.create(service("headless-release", { clusterIP: "None", ipFamilyPolicy: "RequireDualStack",
      ipFamilies: ["IPv4", "IPv6"], ports: [{ port: 82 }] }));
    await assert.rejects(allocator.update({ ...headless, spec: { ...headless.spec,
      ipFamilyPolicy: "PreferDualStack", ipFamilies: ["IPv4"] } }, headless),
    /must be SingleStack to release the secondary IP family/);
  } finally { await store.close(); }
});

test("NodePorts share protocols, honor load balancer settings and survive exhaustion", async () => {
  const { store, allocator } = await fixture({ nodePortRange: "30000-30002" });
  try {
    const shared = await allocator.create(service("shared", { type: "NodePort", ports: [
      { name: "tcp", port: 53, protocol: "TCP" }, { name: "udp", port: 53, protocol: "UDP" },
    ] }));
    const ports = shared.spec?.ports as Array<{ nodePort: number }>;
    assert.equal(ports[0]?.nodePort, ports[1]?.nodePort);
    const loadBalancer = await allocator.create(service("lb", { type: "LoadBalancer", externalTrafficPolicy: "Local",
      allocateLoadBalancerNodePorts: false, loadBalancerClass: "example.com/lb", ports: [{ port: 80 }] }));
    assert.equal((loadBalancer.spec?.ports as Array<{ nodePort?: number }>)[0]?.nodePort, undefined);
    assert.equal(typeof loadBalancer.spec?.healthCheckNodePort, "number");
    await assert.rejects(allocator.update({ ...loadBalancer, spec: { ...loadBalancer.spec, loadBalancerClass: "example.com/other" } }, loadBalancer), /immutable/);
    await assert.rejects(allocator.update({ ...loadBalancer, spec: { ...loadBalancer.spec, healthCheckNodePort: 30002 } }, loadBalancer), /immutable/);
    const last = await allocator.create(service("last", { type: "NodePort", ports: [{ port: 81 }] }));
    await assert.rejects(allocator.create(service("full", { type: "NodePort", ports: [{ port: 82 }] })), /failed to allocate a NodePort/);
    await allocator.delete(last);
    const reused = await allocator.create(service("reused", { type: "NodePort", ports: [{ port: 82 }] }));
    assert.equal((reused.spec?.ports as Array<{ nodePort: number }>)[0]?.nodePort,
      (last.spec?.ports as Array<{ nodePort: number }>)[0]?.nodePort);
    await assert.rejects(allocator.create(service("duplicate", { type: "NodePort", ports: [
      { name: "one", port: 80, nodePort: 30002 }, { name: "two", port: 81, nodePort: 30002 },
    ] })), /duplicated for protocol|already allocated/);
  } finally { await store.close(); }
});
