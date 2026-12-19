import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../src/api/resources.js";
import type { KubernetesObject } from "../src/api/types.js";
import { ServiceAllocator } from "../src/cluster/service-allocation.js";
import { MemoryObjectStore } from "../src/storage/memory-object-store.js";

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
