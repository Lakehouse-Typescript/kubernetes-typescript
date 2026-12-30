import assert from "node:assert/strict";
import { setTimeout as delay } from "node:timers/promises";
import test from "node:test";
import { ResourceRegistry } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { ClusterDnsEndpointController } from "../../src/cluster/cluster-dns-endpoint-controller.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

test("cluster DNS publishes ready node addresses by family and removes stale slices", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const nodes = registry.getByPlural("nodes")!, services = registry.getByPlural("services")!;
  const slices = registry.getByPlural("endpointslices", "discovery.k8s.io", "v1")!;
  const controller = new ClusterDnsEndpointController(store, registry, 5353);
  const internal = controller as unknown as { reconcile(signal: AbortSignal): Promise<void> };
  const signal = new AbortController().signal;
  const service = await store.create(services, { apiVersion: "v1", kind: "Service", metadata: {
    name: "kube-dns", namespace: "kube-system", uid: "dns-service",
  }, spec: { ipFamilies: ["IPv4", "IPv6"] } });
  const node = (index: number, ready = true, uid = true): KubernetesObject => ({
    apiVersion: "v1", kind: "Node", metadata: { name: `worker-${index}`, ...(uid ? { uid: `uid-${index}` } : {}) },
    status: { conditions: [{ type: "Ready", status: ready ? "True" : "False" }], addresses: [
      { type: "InternalIP", address: `10.0.0.${index + 1}` },
      ...(index === 0 ? [{ type: "InternalIP", address: "2001:db8::1%eth0" }] : []),
      { type: "ExternalIP", address: "192.0.2.1" },
    ] },
  });
  for (let index = 0; index < 101; index++) await store.create(nodes, node(index));
  await store.create(nodes, node(120, false));
  await store.create(nodes, node(121, true, false));
  const foreign = await store.create(slices, { apiVersion: "discovery.k8s.io/v1", kind: "EndpointSlice",
    metadata: { name: "foreign", namespace: "kube-system" }, addressType: "IPv4" });
  try {
    await internal.reconcile(signal);
    const list = async () => (await store.list(slices, "kube-system")).items;
    const current = await list();
    assert.equal(current.length, 4);
    const byName = (name: string) => current.find((slice) => slice.metadata.name === name)!;
    assert.equal((byName("kube-dns-ipv4").endpoints as unknown[]).length, 100);
    assert.equal((byName("kube-dns-ipv4-1").endpoints as unknown[]).length, 1);
    assert.deepEqual(byName("kube-dns-ipv6").endpoints, [{ addresses: ["2001:db8::1"],
      conditions: { ready: true, serving: true, terminating: false }, nodeName: "worker-0",
      targetRef: { apiVersion: "v1", kind: "Node", name: "worker-0", uid: "uid-0" } }]);
    assert.deepEqual(byName("kube-dns-ipv6").ports, [
      { name: "dns-udp", protocol: "UDP", port: 5353 }, { name: "dns-tcp", protocol: "TCP", port: 5353 },
    ]);
    await internal.reconcile(signal);
    assert.deepEqual((await list()).map((slice) => slice.metadata.resourceVersion), current.map((slice) => slice.metadata.resourceVersion));
    await store.update(services, { ...service, spec: { clusterIP: "10.96.0.10" } });
    await internal.reconcile(signal);
    assert.deepEqual((await list()).map((slice) => slice.metadata.name).sort(), ["foreign", "kube-dns-ipv4", "kube-dns-ipv4-1"]);
    assert.ok(await store.get(slices, "kube-system", foreign.metadata.name!));
  } finally { await store.close(); }
});

test("cluster DNS watches node readiness changes", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const nodes = registry.getByPlural("nodes")!, services = registry.getByPlural("services")!;
  const slices = registry.getByPlural("endpointslices", "discovery.k8s.io", "v1")!;
  const errors: unknown[] = [];
  for (const port of [0, 65536, 1.5]) assert.throws(() => new ClusterDnsEndpointController(store, registry, port));
  await store.create(services, { apiVersion: "v1", kind: "Service", metadata: { name: "kube-dns", namespace: "kube-system", uid: "dns" },
    spec: { ipFamilies: ["IPv4"] } });
  const node = await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "worker", uid: "worker" },
    status: { conditions: [{ type: "Ready", status: "False" }], addresses: [{ type: "InternalIP", address: "10.0.0.1" }] } });
  const stop = new AbortController();
  const running = new ClusterDnsEndpointController(store, registry, 53, (error) => errors.push(error)).run(stop.signal);
  const waitFor = async (count: number) => {
    const deadline = Date.now() + 5000;
    while (((await store.get(slices, "kube-system", "kube-dns-ipv4"))?.endpoints as unknown[] | undefined)?.length !== count) {
      if (Date.now() > deadline) assert.fail("DNS slices did not converge");
      await delay(10);
    }
  };
  try {
    await waitFor(0);
    await store.update(nodes, { ...node, status: { ...node.status, conditions: [{ type: "Ready", status: "True" }] } });
    await waitFor(1);
    assert.deepEqual(errors, []);
  } finally { stop.abort(); await running; await store.close(); }
});
