import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import test from "node:test";
import { ResourceRegistry } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { CloudController, externalCloudTaint } from "../../src/cloud/cloud-controller.js";
import { CloudProviderError, UnixCloudProvider, type CloudProvider, type CloudRoute, type InstanceMetadata } from "../../src/cloud/cloud-provider.js";
import { cloudNodeAddresses, providedNodeIPAnnotation } from "../../src/cloud/node-addresses.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

function node(name: string, ready: boolean, cidr: string): KubernetesObject {
  return { apiVersion: "v1", kind: "Node", metadata: { name, uid: randomUUID() },
    spec: { taints: [{ key: externalCloudTaint, value: "true", effect: "NoSchedule" }], podCIDR: cidr },
    status: { conditions: [{ type: "Ready", status: ready ? "True" : "False" }] } };
}

test("cloud addresses honor provided IPs and retain the kubelet hostname", () => {
  const current = node("worker", true, "10.1.0.0/24");
  current.status = { addresses: [{ type: "Hostname", address: "worker" }] };
  const addresses = [
    { type: "InternalIP", address: "192.0.2.1" }, { type: "InternalIP", address: "192.0.2.2" },
    { type: "InternalIP", address: "2001:db8::1" }, { type: "ExternalIP", address: "198.51.100.1" },
  ];
  assert.deepEqual(cloudNodeAddresses(current, addresses), [...addresses, { type: "Hostname", address: "worker" }]);
  current.metadata.annotations = { [providedNodeIPAnnotation]: "2001:0db8::1,::ffff:192.0.2.2" };
  assert.deepEqual(cloudNodeAddresses(current, addresses), [addresses[2], addresses[1], addresses[3],
    { type: "Hostname", address: "worker" }]);
  assert.deepEqual(cloudNodeAddresses(current, [...addresses, { type: "Hostname", address: "cloud-worker" }]),
    [addresses[2], addresses[1], addresses[3], { type: "Hostname", address: "cloud-worker" }]);
  assert.throws(() => cloudNodeAddresses(current, [{ type: "InternalIP", address: "" }]));
  for (const value of ["", "bad", "192.0.2.1,192.0.2.2", "::,192.0.2.1", "192.0.2.1, 2001:db8::1", "192.0.2.9"]) {
    current.metadata.annotations[providedNodeIPAnnotation] = value;
    assert.throws(() => cloudNodeAddresses(current, addresses));
  }
  assert.equal(cloudNodeAddresses(node("empty", true, "10.1.0.0/24"), undefined), undefined);
});

test("cloud initialization retries when the provider cannot match the requested node IP", async () => {
  const store = new MemoryObjectStore(), registry = new ResourceRegistry(), nodes = registry.getByPlural("nodes")!;
  const current = node("worker", true, "10.1.0.0/24");
  current.metadata.annotations = { [providedNodeIPAnnotation]: "192.0.2.2" };
  current.status = { ...current.status, addresses: [{ type: "Hostname", address: "worker" }] };
  await store.create(nodes, current);
  let matching = false;
  const errors: unknown[] = [];
  const provider: CloudProvider = { name: "example", instances: {
    metadata: async () => ({ providerID: "example://worker", nodeAddresses: [
      { type: "InternalIP", address: matching ? "192.0.2.2" : "192.0.2.1" },
    ] }), exists: async () => true, shutdown: async () => false,
  } };
  const controller = new CloudController(store, registry, provider, { clusterName: "cluster", onError: (error) => errors.push(error),
    finalize: async () => {}, deleteNode: async () => {} });
  const signal = new AbortController().signal;
  await controller.reconcile(signal);
  const pending = (await store.get(nodes, undefined, "worker"))!;
  assert.equal(pending.spec?.providerID, undefined);
  assert.ok((pending.spec?.taints as Array<{ key: string }>).some((entry) => entry.key === externalCloudTaint));
  assert.equal(errors.length, 1);
  matching = true;
  await controller.reconcile(signal);
  const initialized = (await store.get(nodes, undefined, "worker"))!;
  assert.equal(initialized.spec?.providerID, "example://worker");
  assert.equal(initialized.spec?.taints, undefined);
  assert.deepEqual(initialized.status?.addresses, [{ type: "InternalIP", address: "192.0.2.2" },
    { type: "Hostname", address: "worker" }]);
});

test("cloud routes track node addresses when enabled and recover from creation failures", async () => {
  const store = new MemoryObjectStore(), registry = new ResourceRegistry(), nodes = registry.getByPlural("nodes")!;
  for (const [name, cidr, address] of [["n1", "10.1.0.0/24", "192.0.2.1"], ["n2", "10.1.1.0/24", "192.0.2.2"]]) {
    const object = node(name!, true, cidr!);
    object.status = { ...object.status, addresses: [{ type: "InternalIP", address }] };
    await store.create(nodes, object);
  }
  const routes: CloudRoute[] = [];
  const operations: string[] = [], errors: unknown[] = [];
  let failCreate = false;
  const provider: CloudProvider = { name: "example", routes: {
    list: async () => [...routes],
    create: async (_, route) => {
      operations.push("create " + route.targetNode);
      if (failCreate && route.targetNode === "n1") throw new Error("route creation failed");
      routes.push({ ...route, enableNodeAddresses: route.targetNode === "n1" });
    },
    delete: async (_, route) => { operations.push("delete " + route.targetNode); routes.splice(routes.indexOf(route), 1); },
  } };
  const controller = new CloudController(store, registry, provider, { clusterName: "cluster", clusterCidrs: ["10.1.0.0/16"],
    onError: (error) => errors.push(error), finalize: async () => {}, deleteNode: async () => {} });
  const signal = new AbortController().signal;
  await controller.reconcile(signal);
  assert.deepEqual(operations, ["create n1", "create n2"]);
  assert.deepEqual(routes[0]?.targetNodeAddresses, [{ type: "InternalIP", address: "192.0.2.1" }]);
  for (const name of ["n1", "n2"]) {
    const current = (await store.get(nodes, undefined, name))!;
    await store.update(nodes, { ...current, status: { ...current.status, addresses: [
      { type: "InternalIP", address: name === "n1" ? "192.0.2.3" : "192.0.2.4" },
    ] } }, current.metadata.resourceVersion);
  }
  operations.length = 0;
  failCreate = true;
  await controller.reconcile(signal, false);
  assert.deepEqual(operations, ["delete n1", "create n1"]);
  assert.equal(errors.length, 1);
  const condition = async (name: string) => (await store.get(nodes, undefined, name))?.status?.conditions as Array<Record<string, unknown>>;
  assert.ok((await condition("n1")).some((entry) => entry.type === "NetworkUnavailable" && entry.status === "True" && entry.reason === "NoRouteCreated"));
  assert.ok((await condition("n2")).some((entry) => entry.type === "NetworkUnavailable" && entry.status === "False"));
  failCreate = false;
  await controller.reconcile(signal, false);
  assert.deepEqual(routes.find((route) => route.targetNode === "n1")?.targetNodeAddresses,
    [{ type: "InternalIP", address: "192.0.2.3" }]);
  assert.ok((await condition("n1")).some((entry) => entry.type === "NetworkUnavailable" && entry.status === "False" && entry.reason === "RouteCreated"));
});

test("cloud load balancers update existing backends and ensure missing balancers", async () => {
  const store = new MemoryObjectStore(), registry = new ResourceRegistry();
  const nodes = registry.getByPlural("nodes")!, services = registry.getByPlural("services")!;
  await store.create(nodes, node("n1", true, "10.1.0.0/24"));
  const excluded = node("excluded", true, "10.1.9.0/24");
  excluded.metadata.labels = { "node.kubernetes.io/exclude-from-external-load-balancers": "true" };
  await store.create(nodes, excluded);
  await store.create(services, { apiVersion: "v1", kind: "Service", metadata: { name: "web", namespace: "default", uid: randomUUID() },
    spec: { type: "LoadBalancer" } });
  await store.create(services, { apiVersion: "v1", kind: "Service", metadata: { name: "internal", namespace: "default", uid: randomUUID() },
    spec: { type: "ClusterIP" } });
  const operations: string[] = [], errors: unknown[] = [];
  let exists = false, failUpdate = false, failEnsure = false;
  const provider: CloudProvider = { name: "example", loadBalancer: {
    get: async () => exists,
    ensure: async (_, service, targets) => {
      assert.equal(service.metadata.name, "web");
      operations.push("ensure " + targets.length);
      if (failEnsure) throw new Error("ensure failed");
      exists = true;
      return { ingress: [{ ip: "192.0.2.10" }] };
    },
    update: async (_, service, targets) => {
      assert.equal(service.metadata.name, "web");
      operations.push("update " + targets.length);
      if (failUpdate) throw new Error("update failed");
    },
    delete: async () => {},
  } };
  const controller = new CloudController(store, registry, provider, { clusterName: "cluster", onError: (error) => errors.push(error),
    finalize: async () => {}, deleteNode: async () => {} });
  const signal = new AbortController().signal;
  await controller.reconcile(signal);
  await store.create(nodes, node("n2", true, "10.1.1.0/24"));
  await controller.reconcile(signal, false);
  assert.deepEqual(operations, ["ensure 1", "update 2"]);
  await store.create(nodes, node("n3", true, "10.1.2.0/24"));
  failUpdate = true;
  await controller.reconcile(signal, false);
  assert.equal(errors.length, 1);
  failUpdate = false;
  await controller.reconcile(signal, false);
  exists = false;
  await store.create(nodes, node("n4", true, "10.1.3.0/24"));
  failEnsure = true;
  await controller.reconcile(signal, false);
  assert.equal(errors.length, 2);
  failEnsure = false;
  await controller.reconcile(signal, false);
  assert.deepEqual(operations, ["ensure 1", "update 2", "update 3", "update 3", "ensure 4", "ensure 4"]);
  assert.deepEqual((await store.get(services, "default", "web"))?.status?.loadBalancer, { ingress: [{ ip: "192.0.2.10" }] });
});

test("cloud reconciliation initializes nodes, protects load balancers and manages scoped routes", async () => {
  const store = new MemoryObjectStore(), registry = new ResourceRegistry();
  const nodes = registry.getByPlural("nodes")!, services = registry.getByPlural("services")!;
  await store.create(nodes, node("n1", true, "10.1.0.0/24"));
  await store.create(nodes, node("n2", false, "10.1.1.0/24"));
  const service = await store.create(services, { apiVersion: "v1", kind: "Service",
    metadata: { name: "web", namespace: "default", uid: randomUUID() }, spec: { type: "LoadBalancer" } });
  const routes: CloudRoute[] = [
    { name: "old", targetNode: "old", destinationCIDR: "10.1.2.0/24" },
    { name: "foreign", targetNode: "foreign", destinationCIDR: "192.0.2.0/24" },
  ];
  const calls: string[] = [];
  let failDelete = false, instanceExists = true;
  const provider: CloudProvider = { name: "example", instances: {
    metadata: async (object) => ({ providerID: "example://" + object.metadata.name, zone: "zone-a", region: "region-a",
      nodeAddresses: [{ type: "InternalIP", address: object.metadata.name === "n1" ? "192.0.2.1" : "192.0.2.2" }] }),
    exists: async () => instanceExists, shutdown: async () => true,
  }, loadBalancer: {
    get: async () => true,
    ensure: async (_, object, targets) => {
      assert.ok(object.metadata.finalizers?.includes("service.kubernetes.io/load-balancer-cleanup"));
      assert.deepEqual(targets.map((target) => target.metadata.name), ["n1", "n2"]);
      calls.push("ensure"); return { ingress: [{ ip: "192.0.2.10" }] };
    },
    delete: async () => { if (failDelete) throw new Error("provider unavailable"); calls.push("delete"); },
  }, routes: {
    list: async () => [...routes],
    create: async (_, route) => { routes.push(route); },
    delete: async (_, route) => { routes.splice(routes.indexOf(route), 1); },
  } };
  const errors: unknown[] = [];
  const controller = new CloudController(store, registry, provider, { clusterName: "cluster", clusterCidrs: ["10.1.0.0/16"],
    onError: (error) => errors.push(error),
    finalize: async (resource, object) => { await store.delete(resource, object.metadata.namespace, object.metadata.name!, object.metadata.resourceVersion); },
    deleteNode: async (resource, object) => { await store.delete(resource, undefined, object.metadata.name!, object.metadata.resourceVersion); },
  });
  const signal = new AbortController().signal;
  await controller.reconcile(signal);
  assert.deepEqual(errors, []);
  const n1 = (await store.get(nodes, undefined, "n1"))!, n2 = (await store.get(nodes, undefined, "n2"))!;
  assert.equal(n1.spec?.providerID, "example://n1");
  assert.equal(n1.metadata.labels?.["topology.kubernetes.io/zone"], "zone-a");
  assert.equal(n1.spec?.taints, undefined);
  assert.ok((n2.spec?.taints as Array<{ key: string }>).some((entry) => entry.key.endsWith("/shutdown")));
  assert.deepEqual(routes.map((route) => route.destinationCIDR).sort(), ["10.1.0.0/24", "10.1.1.0/24", "192.0.2.0/24"]);
  const current = (await store.get(services, "default", "web"))!;
  assert.deepEqual(current.status?.loadBalancer, { ingress: [{ ip: "192.0.2.10" }] });
  await store.update(services, { ...current, metadata: { ...current.metadata, deletionTimestamp: new Date().toISOString() } },
    current.metadata.resourceVersion);
  failDelete = true;
  await controller.reconcile(signal);
  assert.ok((await store.get(services, "default", "web"))?.metadata.finalizers?.includes("service.kubernetes.io/load-balancer-cleanup"));
  failDelete = false;
  instanceExists = false;
  await controller.reconcile(signal);
  assert.equal(await store.get(services, "default", service.metadata.name!), undefined);
  assert.equal(await store.get(nodes, undefined, "n2"), undefined);
  assert.deepEqual(calls, ["ensure", "delete"]);
  assert.equal(errors.length, 1);
});

test("cloud controller run watches resources and performs periodic forced reconciliation", { timeout: 5_000 }, async () => {
  const store = new MemoryObjectStore(), registry = new ResourceRegistry();
  const nodes = registry.getByPlural("nodes")!, services = registry.getByPlural("services")!;
  await store.create(nodes, {
    apiVersion: "v1", kind: "Node", metadata: { name: "worker", uid: "worker" },
    spec: { providerID: "example://worker" },
    status: { conditions: [{ type: "Ready", status: "True" }] },
  });
  let metadataCalls = 0, ensureCalls = 0;
  const errors: unknown[] = [];
  const provider: CloudProvider = {
    name: "example",
    instances: {
      metadata: async (object) => {
        metadataCalls += 1;
        return { providerID: String(object.spec?.providerID) };
      },
      exists: async () => true,
      shutdown: async () => false,
    },
    loadBalancer: {
      get: async () => false,
      ensure: async () => { ensureCalls += 1; return { ingress: [{ ip: "192.0.2.20" }] }; },
      delete: async () => {},
    },
  };
  const controller = new CloudController(store, registry, provider, {
    clusterName: "cluster", resyncMs: 10, onError: (error) => errors.push(error),
    finalize: async () => {}, deleteNode: async () => {},
  });
  const abort = new AbortController();
  const running = controller.run(abort.signal);
  try {
    const deadline = Date.now() + 2_000;
    while (metadataCalls === 0 && Date.now() < deadline) await delay(10);
    await store.create(services, { apiVersion: "v1", kind: "Service",
      metadata: { name: "web", namespace: "default" }, spec: { type: "LoadBalancer" } });
    while (ensureCalls === 0 && Date.now() < deadline) {
      await delay(10);
    }
    assert.ok(ensureCalls > 0);
    await delay(30);
    assert.ok(metadataCalls >= 2);
    abort.abort();
    await running;
    assert.deepEqual(errors, []);
  } finally {
    abort.abort();
    await running;
  }
});

test("cloud controller run rejects a registry without its required resources", async () => {
  const registry = new ResourceRegistry();
  const missingServices = {
    getByPlural(plural: string, group?: string, version?: string) {
      return plural === "services" ? undefined : registry.getByPlural(plural, group, version);
    },
  } as unknown as ResourceRegistry;
  const controller = new CloudController(new MemoryObjectStore(), missingServices, { name: "example" }, {
    clusterName: "cluster", finalize: async () => {}, deleteNode: async () => {},
  });
  await assert.rejects(controller.run(new AbortController().signal), /requires Nodes and Services/);
});

test("cloud controller validates configuration and applies only valid instance metadata", async () => {
  const store = new MemoryObjectStore(), registry = new ResourceRegistry(), nodes = registry.getByPlural("nodes")!;
  const current = node("worker", true, "10.1.0.0/24");
  await store.create(nodes, current);
  const errors: unknown[] = [];
  let metadata: InstanceMetadata = { providerID: "" };
  const controller = new CloudController(store, registry, { name: "example", instances: {
    metadata: async () => metadata,
    exists: async () => true,
    shutdown: async () => false,
  } }, { clusterName: "cluster", onError: (error) => errors.push(error), finalize: async () => {}, deleteNode: async () => {} });

  await controller.reconcile(new AbortController().signal);
  assert.match(String(errors[0]), /providerID is required/);
  metadata = {
    providerID: "example://worker", instanceType: "large", zone: "zone-a", region: "region-a",
    additionalLabels: { "example.com/managed": "yes", "example.com/ignored": 7 } as unknown as Record<string, string>,
  };
  await controller.reconcile(new AbortController().signal);
  const initialized = (await store.get(nodes, undefined, "worker"))!;
  assert.equal(initialized.spec?.providerID, "example://worker");
  assert.equal(initialized.metadata.labels?.["example.com/managed"], "yes");
  assert.equal(initialized.metadata.labels?.["example.com/ignored"], undefined);
  assert.equal(initialized.metadata.labels?.["node.kubernetes.io/instance-type"], "large");
  assert.equal(initialized.metadata.labels?.["beta.kubernetes.io/instance-type"], "large");
  assert.equal(initialized.metadata.labels?.["topology.kubernetes.io/zone"], "zone-a");
  assert.equal(initialized.metadata.labels?.["failure-domain.beta.kubernetes.io/region"], "region-a");
  assert.equal(initialized.spec?.taints, undefined);
  assert.deepEqual(initialized.status?.addresses, current.status?.addresses);

  metadata = { providerID: "example://replacement" };
  await controller.reconcile(new AbortController().signal);
  assert.equal((await store.get(nodes, undefined, "worker"))?.spec?.providerID, "example://worker");
  assert.match(String(errors[1]), /cannot change after initialization/);

  for (const options of [
    { clusterName: "  ", resyncMs: 1 },
    { clusterName: "cluster", resyncMs: 0 },
    { clusterName: "cluster", resyncMs: 1.5 },
    { clusterName: "cluster", clusterCidrs: ["not-a-cidr"] },
  ]) {
    assert.throws(() => new CloudController(store, registry, { name: "example" }, {
      ...options, finalize: async () => {}, deleteNode: async () => {},
    }), /requires a cluster name, valid CIDRs and a positive resync interval/);
  }
});

test("cloud route reconciliation retries failed deletes and handles mixed node CIDR forms", async () => {
  const store = new MemoryObjectStore(), registry = new ResourceRegistry(), nodes = registry.getByPlural("nodes")!;
  const multi = node("multi", true, "10.2.0.0/24");
  multi.spec = { ...multi.spec, podCIDRs: ["10.2.0.0/24", "10.2.1.0/24", 42] };
  const fallback = node("fallback", true, "10.2.3.0/24");
  fallback.spec = { ...fallback.spec, podCIDRs: [42], podCIDR: "10.2.3.0/24" };
  fallback.status = { ...fallback.status, addresses: [{ type: "InternalIP", address: "192.0.2.4" }, { type: 8, address: "bad" }] };
  const outside = node("outside", true, "192.0.2.0/24");
  const deleting = node("deleting", true, "10.2.4.0/24");
  deleting.metadata.deletionTimestamp = new Date().toISOString();
  const noSpec: KubernetesObject = { apiVersion: "v1", kind: "Node", metadata: { name: "no-spec", uid: "no-spec" } };
  const noAddress = node("no-address", true, "10.2.6.0/24");
  delete noAddress.status?.addresses;
  await Promise.all([multi, fallback, outside, deleting, noSpec, noAddress].map((object) => store.create(nodes, object)));

  const routes: CloudRoute[] = [
    { name: "malformed", targetNode: "unknown", destinationCIDR: undefined as unknown as string },
    { name: "foreign", targetNode: "foreign", destinationCIDR: "192.0.2.0/24" },
    { name: "blackhole", targetNode: "multi", destinationCIDR: "10.2.0.0/24", blackhole: true },
    { name: "stale", targetNode: "gone", destinationCIDR: "10.2.5.0/24" },
    { name: "old-address", targetNode: "fallback", destinationCIDR: "10.2.3.0/24", enableNodeAddresses: true,
      targetNodeAddresses: [{ type: "InternalIP", address: "192.0.2.5" }] },
    { name: "no-address", targetNode: "no-address", destinationCIDR: "10.2.6.0/24", enableNodeAddresses: true },
  ];
  const operations: string[] = [], errors: unknown[] = [];
  let failBlackholeDelete = true;
  const provider: CloudProvider = { name: "example", routes: {
    list: async () => [...routes],
    create: async (_, route) => { operations.push("create " + route.targetNode + " " + route.destinationCIDR); routes.push(route); },
    delete: async (_, route) => {
      operations.push("delete " + route.targetNode + " " + route.destinationCIDR);
      if (route.blackhole === true && failBlackholeDelete) throw new Error("route delete failed");
      routes.splice(routes.indexOf(route), 1);
    },
  } };
  const controller = new CloudController(store, registry, provider, {
    clusterName: "cluster", clusterCidrs: ["10.2.0.0/16"], onError: (error) => errors.push(error),
    finalize: async () => {}, deleteNode: async () => {},
  });
  const signal = new AbortController().signal;

  await controller.reconcile(signal);
  assert.equal(errors.length, 1);
  assert.ok(errors[0] instanceof AggregateError);
  assert.deepEqual(operations, [
    "delete multi 10.2.0.0/24", "delete gone 10.2.5.0/24", "delete fallback 10.2.3.0/24",
    "create fallback 10.2.3.0/24", "create multi 10.2.1.0/24",
  ]);
  assert.ok(((await store.get(nodes, undefined, "multi"))?.status?.conditions as Array<Record<string, unknown>>)
    .some((condition) => condition.type === "NetworkUnavailable" && condition.reason === "NoRouteCreated"));
  assert.ok(((await store.get(nodes, undefined, "fallback"))?.status?.conditions as Array<Record<string, unknown>>)
    .some((condition) => condition.type === "NetworkUnavailable" && condition.reason === "RouteCreated"));
  assert.deepEqual((await store.get(nodes, undefined, "outside"))?.status?.conditions, outside.status?.conditions);
  assert.deepEqual((await store.get(nodes, undefined, "deleting"))?.status?.conditions, deleting.status?.conditions);

  failBlackholeDelete = false;
  await controller.reconcile(signal);
  assert.equal(errors.length, 1);
  assert.deepEqual(operations.slice(-2), ["delete multi 10.2.0.0/24", "create multi 10.2.0.0/24"]);
  assert.ok(((await store.get(nodes, undefined, "multi"))?.status?.conditions as Array<Record<string, unknown>>)
    .some((condition) => condition.type === "NetworkUnavailable" && condition.reason === "RouteCreated"));
});

test("cloud load balancer treats an update handled by another controller as complete", async () => {
  const store = new MemoryObjectStore(), registry = new ResourceRegistry();
  const nodes = registry.getByPlural("nodes")!, services = registry.getByPlural("services")!;
  await store.create(nodes, node("n1", true, "10.3.0.0/24"));
  await store.create(services, { apiVersion: "v1", kind: "Service", metadata: { name: "web", namespace: "default" },
    spec: { type: "LoadBalancer", loadBalancerClass: "example" } });
  let updateCalls = 0;
  const provider: CloudProvider = { name: "example", loadBalancer: {
    get: async () => true,
    ensure: async () => ({ ingress: [{ ip: "192.0.2.10" }] }),
    update: async () => { updateCalls += 1; throw new CloudProviderError("ImplementedElsewhere", "delegated"); },
    delete: async () => {},
  } };
  const errors: unknown[] = [];
  const controller = new CloudController(store, registry, provider, { clusterName: "cluster", loadBalancerClass: "example",
    onError: (error) => errors.push(error), finalize: async () => {}, deleteNode: async () => {} });
  const signal = new AbortController().signal;
  await controller.reconcile(signal);
  await store.create(nodes, node("n2", true, "10.3.1.0/24"));
  await controller.reconcile(signal, false);
  assert.equal(updateCalls, 1);
  assert.deepEqual(errors, []);
});

test("cloud controller clears shutdown taints and tolerates delegated load balancer creation", async () => {
  const store = new MemoryObjectStore(), registry = new ResourceRegistry();
  const nodes = registry.getByPlural("nodes")!, services = registry.getByPlural("services")!;
  const worker = node("worker", true, "10.4.0.0/24");
  worker.spec = { providerID: "example://worker", taints: [{ key: "node.cloudprovider.kubernetes.io/shutdown", effect: "NoSchedule" }] };
  await store.create(nodes, worker);
  await store.create(services, { apiVersion: "v1", kind: "Service", metadata: { name: "web", namespace: "default" },
    spec: { type: "LoadBalancer" } });
  const provider: CloudProvider = { name: "example", instances: {
    metadata: async () => ({ providerID: "example://worker" }),
    exists: async () => true,
    shutdown: async () => false,
  }, loadBalancer: {
    get: async () => false,
    ensure: async () => { throw new CloudProviderError("ImplementedElsewhere", "handled by another controller"); },
    delete: async () => {},
  } };
  const errors: unknown[] = [];
  const controller = new CloudController(store, registry, provider, { clusterName: "cluster", onError: (error) => errors.push(error),
    finalize: async () => {}, deleteNode: async () => {} });
  await controller.reconcile(new AbortController().signal);
  const updatedNode = (await store.get(nodes, undefined, "worker"))!;
  assert.equal(updatedNode.spec?.taints, undefined);
  const updatedService = (await store.get(services, "default", "web"))!;
  assert.ok(updatedService.metadata.finalizers?.includes("service.kubernetes.io/load-balancer-cleanup"));
  assert.equal(updatedService.status?.loadBalancer, undefined);
  assert.deepEqual(errors, []);
});

test("cloud controller finalizes load balancers after delegated deletion", async () => {
  const store = new MemoryObjectStore(), registry = new ResourceRegistry(), services = registry.getByPlural("services")!;
  await store.create(services, { apiVersion: "v1", kind: "Service", metadata: { name: "web", namespace: "default",
    finalizers: ["service.kubernetes.io/load-balancer-cleanup"], deletionTimestamp: new Date().toISOString() },
    spec: { type: "LoadBalancer" }, status: { loadBalancer: { ingress: [{ ip: "192.0.2.10" }] } } });
  let finalized: KubernetesObject | undefined;
  const errors: unknown[] = [];
  const provider: CloudProvider = { name: "example", loadBalancer: {
    get: async () => true,
    ensure: async () => ({}),
    delete: async () => { throw new CloudProviderError("ImplementedElsewhere", "handled by another controller"); },
  } };
  const controller = new CloudController(store, registry, provider, { clusterName: "cluster", onError: (error) => errors.push(error),
    finalize: async (_resource, object) => { finalized = object; }, deleteNode: async () => {} });
  await controller.reconcile(new AbortController().signal);
  assert.deepEqual((await store.get(services, "default", "web"))?.status?.loadBalancer, {});
  assert.equal(finalized?.metadata.finalizers?.includes("service.kubernetes.io/load-balancer-cleanup"), false);
  assert.deepEqual(errors, []);
});

test("cloud route reconciliation reports condition update failures", async () => {
  const registry = new ResourceRegistry();
  const worker = node("worker", true, "10.5.0.0/24");
  const store = {
    async list(resource: { plural: string }) {
      return { items: resource.plural === "nodes" ? [worker] : [], metadata: { resourceVersion: "1" } };
    },
    async update() { throw new Error("status update failed"); },
  } as unknown as MemoryObjectStore;
  const routes: CloudRoute[] = [];
  const provider: CloudProvider = { name: "example", routes: {
    list: async () => [...routes],
    create: async (_, route) => { routes.push(route); },
    delete: async (_, route) => { routes.splice(routes.indexOf(route), 1); },
  } };
  const errors: unknown[] = [];
  const controller = new CloudController(store, registry, provider, { clusterName: "cluster", clusterCidrs: ["10.5.0.0/16"],
    onError: (error) => errors.push(error), finalize: async () => {}, deleteNode: async () => {} });
  await controller.reconcile(new AbortController().signal);
  assert.equal(routes.length, 1);
  assert.equal(errors.length, 1);
  assert.ok(errors[0] instanceof AggregateError);
  assert.match(String((errors[0] as AggregateError).errors[0]), /status update failed/);
});

test("cloud provider adapter validates responses and propagates provider errors", async () => {
  const directory = await mkdtemp(join(tmpdir(), "cloud-provider-")), socket = join(directory, "provider.sock");
  const requests: string[] = [];
  let loadBalancer = false;
  const server = createServer((request, response) => {
    requests.push(request.url ?? "");
    request.resume();
    response.setHeader("content-type", "application/json");
    if (request.url === "/v1/describe") response.end(JSON.stringify({ result: { name: "example",
      capabilities: { instances: true, loadBalancer, loadBalancerUpdate: loadBalancer } } }));
    else if (request.url === "/v1/instances/metadata") response.end(JSON.stringify({ result: { providerID: "example://n1" } }));
    else if (request.url === "/v1/loadBalancer/update") response.end(JSON.stringify({ result: null }));
    else response.end(JSON.stringify({ error: { code: "Unavailable", message: "try later" } }));
  });
  await new Promise<void>((resolve) => server.listen(socket, resolve));
  try {
    const signal = new AbortController().signal;
    const provider = await new UnixCloudProvider(socket).connect(signal);
    assert.equal(provider.name, "example");
    assert.equal(provider.loadBalancer, undefined);
    assert.equal((await provider.instances!.metadata(node("n1", false, "10.1.0.0/24"), signal)).providerID, "example://n1");
    await assert.rejects(provider.instances!.exists(node("n1", false, "10.1.0.0/24"), signal),
      (error: unknown) => error instanceof CloudProviderError && error.code === "Unavailable");
    assert.deepEqual(requests, ["/v1/describe", "/v1/instances/metadata", "/v1/instances/exists"]);
    loadBalancer = true;
    const updated = await new UnixCloudProvider(socket).connect(signal);
    await updated.loadBalancer!.update!("cluster", { apiVersion: "v1", kind: "Service", metadata: { name: "web" } }, [], signal);
    assert.deepEqual(requests.slice(-2), ["/v1/describe", "/v1/loadBalancer/update"]);
  } finally {
    await new Promise<void>((resolve) => server.close(() => resolve()));
    await rm(directory, { recursive: true, force: true });
  }
});

test("cloud provider adapter validates optional capabilities and malformed responses", async () => {
  assert.throws(() => new UnixCloudProvider("relative.sock"), /absolute Unix socket path/);
  assert.throws(() => new UnixCloudProvider("/tmp/provider.sock", 0), /positive timeout/);
  assert.throws(() => new UnixCloudProvider("/tmp/provider.sock", 1.5), /positive timeout/);

  const directory = await mkdtemp(join(tmpdir(), "cloud-provider-boundaries-")), socket = join(directory, "provider.sock");
  let description: unknown = { name: "example", capabilities: { instances: true, loadBalancer: true, routes: true } };
  let mode = "normal";
  const server = createServer((incoming, response) => {
    incoming.resume();
    if (incoming.url === "/v1/describe") {
      response.end(JSON.stringify({ result: description }));
      return;
    }
    if (mode === "oversized") {
      response.end("x".repeat(8 * 1024 * 1024 + 1));
      return;
    }
    if (mode === "invalid-json") {
      response.end("{");
      return;
    }
    if (mode === "missing-result") {
      response.end(JSON.stringify({ other: true }));
      return;
    }
    if (mode === "non-200") {
      response.statusCode = 201;
      response.end(JSON.stringify({ result: true }));
      return;
    }
    if (mode === "default-error") {
      response.end(JSON.stringify({ error: { code: 12, message: 42 } }));
      return;
    }
    const result = incoming.url === "/v1/instances/metadata"
      ? mode === "invalid-provider-id" ? {} : { providerID: "example://worker" }
      : incoming.url === "/v1/instances/exists" ? mode === "invalid-boolean" ? "true" : true
        : incoming.url === "/v1/instances/shutdown" ? false
          : incoming.url === "/v1/loadBalancer/get" ? true
            : incoming.url === "/v1/loadBalancer/ensure" ? mode === "invalid-object" ? null : { ingress: [] }
              : incoming.url === "/v1/routes/list" ? mode === "invalid-route-list" ? {} : [] : null;
    response.end(JSON.stringify({ result }));
  });
  await new Promise<void>((resolve) => server.listen(socket, resolve));
  try {
    const signal = new AbortController().signal;
    const provider = await new UnixCloudProvider(socket).connect(signal);
    assert.equal((await provider.instances!.exists(node("worker", true, "10.1.0.0/24"), signal)), true);
    assert.equal((await provider.instances!.shutdown(node("worker", true, "10.1.0.0/24"), signal)), false);
    await provider.loadBalancer!.get("cluster", node("worker", true, "10.1.0.0/24"), signal);
    await provider.loadBalancer!.ensure("cluster", node("worker", true, "10.1.0.0/24"), [], signal);
    await provider.loadBalancer!.delete("cluster", node("worker", true, "10.1.0.0/24"), signal);
    assert.deepEqual(await provider.routes!.list("cluster", signal), []);
    await provider.routes!.create("cluster", { name: "r", targetNode: "worker", destinationCIDR: "10.1.0.0/24" }, signal);
    await provider.routes!.delete("cluster", { name: "r", targetNode: "worker", destinationCIDR: "10.1.0.0/24" }, signal);

    description = { name: "example" };
    const noCapabilities = await new UnixCloudProvider(socket).connect(signal);
    assert.equal(noCapabilities.instances, undefined);
    assert.equal(noCapabilities.loadBalancer, undefined);
    assert.equal(noCapabilities.routes, undefined);
    description = { name: "example", capabilities: { loadBalancer: true } };
    const withoutUpdate = await new UnixCloudProvider(socket).connect(signal);
    assert.equal(withoutUpdate.loadBalancer?.update, undefined);

    description = { name: "" };
    await assert.rejects(new UnixCloudProvider(socket).connect(signal), /invalid name/);
    description = { name: "example", capabilities: { instances: true, loadBalancer: true, routes: true } };
    mode = "invalid-provider-id";
    const invalidMetadata = await new UnixCloudProvider(socket).connect(signal);
    await assert.rejects(invalidMetadata.instances!.metadata(node("worker", true, "10.1.0.0/24"), signal), /invalid providerID/);
    mode = "invalid-boolean";
    await assert.rejects(invalidMetadata.instances!.exists(node("worker", true, "10.1.0.0/24"), signal), /invalid boolean/);
    mode = "invalid-object";
    await assert.rejects(invalidMetadata.loadBalancer!.ensure("cluster", node("worker", true, "10.1.0.0/24"), [], signal), /invalid object/);
    mode = "invalid-route-list";
    await assert.rejects(invalidMetadata.routes!.list("cluster", signal), /invalid route list/);
    mode = "default-error";
    await assert.rejects(invalidMetadata.instances!.exists(node("worker", true, "10.1.0.0/24"), signal),
      (error: unknown) => error instanceof CloudProviderError && error.code === "Unknown" && error.message === "cloud provider request failed");
    mode = "non-200";
    await assert.rejects(invalidMetadata.instances!.exists(node("worker", true, "10.1.0.0/24"), signal), /invalid response/);
    mode = "missing-result";
    await assert.rejects(invalidMetadata.instances!.exists(node("worker", true, "10.1.0.0/24"), signal), /invalid response/);
    mode = "invalid-json";
    await assert.rejects(invalidMetadata.instances!.exists(node("worker", true, "10.1.0.0/24"), signal));
    mode = "oversized";
    await assert.rejects(invalidMetadata.instances!.exists(node("worker", true, "10.1.0.0/24"), signal), /size limit/);
  } finally {
    await new Promise<void>((resolve) => server.close(() => resolve()));
    await rm(directory, { recursive: true, force: true });
  }
});

test("foreign load balancers keep their provider, status and finalizer", async () => {
  const store = new MemoryObjectStore(), registry = new ResourceRegistry();
  const services = registry.getByPlural("services")!;
  const calls: string[] = [];
  const controller = new CloudController(store, registry, { name: "default", loadBalancer: {
    get: async () => { calls.push("get"); return true; },
    ensure: async () => { calls.push("ensure"); return {}; },
    delete: async () => { calls.push("delete"); },
  } }, { clusterName: "cluster", finalize: async () => { calls.push("finalize"); },
    deleteNode: async () => {}, onError: (error) => { throw error; } });
  try {
    const service = await store.create(services, { apiVersion: "v1", kind: "Service",
      metadata: { name: "web", namespace: "default", finalizers: ["service.kubernetes.io/load-balancer-cleanup"] },
      spec: { type: "LoadBalancer", loadBalancerClass: "other.example/lb" },
      status: { loadBalancer: { ingress: [{ ip: "192.0.2.1" }] } } });
    await controller.reconcile(new AbortController().signal);
    assert.deepEqual(calls, []);
    assert.deepEqual(await store.get(services, "default", "web"), service);
  } finally { await store.close(); }
});
