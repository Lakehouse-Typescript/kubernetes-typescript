import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { ResourceRegistry } from "../src/api/resources.js";
import type { KubernetesObject } from "../src/api/types.js";
import { CloudController, externalCloudTaint } from "../src/cloud/cloud-controller.js";
import { CloudProviderError, UnixCloudProvider, type CloudProvider, type CloudRoute } from "../src/cloud/cloud-provider.js";
import { cloudNodeAddresses, providedNodeIPAnnotation } from "../src/cloud/node-addresses.js";
import { MemoryObjectStore } from "../src/storage/memory-object-store.js";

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
  await store.create(services, { apiVersion: "v1", kind: "Service", metadata: { name: "web", namespace: "default", uid: randomUUID() },
    spec: { type: "LoadBalancer" } });
  await store.create(services, { apiVersion: "v1", kind: "Service", metadata: { name: "internal", namespace: "default", uid: randomUUID() },
    spec: { type: "ClusterIP" } });
  const operations: string[] = [], errors: unknown[] = [];
  let exists = false, failUpdate = false;
  const provider: CloudProvider = { name: "example", loadBalancer: {
    get: async () => exists,
    ensure: async (_, service, targets) => {
      assert.equal(service.metadata.name, "web");
      operations.push("ensure " + targets.length); exists = true;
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
  await controller.reconcile(signal, false);
  assert.deepEqual(operations, ["ensure 1", "update 2", "update 3", "update 3", "ensure 4"]);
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
