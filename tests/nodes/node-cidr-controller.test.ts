import assert from "node:assert/strict";
import { setTimeout as delay } from "node:timers/promises";
import test from "node:test";
import { ResourceRegistry } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { NodeCidrController } from "../../src/cluster/node-cidr-controller.js";
import { formatIpNetwork, parseIpNetwork } from "../../src/cluster/ip-cidr.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";
import { KubeApiServer } from "../../src/server/kube-api-server.js";

test("IP networks normalize IPv4 and IPv6 addresses", () => {
  assert.equal(formatIpNetwork(parseIpNetwork("10.1.2.3/24")!), "10.1.2.0/24");
  assert.equal(formatIpNetwork(parseIpNetwork("2001:db8:0:1::123/64")!), "2001:db8:0:1::/64");
  assert.equal(formatIpNetwork(parseIpNetwork("::/0")!), "::/0");
  assert.equal(parseIpNetwork("::/129"), undefined);
  assert.equal(parseIpNetwork("10.0.0.0/-1"), undefined);
});

test("Node CIDRs preserve existing allocations, skip Service ranges and reuse released blocks", async () => {
  const store = new MemoryObjectStore(), registry = new ResourceRegistry(), nodes = registry.getByPlural("nodes")!;
  const create = (name: string, spec = {}) => store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name }, spec });
  await create("existing", { podCIDR: "10.1.1.0/24", podCIDRs: ["10.1.1.0/24", "fd00:1::/64"] });
  await create("new");
  const options = { clusterCidrs: ["10.1.0.0/22", "fd00:1::/62"], serviceCidrs: ["10.1.0.0/24"] };
  const signal = new AbortController().signal;
  await new NodeCidrController(store, registry, options).reconcile(signal);
  const assigned = (await store.get(nodes, undefined, "new"))!;
  assert.deepEqual(assigned.spec?.podCIDRs, ["10.1.2.0/24", "fd00:1:0:1::/64"]);
  assert.equal(assigned.spec?.podCIDR, "10.1.2.0/24");
  await store.delete(nodes, undefined, "new", assigned.metadata.resourceVersion);
  await create("replacement");
  await new NodeCidrController(store, registry, options).reconcile(signal);
  assert.deepEqual((await store.get(nodes, undefined, "replacement"))?.spec?.podCIDRs, assigned.spec?.podCIDRs);
});

test("Node CIDR allocation handles a Service range shared with an existing node block", async () => {
  const store = new MemoryObjectStore(), registry = new ResourceRegistry(), nodes = registry.getByPlural("nodes")!;
  await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "existing" },
    spec: { podCIDR: "10.2.0.0/24" } });
  await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "pending" } });

  try {
    await new NodeCidrController(store, registry, {
      clusterCidrs: ["10.2.0.0/22"],
      serviceCidrs: ["10.2.0.0/24"],
    }).reconcile(new AbortController().signal);
    assert.equal((await store.get(nodes, undefined, "pending"))?.spec?.podCIDR, "10.2.1.0/24");
  } finally {
    await store.close();
  }
});

test("Node CIDR configuration rejects invalid and duplicate address ranges", () => {
  const store = new MemoryObjectStore(), registry = new ResourceRegistry();
  const controller = (options: ConstructorParameters<typeof NodeCidrController>[2]) => new NodeCidrController(store, registry, options);
  assert.throws(() => controller({ clusterCidrs: [] }), /requires a cluster CIDR/);
  assert.throws(() => controller({ clusterCidrs: ["invalid"] }), /one valid CIDR/);
  assert.throws(() => controller({ clusterCidrs: ["10.0.0.0/16", "10.1.0.0/16"] }), /one valid CIDR/);
  assert.throws(() => controller({ clusterCidrs: ["10.0.0.0/24"], ipv4Mask: 23 }), /invalid Node CIDR mask/);
  assert.throws(() => controller({ clusterCidrs: ["fd00::/32"] }), /invalid Node CIDR mask/);
  assert.throws(() => controller({ clusterCidrs: ["10.0.0.0/16"], serviceCidrs: ["invalid"] }), /invalid Service CIDR/);
  assert.doesNotThrow(() => controller({ clusterCidrs: ["10.0.0.0/16"], onError: () => {} }));
});

test("Node CIDR reconciliation handles missing APIs, cancellation, legacy ranges and exhaustion", async () => {
  const registry = new ResourceRegistry(), nodes = registry.getByPlural("nodes")!;
  const signal = new AbortController().signal;
  const store = new MemoryObjectStore();
  await new NodeCidrController(store, new ResourceRegistry([nodes]), { clusterCidrs: ["10.0.0.0/22"] }).reconcile(signal);
  await assert.rejects(new NodeCidrController(store, new ResourceRegistry([]), { clusterCidrs: ["10.0.0.0/22"] }).run(signal), /Node API/);
  const aborted = new AbortController();
  aborted.abort();
  await new NodeCidrController(store, registry, { clusterCidrs: ["10.0.0.0/22"] }).reconcile(aborted.signal);

  const create = (name: string, spec: Record<string, unknown>) => store.create(nodes, {
    apiVersion: "v1", kind: "Node", metadata: { name }, spec,
  });
  await create("a-higher", { podCIDR: "10.0.2.0/24" });
  await create("z-legacy", { podCIDR: "10.0.1.0/24" });
  await create("pending-a", {});
  await create("pending-b", {});
  await new NodeCidrController(store, registry, { clusterCidrs: ["10.0.0.0/21"], serviceCidrs: ["10.0.0.0/24"] }).reconcile(signal);
  const allocated = (await store.get(nodes, undefined, "pending-a"))?.spec?.podCIDR;
  assert.equal(allocated, "10.0.3.0/24");

  const fullStore = new MemoryObjectStore(), fullNodes = registry.getByPlural("nodes")!;
  await fullStore.create(fullNodes, { apiVersion: "v1", kind: "Node", metadata: { name: "a" } });
  await fullStore.create(fullNodes, { apiVersion: "v1", kind: "Node", metadata: { name: "b" } });
  await assert.rejects(new NodeCidrController(fullStore, registry, { clusterCidrs: ["192.0.2.0/24"] }).reconcile(signal), /no Node CIDRs remain/);
  await store.close();
  await fullStore.close();
});

test("Node CIDR reconciliation rejects malformed locks and invalid existing assignments", async () => {
  const registry = new ResourceRegistry(), nodes = registry.getByPlural("nodes")!, maps = registry.getByPlural("configmaps")!;
  const cases = [
    { name: "extra", spec: { podCIDRs: ["10.0.0.0/24", "10.0.1.0/24"] }, message: /more Pod CIDRs/ },
    { name: "outside", spec: { podCIDR: "192.0.2.0/24" }, message: /outside its cluster range/ },
    { name: "malformed", spec: { podCIDRs: [42] }, message: /outside its cluster range/ },
  ];
  for (const entry of cases) {
    const store = new MemoryObjectStore();
    await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: entry.name }, spec: entry.spec });
    await assert.rejects(new NodeCidrController(store, registry, { clusterCidrs: ["10.0.0.0/16"] }).reconcile(new AbortController().signal), entry.message);
    await store.close();
  }

  const lockStore = new MemoryObjectStore();
  await lockStore.create(maps, { apiVersion: "v1", kind: "ConfigMap", metadata: {
    name: "kube-node-cidr-allocation", namespace: "kube-system", annotations: { "kubernetes-typescript.io/node-cidr-allocator": "v1" },
  }, data: { revision: "invalid" } });
  await assert.rejects(new NodeCidrController(lockStore, registry, { clusterCidrs: ["10.0.0.0/16"] }).reconcile(new AbortController().signal), /unexpected format/);
  await lockStore.close();

  const badAnnotationStore = new MemoryObjectStore();
  await badAnnotationStore.create(maps, { apiVersion: "v1", kind: "ConfigMap", metadata: {
    name: "kube-node-cidr-allocation", namespace: "kube-system", annotations: { "kubernetes-typescript.io/node-cidr-allocator": "v2" },
  }, data: { revision: "0" } });
  await assert.rejects(new NodeCidrController(badAnnotationStore, registry, { clusterCidrs: ["10.0.0.0/16"] }).reconcile(new AbortController().signal), /unexpected format/);
  await badAnnotationStore.close();

  const missingDataStore = new MemoryObjectStore();
  await missingDataStore.create(maps, { apiVersion: "v1", kind: "ConfigMap", metadata: {
    name: "kube-node-cidr-allocation", namespace: "kube-system", annotations: { "kubernetes-typescript.io/node-cidr-allocator": "v1" },
  } });
  await assert.rejects(new NodeCidrController(missingDataStore, registry, { clusterCidrs: ["10.0.0.0/16"] }).reconcile(new AbortController().signal), /unexpected format/);
  await missingDataStore.close();
});

test("Node CIDR allocation stops if cancellation arrives after the pending snapshot", async () => {
  const registry = new ResourceRegistry(), nodes = registry.getByPlural("nodes")!;
  const stop = new AbortController();
  class AbortListStore extends MemoryObjectStore {
    override async list(...args: Parameters<MemoryObjectStore["list"]>) {
      const result = await super.list(...args);
      if (args[0].plural === "nodes") stop.abort();
      return result;
    }
  }
  const store = new AbortListStore();
  await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "pending" } });
  await new NodeCidrController(store, registry, { clusterCidrs: ["10.0.0.0/16"] }).reconcile(stop.signal);
  assert.equal((await store.get(nodes, undefined, "pending"))?.spec, undefined);
  await store.close();
});

test("Node CIDR watches requeue when an assigned Pod range or deletion state changes", async () => {
  const store = new MemoryObjectStore(), registry = new ResourceRegistry(), nodes = registry.getByPlural("nodes")!;
  await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "worker" } });
  const stop = new AbortController();
  const running = new NodeCidrController(store, registry, { clusterCidrs: ["10.0.0.0/16"] }).run(stop.signal);
  try {
    let current: KubernetesObject | undefined;
    const deadline = Date.now() + 3000;
    while (current?.spec?.podCIDR === undefined) {
      current = await store.get(nodes, undefined, "worker");
      if (Date.now() > deadline) assert.fail("Node CIDR was not assigned");
      if (current?.spec?.podCIDR === undefined) await delay(5);
    }

    await store.update(nodes, { ...current, metadata: { ...current.metadata, labels: { note: "unchanged ranges" } } }, current.metadata.resourceVersion);
    await delay(10);
    current = (await store.get(nodes, undefined, "worker"))!;
    await store.update(nodes, { ...current, spec: { ...current.spec, podCIDR: "10.0.1.0/24" } }, current.metadata.resourceVersion);
    await delay(10);
    current = (await store.get(nodes, undefined, "worker"))!;
    await store.update(nodes, { ...current, spec: { ...current.spec, podCIDRs: [] } }, current.metadata.resourceVersion);
    await delay(10);
    current = (await store.get(nodes, undefined, "worker"))!;
    await store.update(nodes, { ...current, metadata: { ...current.metadata, deletionTimestamp: new Date().toISOString() } }, current.metadata.resourceVersion);
  } finally {
    stop.abort();
    await running;
    await store.close();
  }
});

test("Node CIDR allocation propagates unexpected transaction failures", async () => {
  const store = new MemoryObjectStore(), registry = new ResourceRegistry(), nodes = registry.getByPlural("nodes")!;
  await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "worker" } });
  store.transact = async () => { throw new Error("transaction unavailable"); };
  await assert.rejects(new NodeCidrController(store, registry, { clusterCidrs: ["10.0.0.0/16"] })
    .reconcile(new AbortController().signal), /transaction unavailable/);
  await store.close();
});

test("Node CIDR allocation handles missing versions, anonymous invalid nodes, and default error reporting", async () => {
  const registry = new ResourceRegistry(), nodes = registry.getByPlural("nodes")!;
  class MissingVersionStore extends MemoryObjectStore {
    transactions = 0;
    override async create(resource: Parameters<MemoryObjectStore["create"]>[0], object: KubernetesObject) {
      const created = await super.create(resource, object);
      if (resource.plural === "configmaps") delete created.metadata.resourceVersion;
      return created;
    }
    override async list(...args: Parameters<MemoryObjectStore["list"]>) {
      const result = await super.list(...args);
      if (args[0].plural === "nodes") for (const item of result.items) delete item.metadata.resourceVersion;
      return result;
    }
    override async transact() { this.transactions++; return []; }
  }
  const versionStore = new MissingVersionStore();
  await versionStore.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "pending" } });
  await new NodeCidrController(versionStore, registry, { clusterCidrs: ["10.0.0.0/16"] }).reconcile(new AbortController().signal);
  assert.equal(versionStore.transactions, 1);
  await versionStore.close();

  class AnonymousNodeStore extends MemoryObjectStore {
    override async list(...args: Parameters<MemoryObjectStore["list"]>) {
      if (args[0].plural === "nodes") return { revision: "1", items: [{
        apiVersion: "v1", kind: "Node", metadata: {}, spec: { podCIDR: "192.0.2.0/24" },
      }] };
      return super.list(...args);
    }
  }
  const anonymousStore = new AnonymousNodeStore();
  await assert.rejects(new NodeCidrController(anonymousStore, registry, { clusterCidrs: ["10.0.0.0/16"] })
    .reconcile(new AbortController().signal), /Node {2}has a Pod CIDR outside/);
  await anonymousStore.close();

  const invalidStore = new MemoryObjectStore();
  await invalidStore.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "invalid" }, spec: { podCIDR: "192.0.2.0/24" } });
  const stop = new AbortController(), originalError = console.error, logged: unknown[][] = [];
  console.error = (...values: unknown[]) => { logged.push(values); };
  try {
    const running = new NodeCidrController(invalidStore, registry, { clusterCidrs: ["10.0.0.0/16"] }).run(stop.signal);
    setImmediate(() => stop.abort());
    await running;
  } finally {
    console.error = originalError;
    await invalidStore.close();
  }
  assert.ok(logged.length > 0);
  assert.match(String(logged[0]?.[0]), /Node CIDR allocation failed/);
});

test("concurrent Node CIDR allocators coordinate through an atomic record", async () => {
  const store = new MemoryObjectStore(), registry = new ResourceRegistry(), nodes = registry.getByPlural("nodes")!;
  const options = { clusterCidrs: ["10.0.0.0/23"] }, signal = new AbortController().signal;
  const first = new NodeCidrController(store, registry, options), second = new NodeCidrController(store, registry, options);
  await first.reconcile(signal);
  for (const name of ["a", "b"]) await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name } });
  await Promise.allSettled([first.reconcile(signal), second.reconcile(signal)]);
  await first.reconcile(signal);
  const cidrs = (await store.list(nodes)).items.map((node) => node.spec?.podCIDR);
  assert.deepEqual(cidrs.sort(), ["10.0.0.0/24", "10.0.1.0/24"]);
});

test("Node CIDR allocation reports overlapping assignments and still serves other Nodes", async () => {
  const store = new MemoryObjectStore(), registry = new ResourceRegistry(), nodes = registry.getByPlural("nodes")!;
  for (const name of ["a", "b"]) await store.create(nodes, {
    apiVersion: "v1", kind: "Node", metadata: { name }, spec: { podCIDRs: ["10.0.0.0/24"] },
  });
  await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "pending" } });
  const controller = new NodeCidrController(store, registry, { clusterCidrs: ["10.0.0.0/16"] });
  await assert.rejects(controller.reconcile(new AbortController().signal), /overlap/);
  assert.equal((await store.get(nodes, undefined, "pending"))?.spec?.podCIDR, "10.0.1.0/24");
  assert.throws(() => new NodeCidrController(store, registry, { clusterCidrs: ["fd00::/32"] }), /mask/);
});

test("Node CIDR allocation sorts reservations and fills earlier gaps first", async () => {
  const store = new MemoryObjectStore(), registry = new ResourceRegistry(), nodes = registry.getByPlural("nodes")!;
  await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "a-low" }, spec: { podCIDR: "10.0.1.0/24" } });
  await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "z-high" }, spec: { podCIDR: "10.0.2.0/24" } });
  await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "pending" } });
  await new NodeCidrController(store, registry, { clusterCidrs: ["10.0.0.0/21"] }).reconcile(new AbortController().signal);
  assert.equal((await store.get(nodes, undefined, "pending"))?.spec?.podCIDR, "10.0.0.0/24");
  await store.close();
});

test("Node API validates CIDRs and keeps assigned ranges and provider IDs immutable", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token" });
  await server.listen();
  const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
  const base = "http://127.0.0.1:" + port + "/api/v1/nodes";
  const headers = { authorization: "Bearer admin-token", "content-type": "application/json" };
  const post = (spec: unknown) => fetch(base, { method: "POST", headers, body: JSON.stringify({
    apiVersion: "v1", kind: "Node", metadata: { name: "worker" }, spec,
  }) });
  try {
    assert.equal((await post({ podCIDRs: ["10.0.0.0/24", "10.0.1.0/24"] })).status, 422);
    const created = await post({ podCIDR: "10.0.0.0/24", podCIDRs: ["10.0.0.0/24"], providerID: "example://worker" });
    assert.equal(created.status, 201);
    const current = await created.json() as { spec: Record<string, unknown> };
    for (const changes of [{ podCIDR: "10.0.1.0/24", podCIDRs: ["10.0.1.0/24"] }, { providerID: "example://other" }]) {
      const result = await fetch(base + "/worker", { method: "PATCH", headers: { ...headers, "content-type": "application/merge-patch+json" },
        body: JSON.stringify({ spec: { ...current.spec, ...changes } }) });
      assert.equal(result.status, 422, await result.text());
    }
  } finally { await server.close(); await server.store.close?.(); }
});
