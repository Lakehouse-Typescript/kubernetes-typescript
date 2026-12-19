import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../src/api/resources.js";
import { NodeCidrController } from "../src/cluster/node-cidr-controller.js";
import { formatIpNetwork, parseIpNetwork } from "../src/cluster/ip-cidr.js";
import { MemoryObjectStore } from "../src/storage/memory-object-store.js";
import { KubeApiServer } from "../src/server/kube-api-server.js";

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

test("Node CIDR allocation stops on overlapping or invalid existing assignments", async () => {
  const store = new MemoryObjectStore(), registry = new ResourceRegistry(), nodes = registry.getByPlural("nodes")!;
  for (const name of ["a", "b"]) await store.create(nodes, {
    apiVersion: "v1", kind: "Node", metadata: { name }, spec: { podCIDRs: ["10.0.0.0/24"] },
  });
  await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "pending" } });
  const controller = new NodeCidrController(store, registry, { clusterCidrs: ["10.0.0.0/16"] });
  await assert.rejects(controller.reconcile(new AbortController().signal), /overlap/);
  assert.equal((await store.get(nodes, undefined, "pending"))?.spec, undefined);
  assert.throws(() => new NodeCidrController(store, registry, { clusterCidrs: ["fd00::/32"] }), /mask/);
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
