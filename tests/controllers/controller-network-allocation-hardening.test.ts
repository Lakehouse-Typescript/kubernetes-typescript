import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../src/api/errors.js";
import { ResourceRegistry, type ResourceDefinition } from "../../src/api/resources.js";
import { serviceCIDRFinalizer } from "../../src/api/service-cidr.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { NodeCidrController } from "../../src/cluster/node-cidr-controller.js";
import { ServiceCIDRController } from "../../src/cluster/service-cidr-controller.js";
import { ServiceIPRepair } from "../../src/cluster/service-ip-repair.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

test("a Node with a foreign Pod CIDR does not stop allocation for other Nodes", async () => {
  const store = new MemoryObjectStore(), registry = new ResourceRegistry(), nodes = registry.getByPlural("nodes")!;
  const node = (name: string, podCIDR?: string) => store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name },
    ...(podCIDR === undefined ? {} : { spec: { podCIDR, podCIDRs: [podCIDR] } }) });
  await node("a-foreign", "192.0.2.0/24");
  // It covers the cluster range, so the half it takes must stay reserved.
  await node("b-wide", "10.0.0.0/23");
  await node("c-new");
  await node("d-new");
  const controller = new NodeCidrController(store, registry, { clusterCidrs: ["10.0.0.0/22"] });
  await assert.rejects(controller.reconcile(new AbortController().signal), /a-foreign has a Pod CIDR outside/);
  assert.equal((await store.get(nodes, undefined, "c-new"))?.spec?.podCIDR, "10.0.2.0/24");
  assert.equal((await store.get(nodes, undefined, "d-new"))?.spec?.podCIDR, "10.0.3.0/24");
  await store.close();
});

test("a Node status update during allocation does not discard its Pod CIDR", async () => {
  const registry = new ResourceRegistry(), nodes = registry.getByPlural("nodes")!;
  class BusyNodeStore extends MemoryObjectStore {
    conflicts = 0;
    override async transact(...args: Parameters<MemoryObjectStore["transact"]>) {
      if (this.conflicts++ === 0) {
        const current = (await this.get(nodes, undefined, "worker"))!;
        await this.update(nodes, { ...current, status: { phase: "reported" } }, current.metadata.resourceVersion);
      }
      return super.transact(...args);
    }
  }
  const store = new BusyNodeStore();
  await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "worker" } });
  await new NodeCidrController(store, registry, { clusterCidrs: ["10.0.0.0/16"] }).reconcile(new AbortController().signal);
  const worker = await store.get(nodes, undefined, "worker");
  assert.equal(worker?.spec?.podCIDR, "10.0.0.0/24");
  assert.deepEqual(worker?.status, { phase: "reported" });
  await store.close();
});

test("one Service whose address cannot be stored does not stop the repair of others", async () => {
  const registry = new ResourceRegistry();
  const services = registry.getByPlural("services")!, addresses = registry.getByPlural("ipaddresses", "networking.k8s.io", "v1")!;
  const ranges = registry.getByPlural("servicecidrs", "networking.k8s.io", "v1")!;
  class RejectingStore extends MemoryObjectStore {
    override async create(resource: ResourceDefinition, object: KubernetesObject): Promise<KubernetesObject> {
      if (resource.plural === "ipaddresses" && object.metadata.name === "10.96.0.10") throw new ApiError("InternalError", "disk full");
      return super.create(resource, object);
    }
  }
  const store = new RejectingStore();
  await store.create(ranges, { apiVersion: "networking.k8s.io/v1", kind: "ServiceCIDR", metadata: { name: "default" },
    spec: { cidrs: ["10.96.0.0/24"] } });
  for (const [name, clusterIP] of [["a", "10.96.0.10"], ["b", "10.96.0.11"]] as const) {
    await store.create(services, { apiVersion: "v1", kind: "Service", metadata: { name, namespace: "ns", uid: name },
      spec: { type: "ClusterIP", clusterIP } });
  }
  await assert.rejects(new ServiceIPRepair(store, registry).reconcileAll(), /disk full/);
  assert.ok(await store.get(addresses, undefined, "10.96.0.11"));
  await store.close();
});

test("one ServiceCIDR that cannot be updated does not stop the others", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const ranges = registry.getByPlural("servicecidrs", "networking.k8s.io", "v1")!;
  const addresses = registry.getByPlural("ipaddresses", "networking.k8s.io", "v1")!;
  for (const [name, cidr] of [["a", "10.1.0.0/24"], ["b", "10.2.0.0/24"]] as const) {
    await store.create(ranges, { apiVersion: "networking.k8s.io/v1", kind: "ServiceCIDR", metadata: { name }, spec: { cidrs: [cidr] } });
  }
  const controller = new ServiceCIDRController(store, registry, async (resource, object) => {
    if (object.metadata.name === "a") throw new ApiError("InternalError", "webhook unavailable");
    await store.update(resource, object, object.metadata.resourceVersion);
  }) as unknown as { reconcile(ranges: ResourceDefinition, addresses: ResourceDefinition, signal: AbortSignal): Promise<void> };
  await controller.reconcile(ranges, addresses, new AbortController().signal).catch(() => undefined);
  assert.deepEqual((await store.get(ranges, undefined, "b"))?.metadata.finalizers, [serviceCIDRFinalizer]);
  await store.close();
});
