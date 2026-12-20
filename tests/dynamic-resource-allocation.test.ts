import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../src/api/resources.js";
import type { KubernetesObject } from "../src/api/types.js";
import { DynamicResourceAllocator } from "../src/scheduler/dynamic-resource-allocation.js";
import { MemoryObjectStore } from "../src/storage/memory-object-store.js";

function fixture() {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const nodes = registry.getByPlural("nodes")!, pods = registry.getByPlural("pods")!;
  const claims = registry.getByPlural("resourceclaims", "resource.k8s.io", "v1")!;
  const classes = registry.getByPlural("deviceclasses", "resource.k8s.io", "v1")!;
  const slices = registry.getByPlural("resourceslices", "resource.k8s.io", "v1")!;
  return { registry, store, nodes, pods, claims, classes, slices, allocator: new DynamicResourceAllocator(store, registry) };
}

function pod(name: string, spec: Record<string, unknown>): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "default", uid: name + "-uid" }, spec };
}

test("DRA reserves matching devices, respects taints and excludes existing allocations", async () => {
  const { store, nodes, pods, claims, classes, slices, allocator } = fixture();
  const node = await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "worker", uid: "node" }, status: { allocatable: {} } });
  await store.create(classes, { apiVersion: "resource.k8s.io/v1", kind: "DeviceClass", metadata: { name: "gpu" }, spec: {} });
  await store.create(slices, { apiVersion: "resource.k8s.io/v1", kind: "ResourceSlice", metadata: { name: "slice" }, spec: {
    driver: "example.com", pool: { name: "pool", generation: 1, resourceSliceCount: 1 }, nodeName: "worker",
    devices: [{ name: "gpu-0" }, { name: "gpu-1" }, { name: "gpu-2", taints: [{ key: "maintenance", effect: "NoSchedule" }] }],
  } });
  const createClaim = (name: string, tolerations: unknown[] = []) => store.create(claims, {
    apiVersion: "resource.k8s.io/v1", kind: "ResourceClaim", metadata: { name, namespace: "default", uid: name + "-uid" },
    spec: { devices: { requests: [{ name: "gpu", exactly: { deviceClassName: "gpu", count: 1, tolerations } }] } },
  });
  await createClaim("first"); await createClaim("second");
  await createClaim("third", [{ key: "maintenance", operator: "Exists", effect: "NoSchedule" }]);
  const createPod = (name: string) => store.create(pods, pod(name, { resourceClaims: [{ name: "device", resourceClaimName: name }] }));
  const first = await createPod("first"), second = await createPod("second"), third = await createPod("third");
  for (const [workload, expected] of [[first, "gpu-0"], [second, "gpu-1"], [third, "gpu-2"]] as const) {
    const state = await allocator.listState([node]);
    const plans = allocator.planForNode(workload, node, state);
    assert.ok(plans?.[0]?.allocation);
    const results = ((plans[0].allocation.devices as { results: Array<{ device: string }> }).results);
    assert.equal(results[0]?.device, expected);
    await allocator.reserve(workload, plans, state);
    const claim = await store.get(claims, "default", workload.metadata.name!);
    assert.deepEqual(claim?.status?.reservedFor, [{ resource: "pods", name: workload.metadata.name, uid: workload.metadata.uid }]);
    const again = allocator.planForNode(workload, node, await allocator.listState([node]));
    assert.ok(again);
    await allocator.reserve(workload, again, await allocator.listState([node]));
  }
  const fourth = await createClaim("fourth");
  assert.equal(allocator.planForNode(pod("fourth", { resourceClaims: [{ resourceClaimName: fourth.metadata.name }] }),
    node, await allocator.listState([node])), undefined);
  await store.close();
});

test("DRA shares device capacity using request-policy rounding and tracks existing allocations", async () => {
  const { store, nodes, pods, claims, classes, slices, allocator } = fixture();
  try {
    const node = await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "worker" }, status: { allocatable: {} } });
    await store.create(classes, { apiVersion: "resource.k8s.io/v1", kind: "DeviceClass", metadata: { name: "gpu" }, spec: {} });
    await store.create(slices, { apiVersion: "resource.k8s.io/v1", kind: "ResourceSlice", metadata: { name: "slice" }, spec: {
      driver: "example.com", pool: { name: "pool", generation: 1, resourceSliceCount: 1 }, allNodes: true,
      devices: [{ name: "shared", allowMultipleAllocations: true, capacity: {
        memory: { value: "8Gi", requestPolicy: { default: "2Gi", validRange: { min: "2Gi", max: "8Gi", step: "2Gi" } } },
      } }],
    } });
    const create = async (name: string) => {
      await store.create(claims, { apiVersion: "resource.k8s.io/v1", kind: "ResourceClaim",
        metadata: { name, namespace: "default", uid: name + "-claim" }, spec: { devices: { requests: [
          { name: "gpu", exactly: { deviceClassName: "gpu", capacity: { requests: { memory: "3Gi" } } } },
        ] } } });
      return store.create(pods, pod(name, { resourceClaims: [{ name: "device", resourceClaimName: name }] }));
    };
    for (const name of ["first", "second"]) {
      const workload = await create(name), state = await allocator.listState([node]);
      const plans = allocator.planForNode(workload, node, state);
      assert.ok(plans?.[0]?.allocation);
      const result = (plans[0].allocation.devices as { results: Array<{ shareID: string; consumedCapacity: Record<string, string> }> }).results[0];
      assert.ok(result?.shareID);
      assert.equal(result.consumedCapacity.memory, "4294967296");
      await allocator.reserve(workload, plans, state);
    }
    const third = await create("third");
    assert.equal(allocator.planForNode(third, node, await allocator.listState([node])), undefined);
  } finally { await store.close(); }
});

test("DRA respects shared counter limits across otherwise distinct devices", async () => {
  const { store, nodes, pods, claims, classes, slices, allocator } = fixture();
  try {
    const node = await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "worker" }, status: { allocatable: {} } });
    await store.create(classes, { apiVersion: "resource.k8s.io/v1", kind: "DeviceClass", metadata: { name: "gpu" }, spec: {} });
    const base = { driver: "example.com", pool: { name: "pool", generation: 1, resourceSliceCount: 2 }, allNodes: true };
    await store.create(slices, { apiVersion: "resource.k8s.io/v1", kind: "ResourceSlice", metadata: { name: "counters" },
      spec: { ...base, sharedCounters: [{ name: "memory", counters: { units: { value: "5" } } }] } });
    await store.create(slices, { apiVersion: "resource.k8s.io/v1", kind: "ResourceSlice", metadata: { name: "devices" },
      spec: { ...base, devices: ["a", "b"].map((name) => ({ name,
        consumesCounters: [{ counterSet: "memory", counters: { units: { value: "3" } } }],
      })) } });
    const create = async (name: string) => {
      await store.create(claims, { apiVersion: "resource.k8s.io/v1", kind: "ResourceClaim",
        metadata: { name, namespace: "default", uid: name + "-claim" }, spec: { devices: { requests: [
          { name: "gpu", exactly: { deviceClassName: "gpu" } },
        ] } } });
      return store.create(pods, pod(name, { resourceClaims: [{ name: "device", resourceClaimName: name }] }));
    };
    const first = await create("first"), state = await allocator.listState([node]);
    const plans = allocator.planForNode(first, node, state);
    assert.ok(plans);
    await allocator.reserve(first, plans, state);
    const second = await create("second");
    assert.equal(allocator.planForNode(second, node, await allocator.listState([node])), undefined);
  } finally { await store.close(); }
});

test("extended resources create and clean up a Pod-owned claim with init-container reuse", async () => {
  const { store, nodes, pods, claims, classes, slices, allocator } = fixture();
  const node = await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "worker" }, status: { allocatable: {} } });
  await store.create(classes, { apiVersion: "resource.k8s.io/v1", kind: "DeviceClass", metadata: { name: "gpu" },
    spec: { extendedResourceName: "example.com/gpu" } });
  await store.create(slices, { apiVersion: "resource.k8s.io/v1", kind: "ResourceSlice", metadata: { name: "slice" }, spec: {
    driver: "example.com", pool: { name: "pool", generation: 1, resourceSliceCount: 1 }, allNodes: true,
    devices: [{ name: "a" }, { name: "b" }, { name: "c" }],
  } });
  const resources = (count: string) => ({ requests: { "example.com/gpu": count } });
  const workload = await store.create(pods, pod("web", { initContainers: [
    { name: "setup", resources: resources("2") }, { name: "sidecar", restartPolicy: "Always", resources: resources("1") },
  ], containers: [{ name: "app", resources: resources("1") }] }));
  const state = await allocator.listState([node]);
  const plans = allocator.planForNode(workload, node, state);
  assert.ok(plans?.[0]?.generatedExtendedResourceClaim);
  await allocator.reserve(workload, plans, state);
  const generated = (await store.list(claims, "default")).items;
  assert.equal(generated.length, 1);
  assert.equal(generated[0]?.metadata.ownerReferences?.[0]?.uid, workload.metadata.uid);
  const updated = await store.get(pods, "default", "web");
  assert.ok(updated);
  const status = updated.status?.extendedResourceClaimStatus as { resourceClaimName: string; requestMappings: Array<{ containerName: string }> };
  assert.equal(status.resourceClaimName, generated[0]?.metadata.name);
  assert.deepEqual(status.requestMappings.map((mapping) => mapping.containerName).sort(), ["app", "setup", "setup", "sidecar"]);
  assert.equal(await allocator.cleanupStaleExtendedResourceClaim(updated, state), true);
  assert.equal((await store.list(claims, "default")).items.length, 0);
  assert.equal((await store.get(pods, "default", "web"))?.status?.extendedResourceClaimStatus, undefined);
  assert.equal(await allocator.cleanupStaleExtendedResourceClaim(updated, state), false);
  await store.close();
});

test("extended resource claims reuse the largest sequential init allocation", async () => {
  const { store, nodes, pods, claims, classes, slices, allocator } = fixture();
  const resource = "example.com/gpu";
  const node = await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "worker" }, status: { allocatable: {} } });
  const advertised = { ...node, metadata: { ...node.metadata, name: "device-plugin" }, status: { allocatable: { [resource]: "4" } } };
  const resources = (count: string) => ({ requests: { [resource]: count } });
  try {
    await store.create(classes, { apiVersion: "resource.k8s.io/v1", kind: "DeviceClass", metadata: { name: "gpu" },
      spec: { extendedResourceName: resource } });
    await store.create(slices, { apiVersion: "resource.k8s.io/v1", kind: "ResourceSlice", metadata: { name: "slice" }, spec: {
      driver: "example.com", pool: { name: "pool", generation: 1, resourceSliceCount: 1 }, allNodes: true,
      devices: ["a", "b", "c", "d"].map((name) => ({ name })),
    } });
    const workload = await store.create(pods, pod("web", { initContainers: [
      { name: "large", resources: resources("4") },
      { name: "medium", resources: resources("3") },
      { name: "small", resources: resources("1") },
      { name: "sidecar", restartPolicy: "Always", resources: resources("1") },
    ], containers: [{ name: "app", resources: resources("1") }] }));
    const state = await allocator.listState([node, advertised]);
    assert.deepEqual(allocator.planForNode(workload, advertised, state), []);
    const plans = allocator.planForNode(workload, node, state);
    assert.ok(plans?.[0]?.generatedExtendedResourceClaim);
    const requests = (plans[0].claim.spec?.devices as { requests: Array<{ name: string; exactly: { count: number } }> }).requests;
    assert.deepEqual(requests.map(({ name, exactly }) => [name, exactly.count]), [
      ["container-0-request-0", 2], ["container-3-request-0", 1], ["container-4-request-0", 1],
    ]);
    const mappings = plans[0].requestMappings as Array<{ containerName: string; requestName: string }>;
    assert.deepEqual(mappings.filter((entry) => entry.containerName === "medium").map((entry) => entry.requestName),
      ["container-3-request-0", "container-4-request-0", "container-0-request-0"]);
    assert.deepEqual(mappings.filter((entry) => entry.containerName === "small").map((entry) => entry.requestName),
      ["container-3-request-0"]);

    const bound = await store.update(pods, { ...workload, spec: { ...workload.spec, nodeName: "other" } });
    await assert.rejects(allocator.reserve(workload, plans, state), /changed before extended resource allocation/);
    assert.equal((await store.list(claims, "default")).items.length, 0);
    await store.update(pods, { ...bound, spec: workload.spec });
    await allocator.reserve(workload, plans, state);
    const generated = (await store.list(claims, "default")).items[0]!;
    assert.deepEqual(generated.status?.reservedFor, [{ resource: "pods", name: "web", uid: workload.metadata.uid }]);
    assert.equal(await allocator.cleanupStaleExtendedResourceClaim(workload, state), true);
  } finally { await store.close(); }
});
