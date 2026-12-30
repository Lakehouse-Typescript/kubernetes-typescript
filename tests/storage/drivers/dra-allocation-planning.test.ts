import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import { DynamicResourceAllocator } from "../../../src/scheduler/dynamic-resource-allocation.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

type Value = Record<string, unknown>;
function fixture() {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore(), allocator = new DynamicResourceAllocator(store, registry);
  const resource = (plural: string) => registry.getByPlural(plural, "resource.k8s.io", "v1")!;
  const create = (plural: string, kind: string, name: string, spec: Value, namespace?: string) => store.create(resource(plural), {
    apiVersion: "resource.k8s.io/v1", kind, metadata: { name, ...(namespace === undefined ? {} : { namespace }) }, spec,
  });
  const node = (name: string, zone: string) => ({ apiVersion: "v1", kind: "Node", metadata: { name, labels: { zone } } });
  const pod = (name: string, claim: string) => ({ apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "ns", uid: name },
    spec: { resourceClaims: [{ name: "device", resourceClaimName: claim }] } });
  return { registry, store, allocator, create, node, pod };
}
function results(plan: ReturnType<DynamicResourceAllocator["planForNode"]>) {
  return (plan?.[0]?.allocation?.devices as { results: Array<{ request: string; device: string; consumedCapacity?: Value }> } | undefined)?.results;
}

test("DRA backtracks across alternatives and matching device attributes on each node", async () => {
  const f = fixture(), east = f.node("east", "east"), west = f.node("west", "west");
  try {
    await f.create("deviceclasses", "DeviceClass", "gpu", {});
    await f.create("deviceclasses", "DeviceClass", "other", { selectors: [{ cel: { expression: 'device.driver == "other.com"' } }] });
    await f.create("resourceslices", "ResourceSlice", "slice", {
      driver: "example.com", pool: { name: "pool", generation: 1, resourceSliceCount: 1 }, perDeviceNodeSelection: true,
      devices: [
        { name: "a", nodeName: "east", attributes: { "example.com/model": { string: "blue" }, "example.com/rack": { string: "a" } } },
        { name: "b", nodeSelector: { nodeSelectorTerms: [{ matchExpressions: [{ key: "zone", operator: "In", values: ["east"] }] }] },
          attributes: { "example.com/model": { string: "red" }, "example.com/rack": { string: "b" } } },
        { name: "c", nodeName: "east", attributes: { "example.com/model": { string: "red" }, "example.com/rack": { string: "c" } } },
        { name: "d", nodeName: "west", attributes: { "example.com/model": { string: "red" }, "example.com/rack": { string: "d" } } },
      ],
    });
    const red = { cel: { expression: 'device.attributes["example.com"].model == "red"' } };
    await f.create("resourceclaims", "ResourceClaim", "claim", { devices: {
      requests: [
        { name: "first", firstAvailable: [{ name: "other", deviceClassName: "other" }, { name: "red", deviceClassName: "gpu", selectors: [red] }] },
        { name: "second", exactly: { deviceClassName: "gpu", selectors: [red] } },
      ], constraints: [{ requests: ["first", "second"], matchAttribute: "example.com/model" },
        { distinctAttribute: "example.com/rack" }],
    } }, "ns");
    const state = await f.allocator.listState();
    const planned = f.allocator.planForNode(f.pod("web", "claim"), east, state);
    assert.deepEqual(results(planned)?.map(({ request, device }) => [request, device]), [["first/red", "b"], ["second", "c"]]);
    assert.equal(f.allocator.planForNode(f.pod("web", "claim"), west, state), undefined);
    const claim = state.claimsByKey.get("ns/claim")!;
    claim.spec = { devices: { requests: [{ name: "one", exactly: { deviceClassName: "gpu" } }],
      constraints: [{ matchAttribute: "example.com/model", distinctAttribute: "example.com/rack" }] } };
    assert.equal(f.allocator.planForNode(f.pod("web", "claim"), east, state), undefined);
  } finally { await f.store.close(); }
});

test("DRA honors taint rules, tolerations and complete pool generations", async () => {
  const f = fixture(), node = f.node("worker", "east");
  const base = { driver: "example.com", pool: { name: "pool", generation: 2, resourceSliceCount: 2 }, allNodes: true };
  try {
    await f.create("deviceclasses", "DeviceClass", "gpu", {});
    await f.create("resourceslices", "ResourceSlice", "old", { ...base,
      pool: { name: "pool", generation: 1, resourceSliceCount: 1 }, devices: [{ name: "old" }] });
    await f.create("resourceslices", "ResourceSlice", "one", { ...base, devices: [{ name: "a" }] });
    assert.equal((await f.allocator.listState()).devices.length, 0);
    await f.create("resourceslices", "ResourceSlice", "two", { ...base,
      devices: [{ name: "b", taints: [{ key: "advisory", effect: "None" }] }] });
    await f.create("devicetaintrules", "DeviceTaintRule", "maintenance", {
      deviceSelector: { driver: "example.com", pool: "pool" }, taint: { key: "maintenance", value: "yes", effect: "NoSchedule" },
    });
    const claim = (name: string, tolerations: Value[]) => f.create("resourceclaims", "ResourceClaim", name, {
      devices: { requests: [{ name: "gpu", exactly: { deviceClassName: "gpu", allocationMode: "All", tolerations } }] },
    }, "ns");
    await claim("blocked", []);
    await claim("allowed", [{ key: "maintenance", value: "yes", operator: "Equal", effect: "NoSchedule" }]);
    const state = await f.allocator.listState();
    assert.deepEqual(state.devices.map((device) => device.name), ["a", "b"]);
    assert.equal(f.allocator.planForNode(f.pod("blocked", "blocked"), node, state), undefined);
    assert.deepEqual(results(f.allocator.planForNode(f.pod("allowed", "allowed"), node, state))?.map((entry) => entry.device), ["a", "b"]);
  } finally { await f.store.close(); }
});

test("DRA rounds shared capacity to allowed values and rejects unavailable requests", async () => {
  const f = fixture();
  try {
    const node = await f.store.create(f.registry.getByPlural("nodes")!, f.node("worker", "east"));
    await f.create("deviceclasses", "DeviceClass", "gpu", {});
    await f.create("resourceslices", "ResourceSlice", "slice", {
      driver: "example.com", pool: { name: "pool", generation: 1, resourceSliceCount: 1 }, allNodes: true,
      devices: [{ name: "shared", allowMultipleAllocations: true, capacity: {
        memory: { value: "10Gi", requestPolicy: { default: "2Gi", validValues: ["2Gi", "4Gi", "8Gi"] } },
      } }],
    });
    const claim = (name: string, memory?: string) => f.create("resourceclaims", "ResourceClaim", name, {
      devices: { requests: [{ name: "gpu", exactly: { deviceClassName: "gpu",
        ...(memory === undefined ? {} : { capacity: { requests: { memory } } }) } }] },
    }, "ns");
    await claim("one", "3Gi");
    await claim("two");
    await claim("too-large", "9Gi");
    for (const [name, bytes] of [["one", "4294967296"], ["two", "2147483648"]] as const) {
      const pod = f.pod(name, name), state = await f.allocator.listState();
      const plan = f.allocator.planForNode(pod, node, state);
      assert.equal(results(plan)?.[0]?.consumedCapacity?.memory, bytes);
      assert.ok(plan);
      await f.allocator.reserve(pod, plan, state);
    }
    assert.equal(f.allocator.planForNode(f.pod("too-large", "too-large"), node, await f.allocator.listState()), undefined);
  } finally { await f.store.close(); }
});

test("DRA selects devices using node expressions and rejects incomplete or invalid pools", async () => {
  const f = fixture();
  const east = { ...f.node("east", "east"), metadata: { name: "east", labels: { zone: "east", rank: "3" } } };
  const west = { ...f.node("west", "west"), metadata: { name: "west", labels: { zone: "west", rank: "1" } } };
  const pool = (name: string, count = 1) => ({ name, generation: 1, resourceSliceCount: count });
  try {
    await f.create("deviceclasses", "DeviceClass", "gpu", {});
    await f.create("resourceslices", "ResourceSlice", "selected", { driver: "example.com", pool: pool("selected"),
      perDeviceNodeSelection: true, devices: [
        { name: "east", nodeSelector: { nodeSelectorTerms: [{ matchExpressions: [
          { key: "rank", operator: "Gt", values: ["2"] }, { key: "zone", operator: "NotIn", values: ["west"] },
        ], matchFields: [{ key: "metadata.name", operator: "In", values: ["east"] }] }] } },
        { name: "west", nodeSelector: { nodeSelectorTerms: [{ matchExpressions: [{ key: "rank", operator: "Lt", values: ["2"] }] }] } },
        { name: "unreachable", nodeSelector: { nodeSelectorTerms: [{}] } },
      ] });
    await f.create("resourceslices", "ResourceSlice", "incomplete", { driver: "example.com", pool: pool("incomplete", 2),
      allNodes: true, devices: [{ name: "incomplete" }] });
    await f.create("resourceslices", "ResourceSlice", "mixed", { driver: "example.com", pool: pool("mixed"),
      allNodes: true, sharedCounters: [{ name: "set", counters: { units: { value: "1" } } }], devices: [{ name: "mixed" }] });
    await f.create("resourceslices", "ResourceSlice", "invalid", { driver: "example.com", pool: pool("invalid"), allNodes: true,
      devices: [
        { name: "missing-counter", consumesCounters: [{ counterSet: "missing", counters: { units: { value: "1" } } }] },
        { name: "bad-capacity", allowMultipleAllocations: true, capacity: { memory: { value: "invalid" } } },
        { name: "conflicting-policy", allowMultipleAllocations: true, capacity: { memory: {
          value: "10", requestPolicy: { validValues: ["1"], validRange: { min: "1" } },
        } } },
      ] });
    await f.create("resourceclaims", "ResourceClaim", "claim", { devices: {
      requests: [{ name: "gpu", exactly: { deviceClassName: "gpu" } }],
    } }, "ns");
    const state = await f.allocator.listState();
    assert.deepEqual(state.devices.map((device) => device.name), ["east", "west", "unreachable"]);
    assert.equal(state.sharedCountersByPool.has("example.com/mixed"), false);
    const selectedOn = (node: typeof east) => results(f.allocator.planForNode(f.pod("web", "claim"), node, state));
    assert.deepEqual(selectedOn(east)?.map((entry) => entry.device), ["east"]);
    assert.deepEqual(selectedOn(west)?.map((entry) => entry.device), ["west"]);
  } finally { await f.store.close(); }
});

test("DRA resolves template claims and detects changes before reserving", async () => {
  const f = fixture(), nodes = f.registry.getByPlural("nodes")!;
  const node = await f.store.create(nodes, f.node("worker", "east"));
  const claims = f.registry.getByPlural("resourceclaims", "resource.k8s.io", "v1")!;
  try {
    await f.create("deviceclasses", "DeviceClass", "gpu", {});
    await f.create("resourceslices", "ResourceSlice", "slice", { driver: "example.com",
      pool: { name: "pool", generation: 1, resourceSliceCount: 1 }, allNodes: true, devices: [{ name: "a" }] });
    await f.create("resourceclaims", "ResourceClaim", "claim", { devices: {
      requests: [{ name: "gpu", exactly: { deviceClassName: "gpu" } }],
    } }, "ns");
    const pod = { ...f.pod("web", "claim"), spec: { resourceClaims: [{ name: "template" }, { resourceClaimName: "claim" }] },
      status: { resourceClaimStatuses: [{ name: "template", resourceClaimName: "claim" }] } };
    const state = await f.allocator.listState(), plans = f.allocator.planForNode(pod, node, state);
    assert.ok(plans);
    assert.equal(plans.length, 1);
    assert.equal(f.allocator.planForNode({ ...pod, status: {} }, node, state), undefined);
    await assert.rejects(f.allocator.reserve(pod, [{ ...plans[0]!, allocation: undefined }], state), /lost its allocation/);
    let claim = (await f.store.get(claims, "ns", "claim"))!;
    claim = await f.store.update(claims, { ...claim, status: { allocation: {
      nodeSelector: { nodeSelectorTerms: [{ matchFields: [{ key: "metadata.name", operator: "In", values: ["other"] }] }] },
    } } }, claim.metadata.resourceVersion);
    await assert.rejects(f.allocator.reserve(pod, plans, state), /different node/);
    claim = await f.store.update(claims, { ...claim, status: { reservedFor: Array.from({ length: 256 }, (_, index) => ({
      resource: "pods", name: "pod-" + index, uid: "uid-" + index,
    })) } }, claim.metadata.resourceVersion);
    await assert.rejects(f.allocator.reserve(pod, plans, state), /reservation limit/);
    await f.store.delete(claims, "ns", "claim", claim.metadata.resourceVersion);
    await assert.rejects(f.allocator.reserve(pod, plans, state), /disappeared/);
  } finally { await f.store.close(); }
});

test("DRA rounds fractional capacity requests and validates policy defaults", async () => {
  const f = fixture(), node = f.node("worker", "east");
  const policies = [
    { name: "range", policy: { default: "0.3", validRange: { min: "0.1", max: "1", step: "0.2" } } },
    { name: "values", policy: { default: "4", validValues: ["8", "2", "4"] } },
    { name: "no-default", policy: { validRange: { min: "1", max: "8", step: "2" } } },
    { name: "bad-default", policy: { default: "0.2", validRange: { min: "0.1", max: "1", step: "0.2" } } },
  ];
  try {
    await f.create("deviceclasses", "DeviceClass", "gpu", {});
    await f.create("resourceslices", "ResourceSlice", "slice", {
      driver: "example.com", pool: { name: "pool", generation: 1, resourceSliceCount: 1 }, allNodes: true,
      devices: policies.map(({ name, policy }) => ({ name, allowMultipleAllocations: true,
        attributes: { "example.com/scenario": { string: name } }, capacity: { units: { value: "10", requestPolicy: policy } },
      })),
    });
    const cases = [
      ["range", undefined, "0.3"], ["range", "0.01", "0.1"], ["range", "0.11", "0.3"],
      ["range", "0.99", undefined], ["values", undefined, "4"], ["values", "3", "4"],
      ["values", "9", undefined], ["no-default", undefined, undefined], ["bad-default", undefined, undefined],
    ] as const;
    for (const [index, [scenario, requested, expected]] of cases.entries()) {
      const name = "claim-" + index;
      await f.create("resourceclaims", "ResourceClaim", name, { devices: { requests: [{ name: "gpu", exactly: {
        deviceClassName: "gpu", selectors: [{ cel: { expression: `device.attributes["example.com"].scenario == "${scenario}"` } }],
        ...(requested === undefined ? {} : { capacity: { requests: { units: requested } } }),
      } }] } }, "ns");
      const plan = f.allocator.planForNode(f.pod(name, name), node, await f.allocator.listState());
      if (expected === undefined) assert.equal(plan, undefined, name);
      else assert.equal(results(plan)?.[0]?.consumedCapacity?.units, expected, name);
    }
  } finally { await f.store.close(); }
});
