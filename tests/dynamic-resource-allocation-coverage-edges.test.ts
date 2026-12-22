import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../src/api/resources.js";
import type { KubernetesObject } from "../src/api/types.js";
import { DynamicResourceAllocator, type DynamicResourceClaimPlan } from "../src/scheduler/dynamic-resource-allocation.js";
import { MemoryObjectStore } from "../src/storage/memory-object-store.js";

type Value = Record<string, unknown>;

function fixture() {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const allocator = new DynamicResourceAllocator(store, registry);
  const resource = (plural: string) => registry.getByPlural(plural, "resource.k8s.io", "v1")!;
  const create = (plural: string, kind: string, name: string, spec: Value, namespace?: string) =>
    store.create(resource(plural), {
      apiVersion: "resource.k8s.io/v1",
      kind,
      metadata: { name, ...(namespace === undefined ? {} : { namespace }) },
      spec,
    });
  const node: KubernetesObject = {
    apiVersion: "v1",
    kind: "Node",
    metadata: { name: "worker", labels: { zone: "east", rank: "5" } },
  };
  const pod = (claim: string): KubernetesObject => ({
    apiVersion: "v1",
    kind: "Pod",
    metadata: { name: claim, namespace: "ns", uid: claim + "-uid" },
    spec: { resourceClaims: [{ name: "device", resourceClaimName: claim }] },
  });
  return { registry, store, allocator, create, node, pod };
}

test("DRA drops malformed resource pools and device records while retaining valid devices", async () => {
  const f = fixture();
  try {
    await f.create("deviceclasses", "DeviceClass", "gpu", {});
    await f.create("resourceslices", "ResourceSlice", "missing-pool", {
      driver: "example.com", devices: [{ name: "ignored" }],
    });
    await f.create("resourceslices", "ResourceSlice", "invalid-generation", {
      driver: "example.com", pool: { name: "invalid", generation: 1.5, resourceSliceCount: 1 },
      allNodes: true, devices: [{ name: "ignored" }],
    });
    await f.create("resourceslices", "ResourceSlice", "incomplete-pool", {
      driver: "example.com", pool: { name: "incomplete", generation: 1, resourceSliceCount: 2 },
      allNodes: true, devices: [{ name: "ignored" }],
    });
    await f.create("resourceslices", "ResourceSlice", "mixed", {
      driver: "example.com", pool: { name: "pool", generation: 1, resourceSliceCount: 1 }, allNodes: true,
      devices: [
        null,
        {},
        { name: "bad-counters", consumesCounters: "memory" },
        { name: "bad-capacity", capacity: [] },
        { name: "negative-capacity", capacity: { memory: { value: "-1" } } },
        { name: "exclusive-policy", capacity: { memory: { value: "4", requestPolicy: { default: "1" } } } },
        { name: "valid", capacity: { memory: { value: "4" } } },
      ],
    });

    await f.create("resourceclaims", "ResourceClaim", "request", {
      devices: { requests: [{ name: "gpu", exactly: { deviceClassName: "gpu" } }] },
    }, "ns");
    const state = await f.allocator.listState([f.node]);
    assert.deepEqual(state.devices.map(({ name }) => name), ["valid"]);
    assert.equal(state.sharedCountersByPool.has("example.com/pool"), true);
    const plan = f.allocator.planForNode(f.pod("request"), f.node, state);
    assert.equal((plan?.[0]?.allocation?.devices as Value | undefined)?.results instanceof Array, true);
  } finally {
    await f.store.close();
  }
});

test("DRA node selectors support label operators and metadata-name fields", async () => {
  const f = fixture();
  try {
    await f.create("deviceclasses", "DeviceClass", "gpu", {});
    await f.create("resourceslices", "ResourceSlice", "slice", {
      driver: "example.com", pool: { name: "pool", generation: 1, resourceSliceCount: 1 }, perDeviceNodeSelection: true,
      devices: [{
        name: "selected",
        nodeSelector: { nodeSelectorTerms: [
          null,
          { matchFields: [{ key: "other", operator: "In", values: ["worker"] }] },
          { matchExpressions: [
            { key: "zone", operator: "In", values: ["east", 3] },
            { key: "zone", operator: "NotIn", values: ["west"] },
            { key: "zone", operator: "Exists" },
            { key: "absent", operator: "DoesNotExist" },
            { key: "rank", operator: "Gt", values: ["4"] },
            { key: "rank", operator: "Lt", values: ["6"] },
          ], matchFields: [{ key: "metadata.name", operator: "In", values: ["worker"] }] },
        ] },
      }],
    });
    await f.create("resourceclaims", "ResourceClaim", "request", {
      devices: { requests: [{ name: "gpu", exactly: { deviceClassName: "gpu" } }] },
    }, "ns");

    const state = await f.allocator.listState([f.node, { apiVersion: "v1", kind: "Node", metadata: { labels: { zone: "east" } } }]);
    assert.deepEqual(state.devices[0]?.eligibleNodes, new Set(["worker"]));
    assert.ok(f.allocator.planForNode(f.pod("request"), f.node, state));
    assert.equal(f.allocator.planForNode(f.pod("request"), { apiVersion: "v1", kind: "Node", metadata: {} }, state), undefined);
  } finally {
    await f.store.close();
  }
});

test("DRA rejects malformed CEL selectors and requires each device taint to be tolerated", async (context) => {
  const f = fixture();
  try {
    await f.create("deviceclasses", "DeviceClass", "gpu", {
      selectors: [{ cel: { expression: 'device.driver == "example.com"' } }],
    });
    await f.create("resourceslices", "ResourceSlice", "slice", {
      driver: "example.com", pool: { name: "pool", generation: 1, resourceSliceCount: 1 }, allNodes: true,
      devices: [{ name: "selected", taints: [
        { key: "maintenance", value: "yes", effect: "NoSchedule" },
        { key: "drain", effect: "NoExecute" },
        { key: "advisory", effect: "None" },
      ], attributes: { "example.com/model": { string: "blue" } } }],
    });
    const cases: Array<{ name: string; selectors: unknown[]; tolerations: unknown[]; succeeds: boolean }> = [
      { name: "matching selector and tolerations", selectors: [{ cel: { expression: 'device.attributes["example.com"].model == "blue"' } }],
        tolerations: [
          { key: "maintenance", value: "yes", operator: "Equal", effect: "NoSchedule" },
          { key: "drain", operator: "Exists", effect: "NoExecute" },
        ], succeeds: true },
      { name: "malformed selector", selectors: [{}], tolerations: [
        { key: "maintenance", value: "yes" }, { key: "drain", operator: "Exists" },
      ], succeeds: false },
      { name: "invalid CEL expression", selectors: [{ cel: { expression: "device." } }], tolerations: [
        { key: "maintenance", value: "yes" }, { key: "drain", operator: "Exists" },
      ], succeeds: false },
      { name: "false CEL expression", selectors: [{ cel: { expression: "false" } }], tolerations: [
        { key: "maintenance", value: "yes" }, { key: "drain", operator: "Exists" },
      ], succeeds: false },
      { name: "wrong effect", selectors: [], tolerations: [
        { key: "maintenance", value: "yes", effect: "NoExecute" }, { key: "drain", operator: "Exists" },
      ], succeeds: false },
      { name: "unsupported toleration operator", selectors: [], tolerations: [
        { key: "maintenance", value: "yes", operator: "Prefix" }, { key: "drain", operator: "Exists" },
      ], succeeds: false },
    ];
    for (const scenario of cases) await context.test(scenario.name, async () => {
      await f.create("resourceclaims", "ResourceClaim", scenario.name.replaceAll(" ", "-"), {
        devices: { requests: [{ name: "gpu", exactly: {
          deviceClassName: "gpu", selectors: scenario.selectors, tolerations: scenario.tolerations,
        } }] },
      }, "ns");
      const workload = f.pod(scenario.name.replaceAll(" ", "-"));
      const state = await f.allocator.listState([f.node]);
      const plan = f.allocator.planForNode(workload, f.node, state);
      assert.equal(plan !== undefined, scenario.succeeds);
    });
  } finally {
    await f.store.close();
  }
});

test("DRA reservation handles stale claims, node changes, and duplicate reservations", async (context) => {
  const cases: Array<{ name: string; run: (f: ReturnType<typeof fixture>) => Promise<void> }> = [
    {
      name: "missing Pod identity",
      run: async (f) => {
        const state = await f.allocator.listState([]);
        const plan = { claim: { metadata: {} }, nodeName: "worker" } as DynamicResourceClaimPlan;
        await assert.rejects(f.allocator.reserve({ metadata: {} } as KubernetesObject, [plan], state), /identity is required/);
      },
    },
    {
      name: "missing ResourceClaim name",
      run: async (f) => {
        const state = await f.allocator.listState([]);
        const plan = { claim: { metadata: {} }, nodeName: "worker" } as DynamicResourceClaimPlan;
        await assert.rejects(f.allocator.reserve(f.pod("claim"), [plan], state), /ResourceClaim name is required/);
      },
    },
    {
      name: "claim disappeared before reservation",
      run: async (f) => {
        const state = await f.allocator.listState([]);
        const plan = {
          claim: { metadata: { name: "gone", namespace: "ns" } },
          nodeName: "worker",
          allocation: { devices: { results: [] } },
        } as DynamicResourceClaimPlan;
        await assert.rejects(f.allocator.reserve(f.pod("gone"), [plan], state), /disappeared during scheduling/);
      },
    },
    {
      name: "node disappeared before reservation",
      run: async (f) => {
        const claim = await f.create("resourceclaims", "ResourceClaim", "claim", {}, "ns");
        const plan: DynamicResourceClaimPlan = { claim, nodeName: "gone", allocation: { devices: { results: [] } } };
        await assert.rejects(f.allocator.reserve(f.pod("claim"), [plan], await f.allocator.listState([])), /Node gone disappeared/);
      },
    },
    {
      name: "allocation was lost before binding",
      run: async (f) => {
        await f.store.create(f.registry.getByPlural("nodes")!, f.node);
        const claim = await f.create("resourceclaims", "ResourceClaim", "claim", {}, "ns");
        const plan: DynamicResourceClaimPlan = { claim, nodeName: "worker" };
        await assert.rejects(f.allocator.reserve(f.pod("claim"), [plan], await f.allocator.listState([f.node])), /lost its allocation/);
      },
    },
    {
      name: "reservation limit is enforced",
      run: async (f) => {
        await f.store.create(f.registry.getByPlural("nodes")!, f.node);
        const claim = await f.create("resourceclaims", "ResourceClaim", "claim", {}, "ns");
        claim.status = { reservedFor: Array.from({ length: 256 }, (_, index) => ({ uid: `existing-${index}` })) };
        const saved = await f.store.update(f.registry.getByPlural("resourceclaims", "resource.k8s.io", "v1")!, claim,
          claim.metadata.resourceVersion);
        const plan: DynamicResourceClaimPlan = { claim: saved, nodeName: "worker", allocation: { devices: { results: [] } } };
        await assert.rejects(f.allocator.reserve(f.pod("claim"), [plan], await f.allocator.listState([f.node])), /reservation limit/);
      },
    },
    {
      name: "same Pod reservation is idempotent",
      run: async (f) => {
        await f.store.create(f.registry.getByPlural("nodes")!, f.node);
        const claim = await f.create("resourceclaims", "ResourceClaim", "claim", {}, "ns");
        claim.status = { allocation: { devices: { results: [] } }, reservedFor: [
          { resource: "pods", name: "claim", uid: "claim-uid" },
        ] };
        await f.store.update(f.registry.getByPlural("resourceclaims", "resource.k8s.io", "v1")!, claim,
          claim.metadata.resourceVersion);
        const plan: DynamicResourceClaimPlan = { claim, nodeName: "worker" };
        const state = await f.allocator.listState([f.node]);
        await f.allocator.reserve(f.pod("claim"), [plan], state);
        assert.equal(state.claimsByKey.get("ns/claim")?.status?.allocation !== undefined, true);
      },
    },
    {
      name: "allocation assigned to a different node is rejected",
      run: async (f) => {
        await f.store.create(f.registry.getByPlural("nodes")!, f.node);
        const claim = await f.create("resourceclaims", "ResourceClaim", "claim", {}, "ns");
        claim.status = { allocation: { devices: { results: [] }, nodeSelector: { nodeSelectorTerms: [
          { matchFields: [{ key: "metadata.name", operator: "In", values: ["other"] }] },
        ] } } };
        await f.store.update(f.registry.getByPlural("resourceclaims", "resource.k8s.io", "v1")!, claim,
          claim.metadata.resourceVersion);
        const plan: DynamicResourceClaimPlan = { claim, nodeName: "worker" };
        await assert.rejects(f.allocator.reserve(f.pod("claim"), [plan], await f.allocator.listState([f.node])), /different node/);
      },
    },
    {
      name: "generated claim plans require mappings",
      run: async (f) => {
        const state = await f.allocator.listState([]);
        const plan: DynamicResourceClaimPlan = {
          claim: { metadata: { name: "generated", namespace: "ns" }, spec: {} },
          nodeName: "worker",
          generatedExtendedResourceClaim: true,
          allocation: { devices: { results: [] } },
          requestMappings: [],
        };
        await assert.rejects(f.allocator.reserve(f.pod("generated"), [plan], state), /requires an allocation and request mappings/);
      },
    },
    {
      name: "a Pod cannot reserve two generated claims",
      run: async (f) => {
        const state = await f.allocator.listState([]);
        const makePlan = (name: string): DynamicResourceClaimPlan => ({
          claim: { metadata: { name, namespace: "ns" } },
          nodeName: "worker",
          generatedExtendedResourceClaim: true,
        });
        await assert.rejects(f.allocator.reserve(f.pod("generated"), [makePlan("one"), makePlan("two")], state),
          /only one generated extended ResourceClaim/);
      },
    },
  ];

  for (const scenario of cases) await context.test(scenario.name, async () => {
    const f = fixture();
    try {
      await scenario.run(f);
    } finally {
      await f.store.close();
    }
  });
});

test("DRA admin access may reuse an allocated device and is recorded in the result", async () => {
  const f = fixture();
  try {
    await f.store.create(f.registry.getByPlural("nodes")!, f.node);
    await f.create("deviceclasses", "DeviceClass", "gpu", {});
    await f.create("resourceslices", "ResourceSlice", "slice", {
      driver: "example.com", pool: { name: "pool", generation: 1, resourceSliceCount: 1 }, allNodes: true,
      devices: [{ name: "shared" }],
    });
    const createClaim = (name: string, adminAccess?: boolean) => f.create("resourceclaims", "ResourceClaim", name, {
      devices: { requests: [{ name: "gpu", exactly: { deviceClassName: "gpu", ...(adminAccess ? { adminAccess: true } : {}) } }] },
    }, "ns");
    await createClaim("owner");
    const ownerPod = f.pod("owner");
    const ownerState = await f.allocator.listState([f.node]);
    const ownerPlan = f.allocator.planForNode(ownerPod, f.node, ownerState);
    assert.ok(ownerPlan);
    await f.allocator.reserve(ownerPod, ownerPlan, ownerState);

    await createClaim("observer", true);
    const observerPlan = f.allocator.planForNode(f.pod("observer"), f.node, await f.allocator.listState([f.node]));
    const results = observerPlan?.[0]?.allocation?.devices as { results?: Array<Value> } | undefined;
    assert.equal(results?.results?.[0]?.device, "shared");
    assert.equal(results?.results?.[0]?.adminAccess, true);
  } finally {
    await f.store.close();
  }
});

test("DRA validates shared-capacity requests and uses the capacity default", async (context) => {
  const f = fixture();
  try {
    await f.create("deviceclasses", "DeviceClass", "gpu", {});
    await f.create("resourceslices", "ResourceSlice", "slice", {
      driver: "example.com", pool: { name: "pool", generation: 1, resourceSliceCount: 1 }, allNodes: true,
      devices: [{ name: "shared", allowMultipleAllocations: true, capacity: {
        memory: { value: "4", requestPolicy: { default: "1", validRange: { min: "1", max: "4", step: "1" } } },
      } }],
    });
    const cases: Array<{ name: string; capacity?: unknown; succeeds: boolean }> = [
      { name: "capacity defaults to the request policy", succeeds: true },
      { name: "explicit capacity is accepted", capacity: { requests: { memory: "2" } }, succeeds: true },
      { name: "numeric capacity is accepted", capacity: { requests: { memory: 2 } }, succeeds: true },
      { name: "malformed capacity request map", capacity: { requests: [] }, succeeds: false },
      { name: "unknown capacity name", capacity: { requests: { storage: "1" } }, succeeds: false },
      { name: "malformed quantity", capacity: { requests: { memory: "large" } }, succeeds: false },
      { name: "negative quantity", capacity: { requests: { memory: "-1" } }, succeeds: false },
      { name: "request exceeds the device limit", capacity: { requests: { memory: "5" } }, succeeds: false },
    ];
    for (const [index, scenario] of cases.entries()) await context.test(scenario.name, async () => {
      const name = `capacity-${index}`;
      await f.create("resourceclaims", "ResourceClaim", name, {
        devices: { requests: [{ name: "gpu", exactly: {
          deviceClassName: "gpu", ...(scenario.capacity === undefined ? {} : { capacity: scenario.capacity }),
        } }] },
      }, "ns");
      const plan = f.allocator.planForNode(f.pod(name), f.node, await f.allocator.listState([f.node]));
      assert.equal(plan !== undefined, scenario.succeeds);
      if (scenario.succeeds) {
        const results = plan?.[0]?.allocation?.devices as { results?: Array<Value> } | undefined;
        assert.equal((results?.results?.[0]?.consumedCapacity as Value | undefined)?.memory,
          scenario.capacity === undefined ? "1" : "2");
      }
    });
  } finally {
    await f.store.close();
  }
});

test("DRA bounds cached selector expressions and rejects oversized expressions", async () => {
  const f = fixture();
  try {
    await f.create("deviceclasses", "DeviceClass", "gpu", {});
    await f.create("resourceslices", "ResourceSlice", "slice", {
      driver: "example.com", pool: { name: "pool", generation: 1, resourceSliceCount: 1 }, allNodes: true,
      devices: [{ name: "selected" }],
    });
    for (let index = 0; index < 514; index++) {
      const expression = `device.driver == "cache-driver-${index}"`;
      await f.create("resourceclaims", "ResourceClaim", `cache-${index}`, {
        devices: { requests: [{ name: "gpu", exactly: {
          deviceClassName: "gpu", selectors: [{ cel: { expression } }],
        } }] },
      }, "ns");
    }
    const state = await f.allocator.listState([f.node]);
    for (let index = 0; index < 514; index++) {
      const plan = f.allocator.planForNode(f.pod(`cache-${index}`), f.node, state);
      assert.equal(plan, undefined);
    }

    await f.create("resourceclaims", "ResourceClaim", "oversized", {
      devices: { requests: [{ name: "gpu", exactly: {
        deviceClassName: "gpu", selectors: [{ cel: { expression: "x".repeat(8_193) } }],
      } }] },
    }, "ns");
    const oversized = f.allocator.planForNode(f.pod("oversized"), f.node, state);
    assert.equal(oversized, undefined);
  } finally {
    await f.store.close();
  }
});

test("DRA cleanup preserves status from a replacement Pod and clears stale claim references", async (context) => {
  const claimResource = (f: ReturnType<typeof fixture>) => f.registry.getByPlural("resourceclaims", "resource.k8s.io", "v1")!;
  const podResource = (f: ReturnType<typeof fixture>) => f.registry.getByPlural("pods")!;
  const generatedClaim = (name: string, podUid: string): KubernetesObject => ({
    apiVersion: "resource.k8s.io/v1",
    kind: "ResourceClaim",
    metadata: {
      name,
      namespace: "ns",
      annotations: { "resource.kubernetes.io/extended-resource-claim": "true" },
      ownerReferences: [{ apiVersion: "v1", kind: "Pod", name: "web", uid: podUid, controller: true }],
    },
    spec: {},
  });
  const cases: Array<{ name: string; run: (f: ReturnType<typeof fixture>) => Promise<void> }> = [
    {
      name: "stale state entry clears the matching Pod status",
      run: async (f) => {
        const pod = await f.store.create(podResource(f), {
          apiVersion: "v1", kind: "Pod",
          metadata: { name: "web", namespace: "ns", uid: "pod-uid" },
          status: { extendedResourceClaimStatus: { resourceClaimName: "generated" } },
        });
        const state = await f.allocator.listState([]);
        state.claimsByKey.set("ns/generated", generatedClaim("generated", "pod-uid"));
        assert.equal(await f.allocator.cleanupStaleExtendedResourceClaim(pod, state), true);
        assert.equal(state.claimsByKey.has("ns/generated"), false);
        assert.equal((await f.store.get(podResource(f), "ns", "web"))?.status?.extendedResourceClaimStatus, undefined);
      },
    },
    {
      name: "replacement Pod status is left untouched",
      run: async (f) => {
        const stalePod: KubernetesObject = {
          apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "ns", uid: "old-uid" },
        };
        await f.store.create(podResource(f), {
          apiVersion: "v1", kind: "Pod",
          metadata: { name: "web", namespace: "ns", uid: "new-uid" },
          status: { extendedResourceClaimStatus: { resourceClaimName: "generated" } },
        });
        await f.store.create(claimResource(f), generatedClaim("generated", "old-uid"));
        const state = await f.allocator.listState([]);
        assert.equal(await f.allocator.cleanupStaleExtendedResourceClaim(stalePod, state), true);
        assert.equal(await f.store.get(claimResource(f), "ns", "generated"), undefined);
        assert.deepEqual((await f.store.get(podResource(f), "ns", "web"))?.status?.extendedResourceClaimStatus,
          { resourceClaimName: "generated" });
      },
    },
    {
      name: "a claim whose owner changed is retained",
      run: async (f) => {
        const oldStateClaim = generatedClaim("generated", "old-uid");
        await f.store.create(claimResource(f), generatedClaim("generated", "new-owner"));
        const state = await f.allocator.listState([]);
        state.claimsByKey.set("ns/generated", oldStateClaim);
        const stalePod: KubernetesObject = {
          apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "ns", uid: "old-uid" },
        };
        assert.equal(await f.allocator.cleanupStaleExtendedResourceClaim(stalePod, state), false);
        assert.ok(await f.store.get(claimResource(f), "ns", "generated"));
      },
    },
    {
      name: "missing Pod identity has no cleanup effect",
      run: async (f) => {
        const state = await f.allocator.listState([]);
        assert.equal(await f.allocator.cleanupStaleExtendedResourceClaim({ metadata: { name: "web" } } as KubernetesObject, state), false);
      },
    },
  ];
  for (const scenario of cases) await context.test(scenario.name, async () => {
    const f = fixture();
    try {
      await scenario.run(f);
    } finally {
      await f.store.close();
    }
  });
});

test("DRA extended resources skip ambiguous classes and already-advertised node capacity", async () => {
  const f = fixture();
  try {
    await f.create("deviceclasses", "DeviceClass", "gpu-one", { extendedResourceName: "example.com/gpu" });
    await f.create("deviceclasses", "DeviceClass", "gpu-two", { extendedResourceName: "example.com/gpu" });
    await f.create("deviceclasses", "DeviceClass", "fpga", { extendedResourceName: "example.com/fpga" });
    const workload = await f.store.create(f.registry.getByPlural("pods")!, {
      apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "ns", uid: "web-uid" },
      spec: { containers: [{ name: "main", resources: { requests: { "example.com/fpga": "1", "example.com/gpu": "1" } } }] },
    });
    const node: KubernetesObject = {
      ...f.node,
      status: { capacity: { "example.com/fpga": "1" } },
    };
    const plans = f.allocator.planForNode(workload, node, await f.allocator.listState([node]));
    assert.deepEqual(plans, []);
  } finally {
    await f.store.close();
  }
});

test("DRA rejects invalid request modes, counts, alternatives, and device classes", async (context) => {
  const f = fixture();
  try {
    await f.create("deviceclasses", "DeviceClass", "gpu", {});
    await f.create("resourceslices", "ResourceSlice", "slice", {
      driver: "example.com", pool: { name: "pool", generation: 1, resourceSliceCount: 1 }, allNodes: true,
      devices: [{ name: "selected" }],
    });
    const requests: Array<{ name: string; value: unknown }> = [
      { name: "missing-request-name", value: { exactly: { deviceClassName: "gpu" } } },
      { name: "missing-request-mode", value: { name: "gpu" } },
      { name: "unnamed-alternatives", value: { name: "gpu", firstAvailable: [null, {}, { deviceClassName: "gpu" }] } },
      { name: "unknown-allocation-mode", value: { name: "gpu", exactly: { deviceClassName: "gpu", allocationMode: "Other" } } },
      { name: "zero-count", value: { name: "gpu", exactly: { deviceClassName: "gpu", count: 0 } } },
      { name: "fractional-count", value: { name: "gpu", exactly: { deviceClassName: "gpu", count: 1.5 } } },
      { name: "unsafe-count", value: { name: "gpu", exactly: { deviceClassName: "gpu", count: Number.MAX_SAFE_INTEGER + 1 } } },
      { name: "unknown-class", value: { name: "gpu", exactly: { deviceClassName: "missing" } } },
    ];
    for (const scenario of requests) await context.test(scenario.name, async () => {
      const name = `invalid-${scenario.name}`;
      await f.create("resourceclaims", "ResourceClaim", name, { devices: { requests: [scenario.value] } }, "ns");
      const plan = f.allocator.planForNode(f.pod(name), f.node, await f.allocator.listState([f.node]));
      assert.equal(plan, undefined);
    });
  } finally {
    await f.store.close();
  }
});

test("DRA distinguishes per-device node placement from devices with no placement", async () => {
  const f = fixture();
  try {
    await f.create("deviceclasses", "DeviceClass", "gpu", {});
    await f.create("resourceslices", "ResourceSlice", "slice", {
      driver: "example.com", pool: { name: "pool", generation: 1, resourceSliceCount: 1 }, perDeviceNodeSelection: true,
      devices: [
        { name: "named", nodeName: "worker" },
        { name: "all-nodes", allNodes: true },
        { name: "unplaced" },
      ],
    });
    await f.create("resourceclaims", "ResourceClaim", "request", {
      devices: { requests: [{ name: "gpu", exactly: { deviceClassName: "gpu", count: 2 } }] },
    }, "ns");
    const anonymousNode: KubernetesObject = { apiVersion: "v1", kind: "Node", metadata: { labels: { zone: "east" } } };
    const state = await f.allocator.listState([f.node, anonymousNode]);
    assert.deepEqual(state.devices.map(({ name, eligibleNodes }) => [name, [...eligibleNodes].sort()]), [
      ["all-nodes", ["worker"]],
      ["named", ["worker"]],
      ["unplaced", []],
    ]);
    const plan = f.allocator.planForNode(f.pod("request"), f.node, state);
    const results = plan?.[0]?.allocation?.devices as { results?: Array<Value> } | undefined;
    assert.deepEqual(results?.results?.map(({ device }) => device), ["all-nodes", "named"]);
  } finally {
    await f.store.close();
  }
});

test("DRA declines to plan when a persisted allocation exceeds the device capacity", async () => {
  const f = fixture();
  try {
    await f.create("deviceclasses", "DeviceClass", "gpu", {});
    await f.create("resourceslices", "ResourceSlice", "slice", {
      driver: "example.com", pool: { name: "pool", generation: 1, resourceSliceCount: 1 }, allNodes: true,
      devices: [{ name: "shared", allowMultipleAllocations: true, capacity: { memory: { value: "4" } } }],
    });
    const invalidAllocation = { devices: { results: [{
      driver: "example.com", pool: "pool", device: "shared", shareID: "persisted-share", consumedCapacity: { unknown: "1" },
    }] } };
    const request = { devices: { requests: [{ name: "gpu", exactly: { deviceClassName: "gpu" } }] } };
    const unrelated = await f.create("resourceclaims", "ResourceClaim", "unrelated-invalid", request, "ns");
    unrelated.status = { allocation: invalidAllocation };
    await f.store.update(f.registry.getByPlural("resourceclaims", "resource.k8s.io", "v1")!, unrelated,
      unrelated.metadata.resourceVersion);
    await f.create("resourceclaims", "ResourceClaim", "request", request, "ns");
    const state = await f.allocator.listState([f.node]);
    assert.equal(f.allocator.planForNode(f.pod("request"), f.node, state), undefined);

    const ownClaim = await f.create("resourceclaims", "ResourceClaim", "own-invalid", {
      ...request, allocation: invalidAllocation,
    }, "ns");
    ownClaim.status = { allocation: invalidAllocation };
    await f.store.update(f.registry.getByPlural("resourceclaims", "resource.k8s.io", "v1")!, ownClaim,
      ownClaim.metadata.resourceVersion);
    const ownState = await f.allocator.listState([f.node]);
    assert.equal(f.allocator.planForNode(f.pod("own-invalid"), f.node, ownState), undefined);
  } finally {
    await f.store.close();
  }
});

test("DRA remains idle when its optional resource APIs are unavailable", async () => {
  const store = new MemoryObjectStore();
  const registry = new ResourceRegistry();
  const unavailable = new Set(["resourceclaims", "deviceclasses", "resourceslices", "devicetaintrules"]);
  const partialRegistry = new Proxy(registry, {
    get(target, property, receiver) {
      if (property === "getByPlural") {
        return (plural: string, group?: string, version?: string) => unavailable.has(plural)
          ? undefined
          : target.getByPlural(plural, group, version);
      }
      return Reflect.get(target, property, receiver) as unknown;
    },
  });
  const allocator = new DynamicResourceAllocator(store, partialRegistry);
  try {
    assert.deepEqual(allocator.watchedResources(), []);
    const state = await allocator.listState([]);
    assert.deepEqual(state.devices, []);
    assert.equal(state.claimsByKey.size, 0);
    assert.equal(allocator.planForNode({ apiVersion: "v1", kind: "Pod", metadata: { name: "consumer" },
      spec: { resourceClaims: [{ name: "device", resourceClaimName: "missing" }] } },
    { apiVersion: "v1", kind: "Node", metadata: { name: "worker" } }, state), undefined);
  } finally {
    await store.close();
  }
});

test("DRA backtracking enforces shared and distinct attribute constraints", async () => {
  const f = fixture();
  try {
    await f.create("deviceclasses", "DeviceClass", "gpu", {});
    await f.create("resourceslices", "ResourceSlice", "slice", {
      driver: "example.com", pool: { name: "pool", generation: 1, resourceSliceCount: 1 }, allNodes: true,
      devices: [
        { name: "red", attributes: { "example.com/model": { string: "red" }, "example.com/rack": { string: "same" } } },
        { name: "blue", attributes: { "example.com/model": { string: "blue" }, "example.com/rack": { string: "same" } } },
      ],
    });
    const cases = [
      { name: "different-values", constraint: { requests: ["first", "second"], matchAttribute: "example.com/model" } },
      { name: "duplicate-values", constraint: { requests: ["first", "second"], distinctAttribute: "example.com/rack" } },
      { name: "missing-value", constraint: { requests: ["first"], matchAttribute: "example.com/missing" } },
    ];
    for (const scenario of cases) {
      const claimName = `constraint-${scenario.name}`;
      await f.create("resourceclaims", "ResourceClaim", claimName, { devices: {
        requests: ["first", "second"].map((name) => ({ name, exactly: { deviceClassName: "gpu" } })),
        constraints: [scenario.constraint],
      } }, "ns");
      assert.equal(f.allocator.planForNode(f.pod(claimName), f.node, await f.allocator.listState([f.node])), undefined);
    }
  } finally {
    await f.store.close();
  }
});

test("DRA keeps only the newest complete device pool and rejects inconsistent counters", async () => {
  const f = fixture();
  try {
    await f.create("resourceslices", "ResourceSlice", "generation-current", {
      driver: "example.com", pool: { name: "generation", generation: 2, resourceSliceCount: 1 }, allNodes: true,
      devices: [{ name: "current-device" }],
    });
    await f.create("resourceslices", "ResourceSlice", "generation-old", {
      driver: "example.com", pool: { name: "generation", generation: 1, resourceSliceCount: 1 }, allNodes: true,
      devices: [{ name: "old-device" }],
    });
    await f.create("resourceslices", "ResourceSlice", "duplicate-a", {
      driver: "example.com", pool: { name: "duplicate", generation: 1, resourceSliceCount: 2 }, allNodes: true,
      devices: [{ name: "duplicate-device" }],
    });
    await f.create("resourceslices", "ResourceSlice", "duplicate-b", {
      driver: "example.com", pool: { name: "duplicate", generation: 1, resourceSliceCount: 2 }, allNodes: true,
      devices: [{ name: "duplicate-device" }],
    });
    await f.create("resourceslices", "ResourceSlice", "invalid-counters", {
      driver: "example.com", pool: { name: "invalid-counters", generation: 1, resourceSliceCount: 1 },
      sharedCounters: [{ name: "set", counters: { memory: { value: "invalid" } } }],
    });
    await f.create("resourceslices", "ResourceSlice", "mixed-counters-and-devices", {
      driver: "example.com", pool: { name: "mixed", generation: 1, resourceSliceCount: 1 }, allNodes: true,
      sharedCounters: [{ name: "set", counters: {} }], devices: [{ name: "ignored" }],
    });

    const state = await f.allocator.listState([f.node]);
    assert.deepEqual(state.devices.map(({ name }) => name).sort(), ["current-device", "duplicate-device"]);
    assert.equal(state.sharedCountersByPool.has("example.com/invalid-counters"), false);
    assert.equal(state.sharedCountersByPool.has("example.com/mixed"), false);
  } finally {
    await f.store.close();
  }
});
