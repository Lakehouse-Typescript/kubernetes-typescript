import assert from "node:assert/strict";
import test from "node:test";
import type { HostPortReservation } from "../../../src/api/pod-host-ports.js";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { DefaultScheduler } from "../../../src/scheduler/default-scheduler.js";
import type { DynamicResourceAllocationState, DynamicResourceAllocator } from "../../../src/scheduler/dynamic-resource-allocation.js";
import type { SchedulerProfile } from "../../../src/scheduler/scheduler-config.js";
import type { VolumeSchedulingState } from "../../../src/scheduler/scheduler-volume-filters.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

interface Candidate {
  name: string;
  resourceScore: number;
  requested: Map<string, bigint>;
}

interface SchedulerInternals {
  profileFor(pod: KubernetesObject): SchedulerProfile;
  dynamicResourceAllocator: DynamicResourceAllocator;
  candidatesForPod(
    pod: KubernetesObject, pods: KubernetesObject[], nodes: KubernetesObject[], namespaces: KubernetesObject[],
    usage: Map<string, Map<string, bigint>>, ports: Map<string, HostPortReservation[]>,
    storage: VolumeSchedulingState & { capacities: KubernetesObject[]; assumedVolumeClaims: Map<string, string> },
    dynamic: DynamicResourceAllocationState,
    selectors: { services: KubernetesObject[]; replicationControllers: KubernetesObject[]; replicaSets: KubernetesObject[]; statefulSets: KubernetesObject[] },
    allCandidates: boolean, allowedNodes?: Set<string>, rejections?: Set<string>,
  ): Promise<Candidate[]>;
}

function node(name: string, features: string[] = [], gpu?: string): KubernetesObject {
  return { apiVersion: "v1", kind: "Node", metadata: { name }, status: {
    allocatable: { cpu: "4", memory: "8Gi", pods: "100", ...(gpu === undefined ? {} : { "example.com/gpu": gpu }) },
    declaredFeatures: features,
  } };
}

function pod(spec: Record<string, unknown>): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { name: "pending", namespace: "default", uid: "pending" },
    spec: { containers: [{ name: "app" }], ...spec } };
}

function fixture() {
  const store = new MemoryObjectStore();
  const scheduler = new DefaultScheduler(store, new ResourceRegistry()) as unknown as SchedulerInternals;
  const storage = { claimsByKey: new Map(), volumesByName: new Map(), storageClassesByName: new Map(),
    csiDriversByName: new Map(), csiNodesByName: new Map(), volumeAttachments: [], capacities: [], assumedVolumeClaims: new Map() };
  const dynamic: DynamicResourceAllocationState = { claimsByKey: new Map(), deviceClassesByName: new Map(),
    deviceClassesByExtendedResourceName: new Map(), devices: [], devicesById: new Map(), incompletePools: [], sharedCountersByPool: new Map() };
  const selectors = { services: [], replicationControllers: [], replicaSets: [], statefulSets: [] };
  const candidates = (
    pending: KubernetesObject, nodes: KubernetesObject[], rejections?: Set<string>, allowedNodes?: Set<string>, pods: KubernetesObject[] = [],
  ) => scheduler.candidatesForPod(pending, pods, nodes, [], new Map(), new Map(), storage, dynamic, selectors,
    true, allowedNodes, rejections);
  return { store, scheduler, candidates };
}

test("candidate passes honor declared features and current plugin settings", async () => {
  const f = fixture();
  const restart = "RestartAllContainersOnContainerExits", mount = "VolumeBindMountOptions";
  const nodes = [node("plain"), node("restart", [restart]), node("mount", [mount]), node("both", [restart, mount]),
    node("host", ["UserNamespacesHostNetworkSupport"])];
  const container = { name: "app", restartPolicyRules: [{ action: "RestartAllContainers" }],
    volumeMounts: [{ name: "data", mountPath: "/data", bindMountOptions: ["rbind"] }] };
  const pending = pod({ containers: [container] });
  try {
    const names = async (item: KubernetesObject) => (await f.candidates(item, nodes)).map((candidate) => candidate.name).sort();
    assert.deepEqual(await names(pending), ["both"]);
    assert.deepEqual(await names(pod({ containers: [{ ...container, volumeMounts: [] }] })), ["both", "restart"]);
    assert.deepEqual(await names(pod({ hostNetwork: true, hostUsers: false })), ["host"]);
    assert.equal((await names(pod({}))).length, nodes.length);

    const profile = f.scheduler.profileFor(pending), plugins = profile.plugins!;
    profile.plugins = { ...plugins, filter: plugins.filter.filter(({ name }) => name !== "NodeDeclaredFeatures") };
    assert.equal((await names(pending)).length, nodes.length);
    profile.plugins = plugins;
    assert.deepEqual(await names(pending), ["both"]);

    profile.scoreWeights = { ...profile.scoreWeights, NodeResourcesFit: 0 };
    const expensive = pod({ containers: [{ name: "app", resources: { requests: { cpu: "8" } } }] });
    const rejected = new Set<string>();
    assert.deepEqual(await f.candidates(expensive, nodes, rejected), []);
    assert.ok(rejected.has("NodeResourcesFit"));
    profile.plugins = { ...plugins, filter: plugins.filter.filter(({ name }) => name !== "NodeResourcesFit") };
    const unfiltered = await f.candidates(expensive, nodes);
    assert.equal(unfiltered.length, nodes.length);
    assert.ok(unfiltered.every((candidate) => candidate.resourceScore === 0));
  } finally { await f.store.close(); }
});

test("generated resource claims leave other candidate request vectors intact", async (context) => {
  const f = fixture();
  const claim: KubernetesObject = { apiVersion: "resource.k8s.io/v1", kind: "ResourceClaim", metadata: { name: "generated" } };
  context.mock.method(f.scheduler.dynamicResourceAllocator, "planForNode", (_pod: KubernetesObject, candidate: KubernetesObject) => candidate.metadata.name === "delegated"
    ? [{ claim, nodeName: "delegated", generatedExtendedResourceClaim: true, requestMappings: [{ resourceName: "example.com/gpu" }] }]
    : []);
  try {
    const pending = pod({ containers: [{ name: "app", resources: { requests: { cpu: "1", "example.com/gpu": "1" } } }] });
    const rejected = new Set<string>();
    const result = await f.candidates(pending, [node("delegated"), node("plain"), node("native", [], "2")], rejected);
    const byName = new Map(result.map((candidate) => [candidate.name, candidate.requested]));
    assert.deepEqual([...byName.keys()].sort(), ["delegated", "native"]);
    assert.equal(byName.get("delegated")?.get("example.com/gpu"), undefined);
    assert.equal(byName.get("native")?.get("example.com/gpu"), 1n);
    assert.ok(rejected.has("NodeResourcesFit"));
  } finally { await f.store.close(); }
});

test("candidate filtering handles missing node names and plugin-specific resource rejection", async (context) => {
  const f = fixture();
  const pending = pod({});
  const rejected = new Set<string>();
  const unnamed: KubernetesObject = { apiVersion: "v1", kind: "Node", metadata: {},
    status: { allocatable: { cpu: "4", memory: "8Gi", pods: "100" } } };
  context.mock.method(f.scheduler.dynamicResourceAllocator, "planForNode", () => undefined);
  try {
    const result = await f.candidates(pending, [unnamed, node("blocked")], rejected);
    assert.deepEqual(result, []);
    assert.ok(rejected.has("NodeName"));
    assert.ok(rejected.has("DynamicResources"));
  } finally { await f.store.close(); }
});

test("candidate filtering honors profiles without plugin configuration or volume binding", async () => {
  const f = fixture();
  const pending = pod({});
  const nodes = [node("one"), node("two")];
  const profile = f.scheduler.profileFor(pending);
  const configuredPlugins = profile.plugins!;
  try {
    const missingSpec: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "missing-spec" } };
    assert.deepEqual(await f.candidates(missingSpec, []), []);

    profile.plugins = undefined;
    assert.deepEqual((await f.candidates(pending, nodes)).map((candidate) => candidate.name).sort(), ["one", "two"]);

    profile.plugins = {
      ...configuredPlugins,
      filter: configuredPlugins.filter.filter(({ name }) => name !== "VolumeBinding" && name !== "DynamicResources"),
      preFilter: configuredPlugins.preFilter.filter(({ name }) => name !== "VolumeBinding" && name !== "VolumeZone"),
    };
    delete profile.scoreWeights.NodeResourcesFit;
    delete profile.scoreWeights.ImageLocality;
    delete profile.scoreWeights.NodeResourcesBalancedAllocation;
    const withoutIdentity: KubernetesObject = { ...pending, metadata: { namespace: "default" } };
    assert.deepEqual((await f.candidates(withoutIdentity, nodes)).map((candidate) => candidate.name).sort(), ["one", "two"]);
    assert.deepEqual((await f.candidates(pending, nodes, undefined, new Set(["two"]))).map((candidate) => candidate.name), ["two"]);
    const unnamedNode: KubernetesObject = { apiVersion: "v1", kind: "Node", metadata: {} };
    assert.deepEqual(await f.candidates(pending, [unnamedNode], undefined, new Set()), []);

    const inlineVolume = { name: "disk", iscsi: { iqn: "iqn.example:shared" } };
    const incoming: KubernetesObject = { ...pending, spec: { ...pending.spec, volumes: [inlineVolume] } };
    const resident: KubernetesObject = { ...pod({ nodeName: "one", volumes: [inlineVolume] }),
      metadata: { name: "resident", namespace: "default", uid: "resident" } };
    const rejected = new Set<string>();
    assert.deepEqual((await f.candidates(incoming, nodes, rejected, undefined, [resident])).map((candidate) => candidate.name), ["two"]);
    assert.ok(rejected.has("VolumeRestrictions"));

    const manyPods = Array.from({ length: 128 }, (_, index): KubernetesObject => ({
      ...pod({ nodeName: index % 2 === 0 ? "one" : "two" }),
      metadata: { name: `resident-${index}`, namespace: "default", uid: `resident-${index}` },
    }));
    assert.deepEqual((await f.candidates(incoming, nodes, undefined, undefined, manyPods))
      .map((candidate) => candidate.name).sort(), ["one", "two"]);

    const duplicateNodes = [node("same"), node("same")];
    assert.deepEqual((await f.candidates(pending, duplicateNodes)).map((candidate) => candidate.name), ["same", "same"]);
  } finally { await f.store.close(); }
});

test("candidate filtering rejects plugins without their required cycle state", async () => {
  const f = fixture();
  try {
    const scenarios = [
      { pending: pod({}), plugin: "VolumeBinding", point: "preFilter", message: "VolumeBinding requires its PreFilter" },
      { pending: pod({ containers: [{ name: "app", restartPolicyRules: [{ action: "RestartAllContainers" }] }] }),
        plugin: "NodeDeclaredFeatures", point: "preFilter", message: "NodeDeclaredFeatures requires its PreFilter" },
      { pending: pod({}), plugin: "TaintToleration", point: "preScore", message: "TaintToleration requires its PreScore" },
    ] as const;
    for (const scenario of scenarios) {
      const profile = f.scheduler.profileFor(scenario.pending);
      const plugins = profile.plugins!;
      profile.plugins = { ...plugins,
        [scenario.point]: plugins[scenario.point].filter(({ name }) => name !== scenario.plugin),
      };
      await assert.rejects(f.candidates(scenario.pending, [node("candidate")]), new RegExp(scenario.message));
      profile.plugins = plugins;
    }
  } finally { await f.store.close(); }
});

test("an extender can reject every otherwise feasible candidate", async () => {
  const f = fixture();
  let reasons = new Map<string, string>();
  Object.assign(f.scheduler, { extenders: {
    configured: true,
    filter: async () => ({ nodes: [], unresolvable: new Set<string>(), reasons }),
    prioritize: async () => new Map<string, number>(),
  } });
  try {
    const rejected = new Set<string>();
    assert.deepEqual(await f.candidates(pod({}), [node("eligible")], rejected), []);
    assert.ok(rejected.has("Extender"));

    reasons = new Map([["eligible", "policy denied the node"]]);
    const withReasons = new Set<string>();
    assert.deepEqual(await f.candidates(pod({}), [node("eligible")], withReasons), []);
    assert.ok(withReasons.has("Extender"));
  } finally { await f.store.close(); }
});
