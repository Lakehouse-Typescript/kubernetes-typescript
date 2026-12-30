import assert from "node:assert/strict";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { parseSchedulerComponentConfiguration, readSchedulerConfiguration } from "../../src/scheduler/scheduler-config.js";

function configuration(profile: Record<string, unknown> = {}, options: Record<string, unknown> = {}) {
  return JSON.stringify({ apiVersion: "kubescheduler.config.k8s.io/v1", kind: "KubeSchedulerConfiguration",
    profiles: [profile], ...options });
}

function plugin(name: string, args: Record<string, unknown>) {
  return configuration({ pluginConfig: [{ name, args }] });
}

test("scheduler plugin arguments validate affinity, resource and topology settings", () => {
  const term = (field: string, key: string, operator: string, values: unknown[]) => ({ addedAffinity: {
    requiredDuringSchedulingIgnoredDuringExecution: { nodeSelectorTerms: [{ [field]: [{ key, operator, values }] }] },
  } });
  const constraint = { maxSkew: 1, topologyKey: "zone", whenUnsatisfiable: "DoNotSchedule" };
  const cases: Array<[string, Record<string, unknown>, RegExp]> = [
    ["NodeAffinity", term("matchExpressions", "zone", "In", []), /matchExpressions is invalid/],
    ["NodeAffinity", term("matchExpressions", "zone", "Exists", ["east"]), /matchExpressions is invalid/],
    ["NodeAffinity", term("matchExpressions", "count", "Gt", ["x"]), /matchExpressions is invalid/],
    ["NodeAffinity", term("matchFields", "metadata.other", "In", ["node"]), /matchFields is invalid/],
    ["NodeAffinity", { addedAffinity: { preferredDuringSchedulingIgnoredDuringExecution: [{ weight: 0, preference: {} }] } }, /weight must be an integer/],
    ["NodeResourcesFit", { scoringStrategy: { type: "Unknown" } }, /type is invalid/],
    ["NodeResourcesFit", { scoringStrategy: { type: "LeastAllocated", requestedToCapacityRatio: {} } }, /requires RequestedToCapacityRatio/],
    ["NodeResourcesFit", { scoringStrategy: { type: "RequestedToCapacityRatio", requestedToCapacityRatio: { shape: [] } } }, /increasing utilization/],
    ["NodeResourcesFit", { scoringStrategy: { type: "RequestedToCapacityRatio", requestedToCapacityRatio: {
      shape: [{ utilization: 50, score: 5 }, { utilization: 20, score: 1 }],
    } } }, /increasing utilization/],
    ["NodeResourcesFit", { ignoredResources: ["bad/name/extra"] }, /invalid resource name/],
    ["NodeResourcesFit", { ignoredResourceGroups: ["example.com/gpu"] }, /invalid resource name/],
    ["NodeResourcesBalancedAllocation", { resources: [{ name: "cpu" }, { name: "cpu" }] }, /duplicate names/],
    ["PodTopologySpread", { defaultingType: "System", defaultConstraints: [constraint] }, /incompatible/],
    ["PodTopologySpread", { defaultingType: "List", defaultConstraints: [constraint, constraint] }, /duplicate/],
    ["PodTopologySpread", { defaultingType: "List", defaultConstraints: [{ ...constraint, whenUnsatisfiable: "ScheduleAnyway", minDomains: 2 }] }, /minDomains requires/],
    ["PodTopologySpread", { defaultingType: "List", defaultConstraints: [{ ...constraint, nodeTaintsPolicy: "Other" }] }, /nodeTaintsPolicy is invalid/],
    ["PodTopologySpread", { defaultingType: "List", defaultConstraints: [{ ...constraint, labelSelector: {} }] }, /must omit labelSelector/],
    ["PodTopologySpread", { defaultingType: "List", defaultConstraints: [{ ...constraint, matchLabelKeys: [""] }] }, /matchLabelKeys is invalid/],
    ["InterPodAffinity", { hardPodAffinityWeight: 101 }, /hardPodAffinityWeight must be an integer/],
    ["InterPodAffinity", { ignorePreferredTermsOfExistingPods: "yes" }, /must be a boolean/],
    ["DefaultPreemption", { minCandidateNodesPercentage: 0, minCandidateNodesAbsolute: 0 }, /cannot both be zero/],
    ["VolumeBinding", { bindTimeoutSeconds: -1 }, /bindTimeoutSeconds must be an integer/],
    ["VolumeBinding", { shape: [{ utilization: 20, score: 11 }] }, /score must be an integer/],
    ["VolumeBinding", { shape: [{ utilization: 50, score: 5 }, { utilization: 50, score: 6 }] }, /increasing utilization/],
  ];
  for (const [name, args, message] of cases) assert.throws(() => parseSchedulerComponentConfiguration(plugin(name, args)), message, name);
  assert.throws(() => parseSchedulerComponentConfiguration(plugin("VolumeBinding", {
    shape: [{ utilization: 0, score: 0 }, { utilization: 100, score: 10 }],
  }), { storageCapacityScoring: false }), /requires StorageCapacityScoring/);
});

test("scheduler configuration preserves normalized plugin and leader election settings", () => {
  const source = configuration({ pluginConfig: [
    { name: "NodeAffinity", args: { addedAffinity: { requiredDuringSchedulingIgnoredDuringExecution: { nodeSelectorTerms: [{
      matchExpressions: [{ key: "count", operator: "Gt", values: ["2"] }, { key: "zone", operator: "Exists" }],
      matchFields: [{ key: "metadata.name", operator: "NotIn", values: ["retired"] }],
    }] } } } },
    { name: "NodeResourcesFit", args: { ignoredResources: ["example.com/gpu"], ignoredResourceGroups: ["example.com"],
      scoringStrategy: { type: "MostAllocated", resources: [{ name: "cpu", weight: 0 }, { name: "memory", weight: 2 }] } } },
    { name: "PodTopologySpread", args: { defaultingType: "List", defaultConstraints: [{ maxSkew: 1,
      topologyKey: "zone", whenUnsatisfiable: "DoNotSchedule", minDomains: 2, nodeAffinityPolicy: "Honor", nodeTaintsPolicy: "Ignore" }] } },
    { name: "VolumeBinding", args: { bindTimeoutSeconds: 30, shape: [{ utilization: 0, score: 0 }, { utilization: 100, score: 10 }] } },
  ] }, { leaderElection: { leaderElect: true, resourceLock: "leases", resourceName: "scheduler.example.com",
    resourceNamespace: "system", leaseDuration: "1m30s", renewDeadline: "12.5s", retryPeriod: "500ms" },
    percentageOfNodesToScore: 35, podInitialBackoffSeconds: 2, podMaxBackoffSeconds: 20 });
  const parsed = parseSchedulerComponentConfiguration(source);
  assert.deepEqual(parsed.leaderElection, { enabled: true, leaseName: "scheduler.example.com", namespace: "system",
    leaseDurationSeconds: 90, renewDeadlineMs: 12500, retryPeriodMs: 500 });
  const profile = parsed.profiles[0]!;
  assert.equal(profile.percentageOfNodesToScore, 35);
  assert.deepEqual(profile.resourceScoring?.resources, [{ name: "cpu", weight: 1 }, { name: "memory", weight: 2 }]);
  assert.equal(profile.volumeBindingTimeoutSeconds, 30);
  assert.equal(profile.defaultConstraints?.[0]?.minDomains, 2);
  assert.equal(parseSchedulerComponentConfiguration(configuration({ percentageOfNodesToScore: 45 })).profiles[0]?.percentageOfNodesToScore, 45);
});

test("scheduler configuration validates profile, timing and file inputs", async () => {
  const cases: Array<[string, RegExp]> = [
    [JSON.stringify({ apiVersion: "wrong/v1", kind: "KubeSchedulerConfiguration" }), /must be a kubescheduler/],
    [JSON.stringify({ apiVersion: "kubescheduler.config.k8s.io/v1", kind: "Wrong" }), /must be a kubescheduler/],
    [configuration({}, { podInitialBackoffSeconds: 11 }), /must be at least/],
    [configuration({}, { percentageOfNodesToScore: 101 }), /percentageOfNodesToScore/],
    [configuration({ schedulerName: "Bad Name" }), /unique DNS subdomain/],
    [configuration({ pluginConfig: [{ name: "VolumeBinding", args: { kind: "Other" } }] }), /incorrect kind/],
    [configuration({ pluginConfig: [{ name: "VolumeBinding", args: { apiVersion: "other/v1" } }] }), /incorrect plugin apiVersion/],
    [configuration({ pluginConfig: [{ name: "Unknown", args: {} }] }), /unsupported plugin/],
    [configuration({}, { leaderElection: { resourceNamespace: "two.parts" } }), /valid Kubernetes name/],
    [configuration({}, { leaderElection: { retryPeriod: "500us" } }), /whole milliseconds/],
    [configuration({}, { leaderElection: { renewDeadline: "0s" } }), /whole milliseconds/],
  ];
  for (const [source, message] of cases) assert.throws(() => parseSchedulerComponentConfiguration(source), message);
  assert.equal(readSchedulerConfiguration(" ").profiles[0]?.schedulerName, "default-scheduler");
  const directory = await mkdtemp(join(tmpdir(), "scheduler-config-"));
  try {
    const path = join(directory, "scheduler.yaml");
    await writeFile(path, configuration({ schedulerName: "custom" }));
    assert.equal(readSchedulerConfiguration(path).profiles[0]?.schedulerName, "custom");
  } finally { await rm(directory, { recursive: true, force: true }); }
});
