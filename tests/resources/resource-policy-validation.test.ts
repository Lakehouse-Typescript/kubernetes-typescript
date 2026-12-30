import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../src/api/errors.js";
import { normalizeObject, ResourceRegistry, validateResourceQuotaStatus } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";

const registry = new ResourceRegistry();

function resource(plural: string, group = "") {
  const definition = registry.getByPlural(plural, group, "v1");
  assert.ok(definition);
  return definition;
}

function fields(action: () => unknown): string[] {
  let error: unknown;
  try { action(); } catch (caught) { error = caught; }
  assert.ok(error instanceof ApiError, "expected a validation error");
  return (error.details.causes ?? []).map((cause) => cause.field ?? "");
}

function checkFields(actual: string[], expected: string[]) {
  for (const field of expected) assert.ok(actual.includes(field), `${field} missing from ${actual.join(", ")}`);
}

test("resource quotas validate quantities, scopes and status", () => {
  const quotas = resource("resourcequotas");
  const quota = (spec: Record<string, unknown>) => normalizeObject({ metadata: { name: "budget" }, spec }, quotas, "ns");
  assert.doesNotThrow(() => quota({ hard: { "requests.cpu": "2", "requests.memory": "4Gi", pods: "10", "example.com/device": "3" },
    scopes: ["NotTerminating"], scopeSelector: { matchExpressions: [{ scopeName: "PriorityClass", operator: "In", values: ["high"] }] } }));
  checkFields(fields(() => quota({ hard: { pods: "1.5", mystery: "1", "requests.cpu": "-2", "example.com/device": "2.5" },
    scopes: ["BestEffort", "NotBestEffort", "Unknown"], scopeSelector: { matchExpressions: [
      { scopeName: "PriorityClass", operator: "In", values: [] }, { scopeName: "Terminating", operator: "Exists", values: ["x"] },
      { scopeName: "VolumeAttributesClass", operator: "Other" },
    ] } })), ["spec.hard[pods]", "spec.hard[mystery]", "spec.hard[requests.cpu]", "spec.hard[example.com/device]",
    "spec.scopes", "spec.scopeSelector.matchExpressions[0].values", "spec.scopeSelector.matchExpressions[1].values",
    "spec.scopeSelector.matchExpressions[2].operator"]);
  const status: KubernetesObject = { apiVersion: "v1", kind: "ResourceQuota", metadata: { name: "budget" },
    status: { hard: { pods: "10" }, used: { pods: "4" } } };
  assert.doesNotThrow(() => validateResourceQuotaStatus(status));
  checkFields(fields(() => validateResourceQuotaStatus({ ...status, status: { hard: { pods: "1.5" }, used: { "requests.cpu": "bad" } } })),
    ["status.hard[pods]", "status.used[requests.cpu]"]);
  checkFields(fields(() => normalizeObject({ metadata: { name: "budget" } }, quotas, "ns", { validateSchema: false })), ["spec"]);
  checkFields(fields(() => normalizeObject({ metadata: { name: "budget" }, spec: { hard: { pods: "1" },
    scopeSelector: "invalid" } }, quotas, "ns", { validateSchema: false })), ["spec.scopeSelector"]);
});

test("resource quotas reject malformed status and quantity maps with precise fields", () => {
  const quotas = resource("resourcequotas");
  checkFields(fields(() => validateResourceQuotaStatus({
    apiVersion: "v1", kind: "ResourceQuota", metadata: { name: "budget" }, status: "invalid",
  } as unknown as KubernetesObject)), ["status"]);
  assert.doesNotThrow(() => normalizeObject({ metadata: { name: "budget" }, spec: {
    hard: { "requests.cpu": "1.5" },
  } }, quotas, "ns", { validateSchema: false }));
  checkFields(fields(() => normalizeObject({ metadata: { name: "budget" }, spec: {
    hard: { "bad name": 1, "requests.cpu": "1.5", "example.com/device": "2.5" },
  } }, quotas, "ns", { validateSchema: false })), [
    "spec.hard[bad name]", "spec.hard[example.com/device]",
  ]);
  checkFields(fields(() => normalizeObject({ metadata: { name: "budget" }, spec: { hard: "invalid" } }, quotas, "ns", {
    validateSchema: false,
  })), ["spec.hard"]);
});

test("LimitRanges validate bounds, defaults and ratios", () => {
  const limits = resource("limitranges");
  const limit = (entries: unknown[]) => normalizeObject({ metadata: { name: "limits" }, spec: { limits: entries } }, limits, "ns");
  assert.doesNotThrow(() => limit([{ type: "Container", min: { cpu: "100m" }, max: { cpu: "1" },
    default: { cpu: "500m" }, defaultRequest: { cpu: "200m" }, maxLimitRequestRatio: { cpu: "2" } }]));
  checkFields(fields(() => limit([{ type: "Container", min: { cpu: "2" }, max: { cpu: "1" },
    default: { cpu: "3" }, defaultRequest: { cpu: "4" }, maxLimitRequestRatio: { cpu: "0.5" } },
    { type: "Container" }, { type: "Pod", default: { cpu: "1" } }, { type: "PersistentVolumeClaim" }])),
  ["spec.limits[0].min.cpu", "spec.limits[0].default.cpu", "spec.limits[0].defaultRequest.cpu",
    "spec.limits[0].maxLimitRequestRatio.cpu", "spec.limits[1].type", "spec.limits[2].default", "spec.limits[3].max.storage"]);
});

test("disruption budgets and volume attributes classes validate their policies", () => {
  const budgets = resource("poddisruptionbudgets", "policy");
  const budget = (spec: Record<string, unknown>) => normalizeObject({ metadata: { name: "budget" }, spec }, budgets, "ns");
  assert.doesNotThrow(() => budget({ minAvailable: "50%", selector: { matchLabels: { app: "web" } }, unhealthyPodEvictionPolicy: "AlwaysAllow" }));
  checkFields(fields(() => budget({ minAvailable: "101%", maxUnavailable: -1, unhealthyPodEvictionPolicy: "Unknown",
    selector: { matchExpressions: [{ key: "app", operator: "In", values: [] }, { key: "zone", operator: "Exists", values: ["east"] }] } })),
  ["spec", "spec.minAvailable", "spec.maxUnavailable", "spec.unhealthyPodEvictionPolicy", "spec.selector.matchExpressions[0].values", "spec.selector.matchExpressions[1].values"]);
  const classes = resource("volumeattributesclasses", "storage.k8s.io");
  const volumeClass = (value: Record<string, unknown>) => normalizeObject({ metadata: { name: "fast" }, ...value }, classes, undefined);
  assert.doesNotThrow(() => volumeClass({ driverName: "example.csi.test", parameters: { tier: "fast" } }));
  checkFields(fields(() => volumeClass({ driverName: "", parameters: { "": "value" } })), ["driverName", "parameters"]);
});

test("node CIDRs and resize preemption settings validate independently", () => {
  const nodes = resource("nodes");
  const node = (spec: Record<string, unknown>) => normalizeObject({ metadata: { name: "node" }, spec }, nodes, undefined);
  assert.doesNotThrow(() => node({ podCIDR: "10.1.0.0/24", podCIDRs: ["10.1.0.0/24", "fd00::/64"],
    podPreemptionPolicy: { disableResizePreemption: ["example.com/controller"] } }));
  checkFields(fields(() => node({ podCIDR: "10.2.0.0/24", podCIDRs: ["10.1.0.0/24", "10.3.0.0/24", "invalid"],
    podPreemptionPolicy: { disableResizePreemption: ["same", "same"] } })),
  ["spec.podCIDR", "spec.podCIDRs", "spec.podCIDRs[1]", "spec.podCIDRs[2]", "spec.podPreemptionPolicy.disableResizePreemption"]);
  checkFields(fields(() => node({ podPreemptionPolicy: "invalid" })), ["spec.podPreemptionPolicy"]);
});

test("Node rejects non-string, repeated-family and out-of-range Pod CIDRs", () => {
  const nodes = resource("nodes");
  assert.ok(nodes.validate);
  checkFields(fields(() => nodes.validate!({
    apiVersion: "v1", kind: "Node", metadata: { name: "node" },
    spec: {
      podCIDR: "10.0.0.0/24",
      podCIDRs: [42, "10.0.0.0/33", "fd00::/64", "fd01::/64"],
      podPreemptionPolicy: { disableResizePreemption: "invalid" },
    },
  })), ["spec.podCIDR", "spec.podCIDRs", "spec.podCIDRs[0]", "spec.podCIDRs[1]", "spec.podCIDRs[3]",
    "spec.podPreemptionPolicy.disableResizePreemption"]);
});

test("quota selectors validate scope operators and resource compatibility", () => {
  const quotas = resource("resourcequotas");
  const quota = (spec: Record<string, unknown>) => normalizeObject({ metadata: { name: "budget" }, spec }, quotas, "ns", { validateSchema: false });
  assert.doesNotThrow(() => quota({ hard: { persistentvolumeclaims: "2", "requests.storage": "4Gi" },
    scopeSelector: { matchExpressions: [{ scopeName: "VolumeAttributesClass", operator: "In", values: ["fast"] }] } }));
  checkFields(fields(() => quota({ hard: { "requests.cpu": "1" }, scopes: ["BestEffort", "NotBestEffort"],
    scopeSelector: { matchExpressions: [null, { scopeName: "Unknown", operator: "Other" },
      { scopeName: "PriorityClass", operator: "NotIn", values: [1] },
      { scopeName: "Terminating", operator: "In", values: ["x"] },
      { scopeName: "VolumeAttributesClass", operator: "Exists" }] } })),
  ["spec.scopes", "spec.scopeSelector.matchExpressions[0].scopeName", "spec.scopeSelector.matchExpressions[1].scopeName",
    "spec.scopeSelector.matchExpressions[1].operator", "spec.scopeSelector.matchExpressions[2].values",
    "spec.scopeSelector.matchExpressions[3].operator", "spec.scopeSelector.matchExpressions", "spec.hard[requests.cpu]"]);
  checkFields(fields(() => quota({ hard: [], scopes: "BestEffort", scopeSelector: { matchExpressions: "invalid" } })),
    ["spec.hard", "spec.scopes", "spec.scopeSelector.matchExpressions"]);
});

test("LimitRange checks ratios and non-overcommittable defaults", () => {
  const limits = resource("limitranges");
  const limit = (entries: unknown[]) => normalizeObject({ metadata: { name: "limits" }, spec: { limits: entries } }, limits, "ns", { validateSchema: false });
  checkFields(fields(() => limit([{ type: "Container", min: { cpu: "2" }, max: { cpu: "8" },
    default: { cpu: "1", "example.com/gpu": "2" }, defaultRequest: { cpu: "9", "example.com/gpu": "1" },
    maxLimitRequestRatio: { cpu: "5", memory: "0" } }])),
  ["spec.limits[0].default.cpu", "spec.limits[0].defaultRequest.cpu", "spec.limits[0].defaultRequest.example.com/gpu",
    "spec.limits[0].maxLimitRequestRatio.cpu", "spec.limits[0].maxLimitRequestRatio.memory"]);
  checkFields(fields(() => limit([null, { type: "Container", min: "invalid" }, { type: "Container", max: { cpu: "-1" } }])),
    ["spec.limits[0].type", "spec.limits[1].min", "spec.limits[2].type", "spec.limits[2].max.cpu"]);
});

test("disruption budgets validate selector shapes and health counters", () => {
  const budgets = resource("poddisruptionbudgets", "policy");
  const budget = (spec: Record<string, unknown>, status?: Record<string, unknown>) =>
    normalizeObject({ metadata: { name: "budget" }, spec, status }, budgets, "ns", { validateSchema: false });
  checkFields(fields(() => budget({ selector: { matchLabels: { app: 3 }, matchExpressions: [
    null, { key: "app", operator: "In", values: [3] }, { key: "zone", operator: "Other" },
  ] } }, { currentHealthy: -1, expectedPods: "2" })),
  ["spec.selector.matchLabels.app", "spec.selector.matchExpressions[0].key", "spec.selector.matchExpressions[1].values",
    "spec.selector.matchExpressions[2].operator", "status.currentHealthy", "status.expectedPods"]);
});

test("Pod affinity validates selectors and label key combinations", () => {
  const pods = resource("pods");
  const pod = (affinity: unknown) => normalizeObject({ metadata: { name: "web" }, spec: {
    containers: [{ name: "app", image: "example" }], affinity,
  } }, pods, "ns");
  const term = { topologyKey: "zone", labelSelector: { matchLabels: { app: "db" } }, namespaceSelector: { matchLabels: { team: "data" } },
    matchLabelKeys: ["tenant"], mismatchLabelKeys: ["revision"] };
  assert.doesNotThrow(() => pod({ podAffinity: { requiredDuringSchedulingIgnoredDuringExecution: [term] },
    podAntiAffinity: { preferredDuringSchedulingIgnoredDuringExecution: [{ weight: 50, podAffinityTerm: term }] } }));
  const prefix = "spec.affinity.podAffinity.requiredDuringSchedulingIgnoredDuringExecution[0]";
  checkFields(fields(() => pod({ podAffinity: { requiredDuringSchedulingIgnoredDuringExecution: [{ ...term, topologyKey: "",
    namespaces: ["Bad"], matchLabelKeys: ["app", "tenant"], mismatchLabelKeys: ["tenant"] }] } })),
  [prefix + ".topologyKey", prefix + ".namespaces[0]", prefix + ".matchLabelKeys[0]", prefix + ".matchLabelKeys[1]"]);
});

test("DRA capacities validate allowed values and stepped ranges", () => {
  const slices = resource("resourceslices", "resource.k8s.io");
  const slice = (capacity: Record<string, unknown>, multiple = true) => normalizeObject({ metadata: { name: "slice" },
    spec: { driver: "example.com", pool: { name: "pool", generation: 1, resourceSliceCount: 1 }, allNodes: true,
      devices: [{ name: "device", allowMultipleAllocations: multiple, capacity: { memory: capacity } }] } }, slices, undefined);
  assert.doesNotThrow(() => slice({ value: "8Gi", requestPolicy: { default: "4Gi", validValues: ["2Gi", "4Gi", "8Gi"] } }));
  assert.doesNotThrow(() => slice({ value: "8Gi", requestPolicy: { default: "4Gi", validRange: { min: "2Gi", max: "8Gi", step: "2Gi" } } }));
  const prefix = 'spec.devices[0].capacity["memory"].requestPolicy';
  checkFields(fields(() => slice({ value: "8Gi", requestPolicy: { default: "3Gi", validValues: ["4Gi", "2Gi", "9Gi"] } })),
    [prefix + ".validValues[1]", prefix + ".validValues[2]", prefix + ".default"]);
  checkFields(fields(() => slice({ value: "8Gi", requestPolicy: { default: "3Gi", validRange: { min: "2Gi", max: "7Gi", step: "2Gi" } } })),
    [prefix + ".default", prefix + ".validRange.max"]);
  checkFields(fields(() => slice({ value: "8Gi", requestPolicy: { default: "2Gi", validValues: ["2Gi"] } }, false)), [prefix]);
});

test("DRA claim templates validate capacity requests in each request form", () => {
  const claims = resource("resourceclaims", "resource.k8s.io");
  const templates = resource("resourceclaimtemplates", "resource.k8s.io");
  const spec = (quantity: string) => ({ devices: { requests: [
    { name: "one", exactly: { deviceClassName: "gpu", capacity: { requests: { memory: quantity } } } },
    { name: "two", firstAvailable: [{ name: "alt", deviceClassName: "gpu", capacity: { requests: { memory: quantity } } }] },
  ] } });
  assert.doesNotThrow(() => normalizeObject({ metadata: { name: "claim" }, spec: spec("2Gi") }, claims, "ns"));
  checkFields(fields(() => normalizeObject({ metadata: { name: "claim" }, spec: spec("-1Gi") }, claims, "ns")),
    ['spec.devices.requests[0].exactly.capacity.requests["memory"]', 'spec.devices.requests[1].firstAvailable[0].capacity.requests["memory"]']);
  checkFields(fields(() => normalizeObject({ metadata: { name: "template" }, spec: { spec: spec("bad") } }, templates, "ns")),
    ['spec.spec.devices.requests[0].exactly.capacity.requests["memory"]']);
});
