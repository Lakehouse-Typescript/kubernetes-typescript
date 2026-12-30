import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../src/api/errors.js";
import { normalizeObject, ResourceRegistry } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";

const registry = new ResourceRegistry();
const app = { name: "app", image: "example/app" };
const workloads = [
  ["deployments", "apps", "spec.template.spec"], ["daemonsets", "apps", "spec.template.spec"], ["replicasets", "apps", "spec.template.spec"],
  ["statefulsets", "apps", "spec.template.spec"], ["jobs", "batch", "spec.template.spec"], ["podtemplates", "", "template.spec"],
  ["cronjobs", "batch", "spec.jobTemplate.spec.template.spec"], ["pods", "", "spec"],
] as const;

function object(plural: string, podSpec: Record<string, unknown>, metadata: Record<string, unknown> = {}): Record<string, unknown> {
  const batch = plural === "jobs" || plural === "cronjobs";
  const spec = { containers: [app], ...(batch ? { restartPolicy: "Never" } : {}), ...podSpec };
  const template = { metadata: { labels: { app: "web" }, ...metadata }, spec };
  if (plural === "pods") return { metadata: { name: "web" }, spec };
  if (plural === "podtemplates") return { metadata: { name: "web" }, template };
  if (plural === "jobs") return { metadata: { name: "web" }, spec: { template } };
  if (plural === "cronjobs") return { metadata: { name: "web" }, spec: { schedule: "0 3 * * *", jobTemplate: { spec: { template } } } };
  return { metadata: { name: "web" }, spec: { selector: { matchLabels: { app: "web" } }, template } };
}

function causes(plural: string, group: string, value: unknown, previous?: KubernetesObject, statusOnly = false): string[] {
  try {
    normalizeObject(value, registry.getByPlural(plural, group, "v1")!, "default", previous === undefined ? {} : { previous, statusOnly });
  } catch (error) {
    assert.ok(error instanceof ApiError);
    return (error.details.causes ?? []).map((cause) => `${cause.reason} ${cause.field}`);
  }
  return [];
}

const cases: Array<[string, Record<string, unknown>, string[]]> = [
  ["no containers", { containers: [] }, ["FieldValueRequired .containers"]],
  ["container names", { containers: [app, { ...app }, { name: "", image: "example/app" }, { name: "Not_Valid", image: "example/app" }, { name: "empty" }] },
    ["FieldValueDuplicate .containers[1].name", "FieldValueRequired .containers[2].name", "FieldValueInvalid .containers[3].name",
      "FieldValueRequired .containers[4].image"]],
  ["container policies", { containers: [{ ...app, imagePullPolicy: "Sometimes", terminationMessagePolicy: "Other" }] },
    ["FieldValueNotSupported .containers[0].terminationMessagePolicy", "FieldValueNotSupported .containers[0].imagePullPolicy"]],
  ["requests above limits", { containers: [{ ...app, resources: { requests: { cpu: "2" }, limits: { cpu: "1" } } }] },
    ["FieldValueInvalid .containers[0].resources.requests"]],
  ["extended resources", { containers: [{ ...app, resources: {
    limits: { "example.com/fpga": "1500m", gpu: "1" }, requests: { "example.com/gpu": "1", "example.com/fpga": "1500m", gpu: "1" } } }] },
  ["FieldValueInvalid .containers[0].resources.limits[example.com/fpga]", "FieldValueInvalid .containers[0].resources.limits[gpu]",
    "FieldValueRequired .containers[0].resources.limits", "FieldValueInvalid .containers[0].resources.requests[example.com/fpga]",
    "FieldValueInvalid .containers[0].resources.requests[gpu]"]],
  ["huge pages", { containers: [{ ...app, resources: { limits: { "hugepages-2Mi": "3Mi" }, requests: { "hugepages-2Mi": "3Mi" } } }] },
    ["FieldValueInvalid .containers[0].resources.limits[hugepages-2Mi]", "FieldValueInvalid .containers[0].resources.requests[hugepages-2Mi]",
      "FieldValueForbidden .containers[0].resources"]],
  ["resource claims", { resourceClaims: [{ name: "gpu", resourceClaimName: "a", resourceClaimTemplateName: "b" }],
    containers: [{ ...app, resources: { claims: [{ name: "gpu" }, { name: "gpu" }, { name: "missing" }] } }] },
  ["FieldValueInvalid .resourceClaims[0]", "FieldValueDuplicate .containers[0].resources.claims[1]",
    "FieldValueNotFound .containers[0].resources.claims[2]"]],
  ["node affinity", { affinity: { nodeAffinity: {
    requiredDuringSchedulingIgnoredDuringExecution: { nodeSelectorTerms: [
      { matchExpressions: [{ key: "zone", operator: "In", values: [] }, { key: "zone", operator: "Exists", values: ["a"] },
        { key: "cores", operator: "Gt", values: ["1", "2"] }, { key: "zone", operator: "Equals", values: ["a"] }] },
      { matchFields: [{ key: "metadata.uid", operator: "In", values: ["a"] }] }] },
    preferredDuringSchedulingIgnoredDuringExecution: [{ weight: 0, preference: {} }] } } },
  ["FieldValueRequired .affinity.nodeAffinity.requiredDuringSchedulingIgnoredDuringExecution.nodeSelectorTerms[0].matchExpressions[0].values",
    "FieldValueForbidden .affinity.nodeAffinity.requiredDuringSchedulingIgnoredDuringExecution.nodeSelectorTerms[0].matchExpressions[1].values",
    "FieldValueRequired .affinity.nodeAffinity.requiredDuringSchedulingIgnoredDuringExecution.nodeSelectorTerms[0].matchExpressions[2].values",
    "FieldValueInvalid .affinity.nodeAffinity.requiredDuringSchedulingIgnoredDuringExecution.nodeSelectorTerms[0].matchExpressions[3].operator",
    "FieldValueInvalid .affinity.nodeAffinity.requiredDuringSchedulingIgnoredDuringExecution.nodeSelectorTerms[1].matchFields[0].key",
    "FieldValueInvalid .affinity.nodeAffinity.preferredDuringSchedulingIgnoredDuringExecution[0].weight"]],
  ["empty node affinity", { affinity: { nodeAffinity: { requiredDuringSchedulingIgnoredDuringExecution: { nodeSelectorTerms: [] } } } },
    ["FieldValueRequired .affinity.nodeAffinity.requiredDuringSchedulingIgnoredDuringExecution.nodeSelectorTerms"]],
  ["pod affinity", { affinity: { podAntiAffinity: { requiredDuringSchedulingIgnoredDuringExecution: [
    { topologyKey: "", labelSelector: { matchLabels: { app: "not valid" } } }] } } },
  ["FieldValueRequired .affinity.podAntiAffinity.requiredDuringSchedulingIgnoredDuringExecution[0].topologyKey",
    "FieldValueInvalid .affinity.podAntiAffinity.requiredDuringSchedulingIgnoredDuringExecution[0].labelSelector.matchLabels"]],
  ["topology spread", { topologySpreadConstraints: [{ maxSkew: 0, topologyKey: "zone", whenUnsatisfiable: "ScheduleAnyway", minDomains: 1 }] },
    ["FieldValueInvalid .topologySpreadConstraints[0].maxSkew", "FieldValueInvalid .topologySpreadConstraints[0].minDomains"]],
  ["names", { serviceAccountName: "Not_Valid", nodeName: "Not_Valid", priorityClassName: "Not_Valid", runtimeClassName: "" },
    ["FieldValueInvalid .serviceAccountName", "FieldValueInvalid .nodeName", "FieldValueInvalid .priorityClassName", "FieldValueInvalid .runtimeClassName"]],
  ["node selector", { nodeSelector: { "bad key": "a", zone: "not valid" } }, ["FieldValueInvalid .nodeSelector", "FieldValueInvalid .nodeSelector"]],
  ["gates", { schedulingGates: [{ name: "example.com/a" }, { name: "example.com/a" }, { name: "not valid" }], readinessGates: [{ conditionType: "not valid" }] },
    ["FieldValueInvalid .readinessGates[0].conditionType", "FieldValueDuplicate .schedulingGates[1]", "FieldValueInvalid .schedulingGates[2]"]],
  ["process namespaces", { hostPID: true, shareProcessNamespace: true }, ["FieldValueInvalid .shareProcessNamespace"]],
  ["preemption", { preemptionPolicy: "Sometimes" }, ["FieldValueNotSupported .preemptionPolicy"]],
  ["operating system", { os: { name: "plan9" } }, ["FieldValueNotSupported .os"]],
  ["windows", { os: { name: "windows" }, hostPID: true, shareProcessNamespace: false },
    ["FieldValueForbidden .shareProcessNamespace", "FieldValueForbidden .hostPID"]],
  ["host processes", { securityContext: { windowsOptions: { hostProcess: true } } }, ["FieldValueInvalid .hostNetwork"]],
];

test("every workload checks its pod spec like a Pod", () => {
  for (const [plural, group, path] of workloads) {
    assert.deepEqual(causes(plural, group, object(plural, {})), [], plural);
    for (const [name, podSpec, expected] of cases) {
      const actual = causes(plural, group, object(plural, podSpec));
      assert.deepEqual(actual, expected.map((cause) => cause.replace(" ", " " + path)), `${plural}: ${name}`);
    }
  }
});

test("pod templates check their metadata and take no ephemeral containers", () => {
  for (const [plural, group, path] of workloads) {
    if (plural === "pods") continue;
    const template = path.slice(0, -".spec".length);
    assert.deepEqual(causes(plural, group, object(plural, { ephemeralContainers: [{ name: "debug", image: "example/debug" }] },
      { labels: { app: "web", tier: "not valid" }, annotations: { "bad key": "a" } })),
    [`FieldValueInvalid ${template}.labels`, `FieldValueInvalid ${template}.annotations`,
      `FieldValueForbidden ${template}.spec.ephemeralContainers`], plural);
  }
});

test("only Pods reject whitespace around an image", () => {
  const podSpec = { containers: [{ ...app, image: " example/app" }] };
  assert.deepEqual(causes("pods", "", object("pods", podSpec)), ["FieldValueInvalid spec.containers[0].image"]);
  assert.deepEqual(causes("deployments", "apps", object("deployments", podSpec)), []);
});

test("updates only report pod spec errors they introduce", () => {
  const stored = object("deployments", { priorityClassName: "Not_Valid" }) as unknown as KubernetesObject;
  const previous = { ...stored, apiVersion: "apps/v1", kind: "Deployment" };
  assert.deepEqual(causes("deployments", "apps", object("deployments", { priorityClassName: "Not_Valid" }), previous), []);
  assert.deepEqual(causes("deployments", "apps", object("deployments", { priorityClassName: "Not_Valid", nodeName: "Not_Valid" }), previous),
    ["FieldValueInvalid spec.template.spec.nodeName"]);
  assert.deepEqual(causes("deployments", "apps", object("deployments", { nodeName: "Not_Valid" }), previous, true), []);
});
