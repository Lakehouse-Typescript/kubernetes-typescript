import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { normalizeObject, ResourceRegistry } from "../../../src/api/resources.js";

const registry = new ResourceRegistry(undefined, { taintTolerationComparisonOperators: true, volumeBindMountOptions: true });
const pods = registry.getByPlural("pods")!;

function pod(spec: Record<string, unknown>) {
  return normalizeObject({ metadata: { name: "web" }, spec: {
    containers: [{ name: "app", image: "example/app" }], ...spec,
  } }, pods, "test", { validateSchema: false });
}

function invalidFields(action: () => unknown): Set<string> {
  try { action(); } catch (error) {
    assert.ok(error instanceof ApiError);
    assert.equal(error.reason, "Invalid");
    return new Set((error.details.causes ?? []).map((cause) => cause.field ?? ""));
  }
  assert.fail("expected invalid Pod");
}

function includes(fields: Set<string>, expected: string[]) {
  for (const field of expected) assert.ok(fields.has(field), `missing ${field} in ${[...fields].join(", ")}`);
}

test("Pod affinity validates term structure, namespaces and label key conflicts", () => {
  const required = "spec.affinity.podAffinity.requiredDuringSchedulingIgnoredDuringExecution";
  const preferred = "spec.affinity.podAntiAffinity.preferredDuringSchedulingIgnoredDuringExecution";
  const fields = invalidFields(() => pod({ affinity: {
    podAffinity: { requiredDuringSchedulingIgnoredDuringExecution: [
      null, { topologyKey: "invalid key", labelSelector: [], namespaceSelector: "bad", namespaces: ["Bad"],
        matchLabelKeys: ["tenant"], mismatchLabelKeys: ["other"] },
      { topologyKey: "zone", labelSelector: { matchExpressions: [{ key: "app", operator: "Exists" }] },
        matchLabelKeys: ["app", "tenant", "bad key"], mismatchLabelKeys: ["tenant"] },
      { topologyKey: "zone", matchLabelKeys: ["tenant"] },
    ] },
    podAntiAffinity: { preferredDuringSchedulingIgnoredDuringExecution: [
      null, { weight: 0, podAffinityTerm: { topologyKey: "zone", namespaces: "bad", matchLabelKeys: "bad" } },
    ] },
  } }));
  includes(fields, [required + "[0].topologyKey", required + "[1].topologyKey", required + "[1].labelSelector",
    required + "[1].namespaceSelector", required + "[1].namespaces[0]", required + "[3].matchLabelKeys",
    required + "[2].matchLabelKeys[0]", required + "[2].matchLabelKeys[1]", required + "[2].matchLabelKeys[2]",
    preferred + "[0].weight", preferred + "[1].weight", preferred + "[1].podAffinityTerm.namespaces",
    preferred + "[1].podAffinityTerm.matchLabelKeys"]);
  includes(invalidFields(() => pod({ affinity: { podAffinity: { requiredDuringSchedulingIgnoredDuringExecution: "bad" },
    podAntiAffinity: [] } })), [required, "spec.affinity.podAntiAffinity"]);
  const preferredPodAffinity = "spec.affinity.podAffinity.preferredDuringSchedulingIgnoredDuringExecution";
  includes(invalidFields(() => pod({ affinity: { podAffinity: {
    preferredDuringSchedulingIgnoredDuringExecution: "bad",
  } } })), [preferredPodAffinity]);
  const invalidWeights = [1.5, 101, "50"].map((weight) => ({ weight, podAffinityTerm: { topologyKey: "zone" } }));
  includes(invalidFields(() => pod({ affinity: { podAffinity: {
    preferredDuringSchedulingIgnoredDuringExecution: invalidWeights,
  } } })), invalidWeights.map((_, index) => `${preferredPodAffinity}[${index}].weight`));
  includes(invalidFields(() => pod({ affinity: "invalid" })), ["spec.affinity"]);
});

test("topology spread reports independent constraints and duplicate keys", () => {
  const prefix = "spec.topologySpreadConstraints";
  const fields = invalidFields(() => pod({ topologySpreadConstraints: [
    null,
    { maxSkew: 0, topologyKey: "", whenUnsatisfiable: "Other", minDomains: 0,
      nodeAffinityPolicy: "Other", nodeTaintsPolicy: "Other", labelSelector: [], matchLabelKeys: "bad" },
    { maxSkew: 1, topologyKey: "zone", whenUnsatisfiable: "ScheduleAnyway", minDomains: 2,
      labelSelector: { matchLabels: { app: "web" }, matchExpressions: [{ key: "zone", operator: "Exists" }] },
      matchLabelKeys: ["app", "tenant", "tenant", "bad key", "zone"] },
    { maxSkew: 1, topologyKey: "zone", whenUnsatisfiable: "ScheduleAnyway" },
  ] }));
  includes(fields, [prefix + "[0].maxSkew", ...["maxSkew", "topologyKey", "whenUnsatisfiable", "minDomains", "nodeAffinityPolicy",
    "nodeTaintsPolicy", "labelSelector", "matchLabelKeys"].map((field) => prefix + "[1]." + field),
    prefix + "[2].minDomains", prefix + "[2].matchLabelKeys[0]", prefix + "[2].matchLabelKeys[2]",
    prefix + "[2].matchLabelKeys[3]", prefix + "[2].matchLabelKeys[4]", prefix + "[3]"]);
  assert.doesNotThrow(() => pod({ topologySpreadConstraints: [{ maxSkew: 1, topologyKey: "zone",
    whenUnsatisfiable: "DoNotSchedule", minDomains: 2, nodeAffinityPolicy: "Honor", nodeTaintsPolicy: "Ignore",
    labelSelector: { matchExpressions: [{ key: "app", operator: "In", values: ["web"] }] }, matchLabelKeys: ["tenant"] }] }));
});

test("ephemeral containers enforce names, targets and forbidden settings", () => {
  assert.doesNotThrow(() => pod({ initContainers: [{ name: "setup", image: "example/setup" }],
    ephemeralContainers: [{ name: "debug", image: "example/debug", targetContainerName: "setup" }] }));
  const fields = invalidFields(() => pod({ volumes: [{ name: "scratch", emptyDir: {} }], ephemeralContainers: [
    null, { name: "app", image: "", targetContainerName: "missing", ports: [{ containerPort: 80 }],
      resources: { limits: { cpu: "1" } }, volumeMounts: [{ name: "scratch", mountPath: "/scratch", subPath: "file" }] },
    { name: "Bad", image: "example/debug", restartPolicy: "Always", readinessProbe: { exec: { command: ["true"] } } },
    { image: "example/debug" },
  ] }));
  includes(fields, ["spec.ephemeralContainers[0].name", "spec.ephemeralContainers[1].name",
    "spec.ephemeralContainers[1].image", "spec.ephemeralContainers[1].targetContainerName",
    "spec.ephemeralContainers[1].ports", "spec.ephemeralContainers[1].resources",
    "spec.ephemeralContainers[1].volumeMounts[0].subPath", "spec.ephemeralContainers[2].name",
    "spec.ephemeralContainers[2].restartPolicy", "spec.ephemeralContainers[2].readinessProbe",
    "spec.ephemeralContainers[3].name"]);
});

test("container restart rules and tolerations validate their supported operators", () => {
  assert.doesNotThrow(() => pod({ containers: [{ name: "app", image: "example/app", restartPolicy: "OnFailure",
    restartPolicyRules: [{ action: "Restart", exitCodes: { operator: "In", values: [42] } }] }],
    tolerations: [{ key: "example.com/score", operator: "Gt", value: "10", effect: "NoSchedule" }] }));
  const fields = invalidFields(() => pod({ containers: [{ name: "app", image: "example/app",
    restartPolicyRules: [null, { action: "Other", exitCodes: { operator: "Other", values: "bad" } }] }],
    tolerations: [{ key: "", operator: "Equal", value: "bad value", effect: "NoSchedule", tolerationSeconds: 2 },
      { key: "score", operator: "Lt", value: "01" }] }));
  includes(fields, ["spec.containers[0].restartPolicy", "spec.containers[0].restartPolicyRules[0].action",
    "spec.containers[0].restartPolicyRules[1].action", "spec.containers[0].restartPolicyRules[1].exitCodes.operator",
    "spec.containers[0].restartPolicyRules[1].exitCodes.values", "spec.tolerations[0].operator",
    "spec.tolerations[0].effect", "spec.tolerations[0].value", "spec.tolerations[1].value"]);
});

test("container restart rules enforce count and exit-code limits and accept both actions", () => {
  for (const rule of [
    { action: "RestartAllContainers", exitCodes: { operator: "In", values: [1] } },
    { action: "Restart", exitCodes: { operator: "NotIn", values: [1] } },
  ]) {
    assert.doesNotThrow(() => pod({ containers: [{ name: "app", image: "example/app", restartPolicy: "OnFailure",
      restartPolicyRules: [rule] }] }));
  }

  const tooManyRules = Array.from({ length: 21 }, (_, index) => ({ action: "Restart", exitCodes: {
    operator: "In", values: [index],
  } }));
  includes(invalidFields(() => pod({ containers: [{ name: "app", image: "example/app", restartPolicy: "OnFailure",
    restartPolicyRules: tooManyRules }] })), ["spec.containers[0].restartPolicyRules"]);

  includes(invalidFields(() => pod({ containers: [{ name: "app", image: "example/app", restartPolicy: "OnFailure",
    restartPolicyRules: [{ action: "Restart" }] }] })), ["spec.containers[0].restartPolicyRules[0].exitCodes"]);

  includes(invalidFields(() => pod({ containers: [{ name: "app", image: "example/app", restartPolicy: "OnFailure",
    restartPolicyRules: [{ action: "Restart", exitCodes: { operator: "In", values: Array.from({ length: 256 }, (_, index) => index) } }] }] })),
  ["spec.containers[0].restartPolicyRules[0].exitCodes.values"]);
  includes(invalidFields(() => pod({ containers: [{ name: "app", image: "example/app", restartPolicyRules: "invalid" }] })),
    ["spec.containers[0].restartPolicyRules"]);
});

test("ephemeral container validation handles malformed lists and empty optional fields", () => {
  includes(invalidFields(() => pod({ ephemeralContainers: "invalid" })), ["spec.ephemeralContainers"]);
  includes(invalidFields(() => pod({ containers: "invalid", initContainers: "invalid",
    ephemeralContainers: [{ name: "debug", image: "example/debug" }] })), ["spec.containers"]);
  assert.doesNotThrow(() => pod({ volumes: [{ name: "scratch", emptyDir: {} }], ephemeralContainers: [{ name: "debug", image: "example/debug",
    resources: {}, lifecycle: {}, livenessProbe: null, readinessProbe: false, startupProbe: "",
    resizePolicy: null, volumeMounts: [{ name: "scratch", mountPath: "/scratch", subPath: "", subPathExpr: "" }] }] }));
});
