import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../src/api/resources.js";
import type { KubernetesObject, StatusCause } from "../src/api/types.js";
import {
  objectSelectorMatches,
  resourcePatternMatches,
  rulesMatch,
  validateAdmissionPolicyConfiguration,
  validatePolicyExpression,
  validatePolicyResourceRules,
} from "../src/cluster/validating-admission-policy.js";

const registry = new ResourceRegistry();
const pods = registry.getByPlural("pods")!;

test("policy selectors cover absent labels, explicit null and equivalent-resource misses", () => {
  const unlabeled: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: {} };
  assert.equal(objectSelectorMatches(null, undefined, undefined), true);
  assert.equal(objectSelectorMatches({ matchLabels: {} }, unlabeled, undefined), true);
  assert.equal(objectSelectorMatches({ matchLabels: { app: "web" } }, undefined, unlabeled), false);
  assert.equal(resourcePatternMatches("pods/*", "pods", undefined), false);
  assert.equal(resourcePatternMatches("pods/status", "pods", "scale"), false);
  assert.equal(rulesMatch([null], pods, undefined, "CREATE", "Exact", registry), false);
  assert.equal(rulesMatch([{ apiGroups: ["apps"], apiVersions: ["v1"], resources: ["pods"], operations: ["CREATE"] }],
    pods, undefined, "CREATE", "Equivalent", registry), false);
});

test("policy expressions and resource rules handle checker failures and empty fields", () => {
  const causes: StatusCause[] = [];
  validatePolicyExpression("bad", "fallback", causes, () => ({ valid: false }), "any");
  validatePolicyExpression("bad", "thrown", causes, () => { throw "unavailable"; }, "any");
  validatePolicyResourceRules([{ apiGroups: [], apiVersions: [], resources: [], operations: [], scope: "" }],
    "rules", true, causes);
  assert.ok(causes.some((cause) => cause.field === "fallback" && cause.message === "expression could not be checked"));
  assert.ok(causes.some((cause) => cause.field === "thrown" && cause.message === "expression is not valid CEL"));
  assert.ok(causes.some((cause) => cause.field === "rules[0].operations" && cause.reason === "FieldValueRequired"));
  assert.ok(causes.some((cause) => cause.field === "rules[0].scope"));
});

test("policy configuration rejects missing constraints and incomplete bindings", () => {
  const policy = registry.getByPlural("validatingadmissionpolicies", "admissionregistration.k8s.io", "v1")!;
  const binding = registry.getByPlural("validatingadmissionpolicybindings", "admissionregistration.k8s.io", "v1")!;
  const checkExpression = () => ({ valid: true, type: "bool" });
  const policyObject: KubernetesObject = {
    apiVersion: policy.apiVersion,
    kind: policy.kind,
    metadata: { name: "missing-constraints" },
    spec: { matchConditions: [{ name: "condition", expression: "true" }] },
  };
  assert.throws(() => validateAdmissionPolicyConfiguration(policy, policyObject, checkExpression));
  const bindingObject: KubernetesObject = {
    apiVersion: binding.apiVersion,
    kind: binding.kind,
    metadata: { name: "incomplete" },
    spec: { validationActions: [] },
  };
  assert.throws(() => validateAdmissionPolicyConfiguration(binding, bindingObject, checkExpression));
});
