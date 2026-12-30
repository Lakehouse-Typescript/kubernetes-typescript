import assert from "node:assert/strict";
import test from "node:test";
import type { UserInfo } from "../../src/auth/authentication.js";
import type { AuthorizationAttributes, RbacAuthorizer } from "../../src/auth/rbac-authorizer.js";
import { ResourceRegistry } from "../../src/api/resources.js";
import type { KubernetesObject, StatusCause } from "../../src/api/types.js";
import {
  AdmissionPolicyAuthorizationDecision,
  AdmissionPolicyAuthorizer,
  appendCause,
  objectSelectorMatches,
  resourcePatternMatches,
  rulesMatch,
  validateAdmissionPolicyConfiguration,
  validatePolicyExpression,
  validatePolicyResourceRules,
} from "../../src/cluster/validating-admission-policy.js";

const registry = new ResourceRegistry();
const pods = registry.getByPlural("pods")!;
const user: UserInfo = { username: "alice", groups: ["developers"] };

test("admission policy authorization decisions distinguish denial and failures", async () => {
  const allowed = new AdmissionPolicyAuthorizationDecision(Promise.resolve(true));
  assert.equal(await allowed.allowed(), true);
  assert.equal(await allowed.denied(), false);
  assert.equal(await allowed.errored(), false);
  assert.equal(await allowed.reason(), "RBAC: allowed");
  assert.equal(await allowed.error(), "");

  const denied = new AdmissionPolicyAuthorizationDecision(Promise.resolve(false));
  assert.equal(await denied.allowed(), false);
  assert.equal(await denied.denied(), true);
  assert.equal(await denied.errored(), false);
  assert.equal(await denied.reason(), "RBAC: denied");

  const failed = new AdmissionPolicyAuthorizationDecision(Promise.reject(new Error("authorization unavailable")));
  assert.equal(await failed.allowed(), false);
  assert.equal(await failed.denied(), false);
  assert.equal(await failed.errored(), true);
  assert.equal(await failed.reason(), "RBAC: authorization check failed");
  assert.equal(await failed.error(), "authorization unavailable");

  const unknownFailure = new AdmissionPolicyAuthorizationDecision(Promise.reject("unavailable"));
  assert.equal(await unknownFailure.error(), "unavailable");
});

test("admission policy authorization builders preserve request attributes", async () => {
  const checks: Array<{ user: UserInfo; attributes: AuthorizationAttributes }> = [];
  const rbac = { isAllowed: async (checkUser: UserInfo, attributes: AuthorizationAttributes) => {
    checks.push({ user: checkUser, attributes });
    return attributes.verb === "get";
  } } as unknown as RbacAuthorizer;
  const authorizer = new AdmissionPolicyAuthorizer(rbac, user, { group: "", resource: "pods" });

  const result = await authorizer.group("apps").resource("deployments").namespace("default").name("web")
    .subresource("status").fieldSelector("spec.nodeName=node").labelSelector("app=web").check("get").allowed();
  assert.equal(result, true);
  assert.deepEqual(checks[0], {
    user,
    attributes: { group: "apps", resource: "deployments", namespace: "default", name: "web", subresource: "status",
      fieldSelector: "spec.nodeName=node", labelSelector: "app=web", verb: "get" },
  });
  assert.equal(await authorizer.path("/healthz").check("post").denied(), true);
  assert.deepEqual(checks[1], { user, attributes: { nonResourceURL: "/healthz", verb: "post" } });
  assert.throws(() => authorizer.group("apps").resource("  "), /resource must not be empty/);
  assert.throws(() => authorizer.path("  "), /path must not be empty/);

  const serviceAccount = authorizer.serviceAccount("default", "reader.example");
  await serviceAccount.requestResource.check("get").allowed();
  assert.equal(checks[2]?.user.username, "system:serviceaccount:default:reader.example");
  assert.throws(() => authorizer.serviceAccount("default", "bad_name"), /Invalid service account name/);
  assert.throws(() => authorizer.serviceAccount("bad_namespace", "reader"), /Invalid service account namespace/);
  assert.throws(() => authorizer.serviceAccount("x".repeat(64), "reader"), /Invalid service account namespace/);
});

test("admission resource patterns and rules match exact and equivalent resources", () => {
  assert.equal(resourcePatternMatches("pods", "pods", undefined), true);
  assert.equal(resourcePatternMatches("*", "pods", undefined), true);
  assert.equal(resourcePatternMatches("pods", "pods", "status"), false);
  assert.equal(resourcePatternMatches("pods/*", "pods", "status"), true);
  assert.equal(resourcePatternMatches("*/status", "pods", "status"), true);
  assert.equal(resourcePatternMatches("*/status", "pods", undefined), false);
  assert.equal(resourcePatternMatches("deployments/status", "pods", "status"), false);

  const exactRule = [{ apiGroups: [""], apiVersions: ["v1"], resources: ["pods"], operations: ["CREATE"] }];
  assert.equal(rulesMatch(exactRule, pods, undefined, "CREATE", "Exact", registry), true);
  assert.equal(rulesMatch(exactRule, pods, undefined, "UPDATE", "Exact", registry), false);
  assert.equal(rulesMatch(exactRule, pods, "status", "CREATE", "Exact", registry), false);
  assert.equal(rulesMatch(undefined, pods, undefined, "CREATE", "Exact", registry), false);
  assert.equal(rulesMatch([{ ...exactRule[0], resources: ["pods/status"] }], pods, "status", "CREATE", "Exact", registry), true);
  assert.equal(rulesMatch([{ ...exactRule[0], scope: "Cluster" }], pods, undefined, "CREATE", "Exact", registry), false);

  const alternatePods = { ...pods, apiVersion: "v1beta1", version: "v1beta1" };
  const alternateRegistry = new ResourceRegistry([pods, alternatePods]);
  assert.equal(rulesMatch([{ ...exactRule[0], apiVersions: ["v1beta1"] }], pods, undefined, "CREATE", "Equivalent", alternateRegistry), true);
  assert.equal(rulesMatch([{ ...exactRule[0], apiVersions: ["v1beta1"] }], pods, undefined, "CREATE", "Exact", alternateRegistry), false);
});

test("admission object selectors evaluate labels and all supported operators", () => {
  const current: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { labels: { app: "web", tier: "frontend" } } };
  const old: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { labels: { app: "api" } } };
  assert.equal(objectSelectorMatches(undefined, undefined, undefined), true);
  assert.equal(objectSelectorMatches({ matchLabels: { app: "web" } }, current, undefined), true);
  assert.equal(objectSelectorMatches({ matchLabels: { app: "web" } }, undefined, old), false);
  assert.equal(objectSelectorMatches({ matchExpressions: [
    { key: "app", operator: "In", values: ["web", "api"] },
    { key: "tier", operator: "Exists" },
    { key: "missing", operator: "DoesNotExist" },
    { key: "tier", operator: "NotIn", values: ["backend"] },
  ] }, current, undefined), true);
  assert.equal(objectSelectorMatches({ matchExpressions: [{ key: "app", operator: "NotIn", values: ["web"] }] }, current, undefined), false);
  assert.equal(objectSelectorMatches({ matchExpressions: [{ key: "app", operator: "Exists" }] }, old, undefined), true);
  assert.equal(objectSelectorMatches({ matchExpressions: [{ key: "missing", operator: "Exists" }] }, current, undefined), false);
  assert.equal(objectSelectorMatches({ matchExpressions: [{ key: "app", operator: "Unsupported" }] }, current, undefined), false);
  assert.equal(objectSelectorMatches({ matchExpressions: [null] }, current, undefined), false);
  assert.equal(objectSelectorMatches({ matchLabels: { app: 7 } }, current, undefined), false);
  assert.equal(objectSelectorMatches([], current, undefined), false);
});

test("admission policy expression and resource rule validation report causes", () => {
  const causes: StatusCause[] = [];
  appendCause(causes, "spec.example", "invalid");
  appendCause(causes, "spec.required", "missing", "FieldValueRequired");
  assert.deepEqual(causes.map((cause) => cause.reason), ["FieldValueInvalid", "FieldValueRequired"]);

  const checkExpression = (expression: string) => expression === "broken"
    ? { valid: false, error: new Error("invalid expression") }
    : { valid: true, type: expression };
  validatePolicyExpression(undefined, "required", causes, checkExpression, "bool");
  validatePolicyExpression("string", "boolean", causes, checkExpression, "bool");
  validatePolicyExpression("bool", "boolean-valid", causes, checkExpression, "bool");
  validatePolicyExpression("number", "string", causes, checkExpression, "string");
  validatePolicyExpression("number", "string-or-null", causes, checkExpression, "stringOrNull");
  validatePolicyExpression("broken", "invalid", causes, checkExpression, "any");
  validatePolicyExpression("unknown", "dynamic", causes, () => ({ valid: true, type: "dyn" }), "any");
  assert.ok(causes.some((cause) => cause.message === "expression is required"));
  assert.ok(causes.some((cause) => cause.message === "expression must evaluate to a boolean"));
  assert.ok(causes.some((cause) => cause.message === "expression must evaluate to a string"));
  assert.ok(causes.some((cause) => cause.message === "expression must evaluate to a string or null"));
  assert.ok(causes.some((cause) => cause.message === "invalid expression"));

  const ruleCauses: StatusCause[] = [];
  validatePolicyResourceRules(undefined, "optional", false, ruleCauses);
  validatePolicyResourceRules([], "required", true, ruleCauses);
  validatePolicyResourceRules("invalid", "array", false, ruleCauses);
  validatePolicyResourceRules([null, {
    apiGroups: ["*", "apps"], apiVersions: [], resources: ["pods"], operations: ["*", "BOGUS"], scope: "Unknown",
  }], "rules", false, ruleCauses);
  assert.ok(ruleCauses.some((cause) => cause.field === "required"));
  assert.ok(ruleCauses.some((cause) => cause.field === "array"));
  assert.ok(ruleCauses.some((cause) => cause.field === "rules[0]"));
  assert.ok(ruleCauses.some((cause) => cause.field === "rules[1].apiGroups"));
  assert.ok(ruleCauses.some((cause) => cause.field === "rules[1].apiVersions"));
  assert.ok(ruleCauses.some((cause) => cause.message === "unsupported operation" || cause.message === "contains an unsupported operation"));
  assert.ok(ruleCauses.some((cause) => cause.field === "rules[1].scope"));
});

test("admission policy configuration validates the policy and binding branches", () => {
  const policy = registry.getByPlural("validatingadmissionpolicies", "admissionregistration.k8s.io", "v1")!;
  const binding = registry.getByPlural("validatingadmissionpolicybindings", "admissionregistration.k8s.io", "v1")!;
  const checkExpression = (expression: string) => expression === "true"
    ? { valid: true, type: "bool" }
    : { valid: true, type: "string" };
  const policyObject: KubernetesObject = { apiVersion: policy.apiVersion, kind: policy.kind, metadata: { name: "sample" }, spec: {
    matchConstraints: { resourceRules: [{ apiGroups: [""], apiVersions: ["v1"], resources: ["pods"], operations: ["CREATE"] }] },
    validations: [{ expression: "true" }], variables: [{ name: "valid", expression: "value" }],
    auditAnnotations: [{ key: "example.com/result", valueExpression: "value" }],
  } };
  assert.doesNotThrow(() => validateAdmissionPolicyConfiguration(policy, policyObject, checkExpression));
  assert.throws(() => validateAdmissionPolicyConfiguration(policy, { ...policyObject, spec: {
    matchConstraints: { matchPolicy: "Unknown", resourceRules: [{ apiGroups: ["*", "apps"], apiVersions: ["v1"],
      resources: ["validatingadmissionpolicies"], operations: ["CREATE"] }] },
    failurePolicy: "Unknown", validations: [{ expression: "false\ntrue" }],
  } }, checkExpression));

  const bindingObject: KubernetesObject = { apiVersion: binding.apiVersion, kind: binding.kind, metadata: { name: "sample" }, spec: {
    policyName: "sample", validationActions: ["Deny", "Warn", "Other", "Deny"],
    paramRef: { name: "param", selector: {}, parameterNotFoundAction: "Other" },
    matchResources: { matchPolicy: "Unknown", resourceRules: [] },
  } };
  assert.throws(() => validateAdmissionPolicyConfiguration(binding, bindingObject, checkExpression));
  assert.doesNotThrow(() => validateAdmissionPolicyConfiguration({ ...policy, group: "example.com" }, policyObject, checkExpression));
});
