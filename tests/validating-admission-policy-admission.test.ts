import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../src/api/resources.js";
import { ApiError } from "../src/api/errors.js";
import type { UserInfo } from "../src/auth/authentication.js";
import type { RbacAuthorizer } from "../src/auth/rbac-authorizer.js";
import { ValidatingAdmissionPolicyAdmission, type ValidatingAdmissionPolicyRequest } from "../src/cluster/validating-admission-policy.js";
import { MemoryObjectStore } from "../src/storage/memory-object-store.js";

type Value = Record<string, unknown>;
type FixtureOptions = {
  policySpec?: Value;
  bindingSpec?: Value;
  namespaceLabels?: Record<string, string>;
  allowed?: boolean;
  evaluate?: (expression: string, context: Record<string, unknown>) => unknown;
};

const user: UserInfo = { username: "alice", groups: ["developers"] };

async function fixture(options: FixtureOptions = {}) {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const policyResource = registry.getByPlural("validatingadmissionpolicies", "admissionregistration.k8s.io", "v1")!;
  const bindingResource = registry.getByPlural("validatingadmissionpolicybindings", "admissionregistration.k8s.io", "v1")!;
  const podResource = registry.getByPlural("pods")!;
  const matchRule = { apiGroups: [""], apiVersions: ["v1"], resources: ["pods"], operations: ["UPDATE"] };
  await store.create(policyResource, {
    apiVersion: policyResource.apiVersion, kind: policyResource.kind, metadata: { name: "example" },
    spec: options.policySpec ?? { matchConstraints: { resourceRules: [matchRule], matchPolicy: "Exact" },
      validations: [{ expression: "allow" }] },
  });
  await store.create(bindingResource, {
    apiVersion: bindingResource.apiVersion, kind: bindingResource.kind, metadata: { name: "example-binding" },
    spec: options.bindingSpec ?? { policyName: "example", validationActions: ["Deny"] },
  });
  if (options.namespaceLabels !== undefined) {
    const namespaces = registry.getByPlural("namespaces")!;
    await store.create(namespaces, { apiVersion: "v1", kind: "Namespace", metadata: { name: "default", labels: options.namespaceLabels } });
  }
  const annotations = new Map<string, string>();
  const request: ValidatingAdmissionPolicyRequest = {
    uid: "request-1",
    resource: podResource,
    route: { namespace: "default", name: "web" },
    operation: "UPDATE",
    object: { apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "default", labels: { app: "api" } } },
    oldObject: { apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "default", labels: { app: "web" } } },
    user,
    dryRun: false,
    admissionWarnings: [],
    evaluateExpression: (expression, context) => options.evaluate?.(expression, context) ?? true,
    addAuditAnnotation: (key, value) => annotations.set(key, value),
  };
  const authorizer = { isAllowed: async () => options.allowed ?? true } as unknown as RbacAuthorizer;
  const admission = new ValidatingAdmissionPolicyAdmission(store, registry, authorizer);
  return { admission, request, annotations, registry, store, close: () => store.close() };
}

test("validating admission evaluates old and new selectors and records failures", async () => {
  const matchRule = { apiGroups: [""], apiVersions: ["v1"], resources: ["pods"], operations: ["UPDATE"] };
  const f = await fixture({
    namespaceLabels: { team: "blue" },
    policySpec: {
      matchConstraints: { resourceRules: [matchRule], matchPolicy: "Exact", namespaceSelector: { matchLabels: { team: "blue" } },
        objectSelector: { matchLabels: { app: "web" } }, matchConditions: [{ name: "ready", expression: "matches" }] },
      validations: [{ expression: "allow", messageExpression: "message", message: "static denial", reason: "Forbidden" }],
      auditAnnotations: [{ key: "result", valueExpression: "annotation" }],
    },
    bindingSpec: { policyName: "example", validationActions: ["Deny", "Warn", "Audit"], matchResources: {
      resourceRules: [matchRule], matchPolicy: "Exact", namespaceSelector: { matchLabels: { team: "blue" } },
      objectSelector: { matchLabels: { app: "web" } },
    } },
    evaluate: (expression) => expression === "matches" ? true : expression === "allow" ? false : expression === "message" ? "" : "green",
  });
  try {
    await assert.rejects(f.admission.admit(f.request), (error: unknown) => {
      assert.ok(error instanceof ApiError);
      assert.equal(error.reason, "Forbidden");
      assert.match(error.message, /static denial/);
      return true;
    });
    assert.equal(f.request.admissionWarnings.length, 1);
    assert.equal(f.annotations.get("example/result"), "green");
    assert.match(f.annotations.get("validation.policy.admission.k8s.io/validation_failure") ?? "", /example-binding/);
  } finally {
    await f.close();
  }
});

test("validating admission ignores evaluation failures under the Ignore policy", async () => {
  const f = await fixture({
    policySpec: {
      matchConstraints: { resourceRules: [{ apiGroups: [""], apiVersions: ["v1"], resources: ["pods"], operations: ["UPDATE"] }],
        matchConditions: [{ name: "broken", expression: "throws" }] },
      failurePolicy: "Ignore",
      validations: [{ expression: "not-evaluated" }],
      auditAnnotations: [{ key: "value", valueExpression: "not-evaluated" }],
    },
    bindingSpec: { policyName: "example", validationActions: ["Deny", "Audit"] },
    evaluate: () => { throw new Error("expression unavailable"); },
  });
  try {
    await f.admission.admit(f.request);
    assert.deepEqual(f.request.admissionWarnings, []);
    assert.deepEqual([...f.annotations], []);
  } finally {
    await f.close();
  }
});

test("parameter selectors authorize access and convert selected objects", async () => {
  const f = await fixture({
    policySpec: {
      matchConstraints: { resourceRules: [{ apiGroups: [""], apiVersions: ["v1"], resources: ["pods"], operations: ["UPDATE"] }] },
      paramKind: { apiVersion: "v1", kind: "ConfigMap" }, validations: [{ expression: "params" }],
    },
    bindingSpec: { policyName: "example", validationActions: ["Deny"], paramRef: {
      namespace: "default", selector: { matchLabels: { tier: "api" } }, parameterNotFoundAction: "Deny",
    } },
    evaluate: (expression, context) => expression === "params" && (context.params as Value | undefined)?.metadata !== undefined,
  });
  try {
    const configMaps = f.registry.getByPlural("configmaps")!;
    await f.store.create(configMaps, { apiVersion: "v1", kind: "ConfigMap", metadata: { name: "settings", namespace: "default", labels: { tier: "api" } } });
    await f.store.create(configMaps, { apiVersion: "v1", kind: "ConfigMap", metadata: { name: "other", namespace: "default", labels: { tier: "worker" } } });
    let conversions = 0;
    f.request.convertParameter = async (object) => {
      conversions += 1;
      return { ...object, data: { source: "converted" } };
    };
    await f.admission.admit(f.request);
    assert.equal(conversions, 1);
  } finally {
    await f.close();
  }
});

test("parameter lookup honors missing actions and authorization failures", async () => {
  const matchConstraints = { resourceRules: [{ apiGroups: [""], apiVersions: ["v1"], resources: ["pods"], operations: ["UPDATE"] }] };
  const allowedMissing = await fixture({
    policySpec: { matchConstraints, paramKind: { apiVersion: "v1", kind: "ConfigMap" }, validations: [{ expression: "true" }] },
    bindingSpec: { policyName: "example", validationActions: ["Deny"], paramRef: { name: "missing", parameterNotFoundAction: "Allow" } },
  });
  try {
    await allowedMissing.admission.admit(allowedMissing.request);
  } finally {
    await allowedMissing.close();
  }

  const unauthorized = await fixture({
    allowed: false,
    policySpec: { matchConstraints, failurePolicy: "Ignore", paramKind: { apiVersion: "v1", kind: "ConfigMap" }, validations: [{ expression: "true" }] },
    bindingSpec: { policyName: "example", validationActions: ["Deny"], paramRef: { name: "settings" } },
  });
  try {
    const configMaps = unauthorized.registry.getByPlural("configmaps")!;
    await unauthorized.store.create(configMaps, { apiVersion: "v1", kind: "ConfigMap", metadata: { name: "settings", namespace: "default" } });
    await assert.rejects(unauthorized.admission.admit(unauthorized.request), (error: unknown) =>
      error instanceof ApiError && error.reason === "Forbidden");
  } finally {
    await unauthorized.close();
  }
});

test("policy resource and namespace selectors can exclude an otherwise matching request", async () => {
  const matchRule = { apiGroups: [""], apiVersions: ["v1"], resources: ["pods"], operations: ["UPDATE"] };
  const excluded = await fixture({
    policySpec: { matchConstraints: { resourceRules: [matchRule], excludeResourceRules: [matchRule] }, validations: [{ expression: "deny" }] },
    bindingSpec: { policyName: "example", validationActions: ["Deny"] },
    evaluate: () => { throw new Error("excluded policy must not evaluate"); },
  });
  try {
    await excluded.admission.admit(excluded.request);
  } finally {
    await excluded.close();
  }

  const namespaceMismatch = await fixture({
    namespaceLabels: { team: "worker" },
    policySpec: { matchConstraints: { resourceRules: [matchRule], namespaceSelector: { matchLabels: { team: "api" } } },
      validations: [{ expression: "deny" }] },
    bindingSpec: { policyName: "example", validationActions: ["Deny"] },
    evaluate: () => { throw new Error("namespace mismatch must skip evaluation"); },
  });
  try {
    await namespaceMismatch.admission.admit(namespaceMismatch.request);
  } finally {
    await namespaceMismatch.close();
  }
});
