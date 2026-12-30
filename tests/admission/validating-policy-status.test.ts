import assert from "node:assert/strict";
import test from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { ApiError } from "../../src/api/errors.js";
import { ResourceRegistry } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { ValidatingPolicyStatusController } from "../../src/cluster/validating-policy-status-controller.js";
import { validatingPolicyTypeWarnings } from "../../src/cluster/validating-policy-typechecking.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";
import { evaluatePolicyExpression, policyResultToJson } from "../../src/server/admission-cel.js";
import { policyExpressionEvaluator } from "../../src/cluster/policy-variables.js";

test("policy variables retain CEL integer types", async () => {
  const evaluate = policyExpressionEvaluator({ variables: [
    { name: "replicas", expression: "object.spec.replicas" },
    { name: "odd", expression: "variables.replicas % 2 == 1" },
  ] }, { object: { spec: { replicas: 3 } } }, evaluatePolicyExpression);
  assert.equal(await evaluate("variables.odd && variables.replicas > 1"), true);
  assert.deepEqual(policyResultToJson({ replicas: 3n, nested: [1n] }), { replicas: 3, nested: [1] });
});

test("policy variable cycles surface a clear error", async () => {
  const evaluate = policyExpressionEvaluator({ variables: [
    { name: "first", expression: "variables.second" },
    { name: "second", expression: "variables.first" },
  ] }, {}, (expression, context) => {
    const variables = context.variables as Record<string, unknown>;
    return expression === "variables.first" ? variables.first : variables.second;
  });
  await assert.rejects(evaluate("variables.first"), /cyclic variable reference: first/);
});

test("policy type checking uses resource schemas and ordered variables", () => {
  const registry = new ResourceRegistry();
  const policy: KubernetesObject = {
    apiVersion: "admissionregistration.k8s.io/v1", kind: "ValidatingAdmissionPolicy", metadata: { name: "example" },
    spec: {
      matchConstraints: { resourceRules: [{ apiGroups: [""], apiVersions: ["v1"], resources: ["pods"] }] },
      variables: [{ name: "containers", expression: "object.spec.containers" }],
      validations: [
        { expression: 'variables.containers.all(c, c.name != "")' },
        { expression: "object.spec.containers.all(c, c.image != 1)" },
        { expression: "object.spec.missingField == 1", messageExpression: "object.spec.missingField" },
      ],
    },
  };
  const warnings = validatingPolicyTypeWarnings(policy, registry);
  assert.deepEqual(warnings.map((warning) => warning.fieldRef), [
    "spec.validations[1].expression", "spec.validations[2].expression", "spec.validations[2].messageExpression",
  ]);
  assert.match(warnings[0]?.warning ?? "", /string.*int/);
  assert.match(warnings[1]?.warning ?? "", /missingField/);
  policy.spec = { ...policy.spec, matchConstraints: { resourceRules: [{ apiGroups: ["*"], apiVersions: ["*"], resources: ["*"] }] } };
  assert.deepEqual(validatingPolicyTypeWarnings(policy, registry), []);
});

test("custom resource policy warnings use Kubernetes type diagnostics", () => {
  const registry = new ResourceRegistry();
  registry.registerCustomResourceDefinition({ apiVersion: "apiextensions.k8s.io/v1", kind: "CustomResourceDefinition",
    metadata: { name: "crontabs.example.com" }, spec: { group: "example.com", scope: "Namespaced",
      names: { plural: "crontabs", singular: "crontab", kind: "CronTab" }, versions: [{ name: "v1", served: true, storage: true,
        schema: { openAPIV3Schema: { type: "object", properties: { spec: { type: "object", properties: { replicas: { type: "integer" } } } } } } }] } });
  const warnings = validatingPolicyTypeWarnings({ apiVersion: "admissionregistration.k8s.io/v1", kind: "ValidatingAdmissionPolicy",
    metadata: { name: "example" }, spec: { matchConstraints: { resourceRules: [{ apiGroups: ["example.com"], apiVersions: ["v1"], resources: ["crontabs"] }] },
      paramKind: { apiVersion: "example.com/v1", kind: "CronTab" },
      validations: [{ expression: "object.spec.replicas > '1'" }, { expression: "object.spec.maxRetries < 10" },
        { expression: "params.spec.replicas > '1'" }] } }, registry);
  assert.match(warnings[0]?.warning ?? "", /found no matching overload for '_>_' applied to '\(int, string\)'/);
  assert.match(warnings[1]?.warning ?? "", /undefined field 'maxRetries'/);
  assert.match(warnings[2]?.warning ?? "", /found no matching overload for '_>_' applied to '\(int, string\)'/);
});

test("status controller observes policy generations and preserves status conditions", async () => {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const resource = registry.getByPlural("validatingadmissionpolicies", "admissionregistration.k8s.io");
  assert.ok(resource);
  const policy = await store.create(resource, {
    apiVersion: resource.apiVersion, kind: resource.kind, metadata: { name: "example", generation: 1 },
    spec: { matchConstraints: { resourceRules: [{ apiGroups: [""], apiVersions: ["v1"], resources: ["configmaps"] }] },
      validations: [{ expression: "object.missing == 1" }] },
    status: { conditions: [{ type: "Ready", status: "True" }] },
  });
  const abort = new AbortController();
  const running = new ValidatingPolicyStatusController(store, registry).run(abort.signal);
  const waitForGeneration = async (generation: number): Promise<KubernetesObject> => {
    for (let attempt = 0; attempt < 100; attempt++) {
      const current = await store.get(resource, undefined, "example");
      if (current?.status?.observedGeneration === generation) return current;
      await delay(50);
    }
    throw new Error("policy status was not reconciled");
  };
  try {
    const first = await waitForGeneration(1);
    assert.deepEqual(first.status?.conditions, [{ type: "Ready", status: "True" }]);
    assert.equal((first.status?.typeChecking as { expressionWarnings: unknown[] }).expressionWarnings.length, 1);
    const updated = structuredClone(first);
    updated.metadata.generation = (policy.metadata.generation ?? 1) + 1;
    updated.spec = { ...updated.spec, validations: [{ expression: 'object.metadata.name != ""' }] };
    await store.update(resource, updated, first.metadata.resourceVersion);
    const second = await waitForGeneration(2);
    assert.deepEqual(second.status?.typeChecking, {});
  } finally {
    abort.abort();
    await running;
  }
});

test("status controller tolerates concurrent conflicts and deletions", async (context) => {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const resource = registry.getByPlural("validatingadmissionpolicies", "admissionregistration.k8s.io");
  assert.ok(resource);
  const policy = (name: string) => ({ apiVersion: resource.apiVersion, kind: resource.kind, metadata: { name, generation: 1 },
    spec: { matchConstraints: { resourceRules: [{ apiGroups: [""], apiVersions: ["v1"], resources: ["configmaps"] }] } } });
  await store.create(resource, policy("conflict"));
  await store.create(resource, policy("deleted"));
  let attempts = 0;
  context.mock.method(store, "update", async (...args: Parameters<typeof store.update>) => {
    attempts += 1;
    const name = args[1].metadata.name;
    throw new ApiError(name === "conflict" ? "Conflict" : "NotFound", "policy changed concurrently");
  });
  const abort = new AbortController();
  const running = new ValidatingPolicyStatusController(store, registry).run(abort.signal);
  try {
    for (let attempt = 0; attempt < 100 && attempts < 2; attempt += 1) await delay(5);
    assert.equal(attempts, 2);
  } finally {
    abort.abort();
    await running;
  }
});
