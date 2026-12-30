import assert from "node:assert/strict";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import { validateFlowControlObject } from "../../../src/server/api-priority-and-fairness-validation.js";

function object(kind: string, spec: Record<string, unknown>, name = "custom"): KubernetesObject {
  return { apiVersion: "flowcontrol.apiserver.k8s.io/v1", kind, metadata: { name }, spec };
}

function fields(value: KubernetesObject): string[] { return validateFlowControlObject(value).map((cause) => cause.field ?? ""); }

test("FlowSchema validates subjects and resource and non-resource rules", () => {
  const schema = object("FlowSchema", { matchingPrecedence: 100, distinguisherMethod: { type: "ByUser" },
    priorityLevelConfiguration: { name: "custom" }, rules: [{ subjects: [
      { kind: "User", user: { name: "alice" } }, { kind: "Group", group: { name: "developers" } },
      { kind: "ServiceAccount", serviceAccount: { name: "app", namespace: "test" } },
    ], resourceRules: [{ verbs: ["get", "list"], apiGroups: [""], resources: ["pods"], namespaces: ["test"] }],
    nonResourceRules: [{ verbs: ["get"], nonResourceURLs: ["/healthz", "/metrics/*"] }] }] });
  assert.deepEqual(fields(schema), []);
  const invalid = object("FlowSchema", { matchingPrecedence: 1, distinguisherMethod: { type: "Other" },
    priorityLevelConfiguration: { name: "BAD" }, rules: [{ subjects: [
      { kind: "ServiceAccount", serviceAccount: { name: "BAD", namespace: "BAD" }, user: { name: "alice" } },
      { kind: "User" }, { kind: "Unknown" },
    ], resourceRules: [{ verbs: ["*", "invalid"], apiGroups: [], resources: ["pods"], namespaces: ["*", "test"] }],
    nonResourceRules: [{ verbs: ["invalid"], nonResourceURLs: ["relative", "/bad//path*", "/bad path"] }] }, {}] });
  invalid.status = { conditions: [{ type: "Ready" }, { type: "Ready" }, {}] };
  const errors = fields(invalid);
  for (const field of ["spec.matchingPrecedence", "spec.distinguisherMethod.type", "spec.priorityLevelConfiguration.name",
    "spec.rules[0].subjects[0].user", "spec.rules[0].subjects[0].serviceAccount.name",
    "spec.rules[0].subjects[0].serviceAccount.namespace", "spec.rules[0].subjects[1].user", "spec.rules[0].subjects[2].kind",
    "spec.rules[0].resourceRules[0].verbs", "spec.rules[0].resourceRules[0].apiGroups", "spec.rules[0].resourceRules[0].namespaces",
    "spec.rules[0].nonResourceRules[0].verbs", "spec.rules[0].nonResourceRules[0].nonResourceURLs[1]",
    "spec.rules[1].subjects", "spec.rules[1]", "status.conditions[1].type", "status.conditions[2].type"]) {
    assert.ok(errors.includes(field), field);
  }
  assert.deepEqual(validateFlowControlObject({ ...invalid, apiVersion: "flowcontrol.apiserver.k8s.io/v1beta3" }), []);
});

test("priority levels validate limited, exempt, queue and reject configurations", () => {
  const limited = (limitResponse: Record<string, unknown>) => object("PriorityLevelConfiguration", {
    type: "Limited", limited: { nominalConcurrencyShares: 20, lendablePercent: 50, borrowingLimitPercent: 100, limitResponse },
  });
  assert.deepEqual(fields(limited({ type: "Queue", queuing: { queues: 64, handSize: 4, queueLengthLimit: 50 } })), []);
  assert.deepEqual(fields(limited({ type: "Reject" })), []);
  const invalid = limited({ type: "Queue", queuing: { queues: 10_000_001, handSize: 100, queueLengthLimit: 0 } });
  const errors = fields(invalid);
  for (const field of ["spec.limited.limitResponse.queuing.queues", "spec.limited.limitResponse.queuing.handSize",
    "spec.limited.limitResponse.queuing.queueLengthLimit"]) assert.ok(errors.includes(field), field);
  assert.ok(fields(limited({ type: "Reject", queuing: {} })).includes("spec.limited.limitResponse.queuing"));
  assert.ok(fields(limited({ type: "Queue" })).includes("spec.limited.limitResponse.queuing"));
  assert.ok(fields(limited({ type: "Other" })).includes("spec.limited.limitResponse.type"));
  const exempt = object("PriorityLevelConfiguration", { type: "Exempt", exempt: { nominalConcurrencyShares: -1, lendablePercent: 101 }, limited: {} });
  assert.ok(fields(exempt).includes("spec.type"));
  assert.ok(fields(exempt).includes("spec.exempt.nominalConcurrencyShares"));
  assert.ok(fields(exempt).includes("spec.exempt.lendablePercent"));
  assert.ok(fields(exempt).includes("spec.limited"));
  assert.ok(fields(object("PriorityLevelConfiguration", { type: "Limited" })).includes("spec.limited"));
  assert.ok(fields(object("PriorityLevelConfiguration", { type: "Other" })).includes("spec.type"));
});
