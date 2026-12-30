import assert from "node:assert/strict";
import test from "node:test";
import type { KubernetesObject } from "../../src/api/types.js";
import { validateFlowControlObject } from "../../src/server/api-priority-and-fairness-validation.js";
import { mandatoryFlowControlSpec } from "../../src/server/api-priority-and-fairness.js";

const apiVersion = "flowcontrol.apiserver.k8s.io/v1";

function flowSchema(name: string, spec: unknown, status?: unknown): KubernetesObject {
  return { apiVersion, kind: "FlowSchema", metadata: { name }, spec: spec as Record<string, unknown> | undefined,
    ...(status === undefined ? {} : { status: status as Record<string, unknown> }) };
}

function priorityLevel(name: string, spec: unknown, metadata: Record<string, unknown> = {}, status?: unknown): KubernetesObject {
  return { apiVersion, kind: "PriorityLevelConfiguration", metadata: { name, ...metadata }, spec: spec as Record<string, unknown> | undefined,
    ...(status === undefined ? {} : { status: status as Record<string, unknown> }) };
}

function fields(causes: ReturnType<typeof validateFlowControlObject>): string[] {
  return causes.map((entry) => entry.field ?? "");
}

test("FlowSchema validation accepts supported subjects, rules, and status conditions", () => {
  const schema = flowSchema("workloads.example", {
    matchingPrecedence: 100,
    priorityLevelConfiguration: { name: "workloads" },
    distinguisherMethod: { type: "ByNamespace" },
    rules: [{
      subjects: [
        { kind: "ServiceAccount", serviceAccount: { namespace: "build-system", name: "runner" } },
        { kind: "ServiceAccount", serviceAccount: { namespace: "default", name: "*" } },
        { kind: "User", user: { name: "alice" } },
        { kind: "Group", group: { name: "developers" } },
      ],
      resourceRules: [{ verbs: ["get", "list"], apiGroups: ["apps"], resources: ["deployments"], namespaces: ["production"] }],
      nonResourceRules: [{ verbs: ["get"], nonResourceURLs: ["/healthz", "/readyz/*", "/"] }],
    }],
  }, { conditions: [{ type: "Dangling", status: "False" }] });

  assert.deepEqual(validateFlowControlObject(schema), []);
  const exemptSpec = mandatoryFlowControlSpec("FlowSchema", "exempt");
  assert.ok(exemptSpec);
  assert.deepEqual(validateFlowControlObject(flowSchema("exempt", exemptSpec)), []);
  assert.deepEqual(validateFlowControlObject({ ...schema, apiVersion: "flowcontrol.apiserver.k8s.io/v1beta3" }), []);
  assert.deepEqual(validateFlowControlObject({ ...schema, kind: "Other" }), []);
});

test("FlowSchema validation reports malformed identity, precedence, and rule details", () => {
  const invalid = flowSchema("Bad_Name", {
    matchingPrecedence: 10_001,
    priorityLevelConfiguration: { name: "bad/name" },
    distinguisherMethod: { type: "ByAddress" },
    rules: [
      { subjects: [], resourceRules: [], nonResourceRules: [] },
      {
        subjects: [
          { kind: "Unknown" },
          { kind: "User", user: {} },
          { kind: "Group", group: { name: "" }, user: { name: "forbidden" } },
          { kind: "ServiceAccount" },
          { kind: "ServiceAccount", serviceAccount: { name: "runner" } },
          { kind: "ServiceAccount", serviceAccount: { namespace: "Bad_Namespace", name: "bad/name" }, group: { name: "forbidden" } },
        ],
        resourceRules: [
          { verbs: [], apiGroups: [], resources: [], namespaces: [] },
          { verbs: ["*", "get", "invalid"], apiGroups: ["*", "apps"], resources: ["pods"], namespaces: ["*", "production"] },
          { verbs: ["get"], apiGroups: ["apps"], resources: ["deployments"], namespaces: ["Bad_Namespace"] },
        ],
        nonResourceRules: [
          { verbs: [], nonResourceURLs: [] },
          { verbs: ["*", "unknown"], nonResourceURLs: ["*", "/metrics"] },
          { verbs: ["invalid"], nonResourceURLs: ["", "healthz", "/space path", "/double//slash", "/mid*wild", "/**"] },
        ],
      },
    ],
  }, { conditions: [{ type: "Ready" }, { type: "Ready" }, { type: "" }] });

  const result = validateFlowControlObject(invalid);
  assert.ok(result.length >= 25);
  assert.ok(fields(result).includes("metadata.name"));
  assert.ok(fields(result).includes("spec.matchingPrecedence"));
  assert.ok(fields(result).includes("spec.distinguisherMethod.type"));
  assert.ok(fields(result).includes("spec.rules[1].resourceRules[1].verbs"));
  assert.ok(fields(result).includes("spec.rules[1].nonResourceRules[2].nonResourceURLs[3]"));
  assert.ok(fields(result).includes("status.conditions[1].type"));

  const specialPrecedence = validateFlowControlObject(flowSchema("ordinary", {
    matchingPrecedence: 1,
    priorityLevelConfiguration: { name: "workloads" },
    rules: [{ subjects: [{ kind: "User", user: { name: "alice" } }], resourceRules: [
      { verbs: ["get"], apiGroups: [""], resources: ["pods"], clusterScope: true },
    ] }],
  }));
  assert.ok(fields(specialPrecedence).includes("spec.matchingPrecedence"));

  const missingReference = validateFlowControlObject(flowSchema("ordinary", {
    matchingPrecedence: 100,
    priorityLevelConfiguration: {},
    rules: [{ subjects: [{ kind: "Group", group: { name: "*" } }], nonResourceRules: [
      { verbs: ["get"], nonResourceURLs: ["*"] },
    ] }],
  }));
  assert.ok(fields(missingReference).includes("spec.priorityLevelConfiguration.name"));

  const missingName = validateFlowControlObject({ apiVersion, kind: "FlowSchema", metadata: {}, spec: null } as unknown as KubernetesObject);
  assert.ok(fields(missingName).includes("metadata.name"));
  assert.ok(fields(missingName).includes("spec.priorityLevelConfiguration.name"));

  const mandatoryMismatch = validateFlowControlObject(flowSchema("exempt", { matchingPrecedence: 1 }));
  assert.ok(fields(mandatoryMismatch).includes("spec"));
});

test("PriorityLevel validation covers exempt, reject, queue, and malformed settings", () => {
  const exemptSpec = mandatoryFlowControlSpec("PriorityLevelConfiguration", "exempt");
  assert.ok(exemptSpec);
  assert.deepEqual(validateFlowControlObject(priorityLevel("exempt", exemptSpec)), []);

  const invalid: KubernetesObject[] = [
    priorityLevel("Bad_Name", { type: "Unknown", limited: {}, exempt: {} }, {
      annotations: { "flowcontrol.k8s.io/v1beta3-preserve-zero-concurrency-shares": "true" },
    }),
    priorityLevel("exempt", { type: "Limited", exempt: { nominalConcurrencyShares: -1.5, lendablePercent: 101 } }),
    priorityLevel("workloads", { type: "Exempt", exempt: { nominalConcurrencyShares: -1, lendablePercent: -1 }, limited: {} }),
    priorityLevel("workloads", { type: "Limited", exempt: {}, limited: {
      nominalConcurrencyShares: -1, lendablePercent: 101, borrowingLimitPercent: -1,
    } }),
    priorityLevel("workloads", { type: "Limited", limited: { limitResponse: { type: "Reject", queuing: {} } } }),
    priorityLevel("workloads", { type: "Limited", limited: { limitResponse: { type: "Queue" } } }),
    priorityLevel("workloads", { type: "Limited", limited: { limitResponse: { type: "Queue", queuing: {
      queues: 10_000_001, handSize: 11, queueLengthLimit: 0,
    } } } }, {}, { conditions: [{ type: "Ready" }, { type: "Ready" }] }),
    priorityLevel("workloads", { type: "Limited", limited: { limitResponse: { type: "Queue", queuing: {
      queues: 4, handSize: 5, queueLengthLimit: 1,
    } } } }),
    priorityLevel("workloads", { type: "Limited", limited: { limitResponse: { type: "Unknown" } } }),
    priorityLevel("workloads", null),
    { apiVersion, kind: "PriorityLevelConfiguration", metadata: {}, spec: null } as unknown as KubernetesObject,
  ];

  const results = invalid.map((object) => validateFlowControlObject(object));
  assert.ok(results.flat().length >= 20);
  assert.ok(fields(results[0] ?? []).includes("metadata.annotations"));
  assert.ok(fields(results[0] ?? []).includes("spec.type"));
  assert.ok(fields(results[1] ?? []).includes("spec.limited"));
  assert.ok(fields(results[4] ?? []).includes("spec.limited.limitResponse.queuing"));
  assert.ok(fields(results[5] ?? []).includes("spec.limited.limitResponse.queuing"));
  assert.ok(fields(results[6] ?? []).includes("spec.limited.limitResponse.queuing.handSize"));
  assert.ok(fields(results[10] ?? []).includes("metadata.name"));

  const validQueue = priorityLevel("workloads", { type: "Limited", limited: {
    nominalConcurrencyShares: 10, lendablePercent: 20, borrowingLimitPercent: 30,
    limitResponse: { type: "Queue", queuing: { queues: 10, handSize: 2, queueLengthLimit: 50 } },
  } });
  assert.deepEqual(validateFlowControlObject(validQueue), []);

  const mandatoryMismatch = validateFlowControlObject(priorityLevel("catch-all", {
    type: "Limited", limited: { nominalConcurrencyShares: 1, limitResponse: { type: "Reject" } },
  }));
  assert.ok(fields(mandatoryMismatch).includes("spec"));
});
