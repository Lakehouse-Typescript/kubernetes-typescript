import assert from "node:assert/strict";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { loadAuditPolicy, matchingAuditRule, type AuditRequestMatch } from "../../../src/audit/audit-policy.js";
import { AuditLogger, AuditRequestSession, captureAuditAnnotation, type AuditRequestContext } from "../../../src/audit/audit-logger.js";
import type { AuditEventSinks } from "../../../src/audit/audit-event-sinks.js";
import type { AuditPolicy } from "../../../src/audit/audit-policy.js";
import type { IncomingMessage } from "node:http";

test("audit responses retain owned data and snapshot shared data", () => {
  const policy: AuditPolicy = { omitStages: [], omitManagedFields: false, rules: [{
    level: "RequestResponse", users: [], userGroups: [], verbs: [], resources: [], namespaces: [], nonResourceURLs: [], omitStages: [],
  }] };
  const events: Array<Record<string, unknown>> = [];
  const sinks = { record: (event: Record<string, unknown>) => events.push(event) } as unknown as AuditEventSinks;
  const context: AuditRequestContext = { auditID: "test", requestURI: "/api/v1/pods", sourceIPs: [],
    match: { username: "", groups: [], verb: "list", resource: "pods" } };
  const response = { items: [{ value: "before" }] };
  const shared = new AuditRequestSession(policy, sinks, context);
  shared.setResponseObject(response);
  shared.record("ResponseComplete");
  response.items[0]!.value = "after";
  assert.deepEqual(events[0]?.responseObject, { items: [{ value: "before" }] });
  const owned = new AuditRequestSession(policy, sinks, context);
  owned.setResponseObject(response, true);
  owned.record("ResponseComplete");
  assert.equal(events[1]?.responseObject, response);
});

test("audit rules match users, subresources, namespaces and non-resource URLs in order", async () => {
  const dir = await mkdtemp(join(tmpdir(), "audit-policy-"));
  const path = join(dir, "policy.yaml");
  try {
    await writeFile(path, `apiVersion: audit.k8s.io/v1
kind: Policy
omitStages: [RequestReceived]
omitManagedFields: true
rules:
- level: RequestResponse
  users: [alice]
  userGroups: [developers]
  verbs: [get, update]
  namespaces: [team]
  resources:
  - group: ""
    resources: ["pods/status", "*/scale"]
    resourceNames: [web]
  omitStages: [ResponseStarted]
- level: Request
  resources:
  - group: apps
    resources: ["deployments/*"]
  omitManagedFields: false
- level: Metadata
  nonResourceURLs: ["/healthz*", "/version"]
- level: None
  namespaces: [quiet]
`);
    const policy = loadAuditPolicy(path);
    assert.equal(policy.omitManagedFields, true);
    assert.deepEqual(policy.omitStages, ["RequestReceived"]);
    const request: AuditRequestMatch = { username: "alice", groups: ["developers"], verb: "get", resource: "pods",
      subresource: "status", namespace: "team", name: "web" };
    assert.equal(matchingAuditRule(policy, request).level, "RequestResponse");
    assert.deepEqual(matchingAuditRule(policy, request).omitStages, ["ResponseStarted"]);
    for (const changed of [{ username: "bob" }, { groups: [] }, { verb: "delete" }, { namespace: "other" }, { name: "other" }, { subresource: undefined }]) {
      assert.equal(matchingAuditRule(policy, { ...request, ...changed }).level, "None");
    }
    assert.equal(matchingAuditRule(policy, { ...request, resource: "deployments", subresource: "scale" }).level, "RequestResponse");
    const deployment = matchingAuditRule(policy, { ...request, group: "apps", resource: "deployments", subresource: "status" });
    assert.equal(deployment.level, "Request");
    assert.equal(deployment.omitManagedFields, false);
    assert.equal(matchingAuditRule(policy, { username: "a", groups: [], verb: "get", nonResourceURL: "/healthz/ready" }).level, "Metadata");
    assert.equal(matchingAuditRule(policy, { username: "a", groups: [], verb: "get", nonResourceURL: "/version" }).level, "Metadata");
    assert.equal(matchingAuditRule(policy, { username: "a", groups: [], verb: "get", nonResourceURL: "/metrics" }).level, "None");
    assert.equal(matchingAuditRule(policy, { ...request, namespace: "quiet" }).namespaces[0], "quiet");
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test("audit policy rejects invalid patterns and incompatible rule fields", async () => {
  const dir = await mkdtemp(join(tmpdir(), "audit-policy-invalid-"));
  const path = join(dir, "policy.json");
  const policy = (rules: unknown, fields: Record<string, unknown> = {}) => ({ apiVersion: "audit.k8s.io/v1", kind: "Policy", rules, ...fields });
  const cases: Array<[unknown, RegExp]> = [
    [{ apiVersion: "v1", kind: "Policy", rules: [] }, /audit.k8s.io\/v1/],
    [policy([]), /at least one rule/],
    [policy([{ level: "Verbose" }]), /must be None/],
    [policy([{ level: "Metadata" }], { omitManagedFields: "true" }), /omitManagedFields/],
    [policy([{ level: "Metadata" }], { omitStages: ["Unknown"] }), /unsupported stage/],
    [policy([{ level: "Metadata", users: "alice" }]), /array of strings/],
    [policy([{ level: "Metadata", resources: [{ group: "apps/*", resources: ["pods"] }] }]), /group must be/],
    [policy([{ level: "Metadata", resources: [{ resources: ["po*ds"] }] }]), /valid resource pattern/],
    [policy([{ level: "Metadata", resources: [{ resourceNames: ["web"] }] }]), /requires resources/],
    [policy([{ level: "Metadata", resources: [{ resources: ["pods"] }], nonResourceURLs: ["/healthz"] }]), /cannot combine/],
    [policy([{ level: "Metadata", nonResourceURLs: ["healthz"] }]), /begin with/],
    [policy([{ level: "Metadata", nonResourceURLs: ["/a*b"] }]), /final character/],
    [policy([{ level: "Metadata", omitManagedFields: "false" }]), /must be a boolean/],
  ];
  try {
    for (const [value, error] of cases) {
      await writeFile(path, JSON.stringify(value));
      assert.throws(() => loadAuditPolicy(path), error);
    }
    await writeFile(path, "rules: [");
    assert.throws(() => loadAuditPolicy(path), /could not read audit policy/);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test("audit request annotations are captured once per key", async () => {
  const directory = await mkdtemp(join(tmpdir(), "audit-annotation-"));
  const logPath = join(directory, "audit.jsonl");
  const logger = new AuditLogger({
    policy: {
      rules: [{ level: "Metadata", users: [], userGroups: [], verbs: [], resources: [], namespaces: [], nonResourceURLs: [], omitStages: [] }],
      omitStages: [],
      omitManagedFields: false,
    },
    logPath,
  });
  const request = {} as IncomingMessage;
  const context: AuditRequestContext = {
    auditID: "annotation-audit-id",
    requestURI: "/healthz",
    match: { username: "", groups: [], verb: "get", nonResourceURL: "/healthz" },
    sourceIPs: [],
  };
  try {
    const session = logger.start(context, request);
    assert.ok(session);
    captureAuditAnnotation(request, "example", "first");
    captureAuditAnnotation(request, "example", "second");
    session.record("RequestReceived");
    await logger.close();
    const event = JSON.parse((await readFile(logPath, "utf8")).trim()) as { annotations?: Record<string, string> };
    assert.deepEqual(event.annotations, { example: "first" });
  } finally {
    await logger.close();
    await rm(directory, { recursive: true, force: true });
  }
});
