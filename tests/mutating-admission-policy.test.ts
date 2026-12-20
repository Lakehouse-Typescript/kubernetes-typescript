import assert from "node:assert/strict";
import test from "node:test";
import { KubeApiServer } from "../src/server/kube-api-server.js";
import { checkMutationExpression, evaluateMutationExpression, mutationExpression } from "../src/server/mutation-cel.js";
import { policyMatchConditions } from "../src/cluster/policy-match-conditions.js";

test("a false match condition takes precedence over evaluation errors", async () => {
  const conditions = [{ name: "error", expression: "error" }, { name: "skip", expression: "false" }];
  const evaluate = (expression: string): boolean => {
    if (expression === "error") throw new Error("unavailable");
    return false;
  };
  assert.equal(await policyMatchConditions(conditions, evaluate), false);
  await assert.rejects(policyMatchConditions(conditions.slice(0, 1), evaluate), /error: unavailable/);
  await assert.rejects(policyMatchConditions([null, { name: "missing-expression" }], () => true),
    /match condition requires an expression/);
  await assert.rejects(policyMatchConditions([{ name: "non-boolean", expression: "value" }], () => "true"),
    /non-boolean: match condition must return a boolean/);
  await assert.rejects(policyMatchConditions([{ expression: "raw-error" }], () => { throw "raw failure"; }), /raw failure/);
});

test("mutation CEL supports typed constructors and JSON pointer escaping", async () => {
  const expression = '[JSONPatch{op:"add", path:"/metadata/labels/" + jsonpatch.escapeKey("example.com/team~x"), value:"blue"}]';
  assert.equal(checkMutationExpression(expression).valid, true);
  assert.deepEqual(await evaluateMutationExpression(expression, {}), [{ op: "add", path: "/metadata/labels/example.com~1team~0x", value: "blue" }]);
  assert.deepEqual(await evaluateMutationExpression(
    'Object{spec: Object.spec{initContainers: [Object.spec.initContainers{name:"proxy",image:"proxy:v1"}]}}', {}),
  { spec: { initContainers: [{ name: "proxy", image: "proxy:v1" }] } });
  assert.equal(mutationExpression('"Object{foo: bar}"'), '"Object{foo: bar}"');
});

test("mutating policies apply ordered patches, selectors, parameters and failure policies", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token" });
  await server.listen();
  const native = (server as unknown as { server: { address(): { port: number } | string | null } }).server;
  const address = native.address();
  assert.ok(address !== null && typeof address !== "string");
  const base = "http://127.0.0.1:" + address.port;
  const headers = { authorization: "Bearer admin-token", "content-type": "application/json" };
  const post = (path: string, body: unknown) => fetch(base + path, { method: "POST", headers, body: JSON.stringify(body) });
  const group = "/apis/admissionregistration.k8s.io/v1";
  const policies = group + "/mutatingadmissionpolicies";
  const bindings = group + "/mutatingadmissionpolicybindings";
  const rule = { apiGroups: [""], apiVersions: ["v1"], operations: ["CREATE", "UPDATE"], resources: ["configmaps"] };
  const policy = {
    apiVersion: "admissionregistration.k8s.io/v1", kind: "MutatingAdmissionPolicy", metadata: { name: "labels.example.com" },
    spec: { paramKind: { apiVersion: "v1", kind: "ConfigMap" }, matchConstraints: { resourceRules: [rule] },
      matchConditions: [{ name: "skip-parameters", expression: 'object.metadata.name != "parameters"' }],
      variables: [{ name: "owner", expression: "params.data.owner" }], reinvocationPolicy: "Never",
      mutations: [
        { patchType: "JSONPatch", jsonPatch: { expression: '[JSONPatch{op:"add",path:"/metadata/labels/" + jsonpatch.escapeKey("example.com/team"),value:variables.owner}]' } },
        { patchType: "ApplyConfiguration", applyConfiguration: { expression: 'Object{data: {"managed": object.metadata.labels["example.com/team"]}}' } },
      ] },
  };
  const configMap = (name: string, namespace = "default") => ({ apiVersion: "v1", kind: "ConfigMap",
    metadata: { name, namespace, labels: {} }, data: { owner: "platform" } });
  try {
    const param = await post("/api/v1/namespaces/default/configmaps", configMap("parameters"));
    assert.equal(param.status, 201, await param.text());
    const createdPolicy = await post(policies, policy);
    assert.equal(createdPolicy.status, 201, await createdPolicy.text());
    const binding = await post(bindings, { apiVersion: policy.apiVersion, kind: "MutatingAdmissionPolicyBinding",
      metadata: { name: "binding.example.com" }, spec: { policyName: policy.metadata.name,
        paramRef: { name: "parameters", namespace: "default", parameterNotFoundAction: "Deny" },
        matchResources: { namespaceSelector: { matchLabels: { "kubernetes.io/metadata.name": "default" } } } } });
    assert.equal(binding.status, 201, await binding.text());
    const created = await post("/api/v1/namespaces/default/configmaps", configMap("app"));
    const body = await created.json() as { metadata: { labels: Record<string, string> }; data: Record<string, string> };
    assert.equal(created.status, 201, JSON.stringify(body));
    assert.equal(body.metadata.labels["example.com/team"], "platform");
    assert.equal(body.data.managed, "platform");
    const other = await post("/api/v1/namespaces/kube-public/configmaps", configMap("other", "kube-public"));
    assert.equal(other.status, 201, await other.text());
    const invalidPolicy = await post(policies, { ...policy, metadata: { name: "invalid.example.com" },
      spec: { ...policy.spec, mutations: [{ patchType: "JSONPatch", applyConfiguration: { expression: "Object{}" } }] } });
    assert.equal(invalidPolicy.status, 422, await invalidPolicy.text());
  } finally { await server.close(); }
});

test("failed mutations respect the failure policy and leave the object unchanged", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token" });
  await server.listen();
  const native = (server as unknown as { server: { address(): { port: number } | string | null } }).server;
  const address = native.address();
  assert.ok(address !== null && typeof address !== "string");
  const base = "http://127.0.0.1:" + address.port;
  const headers = { authorization: "Bearer admin-token", "content-type": "application/json" };
  const post = (path: string, body: unknown) => fetch(base + path, { method: "POST", headers, body: JSON.stringify(body) });
  const group = "/apis/admissionregistration.k8s.io/v1";
  try {
    const policy = await post(group + "/mutatingadmissionpolicies", { apiVersion: "admissionregistration.k8s.io/v1",
      kind: "MutatingAdmissionPolicy", metadata: { name: "ignore.example.com" }, spec: {
        failurePolicy: "Ignore", reinvocationPolicy: "Never",
        matchConstraints: { resourceRules: [{ apiGroups: [""], apiVersions: ["v1"], operations: ["CREATE"], resources: ["configmaps"] }] },
        mutations: [
          { patchType: "JSONPatch", jsonPatch: { expression: '[JSONPatch{op:"replace",path:"/missing",value:"x"}]' } },
          { patchType: "JSONPatch", jsonPatch: { expression: '[JSONPatch{op:"add",path:"/data/continued",value:"yes"}]' } },
        ],
      } });
    assert.equal(policy.status, 201, await policy.text());
    const binding = await post(group + "/mutatingadmissionpolicybindings", { apiVersion: "admissionregistration.k8s.io/v1",
      kind: "MutatingAdmissionPolicyBinding", metadata: { name: "ignore.example.com" }, spec: { policyName: "ignore.example.com" } });
    assert.equal(binding.status, 201, await binding.text());
    const created = await post("/api/v1/namespaces/default/configmaps", { apiVersion: "v1", kind: "ConfigMap",
      metadata: { name: "app" }, data: { value: "kept" } });
    const body = await created.json() as { data: Record<string, string> };
    assert.equal(created.status, 201, JSON.stringify(body));
    assert.equal(body.data.value, "kept");
    assert.equal(body.data.continued, "yes");
  } finally { await server.close(); }
});

test("reinvocation observes later mutations and apply configurations merge list entries", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token" });
  await server.listen();
  const native = (server as unknown as { server: { address(): { port: number } | string | null } }).server;
  const address = native.address();
  assert.ok(address !== null && typeof address !== "string");
  const base = "http://127.0.0.1:" + address.port;
  const headers = { authorization: "Bearer admin-token", "content-type": "application/json" };
  const post = async (path: string, body: unknown): Promise<Record<string, unknown>> => {
    const response = await fetch(base + path, { method: "POST", headers, body: JSON.stringify(body) });
    const result = await response.json() as Record<string, unknown>;
    assert.equal(response.status, 201, JSON.stringify(result));
    return result;
  };
  const group = "/apis/admissionregistration.k8s.io/v1";
  const install = async (name: string, resource: string, expression: string, type: "JSONPatch" | "ApplyConfiguration", reinvocationPolicy = "Never") => {
    const apiVersion = "admissionregistration.k8s.io/v1";
    await post(group + "/mutatingadmissionpolicies", { apiVersion, kind: "MutatingAdmissionPolicy", metadata: { name },
      spec: { reinvocationPolicy, matchConstraints: { resourceRules: [
        { apiGroups: [""], apiVersions: ["v1"], operations: ["CREATE"], resources: [resource] },
      ] }, mutations: [{ patchType: type, [type === "JSONPatch" ? "jsonPatch" : "applyConfiguration"]: { expression } }] } });
    await post(group + "/mutatingadmissionpolicybindings", { apiVersion, kind: "MutatingAdmissionPolicyBinding",
      metadata: { name }, spec: { policyName: name } });
  };
  try {
    await install("a.example.com", "configmaps",
      '[JSONPatch{op:"add",path:"/data/derived",value:has(object.data.source) ? object.data.source : "initial"}]', "JSONPatch", "IfNeeded");
    await install("b.example.com", "configmaps",
      '[JSONPatch{op:"add",path:"/data/source",value:"updated"}]', "JSONPatch");
    await install("c.example.com", "pods",
      'Object{spec: Object.spec{initContainers: [Object.spec.initContainers{name:"proxy",image:"proxy:v1"}]}}', "ApplyConfiguration");
    const config = await post("/api/v1/namespaces/default/configmaps", { apiVersion: "v1", kind: "ConfigMap", metadata: { name: "app" }, data: {} });
    assert.deepEqual(config.data, { derived: "updated", source: "updated" });
    const pod = await post("/api/v1/namespaces/default/pods", { apiVersion: "v1", kind: "Pod", metadata: { name: "app" },
      spec: { containers: [{ name: "app", image: "app:v1" }], initContainers: [{ name: "setup", image: "setup:v1" }] } });
    const spec = pod.spec as { initContainers: Array<{ name: string; image: string }> };
    assert.deepEqual(spec.initContainers.map(({ name, image }) => ({ name, image })), [
      { name: "setup", image: "setup:v1" }, { name: "proxy", image: "proxy:v1" },
    ]);
  } finally { await server.close(); }
});

test("mutating admission policies rerun when a webhook changes an update", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token" });
  await server.listen();
  const native = (server as unknown as { server: { address(): { port: number } | string | null } }).server;
  const address = native.address();
  assert.ok(address !== null && typeof address !== "string");
  const base = "http://127.0.0.1:" + address.port;
  const headers = { authorization: "Bearer admin-token", "content-type": "application/json" };
  const post = async (path: string, body: unknown): Promise<{ status: number; body: Record<string, unknown> }> => {
    const response = await fetch(base + path, { method: "POST", headers, body: JSON.stringify(body) });
    return { status: response.status, body: await response.json() as Record<string, unknown> };
  };
  const webhookClient = (server as unknown as { webhookClient: {
    postReview(target: unknown, review: Record<string, unknown>): Promise<unknown>;
  } }).webhookClient;
  let webhookCalls = 0;
  webhookClient.postReview = async (_target, review) => {
    webhookCalls += 1;
    const request = review.request as { uid: string };
    return { apiVersion: review.apiVersion, kind: "AdmissionReview", response: { uid: request.uid, allowed: true,
      patchType: "JSONPatch", patch: Buffer.from(JSON.stringify([
        { op: "replace", path: "/data/source", value: "webhook" },
      ])).toString("base64") } };
  };
  try {
    const created = await post("/api/v1/namespaces/default/configmaps", {
      apiVersion: "v1", kind: "ConfigMap", metadata: { name: "app" }, data: { source: "original" },
    });
    assert.equal(created.status, 201, JSON.stringify(created.body));
    const group = "/apis/admissionregistration.k8s.io/v1";
    const policy = await post(group + "/mutatingadmissionpolicies", {
      apiVersion: "admissionregistration.k8s.io/v1", kind: "MutatingAdmissionPolicy", metadata: { name: "derive.example.com" },
      spec: { reinvocationPolicy: "IfNeeded", matchConstraints: { resourceRules: [
        { apiGroups: [""], apiVersions: ["v1"], operations: ["UPDATE"], resources: ["configmaps"] },
      ] }, mutations: [{ patchType: "JSONPatch", jsonPatch: {
        expression: '[JSONPatch{op:"add",path:"/data/derived",value:object.data.source}]',
      } }] },
    });
    assert.equal(policy.status, 201, JSON.stringify(policy.body));
    const binding = await post(group + "/mutatingadmissionpolicybindings", {
      apiVersion: "admissionregistration.k8s.io/v1", kind: "MutatingAdmissionPolicyBinding", metadata: { name: "derive.example.com" },
      spec: { policyName: "derive.example.com" },
    });
    assert.equal(binding.status, 201, JSON.stringify(binding.body));
    const webhook = await post(group + "/mutatingwebhookconfigurations", {
      apiVersion: "admissionregistration.k8s.io/v1", kind: "MutatingWebhookConfiguration", metadata: { name: "change.example.com" },
      webhooks: [{ name: "change.example.com", clientConfig: { url: "https://example.test/review" },
        admissionReviewVersions: ["v1"], sideEffects: "None", rules: [{ apiGroups: [""], apiVersions: ["v1"],
          operations: ["UPDATE"], resources: ["configmaps"] }] }],
    });
    assert.equal(webhook.status, 201, JSON.stringify(webhook.body));

    const metadata = created.body.metadata as { resourceVersion: string };
    const updated = await fetch(base + "/api/v1/namespaces/default/configmaps/app", { method: "PUT", headers,
      body: JSON.stringify({ apiVersion: "v1", kind: "ConfigMap", metadata: { name: "app", namespace: "default",
        resourceVersion: metadata.resourceVersion }, data: { source: "original" } }) });
    const result = await updated.json() as { data: Record<string, string> };
    assert.equal(updated.status, 200, JSON.stringify(result));
    assert.deepEqual(result.data, { source: "webhook", derived: "webhook" });
    assert.equal(webhookCalls, 1);
  } finally {
    await server.close();
  }
});

test("policy variables evaluate lazily and share computed values", async () => {
  const { policyExpressionEvaluator } = await import("../src/cluster/policy-variables.js");
  const { parseAdmissionCondition } = await import("../src/server/admission-cel.js");
  const context: Record<string, unknown> = {};
  const evaluate = policyExpressionEvaluator({ variables: [
    { name: "good", expression: "3" }, { name: "bad", expression: "missing.field" },
    { name: "nested", expression: "variables.good + 1" },
  ] }, context, (expression, scope) => parseAdmissionCondition(expression)(scope));
  assert.equal(await evaluate("false && variables.bad == 1"), false);
  assert.equal(await evaluate("variables.nested == 4"), true);
  const { AdmissionPolicyAuthorizer } = await import("../src/cluster/validating-admission-policy.js");
  const authorizer = new AdmissionPolicyAuthorizer(
    { isAllowed: async () => true } as unknown as import("../src/auth/rbac-authorizer.js").RbacAuthorizer,
    { username: "user", groups: [] }, { group: "", resource: "pods" },
  );
  const authorized = policyExpressionEvaluator({ variables: [
    { name: "allowed", expression: 'authorizer.requestResource.check("create").allowed()' },
  ] }, { authorizer }, (expression, scope) => parseAdmissionCondition(expression)(scope));
  assert.equal(await authorized("variables.allowed == true"), true);
});
