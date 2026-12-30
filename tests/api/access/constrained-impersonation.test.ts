import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { UserInfo } from "../../../src/auth/authentication.js";
import { impersonateUser } from "../../../src/auth/impersonation.js";
import { RbacAuthorizer, type AuthorizationAttributes } from "../../../src/auth/rbac-authorizer.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

const authentication = "authentication.k8s.io", rbac = "rbac.authorization.k8s.io";
const requestor: UserInfo = { username: "operator", groups: ["system:authenticated"] };
const listPods: AuthorizationAttributes = { verb: "list", group: "", resource: "pods", namespace: "team" };
type Headers = Array<[string, string]>;

function rule(verbs: string[], group: string, resources: string[], resourceNames?: string[]) {
  return { verbs, apiGroups: [group], resources, ...(resourceNames === undefined ? {} : { resourceNames }) };
}

const onPods = (mode: string, verb = "list") => rule(["impersonate-on:" + mode + ":" + verb], "", ["pods"]);

// Runs the request against real RBAC rules and records each permission check.
async function impersonate(rules: unknown[], headers: Headers, options: { user?: UserInfo; request?: AuthorizationAttributes | null } = {}) {
  const { user = requestor, request = listPods } = options;
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const checks: Array<{ user: UserInfo; attributes: AuthorizationAttributes }> = [];
  try {
    await store.create(registry.getByPlural("clusterroles", rbac)!, { apiVersion: rbac + "/v1", kind: "ClusterRole", metadata: { name: "grant" }, rules });
    await store.create(registry.getByPlural("clusterrolebindings", rbac)!, { apiVersion: rbac + "/v1", kind: "ClusterRoleBinding",
      metadata: { name: "grant" }, roleRef: { apiGroup: rbac, kind: "ClusterRole", name: "grant" },
      subjects: [{ apiGroup: rbac, kind: "User", name: user.username }] });
    const authorizer = new RbacAuthorizer(store, registry);
    const result = await impersonateUser(user, headers, (subject, attributes) => {
      checks.push({ user: subject, attributes });
      return authorizer.authorize(subject, attributes);
    }, request === null ? undefined : async () => request);
    return { result, checks };
  } finally { await store.close(); }
}

const forbidden = (message?: string | RegExp) => (error: unknown): boolean => {
  assert.ok(error instanceof ApiError);
  assert.equal(error.code, 403);
  if (typeof message === "string") assert.equal(error.message, message);
  else if (message !== undefined) assert.match(error.message, message);
  return true;
};

test("user-info impersonation needs permission for the identity and for the request", async () => {
  const identity = rule(["impersonate:user-info"], authentication, ["users"], ["guest"]);
  const headers: Headers = [["Impersonate-User", "guest"]];
  const { result, checks } = await impersonate([identity, onPods("user-info")], headers);
  assert.deepEqual(result, { username: "guest", groups: ["system:authenticated"] });
  assert.deepEqual(checks.map((check) => check.attributes), [
    { ...listPods, verb: "impersonate-on:user-info:list" },
    { verb: "impersonate:user-info", group: authentication, resource: "users", name: "guest" },
  ]);

  await assert.rejects(impersonate([identity], headers), forbidden(
    'pods is forbidden: User "operator" cannot impersonate-on:user-info:list resource "pods" in API group "" in the namespace "team"'));
  await assert.rejects(impersonate([onPods("user-info")], headers), forbidden(
    'users.authentication.k8s.io "guest" is forbidden: User "operator" cannot impersonate:user-info resource "users" ' +
    'in API group "authentication.k8s.io" at the cluster scope'));
  await assert.rejects(impersonate([identity, onPods("user-info", "get")], headers), forbidden());
  await assert.rejects(impersonate([identity, onPods("user-info")], [["Impersonate-User", "someone-else"]]), forbidden());
  // The original verb and API group do not grant constrained impersonation.
  await assert.rejects(impersonate([rule(["list"], "", ["pods"]), identity], headers), forbidden());
  await assert.rejects(impersonate([onPods("user-info"), rule(["impersonate:user-info"], "", ["users"])], headers), forbidden());
  await assert.rejects(impersonate([identity, onPods("user-info")], headers, { request: null }), forbidden());
});

test("user-info impersonation checks the UID, groups and extra values", async () => {
  const headers: Headers = [["Impersonate-User", "guest"], ["Impersonate-Uid", "42"], ["Impersonate-Group", "developers"],
    ["Impersonate-Extra-Example.com%2fScope", "view"]];
  const rules = [onPods("user-info"), rule(["impersonate:user-info"], authentication, ["users"], ["guest"]),
    rule(["impersonate:user-info"], authentication, ["uids"], ["42"]), rule(["impersonate:user-info"], authentication, ["groups"], ["developers"]),
    rule(["impersonate:user-info"], authentication, ["userextras/example.com/scope"], ["view"])];
  assert.deepEqual((await impersonate(rules, headers)).result, { username: "guest", uid: "42",
    groups: ["developers", "system:authenticated"], extra: { "example.com/scope": ["view"] } });
  for (let missing = 0; missing < rules.length; missing += 1) {
    await assert.rejects(impersonate(rules.filter((_, index) => index !== missing), headers), forbidden(), "without rule " + missing);
  }
});

test("constrained impersonation refuses system:masters and invalid extra keys", async () => {
  const everything = [onPods("user-info"), rule(["impersonate:user-info"], authentication, ["*"])];
  await assert.rejects(impersonate(everything, [["Impersonate-User", "guest"], ["Impersonate-Group", "system:masters"]]), forbidden(
    'groups.authentication.k8s.io "system:masters" is forbidden: User "operator" cannot impersonate:user-info resource "groups" ' +
    'in API group "authentication.k8s.io" at the cluster scope: impersonating the system:masters group is not allowed'));
  await assert.rejects(impersonate(everything, [["Impersonate-User", "guest"], ["Impersonate-Group", "a"], ["Impersonate-Group", "b"],
    ["Impersonate-Group", "c"], ["Impersonate-Group", "system:masters"]]), forbidden(/system:masters group is not allowed/));
  for (const key of ["scopes", "-bad-%2Fscope", "example.com%2F", "example.com%2Fa%20b"]) {
    await assert.rejects(impersonate(everything, [["Impersonate-User", "guest"], ["Impersonate-Extra-" + key, "view"]]),
      forbidden(/an invalid key in extra is not allowed/), key);
  }
});

test("one wildcard check can cover many groups or extra values", async () => {
  const base = [onPods("user-info"), rule(["impersonate:user-info"], authentication, ["users"])];
  const names = ["a", "b", "c", "d"];
  const groups: Headers = [["Impersonate-User", "guest"], ...names.map((name): [string, string] => ["Impersonate-Group", name])];
  const allGroups = await impersonate([...base, rule(["impersonate:user-info"], authentication, ["groups"])], groups);
  assert.deepEqual(allGroups.checks.slice(2).map((check) => check.attributes.name), ["*"]);
  const listed = await impersonate([...base, rule(["impersonate:user-info"], authentication, ["groups"], names)], groups);
  assert.deepEqual(listed.checks.slice(2).map((check) => check.attributes.name), ["*", ...names]);
  await assert.rejects(impersonate([...base, rule(["impersonate:user-info"], authentication, ["groups"], names.slice(1))], groups), forbidden());

  const extra: Headers = [["Impersonate-User", "guest"], ...names.map((name): [string, string] => ["Impersonate-Extra-example.com%2Fscope", name])];
  const allExtra = await impersonate([...base, rule(["impersonate:user-info"], authentication, ["userextras/*"])], extra);
  assert.deepEqual(allExtra.checks.slice(2).map((check) => [check.attributes.subresource, check.attributes.name]), [["*", "*"]]);
  await assert.rejects(impersonate([...base, rule(["impersonate:user-info"], authentication, ["userextras/example.com/scope"], ["a"])], extra), forbidden());
});

test("service account impersonation has its own mode and fixed groups", async () => {
  const headers: Headers = [["Impersonate-User", "system:serviceaccount:apps:worker"]];
  const rules = [onPods("serviceaccount"), rule(["impersonate:serviceaccount"], authentication, ["serviceaccounts"], ["worker"])];
  const { result, checks } = await impersonate(rules, headers);
  assert.deepEqual(result, { username: "system:serviceaccount:apps:worker",
    groups: ["system:serviceaccounts", "system:serviceaccounts:apps", "system:authenticated"] });
  assert.deepEqual(checks[1]?.attributes, { verb: "impersonate:serviceaccount", group: authentication, resource: "serviceaccounts",
    namespace: "apps", name: "worker" });
  await assert.rejects(impersonate(rules, [...headers, ["Impersonate-Group", "developers"]]), forbidden());
  await assert.rejects(impersonate(rules, [["Impersonate-User", "system:serviceaccount:apps:other"]]), forbidden());
  // The user-info mode does not cover service accounts or Nodes.
  const userInfo = [onPods("user-info"), rule(["impersonate:user-info"], authentication, ["*"])];
  await assert.rejects(impersonate(userInfo, headers), forbidden());
  await assert.rejects(impersonate(userInfo, [["Impersonate-User", "system:node:worker-1"]]), forbidden());
});

test("a service account can impersonate the Node it runs on", async () => {
  const agent = (node?: string): UserInfo => ({ username: "system:serviceaccount:kube-system:agent", groups: ["system:serviceaccounts"],
    extra: { "authentication.kubernetes.io/pod-name": ["agent-x"], ...(node === undefined ? {} : { "authentication.kubernetes.io/node-name": [node] }) } });
  const headers: Headers = [["Impersonate-User", "system:node:worker-1"]];
  const associated = [onPods("associated-node"), rule(["impersonate:associated-node"], authentication, ["nodes"])];
  const { result, checks } = await impersonate(associated, headers, { user: agent("worker-1") });
  assert.deepEqual(result, { username: "system:node:worker-1", groups: ["system:nodes", "system:authenticated"] });
  assert.equal(checks[1]?.attributes.name, "*");
  assert.deepEqual(checks[0]?.user.extra, { "authentication.kubernetes.io/associated-node-keys":
    ["authentication.kubernetes.io/node-name", "authentication.kubernetes.io/pod-name"] });

  await assert.rejects(impersonate(associated, headers, { user: agent("worker-2") }), forbidden(/impersonate-on:arbitrary-node:list/));
  await assert.rejects(impersonate(associated, headers, { user: agent() }), forbidden());
  await assert.rejects(impersonate(associated, headers, { user: { ...agent("worker-1"), username: "agent" } }), forbidden());
  await assert.rejects(impersonate(associated, [...headers, ["Impersonate-Uid", "42"]], { user: agent("worker-1") }), forbidden());
  await assert.rejects(impersonate([onPods("associated-node"), rule(["impersonate:associated-node"], authentication, ["nodes"], ["worker-1"])],
    headers, { user: agent("worker-1") }), forbidden());

  const arbitrary = [onPods("arbitrary-node"), rule(["impersonate:arbitrary-node"], authentication, ["nodes"], ["worker-1"])];
  assert.deepEqual((await impersonate(arbitrary, headers)).result, result);
  await assert.rejects(impersonate(arbitrary, [["Impersonate-User", "system:node:worker-2"]]), forbidden());
});

test("non-resource requests can be impersonated", async () => {
  const request = { verb: "get", nonResourceURL: "/metrics" };
  const identity = rule(["impersonate:user-info"], authentication, ["users"]);
  const headers: Headers = [["Impersonate-User", "guest"]];
  await impersonate([identity, { verbs: ["impersonate-on:user-info:get"], nonResourceURLs: ["/metrics"] }], headers, { request });
  await assert.rejects(impersonate([identity, { verbs: ["impersonate-on:user-info:get"], nonResourceURLs: ["/version"] }], headers, { request }),
    forbidden('forbidden: User "operator" cannot impersonate-on:user-info:get path "/metrics"'));
});

test("the legacy impersonate verb still works for every identity", async () => {
  const legacy = [rule(["impersonate"], "", ["users", "groups", "serviceaccounts"])];
  for (const request of [listPods, null]) {
    assert.deepEqual((await impersonate(legacy, [["Impersonate-User", "guest"], ["Impersonate-Group", "system:masters"]], { request })).result,
      { username: "guest", groups: ["system:masters", "system:authenticated"] });
    assert.deepEqual((await impersonate(legacy, [["Impersonate-User", "system:serviceaccount:apps:worker"], ["Impersonate-Group", "x"]], { request })).result.groups,
      ["x", "system:authenticated"]);
    assert.deepEqual((await impersonate(legacy, [["Impersonate-User", "system:anonymous"]], { request })).result.groups, ["system:unauthenticated"]);
  }
  assert.deepEqual((await impersonate(legacy, [["Impersonate-User", "system:node:worker-1"]])).result.groups, ["system:authenticated"]);
});

test("impersonation stops on errors other than a denial and skips checks without headers", async () => {
  const failure = new Error("storage unavailable");
  let calls = 0;
  await assert.rejects(impersonateUser(requestor, [["Impersonate-User", "guest"]], async () => { calls += 1; throw failure; }, async () => listPods),
    (error: unknown) => error === failure);
  assert.equal(calls, 1);
  assert.equal(await impersonateUser(requestor, [["Accept", "*/*"]], async () => { throw failure; }, async () => { throw failure; }), requestor);
  await assert.rejects(impersonate([], [["Impersonate-Group", "developers"]]), (error: unknown) => error instanceof ApiError && error.code === 400);
});
