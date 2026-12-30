import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import type { UserInfo } from "../../../src/auth/authentication.js";
import { RbacAuthorizer, type AuthorizationAttributes } from "../../../src/auth/rbac-authorizer.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

const group = "rbac.authorization.k8s.io", apiVersion = group + "/v1";
const registry = new ResourceRegistry();
const resource = (plural: string) => registry.getByPlural(plural, group)!;
const user: UserInfo = { username: "editor", groups: ["system:authenticated"] };
const readPods = { apiGroups: [""], resources: ["pods"], verbs: ["get"] };
const readSecrets = { apiGroups: [""], resources: ["secrets"], verbs: ["get"] };
const healthz = { nonResourceURLs: ["/healthz"], verbs: ["get"] };

function clusterRole(name: string, rules: unknown[], extra: Record<string, unknown> = {}): KubernetesObject {
  return { apiVersion, kind: "ClusterRole", metadata: { name }, rules, ...extra };
}

function roleBinding(role: string, metadata: Record<string, unknown> = {}): KubernetesObject {
  return { apiVersion, kind: "RoleBinding", metadata: { name: "grant", namespace: "team", ...metadata },
    roleRef: { apiGroup: group, kind: "ClusterRole", name: role }, subjects: [{ apiGroup: group, kind: "User", name: "guest" }] };
}

// Gives the user the rules everywhere, or only in the given namespace.
async function fixture(rules: unknown[], namespace?: string) {
  const store = new MemoryObjectStore();
  await store.create(resource("clusterroles"), clusterRole("editor", rules));
  await store.create(resource(namespace === undefined ? "clusterrolebindings" : "rolebindings"), {
    apiVersion, kind: namespace === undefined ? "ClusterRoleBinding" : "RoleBinding",
    metadata: { name: "editor", ...(namespace === undefined ? {} : { namespace }) },
    roleRef: { apiGroup: group, kind: "ClusterRole", name: "editor" }, subjects: [{ apiGroup: group, kind: "User", name: "editor" }],
  });
  return { store, authorizer: new RbacAuthorizer(store, registry) };
}

const isForbidden = (error: unknown): boolean => error instanceof ApiError && error.reason === "Forbidden";

test("setting or removing an aggregationRule requires escalation permission", async () => {
  const roles = resource("clusterroles");
  const aggregated = clusterRole("view", [readPods], { aggregationRule: { clusterRoleSelectors: [{ matchLabels: { view: "true" } }] } });
  const plain = clusterRole("view", [readPods]);
  const limited = await fixture([readPods]);
  const escalating = await fixture([readPods, { apiGroups: [group], resources: ["clusterroles"], verbs: ["escalate"] }]);
  try {
    await assert.rejects(limited.authorizer.authorizeObjectWrite(user, roles, plain, undefined, aggregated), isForbidden);
    await assert.rejects(limited.authorizer.authorizeObjectWrite(user, roles, aggregated, undefined, plain), isForbidden);
    await assert.rejects(limited.authorizer.authorizeObjectWrite(user, roles, aggregated, undefined), isForbidden);
    await limited.authorizer.authorizeObjectWrite(user, roles, plain, undefined, clusterRole("view", []));
    await escalating.authorizer.authorizeObjectWrite(user, roles, plain, undefined, aggregated);
  } finally { await limited.store.close(); await escalating.store.close(); }
});

test("escalate permission limited by name does not cover a create request without a name", async () => {
  const roles = resource("clusterroles");
  const { store, authorizer } = await fixture([
    { apiGroups: [group], resources: ["clusterroles"], verbs: ["escalate"], resourceNames: ["managed"] }]);
  try {
    const role = clusterRole("managed", [readSecrets]);
    await assert.rejects(authorizer.authorizeObjectWrite(user, roles, role, undefined), isForbidden);
    await authorizer.authorizeObjectWrite(user, roles, role, undefined, undefined, undefined, "managed");
    await authorizer.authorizeObjectWrite(user, roles, role, undefined, clusterRole("managed", []));
    await assert.rejects(authorizer.authorizeObjectWrite(user, roles, clusterRole("other", [readSecrets]), undefined,
      undefined, undefined, "other"), isForbidden);
  } finally { await store.close(); }
});

test("updates of garbage collection fields do not need the permissions in the role", async () => {
  const roles = resource("clusterroles"), bindings = resource("rolebindings");
  const { store, authorizer } = await fixture([]);
  try {
    await store.create(roles, clusterRole("secrets", [readSecrets]));
    for (const [definition, previous] of [
      [roles, clusterRole("secrets", [readSecrets])], [bindings, roleBinding("secrets")],
    ] as const) {
      const change = (metadata: Record<string, unknown>, fields: Record<string, unknown> = {}): KubernetesObject =>
        ({ ...previous, ...fields, metadata: { ...previous.metadata, ...metadata } });
      const write = (object: KubernetesObject) => authorizer.authorizeObjectWrite(user, definition, object, "team", previous);
      await write(change({ finalizers: ["example.com/cleanup"], managedFields: [{ manager: "gc" }],
        ownerReferences: [{ apiVersion: "v1", kind: "ConfigMap", name: "owner", uid: "uid" }] }));
      await write(change({ finalizers: [], labels: {} }));
      await assert.rejects(write(change({ finalizers: ["example.com/cleanup"], labels: { changed: "yes" } })), isForbidden);
      await assert.rejects(write(change({ labels: { empty: "" } })), isForbidden);
      await assert.rejects(write(change({ finalizers: [] }, definition === roles
        ? { rules: [readSecrets, readPods] } : { subjects: [{ apiGroup: group, kind: "User", name: "someone-else" }] })), isForbidden);
    }
  } finally { await store.close(); }
});

test("bind permission in a namespace covers RoleBindings to a ClusterRole in that namespace only", async () => {
  const { store, authorizer } = await fixture([
    { apiGroups: [group], resources: ["clusterroles"], verbs: ["bind"], resourceNames: ["secrets"] }], "team");
  try {
    await store.create(resource("clusterroles"), clusterRole("secrets", [readSecrets]));
    await store.create(resource("clusterroles"), clusterRole("other", [readSecrets]));
    await authorizer.authorizeObjectWrite(user, resource("rolebindings"), roleBinding("secrets"), "team");
    await assert.rejects(authorizer.authorizeObjectWrite(user, resource("rolebindings"), roleBinding("other"), "team"), isForbidden);
    await assert.rejects(authorizer.authorizeObjectWrite(user, resource("rolebindings"),
      roleBinding("secrets", { namespace: "elsewhere" }), "elsewhere"), isForbidden);
    await assert.rejects(authorizer.authorizeObjectWrite(user, resource("clusterrolebindings"),
      { ...roleBinding("secrets"), kind: "ClusterRoleBinding", metadata: { name: "grant" } }, undefined), isForbidden);
  } finally { await store.close(); }
});

test("a ClusterRole with non-resource rules can be bound in a namespace by a user who holds them", async () => {
  const holder = await fixture([readPods, healthz], "team"), reader = await fixture([readPods], "team");
  try {
    for (const { store } of [holder, reader]) await store.create(resource("clusterroles"), clusterRole("mixed", [readPods, healthz]));
    await holder.authorizer.authorizeObjectWrite(user, resource("rolebindings"), roleBinding("mixed"), "team");
    await assert.rejects(reader.authorizer.authorizeObjectWrite(user, resource("rolebindings"), roleBinding("mixed"), "team"), isForbidden);
    // Holding the rule through a RoleBinding still gives no access to the path.
    assert.equal(await holder.authorizer.isAllowed(user, { verb: "get", nonResourceURL: "/healthz" }), false);
    assert.equal(await holder.authorizer.isAllowed(user, { verb: "get", nonResourceURL: "/healthz", namespace: "team" }), false);
  } finally { await holder.store.close(); await reader.store.close(); }
});

test("forbidden errors use the Kubernetes message and details", async () => {
  const store = new MemoryObjectStore();
  const authorizer = new RbacAuthorizer(store, registry);
  const cases: Array<[AuthorizationAttributes, string, Record<string, unknown>, string?]> = [
    [{ verb: "list", group: "", resource: "pods", namespace: "default" },
      'pods is forbidden: User "u" cannot list resource "pods" in API group "" in the namespace "default"', { kind: "pods" }],
    [{ verb: "get", group: "", resource: "pods", namespace: "default", name: "x" },
      'pods "x" is forbidden: User "u" cannot get resource "pods" in API group "" in the namespace "default"', { name: "x", kind: "pods" }],
    [{ verb: "patch", group: "apps", resource: "deployments", subresource: "scale", namespace: "default", name: "web" },
      'deployments.apps "web" is forbidden: User "u" cannot patch resource "deployments/scale" in API group "apps" in the namespace "default"',
      { name: "web", group: "apps", kind: "deployments" }],
    [{ verb: "list", group: "", resource: "nodes" },
      'nodes is forbidden: User "u" cannot list resource "nodes" in API group "" at the cluster scope', { kind: "nodes" }],
    [{ verb: "get", nonResourceURL: "/x" }, 'forbidden: User "u" cannot get path "/x"', {}],
    [{ verb: "get", nonResourceURL: "/<b>&" }, 'forbidden: User "a\\"&lt;i&gt;" cannot get path "/&lt;b&gt;&amp;"', {}, 'a"<i>'],
  ];
  try {
    for (const [attributes, message, details, username = "u"] of cases) {
      await assert.rejects(authorizer.authorize({ username, groups: [] }, attributes), (error: unknown) => {
        assert.ok(error instanceof ApiError);
        assert.equal(error.code, 403);
        assert.equal(error.message, message);
        assert.deepEqual(error.details, details);
        return true;
      });
    }
  } finally { await store.close(); }
});
