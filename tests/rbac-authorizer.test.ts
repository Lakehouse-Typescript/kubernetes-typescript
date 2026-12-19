import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../src/api/errors.js";
import { RbacAuthorizer } from "../src/auth/rbac-authorizer.js";
import { ResourceRegistry } from "../src/api/resources.js";
import { MemoryObjectStore } from "../src/storage/memory-object-store.js";
import type { ResourceDefinition } from "../src/api/resources.js";
import type { StoreList } from "../src/storage/object-store.js";
import type { KubernetesObject } from "../src/api/types.js";

class CountingStore extends MemoryObjectStore {
  listCalls = 0;
  getCalls = 0;

  override async list(resource: ResourceDefinition, namespace?: string): Promise<StoreList> {
    this.listCalls += 1;
    return super.list(resource, namespace);
  }

  override async get(resource: ResourceDefinition, namespace: string | undefined, name: string): Promise<KubernetesObject | undefined> {
    this.getCalls += 1;
    return super.get(resource, namespace, name);
  }
}

test("RBAC authorization serves bindings and roles from watch caches", async () => {
  const registry = new ResourceRegistry();
  const store = new CountingStore();
  const clusterRoles = registry.getByPlural("clusterroles", "rbac.authorization.k8s.io", "v1");
  const clusterRoleBindings = registry.getByPlural("clusterrolebindings", "rbac.authorization.k8s.io", "v1");
  assert.ok(clusterRoles);
  assert.ok(clusterRoleBindings);
  await store.create(clusterRoles, {
    apiVersion: clusterRoles.apiVersion,
    kind: clusterRoles.kind,
    metadata: { name: "read-pods" },
    rules: [{ apiGroups: [""], resources: ["pods"], verbs: ["get"] }],
  });
  await store.create(clusterRoleBindings, {
    apiVersion: clusterRoleBindings.apiVersion,
    kind: clusterRoleBindings.kind,
    metadata: { name: "user03-read-pods" },
    roleRef: { apiGroup: "rbac.authorization.k8s.io", kind: "ClusterRole", name: "read-pods" },
    subjects: [{ kind: "User", name: "user03" }],
  });

  const authorizer = new RbacAuthorizer(store, registry);
  await authorizer.start();
  try {
    const listCallsAfterCacheReady = store.listCalls;
    const getCallsAfterCacheReady = store.getCalls;
    assert.equal(await authorizer.isAllowed({ username: "user03", groups: [] }, {
      verb: "get",
      group: "",
      resource: "pods",
      namespace: "default",
    }), true);
    assert.equal(store.listCalls, listCallsAfterCacheReady);
    assert.equal(store.getCalls, getCallsAfterCacheReady);
  } finally {
    authorizer.close();
  }
});

test("Pod exec uses create authorization instead of get authorization", async () => {
  const registry = new ResourceRegistry();
  const store = new CountingStore();
  const roles = registry.getByPlural("clusterroles", "rbac.authorization.k8s.io", "v1");
  const bindings = registry.getByPlural("clusterrolebindings", "rbac.authorization.k8s.io", "v1");
  assert.ok(roles);
  assert.ok(bindings);
  await store.create(roles, {
    apiVersion: roles.apiVersion,
    kind: roles.kind,
    metadata: { name: "pod-reader" },
    rules: [{ apiGroups: [""], resources: ["pods/exec"], verbs: ["get"] }],
  });
  await store.create(bindings, {
    apiVersion: bindings.apiVersion,
    kind: bindings.kind,
    metadata: { name: "user03-pod-reader" },
    roleRef: { apiGroup: "rbac.authorization.k8s.io", kind: "ClusterRole", name: "pod-reader" },
    subjects: [{ kind: "User", name: "user03" }],
  });

  const authorizer = new RbacAuthorizer(store, registry);
  await authorizer.start();
  try {
    const user = { username: "user03", groups: [] };
    assert.equal(await authorizer.isAllowed(user, {
      verb: "get",
      group: "",
      resource: "pods",
      subresource: "exec",
      namespace: "default",
      name: "shell",
    }), true);
    assert.equal(await authorizer.isAllowed(user, {
      verb: "create",
      group: "",
      resource: "pods",
      subresource: "exec",
      namespace: "default",
      name: "shell",
    }), false);
  } finally {
    authorizer.close();
  }
});

test("RBAC rejects a mixed resource and non-resource policy rule", async () => {
  const registry = new ResourceRegistry();
  const store = new CountingStore();
  const clusterRoles = registry.getByPlural("clusterroles", "rbac.authorization.k8s.io", "v1");
  const bindings = registry.getByPlural("clusterrolebindings", "rbac.authorization.k8s.io", "v1");
  assert.ok(clusterRoles);
  assert.ok(bindings);
  await store.create(clusterRoles, {
    apiVersion: clusterRoles.apiVersion,
    kind: clusterRoles.kind,
    metadata: { name: "read-healthz" },
    rules: [{ verbs: ["get"], nonResourceURLs: ["/healthz"] }],
  });
  await store.create(bindings, {
    apiVersion: bindings.apiVersion,
    kind: bindings.kind,
    metadata: { name: "user03-healthz" },
    roleRef: { apiGroup: "rbac.authorization.k8s.io", kind: "ClusterRole", name: "read-healthz" },
    subjects: [{ kind: "User", name: "user03" }],
  });

  const authorizer = new RbacAuthorizer(store, registry);
  await assert.rejects(authorizer.authorizeObjectWrite({ username: "user03", groups: [] }, clusterRoles, {
    apiVersion: clusterRoles.apiVersion,
    kind: clusterRoles.kind,
    metadata: { name: "mixed-rule" },
    rules: [{ verbs: ["get"], nonResourceURLs: ["/healthz"], apiGroups: [""], resources: ["pods"] }],
  }, undefined), (error: unknown) => error instanceof ApiError && error.reason === "Forbidden");
});

test("RBAC requires escalation permission to set ClusterRole aggregation rules", async () => {
  const registry = new ResourceRegistry();
  const store = new CountingStore();
  const clusterRoles = registry.getByPlural("clusterroles", "rbac.authorization.k8s.io", "v1");
  assert.ok(clusterRoles);
  const authorizer = new RbacAuthorizer(store, registry);

  await assert.rejects(authorizer.authorizeObjectWrite({ username: "user03", groups: [] }, clusterRoles, {
    apiVersion: clusterRoles.apiVersion,
    kind: clusterRoles.kind,
    metadata: { name: "aggregate" },
    aggregationRule: { clusterRoleSelectors: [] },
    rules: [],
  }, undefined), (error: unknown) => error instanceof ApiError && error.reason === "Forbidden");
});
