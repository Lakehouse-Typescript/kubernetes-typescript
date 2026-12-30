import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { RbacAuthorizer } from "../../../src/auth/rbac-authorizer.js";
import { ResourceRegistry } from "../../../src/api/resources.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";
import type { ResourceDefinition } from "../../../src/api/resources.js";
import type { StoreList, StoreWatchEvent, WatchOptions, WatchSubscription } from "../../../src/storage/object-store.js";
import type { KubernetesObject } from "../../../src/api/types.js";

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

class FailingFirstCacheWatchStore extends CountingStore {
  clusterBindingWatchCalls = 0;

  override async watch(options: WatchOptions): Promise<WatchSubscription> {
    if (options.resource.plural === "clusterrolebindings") {
      this.clusterBindingWatchCalls += 1;
      if (this.clusterBindingWatchCalls === 1) {
        return {
          initial: [],
          resourceVersion: "0",
          events: {
            [Symbol.asyncIterator](): AsyncIterator<StoreWatchEvent> {
              return { next: async () => { throw new Error("synthetic RBAC watch failure"); } };
            },
          },
          close() {},
        };
      }
    }
    return super.watch(options);
  }
}

class PartialResourceRegistry extends ResourceRegistry {
  constructor(private readonly hiddenPlurals: Set<string>) { super(); }

  override getByPlural(plural: string, group = "", version = "v1"): ResourceDefinition | undefined {
    return this.hiddenPlurals.has(plural) ? undefined : super.getByPlural(plural, group, version);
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

test("RBAC cache retries failed watches and tracks binding additions and deletions", async () => {
  const registry = new ResourceRegistry();
  const store = new FailingFirstCacheWatchStore();
  const roles = registry.getByPlural("clusterroles", "rbac.authorization.k8s.io", "v1");
  const bindings = registry.getByPlural("clusterrolebindings", "rbac.authorization.k8s.io", "v1");
  assert.ok(roles && bindings);
  await store.create(roles, {
    apiVersion: roles.apiVersion, kind: roles.kind, metadata: { name: "read-pods" },
    rules: [{ apiGroups: [""], resources: ["pods"], verbs: ["get"] }],
  });

  const authorizer = new RbacAuthorizer(store, registry);
  const originalError = console.error;
  console.error = () => {};
  const user = { username: "cache-user", groups: [] };
  const request = () => authorizer.isAllowed(user, {
    verb: "get", group: "", resource: "pods", namespace: "default",
  });
  const waitForDecision = async (expected: boolean): Promise<void> => {
    for (let attempt = 0; attempt < 30; attempt += 1) {
      if (await request() === expected) return;
      await new Promise((resolve) => setTimeout(resolve, 10));
    }
    assert.equal(await request(), expected);
  };

  try {
    await authorizer.start();
    await new Promise((resolve) => setTimeout(resolve, 300));
    assert.ok(store.clusterBindingWatchCalls >= 2);
    assert.equal(await request(), false);

    const binding = await store.create(bindings, {
      apiVersion: bindings.apiVersion, kind: bindings.kind, metadata: { name: "cache-user-read" },
      roleRef: { apiGroup: "rbac.authorization.k8s.io", kind: "ClusterRole", name: "read-pods" },
      subjects: [{ kind: "User", name: user.username }],
    });
    await waitForDecision(true);
    await store.delete(bindings, undefined, binding.metadata.name!);
    await waitForDecision(false);
  } finally {
    authorizer.close();
    console.error = originalError;
    await store.close();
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

test("RBAC matches group and service-account subjects across resource and URL rules", async () => {
  const registry = new ResourceRegistry();
  const store = new CountingStore();
  const rbac = "rbac.authorization.k8s.io";
  const clusterRoles = registry.getByPlural("clusterroles", rbac, "v1");
  const clusterRoleBindings = registry.getByPlural("clusterrolebindings", rbac, "v1");
  const roles = registry.getByPlural("roles", rbac, "v1");
  const roleBindings = registry.getByPlural("rolebindings", rbac, "v1");
  assert.ok(clusterRoles && clusterRoleBindings && roles && roleBindings);
  await store.create(clusterRoles, {
    apiVersion: clusterRoles.apiVersion, kind: clusterRoles.kind, metadata: { name: "broad-reader" },
    rules: [
      { verbs: ["get"], apiGroups: ["*"], resources: ["*/status"] },
      { verbs: ["get"], apiGroups: ["apps"], resources: ["*"], resourceNames: ["allowed"] },
      { verbs: ["get"], apiGroups: [""], resources: ["*"] },
      { verbs: ["get"], nonResourceURLs: ["/healthz", "/metrics/*"] },
      { verbs: ["get"], apiGroups: ["apps"], resources: ["pods"], nonResourceURLs: ["/mixed"] },
    ],
  });
  await store.create(clusterRoleBindings, {
    apiVersion: clusterRoleBindings.apiVersion, kind: clusterRoleBindings.kind, metadata: { name: "broad-reader" },
    roleRef: { apiGroup: rbac, kind: "ClusterRole", name: "broad-reader" },
    subjects: [
      null,
      { kind: "Unknown", name: "ignored" },
      { kind: "Group", name: "developers" },
      { kind: "ServiceAccount", name: "builder", namespace: "build" },
    ],
  });
  await store.create(roles, {
    apiVersion: roles.apiVersion, kind: roles.kind, metadata: { name: "namespace-reader", namespace: "default" },
    rules: [
      { verbs: ["get"], apiGroups: [""], resources: ["pods"] },
      { verbs: ["get"], nonResourceURLs: ["/healthz"] },
    ],
  });
  await store.create(roleBindings, {
    apiVersion: roleBindings.apiVersion, kind: roleBindings.kind, metadata: { name: "namespace-reader", namespace: "default" },
    roleRef: { apiGroup: rbac, kind: "Role", name: "namespace-reader" },
    subjects: [{ kind: "ServiceAccount", name: "local" }],
  });
  await store.create(clusterRoleBindings, {
    apiVersion: clusterRoleBindings.apiVersion, kind: clusterRoleBindings.kind, metadata: { name: "bad-reference" },
    roleRef: { apiGroup: "other", kind: "ClusterRole", name: "broad-reader" },
    subjects: [{ kind: "Group", name: "developers" }],
  });
  await store.create(clusterRoles, {
    apiVersion: clusterRoles.apiVersion, kind: clusterRoles.kind, metadata: { name: "all-paths" },
    rules: [{ verbs: ["get"], nonResourceURLs: ["*"] }],
  });
  await store.create(clusterRoleBindings, {
    apiVersion: clusterRoleBindings.apiVersion, kind: clusterRoleBindings.kind, metadata: { name: "all-paths" },
    roleRef: { apiGroup: rbac, kind: "ClusterRole", name: "all-paths" },
    subjects: [{ kind: "User", name: "wildcard-reader" }],
  });

  const authorizer = new RbacAuthorizer(store, registry);
  const developer = { username: "reader", groups: ["developers"] };
  const request = (changes: Record<string, unknown>) => authorizer.isAllowed(developer, {
    verb: "get", group: "apps", resource: "deployments", namespace: "default", ...changes,
  });
  try {
    assert.ok((await authorizer.rulesFor(developer, "default")).length > 0);
    assert.equal(await request({ subresource: "status" }), true);
    assert.equal(await request({ name: "allowed" }), true);
    assert.equal(await request({ name: "other" }), false);
    assert.equal(await request({ name: "allowed", verb: "deletecollection" }), false);
    assert.equal(await request({ name: undefined }), false);
    assert.equal(await authorizer.isAllowed(developer, { verb: "get", group: "", resource: "configmaps" }), true);
    assert.equal(await authorizer.isAllowed(developer, { verb: "get", nonResourceURL: "/healthz" }), true);
    assert.equal(await authorizer.isAllowed(developer, { verb: "get", nonResourceURL: "/metrics/cadvisor" }), true);
    assert.equal(await authorizer.isAllowed({ username: "wildcard-reader", groups: [] }, {
      verb: "get", nonResourceURL: "/anything",
    }), true);
    assert.equal(await authorizer.isAllowed(developer, { verb: "get", nonResourceURL: "/metricsx" }), false);
    assert.equal(await authorizer.isAllowed(developer, { verb: "get", nonResourceURL: "/mixed" }), false);

    assert.equal(await authorizer.isAllowed({ username: "system:serviceaccount:build:builder", groups: [] }, {
      verb: "get", group: "apps", resource: "deployments", name: "allowed",
    }), true);
    assert.equal(await authorizer.isAllowed({ username: "system:serviceaccount:default:local", groups: [] }, {
      verb: "get", group: "", resource: "pods", namespace: "default",
    }), true);
    assert.equal(await authorizer.isAllowed({ username: "system:serviceaccount:default:local", groups: [] }, {
      verb: "get", group: "", resource: "pods", namespace: "other",
    }), false);
    assert.equal(await authorizer.isAllowed({ username: "nobody", groups: [] }, {
      verb: "get", group: "apps", resource: "deployments", name: "allowed",
    }), false);
  } finally {
    authorizer.close();
    await store.close();
  }
});

test("RBAC denial messages preserve non-resource paths", async () => {
  const authorizer = new RbacAuthorizer(new CountingStore(), new ResourceRegistry());
  try {
    await assert.rejects(authorizer.authorize({ username: "visitor", groups: [] }, {
      verb: "get", nonResourceURL: "/admin/private",
    }), /forbidden: User "visitor" cannot get path "\/admin\/private"/);
  } finally {
    authorizer.close();
  }
});

test("RBAC handles missing registry resources and roles without rules", async () => {
  const base = new ResourceRegistry();
  const roles = base.getByPlural("roles", "rbac.authorization.k8s.io", "v1");
  const roleBindings = base.getByPlural("rolebindings", "rbac.authorization.k8s.io", "v1");
  const clusterRoleBindings = base.getByPlural("clusterrolebindings", "rbac.authorization.k8s.io", "v1");
  const clusterRoles = base.getByPlural("clusterroles", "rbac.authorization.k8s.io", "v1");
  assert.ok(roles && roleBindings && clusterRoleBindings && clusterRoles);
  const user = { username: "reader", groups: [] };

  const noBindings = new RbacAuthorizer(new CountingStore(), new PartialResourceRegistry(new Set([
    "clusterrolebindings", "rolebindings",
  ])));
  try {
    await noBindings.authorizeObjectWrite(user, roles, {
      apiVersion: roles.apiVersion, kind: roles.kind, metadata: { name: "empty", namespace: "default" }, rules: [],
    }, "default");
  } finally {
    noBindings.close();
  }

  const missingRoleRegistry = new PartialResourceRegistry(new Set(["clusterroles"]));
  const missingRoleStore = new CountingStore();
  const missingRoleAuthorizer = new RbacAuthorizer(missingRoleStore, missingRoleRegistry);
  try {
    await assert.rejects(missingRoleAuthorizer.authorizeObjectWrite(user, roleBindings, {
      apiVersion: roleBindings.apiVersion, kind: roleBindings.kind, metadata: { name: "missing", namespace: "default" },
      roleRef: { apiGroup: "rbac.authorization.k8s.io", kind: "ClusterRole", name: "absent" },
      subjects: [{ kind: "User", name: user.username }],
    }, "default"), (error: unknown) => error instanceof ApiError && error.reason === "NotFound");
  } finally {
    missingRoleAuthorizer.close();
    await missingRoleStore.close();
  }

  const store = new CountingStore();
  await store.create(clusterRoles, {
    apiVersion: clusterRoles.apiVersion, kind: clusterRoles.kind, metadata: { name: "empty" },
  });
  await store.create(clusterRoleBindings, {
    apiVersion: clusterRoleBindings.apiVersion, kind: clusterRoleBindings.kind, metadata: { name: "empty" },
    roleRef: { apiGroup: "rbac.authorization.k8s.io", kind: "ClusterRole", name: "empty" },
    subjects: [{ kind: "User", name: user.username }],
  });
  const noRules = new RbacAuthorizer(store, base);
  try {
    assert.equal(await noRules.isAllowed(user, { verb: "get", group: "", resource: "pods" }), false);
  } finally {
    noRules.close();
    await store.close();
  }
});

test("unchanged CSR status does not require signer permission", async () => {
  const registry = new ResourceRegistry();
  const store = new CountingStore();
  const requests = registry.getByPlural("certificatesigningrequests", "certificates.k8s.io", "v1");
  assert.ok(requests);
  const authorizer = new RbacAuthorizer(store, registry);
  try {
    const unchanged = {
      apiVersion: requests.apiVersion, kind: requests.kind,
      metadata: { name: "request" }, spec: { signerName: 42 },
    } as unknown as KubernetesObject;
    await authorizer.authorizeObjectWrite({ username: "visitor", groups: [] }, requests,
      structuredClone(unchanged), undefined, unchanged, "status");
  } finally {
    authorizer.close();
  }
});

test("RBAC validates role references and separates binding, escalation and subset permissions", async () => {
  const registry = new ResourceRegistry();
  const store = new CountingStore();
  const rbac = "rbac.authorization.k8s.io";
  const clusterRoles = registry.getByPlural("clusterroles", rbac, "v1");
  const clusterRoleBindings = registry.getByPlural("clusterrolebindings", rbac, "v1");
  const roles = registry.getByPlural("roles", rbac, "v1");
  const roleBindings = registry.getByPlural("rolebindings", rbac, "v1");
  assert.ok(clusterRoles && clusterRoleBindings && roles && roleBindings);
  const readPods = [{ verbs: ["get"], apiGroups: [""], resources: ["pods"] }];
  await store.create(clusterRoles, {
    apiVersion: clusterRoles.apiVersion, kind: clusterRoles.kind, metadata: { name: "read-pods" }, rules: readPods,
  });
  await store.create(clusterRoles, {
    apiVersion: clusterRoles.apiVersion, kind: clusterRoles.kind, metadata: { name: "delete-secrets" },
    rules: [{ verbs: ["delete"], apiGroups: [""], resources: ["secrets"] }],
  });
  await store.create(clusterRoles, {
    apiVersion: clusterRoles.apiVersion, kind: clusterRoles.kind, metadata: { name: "escalator" },
    rules: [{ verbs: ["escalate"], apiGroups: [rbac], resources: ["clusterroles"] }],
  });
  await store.create(clusterRoles, {
    apiVersion: clusterRoles.apiVersion, kind: clusterRoles.kind, metadata: { name: "binder" },
    rules: [{ verbs: ["bind"], apiGroups: [rbac], resources: ["clusterroles"] }],
  });
  await store.create(clusterRoleBindings, {
    apiVersion: clusterRoleBindings.apiVersion, kind: clusterRoleBindings.kind, metadata: { name: "alice-read" },
    roleRef: { apiGroup: rbac, kind: "ClusterRole", name: "read-pods" }, subjects: [{ kind: "User", name: "alice" }],
  });
  await store.create(clusterRoleBindings, {
    apiVersion: clusterRoleBindings.apiVersion, kind: clusterRoleBindings.kind, metadata: { name: "operator-escalate" },
    roleRef: { apiGroup: rbac, kind: "ClusterRole", name: "escalator" }, subjects: [{ kind: "User", name: "operator" }],
  });
  await store.create(clusterRoleBindings, {
    apiVersion: clusterRoleBindings.apiVersion, kind: clusterRoleBindings.kind, metadata: { name: "operator-bind" },
    roleRef: { apiGroup: rbac, kind: "ClusterRole", name: "binder" }, subjects: [{ kind: "User", name: "binder" }],
  });
  await store.create(roles, {
    apiVersion: roles.apiVersion, kind: roles.kind, metadata: { name: "local-read", namespace: "default" }, rules: readPods,
  });

  const authorizer = new RbacAuthorizer(store, registry);
  const alice = { username: "alice", groups: [] };
  const role = (name: string, rules: unknown[]) => ({
    apiVersion: roles.apiVersion, kind: roles.kind, metadata: { name, namespace: "default" }, rules,
  });
  const binding = (resource: ResourceDefinition, kind: string, name: string, roleRef: unknown, namespace?: string) => ({
    apiVersion: resource.apiVersion, kind, metadata: { name, ...(namespace === undefined ? {} : { namespace }) }, roleRef,
    subjects: [{ kind: "User", name: "alice" }],
  });

  try {
    await authorizer.authorizeObjectWrite(alice, roles, role("copy", readPods), "default");
    await assert.rejects(authorizer.authorizeObjectWrite(alice, roles, role("expanded", [
      ...readPods, { verbs: ["delete"], apiGroups: [""], resources: ["pods"] },
    ]), "default"), (error: unknown) => error instanceof ApiError && error.reason === "Forbidden");

    await authorizer.authorizeObjectWrite(alice, roleBindings, binding(roleBindings, "RoleBinding", "read-existing", {
      apiGroup: rbac, kind: "Role", name: "local-read",
    }, "default"), "default");
    await authorizer.authorizeObjectWrite(alice, roleBindings, binding(roleBindings, "RoleBinding", "read-cluster", {
      apiGroup: rbac, kind: "ClusterRole", name: "read-pods",
    }, "default"), "default");
    await assert.rejects(authorizer.authorizeObjectWrite(alice, roleBindings, binding(roleBindings, "RoleBinding", "admin", {
      apiGroup: rbac, kind: "ClusterRole", name: "delete-secrets",
    }, "default"), "default"), (error: unknown) => error instanceof ApiError && error.reason === "Forbidden");
    await assert.rejects(authorizer.authorizeObjectWrite(alice, roleBindings, binding(roleBindings, "RoleBinding", "malformed", {} , "default"), "default"),
      (error: unknown) => error instanceof ApiError && error.reason === "Invalid");
    await assert.rejects(authorizer.authorizeObjectWrite(alice, clusterRoleBindings, binding(clusterRoleBindings,
      "ClusterRoleBinding", "wrong-scope", { apiGroup: rbac, kind: "Role", name: "local-read" }), undefined),
    (error: unknown) => error instanceof ApiError && error.reason === "Invalid");
    await assert.rejects(authorizer.authorizeObjectWrite(alice, clusterRoleBindings, binding(clusterRoleBindings,
      "ClusterRoleBinding", "missing", { apiGroup: rbac, kind: "ClusterRole", name: "missing-role" }), undefined),
    (error: unknown) => error instanceof ApiError && error.reason === "NotFound");

    await authorizer.authorizeObjectWrite({ username: "operator", groups: [] }, clusterRoles, {
      apiVersion: clusterRoles.apiVersion, kind: clusterRoles.kind, metadata: { name: "aggregated" },
      aggregationRule: { clusterRoleSelectors: [] }, rules: [],
    }, undefined);
    await authorizer.authorizeObjectWrite({ username: "binder", groups: [] }, clusterRoleBindings, binding(clusterRoleBindings,
      "ClusterRoleBinding", "authorized-missing-target", { apiGroup: rbac, kind: "ClusterRole", name: "not-created" }), undefined);
  } finally {
    authorizer.close();
    await store.close();
  }
});

test("node PodCertificateRequests stay bound to the matching Pod identity and signer", async () => {
  const registry = new ResourceRegistry();
  const store = new CountingStore();
  const nodes = registry.getByPlural("nodes", "", "v1");
  const pods = registry.getByPlural("pods", "", "v1");
  const accounts = registry.getByPlural("serviceaccounts", "", "v1");
  const requests = registry.getByPlural("podcertificaterequests", "certificates.k8s.io", "v1");
  assert.ok(nodes && pods && accounts && requests);
  await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "worker", uid: "node-uid" } });
  await store.create(pods, {
    apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "default", uid: "pod-uid" },
    spec: { nodeName: "worker", serviceAccountName: "app", volumes: [{ name: "certificate", projected: {
      sources: [{ podCertificate: { signerName: "example.com/workload" } }],
    } }] },
  });
  await store.create(accounts, { apiVersion: "v1", kind: "ServiceAccount",
    metadata: { name: "app", namespace: "default", uid: "account-uid" } });
  const authorizer = new RbacAuthorizer(store, registry);
  const node = { username: "system:node:worker", groups: ["system:nodes"] };
  const request = {
    apiVersion: requests.apiVersion, kind: requests.kind,
    metadata: { name: "certificate", namespace: "default" },
    spec: { signerName: "example.com/workload", nodeName: "worker", nodeUID: "node-uid", podName: "web",
      podUID: "pod-uid", serviceAccountName: "app", serviceAccountUID: "account-uid" },
  };

  try {
    await authorizer.authorizeObjectWrite(node, requests, request, undefined);
    await assert.rejects(authorizer.authorizeObjectWrite(node, requests, request, "default", request),
      (error: unknown) => error instanceof ApiError && error.reason === "Forbidden");
    await assert.rejects(authorizer.authorizeObjectWrite(node, requests, {
      ...request, spec: { ...request.spec, nodeName: "other" },
    }, "default"), /must match a Pod on the requesting node/);
    await assert.rejects(authorizer.authorizeObjectWrite(node, requests, {
      ...request, spec: { ...request.spec, serviceAccountUID: "stale" },
    }, "default"), /must match a Pod on the requesting node/);
    await assert.rejects(authorizer.authorizeObjectWrite(node, requests, {
      ...request, spec: { ...request.spec, signerName: "example.com/unmounted" },
    }, "default"), /must match a Pod on the requesting node/);
    await assert.rejects(authorizer.authorize(node, {
      verb: "delete", group: "certificates.k8s.io", resource: "podcertificaterequests",
    }), (error: unknown) => error instanceof ApiError && error.reason === "Forbidden");

    const unavailableRegistry = { getByPlural: () => undefined } as unknown as ResourceRegistry;
    const unavailable = new RbacAuthorizer(store, unavailableRegistry);
    await assert.rejects(unavailable.authorizeObjectWrite(node, requests, request, "default"), /must match a Pod on the requesting node/);
    unavailable.close();
  } finally {
    authorizer.close();
    await store.close();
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
