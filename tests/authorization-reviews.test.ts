import assert from "node:assert/strict";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { ResourceRegistry } from "../src/api/resources.js";
import { KubeApiServer } from "../src/server/kube-api-server.js";
import { MemoryObjectStore } from "../src/storage/memory-object-store.js";

test("authorization reviews report the caller's rules and namespace-specific decisions", async () => {
  const directory = await mkdtemp(join(tmpdir(), "kubernetes-reviews-"));
  const tokenAuthFile = join(directory, "tokens.csv");
  await writeFile(tokenAuthFile, "reader-token,reader,reader-id,\n");
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const rbac = "rbac.authorization.k8s.io";
  const create = async (plural: string, object: Parameters<MemoryObjectStore["create"]>[1]) =>
    store.create(registry.getByPlural(plural, rbac, "v1")!, object);
  await create("clusterroles", {
    apiVersion: rbac + "/v1", kind: "ClusterRole", metadata: { name: "reviews" },
    rules: [
      { apiGroups: ["authorization.k8s.io"], resources: ["selfsubjectaccessreviews", "selfsubjectrulesreviews"], verbs: ["create"] },
      { apiGroups: ["authentication.k8s.io"], resources: ["selfsubjectreviews"], verbs: ["create"] },
      { nonResourceURLs: ["/healthz"], verbs: ["get"] },
    ],
  });
  await create("clusterrolebindings", {
    apiVersion: rbac + "/v1", kind: "ClusterRoleBinding", metadata: { name: "reviews" },
    roleRef: { apiGroup: rbac, kind: "ClusterRole", name: "reviews" },
    subjects: [{ apiGroup: rbac, kind: "User", name: "reader" }],
  });
  await create("roles", {
    apiVersion: rbac + "/v1", kind: "Role", metadata: { name: "config-reader", namespace: "default" },
    rules: [{ apiGroups: [""], resources: ["configmaps"], verbs: ["get"], resourceNames: ["settings"] }],
  });
  await create("rolebindings", {
    apiVersion: rbac + "/v1", kind: "RoleBinding", metadata: { name: "config-reader", namespace: "default" },
    roleRef: { apiGroup: rbac, kind: "Role", name: "config-reader" },
    subjects: [{ apiGroup: rbac, kind: "User", name: "reader" }],
  });
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, tokenAuthFile,
    bearerToken: "admin-token", apiAudiences: ["review-audience"] });
  try {
    await server.listen();
    const address = (server as unknown as { server: { address(): { port: number } } }).server.address();
    const post = async (path: string, token: string, body: unknown) => {
      const response = await fetch("http://127.0.0.1:" + address.port + path, {
        method: "POST", headers: { authorization: "Bearer " + token, "content-type": "application/json" },
        body: JSON.stringify(body),
      });
      return { status: response.status, body: await response.json() as { status?: Record<string, unknown>; message?: string } };
    };
    const identity = await post("/apis/authentication.k8s.io/v1/selfsubjectreviews", "reader-token", {
      apiVersion: "authentication.k8s.io/v1", kind: "SelfSubjectReview",
    });
    assert.equal(identity.status, 201, identity.body.message);
    assert.deepEqual(identity.body.status?.userInfo, {
      username: "reader", uid: "reader-id", groups: ["system:authenticated"], extra: {},
    });
    const tokenReviewPath = "/apis/authentication.k8s.io/v1/tokenreviews";
    const reviewToken = async (token: string, audiences?: unknown, metadata?: unknown) => post(tokenReviewPath, "admin-token", {
      apiVersion: "authentication.k8s.io/v1", kind: "TokenReview", ...(metadata === undefined ? {} : { metadata }),
      spec: { token, ...(audiences === undefined ? {} : { audiences }) },
    });
    const authenticated = await reviewToken("reader-token", ["review-audience", "review-audience"]);
    assert.equal(authenticated.status, 201, authenticated.body.message);
    assert.equal(authenticated.body.status?.authenticated, true);
    assert.deepEqual(authenticated.body.status?.audiences, ["review-audience"]);
    assert.deepEqual(authenticated.body.status?.user, {
      username: "reader", uid: "reader-id", groups: ["system:authenticated"], extra: {},
    });
    const defaultAudiences = await reviewToken("reader-token");
    assert.deepEqual(defaultAudiences.body.status?.audiences, ["review-audience"]);
    assert.equal((await reviewToken("unknown-token", ["review-audience"])).body.status?.authenticated, false);
    assert.equal((await reviewToken("reader-token", ["unrelated-audience"])).body.status?.authenticated, false);
    assert.equal((await reviewToken("admin-token")).body.status?.authenticated, true);

    for (const [body, message, status] of [
      [{ apiVersion: "authentication.k8s.io/v2", kind: "TokenReview", spec: { token: "reader-token" } }, /TokenReview/, 400],
      [{ apiVersion: "authentication.k8s.io/v1", kind: "TokenReview" }, /spec: Required value/, 422],
      [{ apiVersion: "authentication.k8s.io/v1", kind: "TokenReview", metadata: "invalid", spec: { token: "reader-token" } }, /metadata must be an object/, 400],
      [{ apiVersion: "authentication.k8s.io/v1", kind: "TokenReview", metadata: { namespace: "default" }, spec: { token: "reader-token" } }, /cluster-scoped/, 400],
      [{ apiVersion: "authentication.k8s.io/v1", kind: "TokenReview", spec: { token: "" } }, /token is required/, 400],
      [{ apiVersion: "authentication.k8s.io/v1", kind: "TokenReview", spec: { token: "reader-token", audiences: "invalid" } }, /spec.audiences: must be of type array/, 422],
      [{ apiVersion: "authentication.k8s.io/v1", kind: "TokenReview", spec: { token: "reader-token", audiences: [""] } }, /audiences must be non-empty strings/, 400],
    ] as const) {
      const invalidReview = await post(tokenReviewPath, "admin-token", body);
      assert.equal(invalidReview.status, status, invalidReview.body.message);
      assert.match(invalidReview.body.message ?? "", message);
    }

    const internalAuthenticator = (server as unknown as { authenticator: {
      authenticateBearerToken(token: string, audiences?: string[]): Promise<unknown>;
    } }).authenticator;
    const authenticateBearerToken = internalAuthenticator.authenticateBearerToken.bind(internalAuthenticator);
    internalAuthenticator.authenticateBearerToken = async (token, audiences) => {
      if (token === "review-error") throw new Error("token source failed");
      if (token === "review-non-error") return Promise.reject("untyped token failure");
      return authenticateBearerToken(token, audiences);
    };
    try {
      const errorReview = await reviewToken("review-error");
      assert.equal(errorReview.body.status?.authenticated, false);
      assert.equal(errorReview.body.status?.error, "token source failed");
      const nonErrorReview = await reviewToken("review-non-error");
      assert.equal(nonErrorReview.body.status?.authenticated, false);
      assert.equal(nonErrorReview.body.status?.error, "token authentication could not be checked");
    } finally {
      internalAuthenticator.authenticateBearerToken = authenticateBearerToken;
    }

    const review = (namespace: string) => ({ apiVersion: "authorization.k8s.io/v1", kind: "SelfSubjectAccessReview",
      spec: { resourceAttributes: { verb: "get", group: "", resource: "configmaps", name: "settings", namespace } } });
    for (const [namespace, allowed] of [["default", true], ["other", false]] as const) {
      const result = await post("/apis/authorization.k8s.io/v1/selfsubjectaccessreviews", "reader-token", review(namespace));
      assert.equal(result.status, 201, result.body.message);
      assert.equal(result.body.status?.allowed, allowed);
    }
    const nonResource = (attributes: Record<string, unknown>) => ({ apiVersion: "authorization.k8s.io/v1",
      kind: "SelfSubjectAccessReview", spec: attributes });
    const healthCheck = await post("/apis/authorization.k8s.io/v1/selfsubjectaccessreviews", "reader-token",
      nonResource({ nonResourceAttributes: { verb: "get", path: "/healthz" } }));
    assert.equal(healthCheck.status, 201, healthCheck.body.message);
    assert.equal(healthCheck.body.status?.allowed, true);
    for (const attributes of [
      { nonResourceAttributes: { verb: "get" } },
      { nonResourceAttributes: { path: "/healthz" } },
      { resourceAttributes: { verb: "get", resource: "configmaps" }, nonResourceAttributes: { verb: "get", path: "/healthz" } },
    ]) {
      const invalidReview = await post("/apis/authorization.k8s.io/v1/selfsubjectaccessreviews", "reader-token", nonResource(attributes));
      assert.equal(invalidReview.status, 400, invalidReview.body.message);
    }
    const rules = await post("/apis/authorization.k8s.io/v1/selfsubjectrulesreviews", "reader-token", {
      apiVersion: "authorization.k8s.io/v1", kind: "SelfSubjectRulesReview", spec: { namespace: "default" },
    });
    assert.equal(rules.status, 201, rules.body.message);
    assert.ok((rules.body.status?.resourceRules as Array<{ resources: string[]; resourceNames?: string[] }>)
      .some((rule) => rule.resources.includes("configmaps") && rule.resourceNames?.includes("settings")));
    assert.ok((rules.body.status?.nonResourceRules as Array<{ nonResourceURLs: string[] }>)
      .some((rule) => rule.nonResourceURLs.includes("/healthz")));
    const subject = { apiVersion: "authorization.k8s.io/v1", kind: "LocalSubjectAccessReview",
      spec: { user: "reader", resourceAttributes: { verb: "get", resource: "configmaps", name: "settings" } } };
    const localPath = "/apis/authorization.k8s.io/v1/namespaces/default/localsubjectaccessreviews";
    const local = await post(localPath, "admin-token", subject);
    assert.equal(local.status, 201, local.body.message);
    assert.equal(local.body.status?.allowed, true);
    const mismatch = structuredClone(subject);
    Object.assign(mismatch.spec.resourceAttributes, { namespace: "other" });
    const invalid = await post(localPath, "admin-token", mismatch);
    assert.equal(invalid.status, 400, invalid.body.message);

    const collectionPathErrors = [
      ["/apis/authentication.k8s.io/v1/tokenreviews/named", {
        apiVersion: "authentication.k8s.io/v1", kind: "TokenReview", spec: { token: "reader-token" },
      }, /collection path/],
      ["/apis/authorization.k8s.io/v1/selfsubjectaccessreviews/named", {
        apiVersion: "authorization.k8s.io/v1", kind: "SelfSubjectAccessReview",
        spec: { resourceAttributes: { verb: "get", resource: "configmaps" } },
      }, /collection path/],
      ["/apis/authorization.k8s.io/v1/localsubjectaccessreviews", subject, /requires a namespace path/],
      ["/apis/authorization.k8s.io/v1/namespaces/default/selfsubjectaccessreviews", {
        apiVersion: "authorization.k8s.io/v1", kind: "SelfSubjectAccessReview",
        spec: { resourceAttributes: { verb: "get", resource: "configmaps" } },
      }, /cluster-scoped/],
    ] as const;
    for (const [path, body, message] of collectionPathErrors) {
      const result = await post(path, "admin-token", body);
      assert.equal(result.status, 400, result.body.message);
      assert.match(result.body.message ?? "", message);
    }
  } finally {
    await server.close();
    await rm(directory, { recursive: true, force: true });
  }
});

test("authorization review validators reject malformed subjects and preserve valid identity fields", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0 });
  const internal = server as unknown as {
    createTokenReview(value: unknown): Promise<Record<string, unknown>>;
    createSelfSubjectReview(value: unknown, user: {
      username: string; uid?: string; groups: string[]; extra?: Record<string, string[]>;
    }): Record<string, unknown>;
    createSubjectAccessReview(value: unknown): Promise<Record<string, unknown>>;
    authorizer: { isAllowed(user: unknown, attributes: unknown): Promise<boolean> };
  };
  const originalIsAllowed = internal.authorizer.isAllowed;
  internal.authorizer.isAllowed = async () => true;

  try {
    await assert.rejects(internal.createTokenReview({ apiVersion: "v1", kind: "TokenReview" }), /request body must be/);
    await assert.rejects(internal.createTokenReview({ apiVersion: "authentication.k8s.io/v1", kind: "TokenReview" }), /spec is required/);
    await assert.rejects(internal.createTokenReview({ apiVersion: "authentication.k8s.io/v1", kind: "TokenReview",
      metadata: null, spec: { token: "token" } }), /metadata must be an object/);
    await assert.rejects(internal.createTokenReview({ apiVersion: "authentication.k8s.io/v1", kind: "TokenReview",
      metadata: { namespace: "ns" }, spec: { token: "token" } }), /cluster-scoped/);

    assert.throws(() => internal.createSelfSubjectReview({ apiVersion: "v1", kind: "SelfSubjectReview" }, {
      username: "reader", groups: [],
    }), /request body must be/);
    assert.throws(() => internal.createSelfSubjectReview({ apiVersion: "authentication.k8s.io/v1", kind: "SelfSubjectReview",
      metadata: null }, { username: "reader", groups: [] }), /metadata must be an object/);
    assert.throws(() => internal.createSelfSubjectReview({ apiVersion: "authentication.k8s.io/v1", kind: "SelfSubjectReview",
      metadata: { namespace: "ns" } }, { username: "reader", groups: [] }), /cluster-scoped/);
    const identity = internal.createSelfSubjectReview({ apiVersion: "authentication.k8s.io/v1", kind: "SelfSubjectReview" }, {
      username: "reader", uid: "reader-uid", groups: ["developers"], extra: { department: ["storage"] },
    });
    assert.deepEqual((identity.status as Record<string, unknown>).userInfo, {
      username: "reader", uid: "reader-uid", groups: ["developers"], extra: { department: ["storage"] },
    });

    const validBase = { apiVersion: "authorization.k8s.io/v1", kind: "SubjectAccessReview" };
    await assert.rejects(internal.createSubjectAccessReview({ ...validBase, spec: null }), /spec is required/);
    await assert.rejects(internal.createSubjectAccessReview({ ...validBase, spec: {} }), /requires a user or group/);
    await assert.rejects(internal.createSubjectAccessReview({ ...validBase, spec: { groups: "developers" } }), /spec.groups must be an array/);
    await assert.rejects(internal.createSubjectAccessReview({ ...validBase, spec: { user: "reader", extra: [] } }), /spec.extra must be an object/);
    await assert.rejects(internal.createSubjectAccessReview({ ...validBase,
      spec: { user: "reader", extra: { department: "storage" } } }), /spec.extra.department must be an array/);
    const subject = await internal.createSubjectAccessReview({ ...validBase, spec: {
      user: "reader", uid: "reader-uid", groups: ["developers"], extra: { department: ["storage"] },
      resourceAttributes: { verb: "get", group: "", resource: "pods", namespace: "ns" },
    } });
    assert.deepEqual(subject.status, { allowed: true, denied: false, reason: "RBAC: allowed" });
  } finally {
    internal.authorizer.isAllowed = originalIsAllowed;
    await server.close();
  }
});
