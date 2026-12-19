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
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, tokenAuthFile, bearerToken: "admin-token" });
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
    const review = (namespace: string) => ({ apiVersion: "authorization.k8s.io/v1", kind: "SelfSubjectAccessReview",
      spec: { resourceAttributes: { verb: "get", group: "", resource: "configmaps", name: "settings", namespace } } });
    for (const [namespace, allowed] of [["default", true], ["other", false]] as const) {
      const result = await post("/apis/authorization.k8s.io/v1/selfsubjectaccessreviews", "reader-token", review(namespace));
      assert.equal(result.status, 201, result.body.message);
      assert.equal(result.body.status?.allowed, allowed);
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
  } finally {
    await server.close();
    await rm(directory, { recursive: true, force: true });
  }
});
