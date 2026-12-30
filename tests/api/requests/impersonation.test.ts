import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { impersonateUser } from "../../../src/auth/impersonation.js";
import type { AuthorizationAttributes } from "../../../src/auth/rbac-authorizer.js";
import type { UserInfo } from "../../../src/auth/authentication.js";

const authenticatedUser: UserInfo = { username: "operator", groups: ["operators"] };

test("impersonation authorizes every requested user attribute", async () => {
  const checks: AuthorizationAttributes[] = [];
  const impersonated = await impersonateUser(authenticatedUser, [
    ["Impersonate-User", "user15"],
    ["Impersonate-Group", "developers"],
    ["Impersonate-Group", "admins"],
    ["Impersonate-Uid", "u-123"],
    ["Impersonate-Extra-scopes", "read"],
    ["Impersonate-Extra-acme.com%2Fproject", "cluster-a"],
  ], async (user, attributes) => {
    assert.equal(user, authenticatedUser);
    checks.push(attributes);
  });

  assert.deepEqual(impersonated, {
    username: "user15",
    groups: ["developers", "admins", "system:authenticated"],
    uid: "u-123",
    extra: { scopes: ["read"], "acme.com/project": ["cluster-a"] },
  });
  assert.deepEqual(checks, [
    { verb: "impersonate", group: "", resource: "users", name: "user15" },
    { verb: "impersonate", group: "", resource: "groups", name: "developers" },
    { verb: "impersonate", group: "", resource: "groups", name: "admins" },
    { verb: "impersonate", group: "authentication.k8s.io", resource: "uids", name: "u-123" },
    { verb: "impersonate", group: "authentication.k8s.io", resource: "userextras", subresource: "scopes", name: "read" },
    { verb: "impersonate", group: "authentication.k8s.io", resource: "userextras", subresource: "acme.com/project", name: "cluster-a" },
  ]);
});

test("service account impersonation is namespace scoped", async () => {
  const checks: AuthorizationAttributes[] = [];
  await impersonateUser(authenticatedUser, [["Impersonate-User", "system:serviceaccount:apps:worker"]], async (_user, attributes) => {
    checks.push(attributes);
  });
  assert.deepEqual(checks, [{
    verb: "impersonate",
    group: "",
    resource: "serviceaccounts",
    namespace: "apps",
    name: "worker",
  }]);
});

test("impersonation rejects malformed headers before authorization", async () => {
  await assert.rejects(
    impersonateUser(authenticatedUser, [["Impersonate-Group", "admins"]], async () => undefined),
    (error: unknown) => error instanceof ApiError && error.reason === "BadRequest",
  );
  const canonical = await impersonateUser(authenticatedUser,
    [["Impersonate-User", "user15"], ["Impersonate-Extra-Scopes", "read"]], async () => undefined);
  assert.deepEqual(canonical.extra, { scopes: ["read"] });
  assert.deepEqual(canonical.groups, ["system:authenticated"]);
});
