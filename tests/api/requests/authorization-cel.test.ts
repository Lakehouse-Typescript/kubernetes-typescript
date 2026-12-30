import assert from "node:assert/strict";
import test from "node:test";
import { AdmissionPolicyAuthorizer } from "../../../src/cluster/validating-admission-policy.js";
import type { UserInfo } from "../../../src/auth/authentication.js";
import type { AuthorizationAttributes, RbacAuthorizer } from "../../../src/auth/rbac-authorizer.js";
import { parseAdmissionCondition } from "../../../src/server/admission-cel.js";

test("CEL authorization checks preserve identities, paths and selectors", async () => {
  const checks: Array<{ user: UserInfo; attributes: AuthorizationAttributes }> = [];
  const rbac = {
    isAllowed: async (user: UserInfo, attributes: AuthorizationAttributes) => {
      checks.push({ user, attributes });
      return attributes.verb === "list" || attributes.nonResourceURL === "/healthz";
    },
  } as unknown as RbacAuthorizer;
  const authorizer = new AdmissionPolicyAuthorizer(rbac, { username: "user03", groups: [] }, { group: "", resource: "pods" });
  assert.equal(await parseAdmissionCondition(
    'authorizer.serviceAccount("default", "reader").group("").resource("pods").namespace("default").fieldSelector("spec.nodeName=node").labelSelector("app=web").check("list").allowed()',
  )({ authorizer }), true);
  assert.deepEqual(checks[0], {
    user: { username: "system:serviceaccount:default:reader", groups: ["system:serviceaccounts", "system:serviceaccounts:default", "system:authenticated"] },
    attributes: { verb: "list", group: "", resource: "pods", namespace: "default", fieldSelector: "spec.nodeName=node", labelSelector: "app=web" },
  });
  assert.equal(await parseAdmissionCondition('authorizer.path("/healthz").check("get").allowed()')({ authorizer }), true);
  assert.deepEqual(checks[1], { user: { username: "user03", groups: [] }, attributes: { verb: "get", nonResourceURL: "/healthz" } });
  assert.equal(await parseAdmissionCondition('authorizer.requestResource.check("get").error() == ""')({ authorizer }), true);
  await assert.rejects(async () => parseAdmissionCondition('authorizer.serviceAccount("bad.namespace", "reader")')({ authorizer }));
});
