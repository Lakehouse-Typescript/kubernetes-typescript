import assert from "node:assert/strict";
import test from "node:test";
import { systemRbacEntries } from "../src/auth/system-rbac-catalog.js";

test("composite workload permissions are added only when their feature is enabled", () => {
  const baseline = systemRbacEntries("1.37", false, false);
  const enabled = systemRbacEntries("1.37", true, true);
  const baselineRole = baseline.clusterRoles.find((role) => role.metadata.name === "system:aggregate-to-edit");
  const enabledRole = enabled.clusterRoles.find((role) => role.metadata.name === "system:aggregate-to-edit");
  assert.ok(baselineRole);
  assert.ok(enabledRole);
  assert.ok(!baselineRole.rules?.some((rule) =>
    typeof rule === "object" && rule !== null && "resources" in rule &&
    Array.isArray(rule.resources) && rule.resources.includes("compositepodgroups")));
  assert.ok(enabledRole.rules?.some((rule) =>
    typeof rule === "object" && rule !== null && "resources" in rule &&
    Array.isArray(rule.resources) && rule.resources.includes("compositepodgroups")));
});
