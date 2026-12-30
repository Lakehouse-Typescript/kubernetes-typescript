import assert from "node:assert/strict";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import { compareListObjects } from "../../../src/storage/object-store.js";

test("list ordering treats omitted object identity fields as empty strings", () => {
  const missing: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: {} };
  const empty: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { namespace: "", name: "" } };
  const named: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "pod" } };

  assert.equal(compareListObjects(missing, empty), 0);
  assert.ok(compareListObjects(missing, named) < 0);
  assert.ok(compareListObjects(named, missing) > 0);
});
