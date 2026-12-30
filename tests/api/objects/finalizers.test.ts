import assert from "node:assert/strict";
import test from "node:test";
import { hasOrphanDependentsFinalizer, orphanDependentsFinalizer } from "../../../src/api/finalizers.js";

test("orphan propagation is active only while deletion is pending", () => {
  assert.equal(hasOrphanDependentsFinalizer({ metadata: { finalizers: [orphanDependentsFinalizer] } }), false);
  assert.equal(hasOrphanDependentsFinalizer({
    metadata: { deletionTimestamp: "2026-12-14T00:00:00Z", finalizers: [orphanDependentsFinalizer] },
  }), true);
  assert.equal(hasOrphanDependentsFinalizer({
    metadata: { deletionTimestamp: "2026-12-14T00:00:00Z", finalizers: ["other"] },
  }), false);
});
