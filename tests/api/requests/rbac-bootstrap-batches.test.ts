import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { ResourceRegistry } from "../../../src/api/resources.js";
import { bootstrapSystemRbac } from "../../../src/auth/system-rbac-bootstrap.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

test("RBAC bootstrap reconciles a batch when another server creates a role first", async () => {
  const store = Object.assign(new MemoryObjectStore(), { preferredBootstrapBatchSize: 32 });
  const registry = new ResourceRegistry();
  const transact = store.transact.bind(store);
  let batches = 0;
  store.transact = async (operations) => {
    batches++;
    if (batches === 1) {
      const first = operations[0]!;
      await store.create(first.resource, first.object);
      throw new ApiError("AlreadyExists", "concurrent bootstrap");
    }
    if (batches === 2) throw new ApiError("RequestEntityTooLarge", "transaction too large");
    return transact(operations);
  };
  try {
    await bootstrapSystemRbac(store, registry);
    assert.ok(batches > 1);
    const roles = registry.getByPlural("clusterroles", "rbac.authorization.k8s.io", "v1")!;
    assert.ok(await store.get(roles, undefined, "admin"));
    assert.ok(await store.get(roles, undefined, "system:node"));
    const before = batches;
    await bootstrapSystemRbac(store, registry);
    assert.equal(batches, before);
  } finally {
    await store.close();
  }
});
