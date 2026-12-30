import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../src/api/errors.js";
import { ResourceRegistry, type ResourceDefinition } from "../../src/api/resources.js";
import { StorageVersionMigrationController } from "../../src/cluster/storage-version-migration-controller.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

test("a storage migration that keeps failing does not stop migrations of other resources", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const migrations = registry.getByPlural("storageversionmigrations", "storagemigration.k8s.io", "v1")!;
  for (const [name, resource] of [["a", "configmaps"], ["b", "secrets"]] as const) {
    await store.create(migrations, {
      apiVersion: migrations.apiVersion, kind: migrations.kind,
      metadata: { name, creationTimestamp: name === "a" ? "2026-01-01T00:00:00Z" : "2026-01-02T00:00:00Z" },
      spec: { resource: { group: "", resource } },
      status: { resourceVersion: "2", conditions: [{ type: "Running", status: "True" }] },
    });
  }
  const controller = new StorageVersionMigrationController(store, registry, async (target) => {
    if (target.plural === "configmaps") throw new ApiError("InternalError", "webhook unavailable");
  }, async () => ({
    revision: "2", more: false,
    items: [{ apiVersion: "v1", kind: "Any", metadata: { name: "one", namespace: "default", resourceVersion: "1" } }],
  })) as unknown as { reconcile(resources: ResourceDefinition[], signal: AbortSignal): Promise<void> };
  await assert.rejects(controller.reconcile([migrations], new AbortController().signal), /webhook unavailable/);
  const conditions = (await store.get(migrations, undefined, "b"))?.status?.conditions as Array<{ type: string; status: string }>;
  assert.ok(conditions.some(({ type, status }) => type === "Succeeded" && status === "True"));
  await store.close();
});
