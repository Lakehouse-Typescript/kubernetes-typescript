import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import { ApiServiceProxy } from "../../../src/server/api-service-proxy.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

test("APIService group discovery orders nonstandard and equivalent version names", async () => {
  const registry = new ResourceRegistry();
  const resource = registry.getByPlural("apiservices", "apiregistration.k8s.io", "v1");
  assert.ok(resource);
  const store = new MemoryObjectStore();
  for (const version of ["stable", "v1", "v01"]) {
    await store.create(resource, {
      apiVersion: resource.apiVersion,
      kind: resource.kind,
      metadata: { name: `${version}.versions.example` },
      spec: { group: "versions.example", version, groupPriorityMinimum: 10, versionPriority: 10 },
    });
  }

  try {
    const group = (await new ApiServiceProxy(store, registry).groupsForDiscovery())
      .find((candidate) => candidate.name === "versions.example");
    assert.ok(group);
    assert.deepEqual(new Set(group.versions.map(({ version }) => version)), new Set(["stable", "v1", "v01"]));
  } finally {
    await store.close();
  }
});
