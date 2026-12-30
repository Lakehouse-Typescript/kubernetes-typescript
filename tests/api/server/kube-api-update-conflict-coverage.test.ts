import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";
import type { StoreTransactionOperation } from "../../../src/storage/object-store.js";

class RacingConfigMapStore extends MemoryObjectStore {
  conflictMode: "unchanged" | "deleted" | undefined;

  override async transact(operations: StoreTransactionOperation[]) {
    const update = operations.find((operation) => operation.type === "update" && operation.resource.plural === "configmaps");
    const mode = this.conflictMode;
    if (update !== undefined && mode !== undefined) {
      if (mode === "deleted") {
        this.conflictMode = undefined;
        const namespace = update.object.metadata.namespace;
        const name = update.object.metadata.name;
        if (typeof name === "string") {
          const current = await super.get(update.resource, namespace, name);
          if (current !== undefined) await super.delete(update.resource, namespace, name, current.metadata.resourceVersion);
        }
      }
      throw new ApiError("Conflict", "the ConfigMap changed during update");
    }
    return super.transact(operations);
  }
}

test("unconditional ConfigMap updates stop when a conflict has no newer object", async () => {
  const registry = new ResourceRegistry();
  const store = new RacingConfigMapStore();
  const maps = registry.getByPlural("configmaps", "", "v1");
  assert.ok(maps);
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, bearerToken: "update-race-token",
    shutdownGracePeriodMs: 0 });
  try {
    await server.listen();
    assert.ok(server.address);
    const collection = `http://127.0.0.1:${server.address.port}/api/v1/namespaces/default/configmaps`;
    const path = `http://127.0.0.1:${server.address.port}/api/v1/namespaces/default/configmaps/settings`;
    const headers = { authorization: "Bearer update-race-token", "content-type": "application/json" };
    const created = await fetch(collection, { method: "POST", headers, body: JSON.stringify({ apiVersion: "v1", kind: "ConfigMap",
      metadata: { name: "settings", namespace: "default" }, data: { value: "before" } }) });
    assert.equal(created.status, 201, await created.clone().text());
    const current = await created.json() as KubernetesObject;
    const body = { ...current, metadata: { ...current.metadata }, data: { value: "after" } };
    delete body.metadata.resourceVersion;

    store.conflictMode = "unchanged";
    const unchanged = await fetch(path, { method: "PUT", headers, body: JSON.stringify(body) });
    assert.equal(unchanged.status, 409, await unchanged.clone().text());

    store.conflictMode = "deleted";
    const deleted = await fetch(path, { method: "PUT", headers, body: JSON.stringify(body) });
    assert.equal(deleted.status, 409, await deleted.clone().text());
    assert.equal(await store.get(maps, "default", "settings"), undefined);
  } finally {
    await server.close();
    await store.close();
  }
});
