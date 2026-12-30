import assert from "node:assert/strict";
import test from "node:test";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";
import type { StoreTransactionOperation } from "../../../src/storage/object-store.js";

test("deletion retries concurrent changes and respects explicit preconditions", { timeout: 20_000 }, async () => {
  class RacingStore extends MemoryObjectStore {
    race: { name: string; action: "update" | "delete" } | undefined;

    override async transact(operations: StoreTransactionOperation[]) {
      const operation = operations.find((entry) => entry.type === "delete" && entry.resource.plural === "configmaps" &&
        entry.object.metadata.name === this.race?.name);
      if (operation !== undefined && this.race !== undefined) {
        const resource = operation.resource;
        const namespace = operation.object.metadata.namespace;
        const name = operation.object.metadata.name!;
        const action = this.race.action;
        this.race = undefined;
        const current = (await super.get(resource, namespace, name))!;
        if (action === "delete") await super.delete(resource, namespace, name, current.metadata.resourceVersion);
        else await super.update(resource, { ...current, data: { updated: "true" } }, current.metadata.resourceVersion);
      }
      return super.transact(operations);
    }
  }
  const store = new RacingStore();
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "test", store });
  await server.listen();
  const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
  const base = `http://127.0.0.1:${port}/api/v1/namespaces/default/configmaps`;
  const request = (path: string, method: string, body?: unknown) => fetch(base + path, {
    method, headers: { authorization: "Bearer test", "content-type": "application/json" },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
  const create = async (name: string) => {
    const response = await request("", "POST", { apiVersion: "v1", kind: "ConfigMap",
      metadata: { name, labels: { name } }, data: { initial: "true" } });
    assert.equal(response.status, 201);
    return await response.json() as { metadata: { resourceVersion: string } };
  };
  try {
    await create("single");
    store.race = { name: "single", action: "update" };
    assert.equal((await request("/single", "DELETE", {})).status, 200);
    assert.equal(store.race, undefined);
    assert.equal((await request("/single", "GET")).status, 404);

    await create("collection");
    store.race = { name: "collection", action: "update" };
    const collection = await request("?labelSelector=name%3Dcollection", "DELETE", {});
    assert.equal(collection.status, 200);
    assert.equal(store.race, undefined);
    const list = await collection.json() as { kind: string; items: Array<{ metadata: { name: string } }> };
    assert.equal(list.kind, "ConfigMapList");
    assert.deepEqual(list.items.map((item) => item.metadata.name), ["collection"]);
    assert.equal((await request("/collection", "GET")).status, 404);

    const explicit = await create("explicit");
    store.race = { name: "explicit", action: "update" };
    assert.equal((await request("/explicit", "DELETE", { preconditions: { resourceVersion: explicit.metadata.resourceVersion } })).status, 409);
    assert.equal(store.race, undefined);
    assert.equal((await request("/explicit", "GET")).status, 200);

    await create("removed");
    store.race = { name: "removed", action: "delete" };
    assert.equal((await request("?labelSelector=name%3Dremoved", "DELETE", {})).status, 200);
    assert.equal(store.race, undefined);
    assert.equal((await request("/removed", "GET")).status, 404);
  } finally {
    await server.close();
  }
});
