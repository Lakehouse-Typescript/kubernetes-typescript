import assert from "node:assert/strict";
import test from "node:test";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";
import type { StoreTransactionOperation } from "../../../src/storage/object-store.js";

test("unconditional updates retry against the latest object", { timeout: 20_000 }, async () => {
  class RacingStore extends MemoryObjectStore {
    race = false;

    override async transact(operations: StoreTransactionOperation[]) {
      const update = operations.find((operation) => operation.type === "update" && operation.resource.plural === "deployments");
      if (this.race && update !== undefined) {
        this.race = false;
        const current = (await super.get(update.resource, update.object.metadata.namespace, update.object.metadata.name!))!;
        await super.update(update.resource, { ...current, status: { ...current.status, replicas: 1, readyReplicas: 1, updatedReplicas: 1 } }, current.metadata.resourceVersion);
      }
      return super.transact(operations);
    }
  }
  const store = new RacingStore();
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "test", store });
  await server.listen();
  const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
  const base = `http://127.0.0.1:${port}/apis/apps/v1/namespaces/default/deployments`;
  const request = (path: string, method: string, body?: unknown) => fetch(base + path, {
    method, headers: { authorization: "Bearer test", "content-type": "application/json" },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
  const deployment = { apiVersion: "apps/v1", kind: "Deployment", metadata: { name: "web" },
    spec: { replicas: 1, selector: { matchLabels: { app: "web" } }, template: {
      metadata: { labels: { app: "web" } }, spec: { containers: [{ name: "web", image: "example" }] },
    } } };
  try {
    const created = await request("", "POST", deployment);
    assert.equal(created.status, 201);
    const original = await created.json() as { metadata: { resourceVersion: string } };
    store.race = true;
    const updated = await request("/web", "PUT", { ...deployment, spec: { ...deployment.spec, replicas: 2 } });
    assert.equal(updated.status, 200, await updated.clone().text());
    assert.equal(store.race, false);
    const result = await updated.json() as { spec: { replicas: number }; status: { readyReplicas: number } };
    assert.equal(result.spec.replicas, 2);
    assert.equal(result.status.readyReplicas, 1);

    const stale = await request("/web", "PUT", { ...deployment, metadata: { name: "web", resourceVersion: original.metadata.resourceVersion } });
    assert.equal(stale.status, 409);
    const zeroVersion = await request("/web", "PUT", { ...deployment, metadata: { name: "web", resourceVersion: "0" } });
    assert.equal(zeroVersion.status, 200);

    store.race = true;
    const patch = await fetch(base + "/web/status", {
      method: "PATCH", headers: { authorization: "Bearer test", "content-type": "application/strategic-merge-patch+json" },
      body: JSON.stringify({ status: { readyReplicas: 0 } }),
    });
    assert.equal(patch.status, 200, await patch.clone().text());
    assert.equal(store.race, false);
    const patched = await patch.json() as { status: { readyReplicas: number; updatedReplicas: number } };
    assert.equal(patched.status.readyReplicas, 0);
    assert.equal(patched.status.updatedReplicas, 1);

    for (const method of ["PUT", "PATCH"]) {
      store.race = true;
      const replicas = method === "PUT" ? 3 : 4;
      const scale = await fetch(base + "/web/scale", {
        method, headers: { authorization: "Bearer test", "content-type": method === "PUT" ? "application/json" : "application/merge-patch+json" },
        body: JSON.stringify({ spec: { replicas } }),
      });
      assert.equal(scale.status, 200, await scale.clone().text());
      assert.equal(store.race, false);
      const parent = await (await request("/web", "GET")).json() as { spec: { replicas: number }; status: { readyReplicas: number } };
      assert.equal(parent.spec.replicas, replicas);
      assert.equal(parent.status.readyReplicas, 1);
    }
  } finally {
    await server.close();
  }
});
