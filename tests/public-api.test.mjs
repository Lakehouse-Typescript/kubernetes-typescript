import assert from "node:assert/strict";
import test from "node:test";
import { startApiServer } from "kubernetes-typescript/server";
import { MemoryObjectStore } from "kubernetes-typescript/storage";
import { KubernetesApiClient } from "kubernetes-typescript/client";

test("public subpaths start an embedded API server on an allocated port", async (context) => {
  const server = await startApiServer({
    host: "127.0.0.1",
    port: 0,
    advertiseAddress: "127.0.0.1",
    store: new MemoryObjectStore(),
  });
  context.after(() => server.close());

  assert.ok(server.address);
  assert.equal(server.address.address, "127.0.0.1");
  assert.ok(server.address.port > 0);
  assert.equal(typeof server.store.currentRevision, "function");
});

test("the package root exposes the embedded server and storage APIs", async () => {
  const root = await import("kubernetes-typescript");
  assert.equal(root.startApiServer, startApiServer);
  assert.equal(root.MemoryObjectStore, MemoryObjectStore);
  assert.equal(typeof root.createCluster, "function");
  assert.equal(typeof KubernetesApiClient, "function");
});
