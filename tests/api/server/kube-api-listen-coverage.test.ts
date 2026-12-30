import assert from "node:assert/strict";
import test from "node:test";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

test("API server rejects a second listen attempt on the same instance", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token" });
  try {
    const first = server.listen();
    await assert.rejects(server.listen(), /API server is already running/);
    await first;
    assert.ok(server.address);
    await assert.rejects(server.listen(), /API server is already running/);
  } finally {
    await server.close();
  }
});

test("a closed API server stays closed", async () => {
  const server = new KubeApiServer({ port: 0 });
  await server.listen();
  await server.close();
  await assert.rejects(server.listen(), /API server is closed/);
  assert.equal(server.address, undefined);
});

test("closing while storage initializes prevents a late listener", async () => {
  let start!: () => void, release!: () => void;
  const entered = new Promise<void>((resolve) => { start = resolve; });
  const blocked = new Promise<void>((resolve) => { release = resolve; });
  class DelayedStore extends MemoryObjectStore {
    async initialize() { start(); await blocked; }
  }
  const store = new DelayedStore();
  const server = new KubeApiServer({ port: 0, store });
  const listening = server.listen();
  await entered;
  try {
    await Promise.all([assert.rejects(listening, { name: "AbortError" }), server.close()]);
  } finally {
    release();
  }
  await new Promise<void>((resolve) => setImmediate(resolve));
  assert.equal(server.address, undefined);
  assert.equal(store.watchMetrics().activeWatchers, 0);
  assert.equal(await store.currentRevision(), "0");
});

test("closing the API server releases cache watches and keeps the supplied store open", async () => {
  class SharedStore extends MemoryObjectStore {
    closes = 0;
    override async close() { this.closes++; await super.close(); }
  }
  const store = new SharedStore();
  const server = new KubeApiServer({ port: 0, store });
  const pods = server.registry.getByPlural("pods")!;
  const external = await store.watch({ resource: pods, includeInitialState: false });
  try {
    await server.listen();
    await server.store.list(pods);
    assert.ok(store.watchMetrics().activeWatchers > 1);
    await server.close();
    assert.equal(store.watchMetrics().activeWatchers, 1);
    assert.equal(store.closes, 0);
    await server.store.list(pods);
    assert.equal(store.watchMetrics().activeWatchers, 1);
  } finally {
    external.close();
    await server.close();
    await server.store.close();
  }
  assert.equal(store.closes, 1);
  assert.equal(store.watchMetrics().activeWatchers, 0);
});
