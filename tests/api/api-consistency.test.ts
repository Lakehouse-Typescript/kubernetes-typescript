import assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import type { IncomingMessage, ServerResponse } from "node:http";
import test from "node:test";
import { ApiError, tooLargeResourceVersion } from "../../src/api/errors.js";
import { ResourceRegistry } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { KubeApiServer } from "../../src/server/kube-api-server.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

test("named reads wait for a requested revision and remove abort listeners", async () => {
  const registry = new ResourceRegistry(), resource = registry.getByPlural("configmaps")!;
  const object: KubernetesObject = { apiVersion: "v1", kind: "ConfigMap", metadata: { name: "map", namespace: "ns" } };
  let calls = 0, revisionReads = 0;
  const store = { async get(_resource: unknown, _namespace: unknown, _name: unknown, options?: { minimumRevision: string; signal: AbortSignal }) {
    calls++;
    if (options !== undefined) {
      assert.equal(options.minimumRevision, "12");
      if (++revisionReads === 1) throw tooLargeResourceVersion(12n, 11n);
    }
    return object;
  } };
  const server = Object.assign(Object.create(KubeApiServer.prototype) as object, { store }) as unknown as {
    getResourceForRead(request: IncomingMessage, response: ServerResponse, url: URL, resource: unknown, namespace: string, name: string): Promise<KubernetesObject>;
  };
  const req = new EventEmitter(), res = new EventEmitter();
  const get = (query: string) => server.getResourceForRead(req as IncomingMessage, res as ServerResponse,
    new URL("http://localhost/api/v1/namespaces/ns/configmaps/map" + query), resource, "ns", "map");
  assert.equal(await get(""), object);
  assert.equal(await get("?resourceVersion=0"), object);
  assert.equal(await get("?resourceVersion=12"), object);
  assert.equal(calls, 4);
  assert.equal(req.listenerCount("aborted"), 0);
  assert.equal(res.listenerCount("close"), 0);
  await assert.rejects(get("?resourceVersion=bad"), (error: unknown) => error instanceof ApiError);
});

test("waiting reads cancel when the client disconnects", async () => {
  const registry = new ResourceRegistry(), resource = registry.getByPlural("configmaps")!;
  const server = Object.assign(Object.create(KubeApiServer.prototype) as object, {
    store: { async get() { throw tooLargeResourceVersion(20n, 1n); } },
  }) as unknown as {
    getResourceForRead(request: IncomingMessage, response: ServerResponse, url: URL, resource: unknown, namespace: string, name: string): Promise<unknown>;
  };
  const req = new EventEmitter(), res = new EventEmitter();
  const result = server.getResourceForRead(req as IncomingMessage, res as ServerResponse,
    new URL("http://localhost/?resourceVersion=20"), resource, "ns", "map");
  res.emit("close");
  await assert.rejects(result, (error: unknown) => error instanceof Error && error.name === "AbortError");
  assert.equal(req.listenerCount("aborted"), 0);
  assert.equal(res.listenerCount("close"), 0);
});

test("nomination clears lower-priority nominations and tolerates concurrent updates", async (context) => {
  const registry = new ResourceRegistry(), pods = registry.getByPlural("pods")!, store = new MemoryObjectStore();
  const makePod = (name: string, priority: number, nomination?: string): KubernetesObject => ({
    apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "ns" }, spec: { priority },
    status: nomination === undefined ? {} : { nominatedNodeName: nomination },
  });
  const server = Object.assign(Object.create(KubeApiServer.prototype) as object, { store }) as unknown as {
    nominatePreemptor(resource: unknown, pod: KubernetesObject, node: string): Promise<KubernetesObject>;
  };
  try {
    const current = await store.create(pods, makePod("high", 100));
    for (const [name, priority, node] of [["low", 1, "node"], ["conflict", 2, "node"], ["higher", 200, "node"], ["other", 0, "other"]] as const) {
      await store.create(pods, makePod(name, priority, node));
    }
    const original = store.update.bind(store);
    context.mock.method(store, "update", async (...args: Parameters<typeof store.update>) => {
      if (args[1].metadata.name === "conflict") throw new ApiError("Conflict", "concurrent update");
      return original(...args);
    });
    const nominated = await server.nominatePreemptor(pods, current, "node");
    assert.equal(nominated.status?.nominatedNodeName, "node");
    assert.equal((await store.get(pods, "ns", "low"))?.status?.nominatedNodeName, undefined);
    assert.equal((await store.get(pods, "ns", "conflict"))?.status?.nominatedNodeName, "node");
    assert.equal((await store.get(pods, "ns", "higher"))?.status?.nominatedNodeName, "node");
    assert.equal((await store.get(pods, "ns", "other"))?.status?.nominatedNodeName, "other");
    assert.equal((await server.nominatePreemptor(pods, nominated, "node")).metadata.resourceVersion, nominated.metadata.resourceVersion);
  } finally { await store.close(); }
});

test("VolumeAttributesClass updates preserve the driver and parameters, including dry runs", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin", shutdownGracePeriodMs: 0,
    shutdownWatchTerminationGracePeriodMs: 0 });
  await server.listen();
  const native = (server as unknown as { server: { address(): { port: number } } }).server;
  const base = "http://127.0.0.1:" + native.address().port + "/apis/storage.k8s.io/v1/volumeattributesclasses";
  const headers = { authorization: "Bearer admin", "content-type": "application/json" };
  const object = { apiVersion: "storage.k8s.io/v1", kind: "VolumeAttributesClass", metadata: { name: "fast" },
    driverName: "example.csi.test", parameters: { tier: "gold" } };
  try {
    const created = await fetch(base, { method: "POST", headers, body: JSON.stringify(object) });
    assert.equal(created.status, 201, await created.clone().text());
    const value = await created.json() as typeof object;
    for (const [field, changes] of [["driverName", { driverName: "other.csi.test" }], ["parameters", { parameters: { tier: "silver" } }]] as const) {
      const response = await fetch(base + "/fast", { method: "PUT", headers, body: JSON.stringify({ ...value, ...changes }) });
      assert.equal(response.status, 422, await response.clone().text());
      const status = await response.json() as { details: { causes: Array<{ field: string }> } };
      assert.ok(status.details.causes.some((cause) => cause.field === field));
    }
    const dryRun = await fetch(base + "/fast?dryRun=All", { method: "PUT", headers,
      body: JSON.stringify({ ...value, metadata: { ...value.metadata, labels: { team: "storage" } } }) });
    assert.equal(dryRun.status, 200, await dryRun.clone().text());
    const saved = await (await fetch(base + "/fast", { headers })).json() as { metadata: { labels?: Record<string, string> } };
    assert.equal(saved.metadata.labels?.team, undefined);
  } finally { await server.close(); }
});
