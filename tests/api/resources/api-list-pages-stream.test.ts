import assert from "node:assert/strict";
import { request as httpRequest } from "node:http";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { canonicalJson } from "../../../src/api/json.js";
import { normalizeKubernetesJsonTimes } from "../../../src/api/kubernetes-protobuf.js";
import { projectPartialMetadata } from "../../../src/api/partial-metadata.js";
import { ResourceRegistry } from "../../../src/api/resources.js";
import { tableResponse } from "../../../src/api/table-response.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";
import { openStoreListSnapshot } from "../../../src/storage/list-snapshot.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";
import type { ObjectStore } from "../../../src/storage/object-store.js";

const registry = new ResourceRegistry();
const configMaps = registry.getByPlural("configmaps")!;

function configMap(index: number): KubernetesObject {
  return { apiVersion: "v1", kind: "ConfigMap", metadata: {
    name: `item-${String(index).padStart(4, "0")}`, namespace: "default", labels: { app: index % 2 ? "odd" : "even" },
    creationTimestamp: "2026-01-02T03:04:05.123456Z",
  }, data: { value: `value ${index} <&> 🌍` } };
}

test("memory list snapshots retain immutable versions across writes and compaction", async () => {
  const store = new MemoryObjectStore(0);
  try {
    const originals = [];
    for (let index = 0; index < 3; index++) originals.push(await store.create(configMaps, configMap(index)));
    const snapshot = await store.openListSnapshot(configMaps, "default", { limit: 1 });
    const pages = snapshot.pages[Symbol.asyncIterator]();
    const first = await pages.next();
    assert.equal(first.value?.[0]?.metadata.name, "item-0000");
    first.value![0]!.data = { value: "caller change" };
    await store.update(configMaps, { ...originals[1]!, data: { value: "updated" } }, originals[1]!.metadata.resourceVersion);
    await store.delete(configMaps, "default", "item-0002");
    await store.create(configMaps, configMap(3));
    const rest: KubernetesObject[] = [];
    for await (const page of { [Symbol.asyncIterator]: () => pages }) rest.push(...page);
    assert.deepEqual(rest.map((item) => item.metadata.name), ["item-0001", "item-0002"]);
    assert.deepEqual(rest[0]?.data, originals[1]?.data);
    await assert.rejects(store.openListSnapshot(configMaps, "default", { limit: 1, revision: snapshot.revision }),
      (error: unknown) => error instanceof ApiError && error.reason === "Gone");
  } finally { await store.close(); }
});

test("paged snapshot fallback pins the revision and saves cursors before yielding", async () => {
  const backing = new MemoryObjectStore(100);
  try {
    for (let index = 0; index < 4; index++) await backing.create(configMaps, configMap(index));
    const calls: Array<{ revision?: string; after?: { namespace: string; name: string } }> = [];
    const store = { listPage: async (resource, namespace, options) => {
      calls.push({ revision: options.revision, after: options.after });
      const page = await backing.listPage(resource, namespace, options);
      if (calls.length === 1) await backing.create(configMaps, configMap(4));
      return page;
    } } as ObjectStore;
    const snapshot = await openStoreListSnapshot(store, configMaps, "default", { limit: 2 });
    const names: string[] = [];
    for await (const page of snapshot.pages) {
      names.push(...page.map((item) => item.metadata.name!));
      page.length = 0;
    }
    assert.deepEqual(names, ["item-0000", "item-0001", "item-0002", "item-0003"]);
    assert.deepEqual(calls[1], { revision: snapshot.revision, after: { namespace: "default", name: "item-0001" } });
  } finally { await backing.close(); }
});

test("streamed API lists retain their snapshot and JSON representations", { timeout: 60_000 }, async () => {
  const store = new MemoryObjectStore(0);
  for (let index = 0; index < 600; index++) await store.create(configMaps, configMap(index));
  let original = await store.list(configMaps, "default");
  const open = store.openListSnapshot.bind(store);
  let mutate = true;
  store.openListSnapshot = async (...args) => {
    const snapshot = await open(...args);
    return { revision: snapshot.revision, pages: (async function* () {
      let first = true;
      for await (const page of snapshot.pages) {
        yield page;
        if (first && mutate) {
          first = false;
          mutate = false;
          await store.update(configMaps, { ...original.items[550]!, data: { value: "changed" } }, original.items[550]!.metadata.resourceVersion);
          await store.delete(configMaps, "default", "item-0580");
          await store.create(configMaps, configMap(600));
        }
      }
    })() };
  };
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, bearerToken: "test", shutdownGracePeriodMs: 0 });
  try {
    await server.listen();
    original = await store.list(configMaps, "default");
    const address = server.address;
    assert.ok(address);
    const url = `http://127.0.0.1:${address.port}/api/v1/namespaces/default/configmaps`;
    const get = (accept = "application/json", query = "") => fetch(url + query, { headers: { authorization: "Bearer test", accept } });
    const response = await get();
    assert.equal(response.status, 200);
    assert.equal(response.headers.get("transfer-encoding"), "chunked");
    const expected = { apiVersion: "v1", kind: "ConfigMapList", metadata: { resourceVersion: original.revision, continue: "" }, items: original.items };
    assert.deepEqual(await response.json(), normalizeKubernetesJsonTimes(expected));

    const current = await store.list(configMaps, "default");
    const list = { apiVersion: "v1", kind: "ConfigMapList", metadata: { resourceVersion: current.revision, continue: "" }, items: current.items };
    const partial = { format: "json", version: "v1", kind: "PartialObjectMetadataList" } as const;
    const partialResponse = await get("application/json;as=PartialObjectMetadataList;g=meta.k8s.io;v=v1");
    assert.deepEqual(await partialResponse.json(), normalizeKubernetesJsonTimes(projectPartialMetadata(list, partial)));
    const table = { format: "json", version: "v1", kind: "Table" } as const;
    const tableResponseValue = await get("application/json;as=Table;g=meta.k8s.io;v=v1", "?includeObject=Object");
    assert.deepEqual(await tableResponseValue.json(), normalizeKubernetesJsonTimes(tableResponse(list, configMaps, table, "Object")));
    const filtered = await (await get("application/json", "?labelSelector=app%3Deven")).json() as { items: KubernetesObject[] };
    assert.deepEqual(filtered.items.map((item) => item.metadata.name), current.items.filter((item) => item.metadata.labels?.app === "even")
      .map((item) => item.metadata.name));
  } finally { await server.close(); await store.close(); }
});

test("a disconnected list closes its active snapshot iterator", { timeout: 15_000 }, async () => {
  const store = new MemoryObjectStore(0);
  let markSecondPageRequested!: () => void;
  let releaseSecondPage!: () => void;
  let markIteratorClosed!: () => void;
  const secondPageRequested = new Promise<void>((resolve) => { markSecondPageRequested = resolve; });
  const secondPageGate = new Promise<void>((resolve) => { releaseSecondPage = resolve; });
  const iteratorClosed = new Promise<void>((resolve) => { markIteratorClosed = resolve; });
  const revision = await store.currentRevision();
  let wasClosed = false;
  store.openListSnapshot = async () => ({ revision, pages: (async function* () {
    try {
      yield Array.from({ length: 128 }, (_, index) => configMap(index));
      markSecondPageRequested();
      await secondPageGate;
      yield Array.from({ length: 64 }, (_, index) => configMap(index + 128));
    } finally {
      wasClosed = true;
      markIteratorClosed();
    }
  })() });
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, bearerToken: "test", shutdownGracePeriodMs: 0 });
  let client: ReturnType<typeof httpRequest> | undefined;
  try {
    await server.listen();
    assert.ok(server.address);
    const url = `http://127.0.0.1:${server.address.port}/api/v1/namespaces/default/configmaps`;
    client = httpRequest(url, { headers: { authorization: "Bearer test", accept: "application/json" } });
    client.on("error", () => {});
    client.end();
    await secondPageRequested;
    client.destroy();
    await new Promise<void>((resolve) => setTimeout(resolve, 30));
    releaseSecondPage();
    await iteratorClosed;
    assert.equal(wasClosed, true);
  } finally {
    releaseSecondPage();
    client?.destroy();
    await server.close();
    await store.close();
  }
});

test("streamed ControllerRevision lists preserve canonical JSON bytes", { timeout: 60_000 }, async () => {
  const resource = registry.getByPlural("controllerrevisions", "apps", "v1")!;
  const store = new MemoryObjectStore(0);
  for (let index = 0; index < 300; index++) await store.create(resource, {
    apiVersion: "apps/v1", kind: "ControllerRevision", metadata: { name: `revision-${String(index).padStart(4, "0")}`, namespace: "default" },
    data: { z: index, a: "<&>" }, revision: index,
  });
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, bearerToken: "test", shutdownGracePeriodMs: 0 });
  try {
    await server.listen();
    const snapshot = await store.list(resource, "default");
    const expected = { apiVersion: "apps/v1", kind: "ControllerRevisionList",
      metadata: { resourceVersion: snapshot.revision, continue: "" }, items: snapshot.items };
    assert.ok(server.address);
    const response = await fetch(`http://127.0.0.1:${server.address.port}/apis/apps/v1/namespaces/default/controllerrevisions`, {
      headers: { authorization: "Bearer test", accept: "application/json" },
    });
    assert.equal(response.status, 200);
    assert.equal(await response.text(), canonicalJson(normalizeKubernetesJsonTimes(expected)));
  } finally { await server.close(); await store.close(); }
});

test("large HEAD lists use bounded snapshots and retain negotiated headers", { timeout: 60_000 }, async () => {
  const store = new MemoryObjectStore(0);
  for (let index = 0; index < 600; index++) await store.create(configMaps, configMap(index));
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, bearerToken: "test", shutdownGracePeriodMs: 0 });
  try {
    await server.listen();
    assert.ok(server.address);
    const list = store.list.bind(store);
    let fullLists = 0, snapshots = 0;
    store.list = async (...args) => {
      if (args[0].plural === "configmaps" && args[1] === "default") fullLists++;
      return list(...args);
    };
    const open = store.openListSnapshot.bind(store);
    store.openListSnapshot = async (...args) => { snapshots++; return open(...args); };
    const url = `http://127.0.0.1:${server.address.port}/api/v1/namespaces/default/configmaps`;
    const get = (method: string, accept: string) => fetch(url + "?labelSelector=app%3Deven", {
      method, headers: { authorization: "Bearer test", accept },
    });
    for (const accept of ["application/json", "application/json;as=Table;g=meta.k8s.io;v=v1",
      "application/vnd.kubernetes.protobuf", "application/vnd.kubernetes.protobuf;as=PartialObjectMetadataList;g=meta.k8s.io;v=v1"]) {
      const head = await get("HEAD", accept);
      assert.equal(head.status, 200);
      assert.equal((await head.arrayBuffer()).byteLength, 0);
      const body = await get("GET", accept);
      assert.equal(body.status, 200);
      assert.equal(head.headers.get("content-type"), body.headers.get("content-type"));
      const bytes = await body.arrayBuffer();
      if (accept.includes("protobuf")) assert.equal(head.headers.get("content-length"), String(bytes.byteLength));
    }
    assert.equal(fullLists, 0);
    assert.equal(snapshots, 8);
  } finally { await server.close(); await store.close(); }
});

test("JSON table HEAD lists skip cell generation while GET still renders rows", { timeout: 60_000 }, async (t) => {
  const store = new MemoryObjectStore(0);
  const timestamp = "2026-01-02T03:04:05.123456Z";
  for (let index = 0; index < 150; index++) await store.create(configMaps, configMap(index));
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, bearerToken: "test", shutdownGracePeriodMs: 0 });
  const parse = Date.parse;
  let cellDates = 0;
  t.mock.method(Date, "parse", (value: string) => {
    if (value === timestamp) cellDates++;
    return parse(value);
  });
  try {
    await server.listen();
    assert.ok(server.address);
    const url = `http://127.0.0.1:${server.address.port}/api/v1/namespaces/default/configmaps`;
    const headers = { authorization: "Bearer test", accept: "application/json;as=Table;g=meta.k8s.io;v=v1" };
    const head = await fetch(url, { method: "HEAD", headers });
    assert.equal(head.status, 200);
    assert.equal(cellDates, 0);
    const get = await fetch(url, { headers });
    assert.equal(get.status, 200);
    assert.equal(head.headers.get("content-type"), get.headers.get("content-type"));
    const body = await get.json() as { rows: Array<{ cells: unknown[] }> };
    assert.equal(body.rows.length, 150);
    assert.ok(cellDates >= 150);
  } finally { await server.close(); await store.close(); }
});
