import assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import type { ServerResponse } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { kubernetesJsonListItemNormalizer, normalizeKubernetesJsonTimes } from "../../../src/api/kubernetes-protobuf.js";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";
import { writeJsonList, writeJsonListPages } from "../../../src/server/json-list-response.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

test("HEAD list responses consume snapshots without serializing items", async () => {
  class HeadResponse extends EventEmitter {
    req = { method: "HEAD" };
    statusCode = 0;
    writableEnded = false;
    destroyed = false;
    headers = new Map<string, string>();
    setHeader(name: string, value: string): void { this.headers.set(name, value); }
    write(): boolean { throw new Error("HEAD must not write a body"); }
    end(): void { this.writableEnded = true; }
  }
  const response = new HeadResponse();
  let pagesRead = 0, serialized = 0, closed = false;
  const item = { toJSON() { serialized++; return { value: "example" }; } };
  const pages = (async function* () {
    try {
      yield [item];
      pagesRead++;
      yield [item];
      pagesRead++;
    } finally { closed = true; }
  })();
  await writeJsonListPages(response as unknown as ServerResponse, { apiVersion: "v1", kind: "ConfigMapList" }, pages);
  assert.equal(pagesRead, 2);
  assert.equal(serialized, 0);
  assert.equal(closed, true);
  assert.equal(response.statusCode, 200);
  assert.equal(response.headers.get("content-type"), "application/json; charset=utf-8");
  assert.equal(response.writableEnded, true);
  assert.equal(response.listenerCount("close"), 0);
});

test("HEAD list responses still surface snapshot failures and release the iterator", async () => {
  const response = Object.assign(new EventEmitter(), {
    req: { method: "HEAD" }, writableEnded: false, destroyed: false,
    setHeader() {}, end() { this.writableEnded = true; },
  });
  let closed = false;
  const pages = (async function* () {
    try { yield [{}]; throw new Error("snapshot failed"); }
    finally { closed = true; }
  })();
  await assert.rejects(writeJsonListPages(response as unknown as ServerResponse,
    { apiVersion: "v1", kind: "ConfigMapList" }, pages), /snapshot failed/);
  assert.equal(closed, true);
  assert.equal(response.writableEnded, false);
  assert.equal(response.listenerCount("close"), 0);
});

test("large JSON lists stream the same content and retain pagination and representations", { timeout: 60_000 }, async () => {
  const registry = new ResourceRegistry();
  const resource = registry.getByPlural("configmaps", "", "v1");
  assert.ok(resource);
  const store = new MemoryObjectStore();
  let snapshotItems: KubernetesObject[] | undefined;
  const list = store.list.bind(store);
  store.list = async (definition, namespace, projection) => {
    const snapshot = await list(definition, namespace, projection);
    if (definition.plural === "configmaps" && namespace === "default" && projection === undefined) snapshotItems = snapshot.items;
    return snapshot;
  };
  for (let i = 0; i < 300; i++) {
    await store.create(resource, {
      apiVersion: "v1", kind: "ConfigMap",
      metadata: { name: `item-${String(i).padStart(3, "0")}`, namespace: "default", labels: { app: i % 2 ? "drop" : "keep" },
        creationTimestamp: "2026-01-02T03:04:05.123456Z" },
      data: { text: `line ${i}\n"quoted" 🌍 <&>` },
    });
  }
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, bearerToken: "admin-token" });
  try {
    await server.listen();
    const address = (server as unknown as { server: { address(): { port: number } | string | null } }).server.address();
    assert.ok(address !== null && typeof address !== "string");
    const url = `http://127.0.0.1:${address.port}/api/v1/namespaces/default/configmaps`;
    const headers = { authorization: "Bearer admin-token", accept: "application/json" };
    const response = await fetch(url, { headers });
    assert.equal(response.status, 200);
    assert.equal(response.headers.get("transfer-encoding"), "chunked");
    const body = await response.text();
    assert.equal(snapshotItems, undefined);
    const parsed = JSON.parse(body) as { metadata: { resourceVersion: string } };
    const snapshot = await store.listAtRevision(resource, "default", parsed.metadata.resourceVersion);
    snapshotItems = undefined;
    const expected = normalizeKubernetesJsonTimes({
      apiVersion: "v1", kind: "ConfigMapList",
      metadata: { resourceVersion: snapshot.revision, continue: "" }, items: snapshot.items,
    });
    assert.equal(body, JSON.stringify(expected));

    const filtered = await (await fetch(url + "?labelSelector=app%3Dkeep", { headers })).json() as {
      items: KubernetesObject[];
    };
    assert.equal(snapshotItems, undefined);
    assert.deepEqual(filtered.items.map((item) => item.metadata.name),
      Array.from({ length: 150 }, (_, index) => `item-${String(index * 2).padStart(3, "0")}`));

    const first = await (await fetch(url + "?limit=200", { headers })).json() as {
      metadata: { continue: string; remainingItemCount: number }; items: unknown[];
    };
    assert.equal(first.items.length, 200);
    assert.equal(first.metadata.remainingItemCount, 100);
    const second = await (await fetch(url + "?limit=200&continue=" + encodeURIComponent(first.metadata.continue), { headers })).json() as {
      items: unknown[];
    };
    assert.equal(second.items.length, 100);

    const partial = await (await fetch(url, { headers: { ...headers,
      accept: "application/json;as=PartialObjectMetadataList;g=meta.k8s.io;v=v1",
    } })).json() as { kind: string; items: Array<Record<string, unknown>> };
    assert.equal(partial.kind, "PartialObjectMetadataList");
    assert.equal(partial.items.length, 300);
    assert.equal(partial.items[0]?.data, undefined);
  } finally {
    await server.close();
    await store.close();
  }
});

test("per-item timestamp normalization matches the list schema", () => {
  const registry = new ResourceRegistry();
  const items = [{ apiVersion: "example/v1", kind: "Example", metadata: {
    name: "sample", creationTimestamp: "2026-01-02T03:04:05.123456789+01:00",
    managedFields: [{ time: "2026-01-02T03:04:05.987654Z" }],
  }, status: { startTime: "2026-01-02T03:04:05.123Z", conditions: [{ lastTransitionTime: "2026-01-02T03:04:05.123Z" }] } }, null];
  for (const resource of registry.list()) {
    const list = { apiVersion: resource.apiVersion, kind: resource.listKind ?? resource.kind + "List", items };
    const normalized = normalizeKubernetesJsonTimes(list) as { items: unknown[] };
    assert.deepEqual(items.map(kubernetesJsonListItemNormalizer(list)), normalized.items, resource.apiVersion + "/" + list.kind);
  }
});

test("a disconnected list releases its remaining items", async () => {
  class ClosedResponse extends EventEmitter {
    writableEnded = false;
    destroyed = false;
    setHeader(): void {}
    write(): boolean {
      queueMicrotask(() => { this.destroyed = true; this.emit("close"); });
      return false;
    }
    end(): void { this.writableEnded = true; }
  }
  const response = new ClosedResponse();
  const list = { items: Array.from({ length: 200 }, () => ({ data: "x".repeat(1024) })) };
  await writeJsonList(response as unknown as ServerResponse, list);
  assert.equal(list.items.length, 0);
  assert.equal(response.writableEnded, false);
  assert.equal(response.listenerCount("close"), 0);
  assert.equal(response.listenerCount("drain"), 0);
});

for (const { level, omitManagedFields } of [
  { level: "RequestResponse", omitManagedFields: false }, { level: "RequestResponse", omitManagedFields: true },
  { level: "Request", omitManagedFields: false }, { level: "Metadata", omitManagedFields: false },
]) test(`streamed lists retain ${level} audit data with omitManagedFields=${omitManagedFields}`, { timeout: 60_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "api-list-audit-"));
  const policy = join(directory, "policy.yaml");
  const log = join(directory, "audit.jsonl");
  await writeFile(policy, `apiVersion: audit.k8s.io/v1
kind: Policy
omitManagedFields: ${omitManagedFields}
rules:
- level: ${level}
  resources:
  - group: ""
    resources: ["configmaps"]
`);
  const registry = new ResourceRegistry();
  const resource = registry.getByPlural("configmaps", "", "v1");
  assert.ok(resource);
  const store = new MemoryObjectStore();
  let snapshotItems: KubernetesObject[] | undefined;
  const list = store.list.bind(store);
  store.list = async (definition, namespace, projection, options) => {
    const snapshot = await list(definition, namespace, projection, options);
    if (definition.plural === "configmaps" && namespace === "default") snapshotItems = snapshot.items;
    return snapshot;
  };
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, bearerToken: "admin-token",
    auditPolicyFile: policy, auditLogPath: log });
  try {
    for (let i = 0; i < 150; i++) {
      await store.create(resource, { apiVersion: "v1", kind: "ConfigMap",
        metadata: { name: `item-${i}`, namespace: "default", managedFields: [{ manager: "test" }] },
        data: { value: level === "RequestResponse" && i === 0 ? "x".repeat(70 * 1024) : String(i) } });
    }
    await server.listen();
    const address = (server as unknown as { server: { address(): { port: number } | string | null } }).server.address();
    assert.ok(address !== null && typeof address !== "string");
    const response = await fetch(`http://127.0.0.1:${address.port}/api/v1/namespaces/default/configmaps`, {
      headers: { authorization: "Bearer admin-token", ...(level === "RequestResponse" ? { accept: "application/json" } : {}) },
    });
    assert.equal(response.status, 200);
    assert.equal(response.headers.get("transfer-encoding"), "chunked");
    const body = await response.json() as { items: KubernetesObject[] };
    await server.close();
    const events = (await readFile(log, "utf8")).trim().split("\n").map((line) => JSON.parse(line) as {
      stage: string; verb: string; responseObject?: unknown;
    });
    const complete = events.find((event) => event.stage === "ResponseComplete" && event.verb === "list");
    assert.ok(complete);
    const expected = structuredClone(body);
    if (omitManagedFields) for (const item of expected.items) delete item.metadata.managedFields;
    assert.deepEqual(complete?.responseObject, level === "RequestResponse" ? expected : undefined);
    if (level !== "RequestResponse") assert.equal(snapshotItems, undefined);
  } finally {
    await server.close();
    await store.close();
    await rm(directory, { recursive: true, force: true });
  }
});
