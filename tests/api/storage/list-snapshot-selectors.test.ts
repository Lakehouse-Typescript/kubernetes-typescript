import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import { parseLabelSelector } from "../../../src/api/selectors.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";
import { visitListKeys } from "../../../src/storage/memory-label-index.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

const registry = new ResourceRegistry();
const pods = registry.getByPlural("pods")!;

function pod(index: number): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: {
    name: `pod-${String(index).padStart(3, "0")}`, namespace: "default", labels: { app: String(index % 3) },
  }, spec: { nodeName: index % 2 ? "node-a" : "node-b", containers: [{ name: "main", image: "example" }] } };
}

test("repeated label lists keep current keys ordered and snapshots isolated across writes", async () => {
  const store = new MemoryObjectStore();
  try {
    const make = (index: number, app: string, namespace = "default") => {
      const object = pod(index);
      object.metadata.namespace = namespace;
      object.metadata.labels = { app, tier: index % 2 ? "web" : "db" };
      return object;
    };
    for (let i = 150; i > 0; i--) await store.create(pods, make(i, i % 50 === 0 ? "api" : "other"));
    await store.create(pods, make(50, "api", "second"));
    const options = { limit: 10, labelSelector: "app=api" };
    for (const scope of ["default", undefined]) {
      await store.listPage(pods, scope, { ...options, labelSelector: "app=missing" });
      assert.equal((await store.listPage(pods, scope, options)).items.length, scope === undefined ? 4 : 3);
    }
    const snapshot = await store.openListSnapshot(pods, "default", { ...options, limit: 1 });
    const [first, second, third] = (await store.listPage(pods, "default", options)).items;
    await store.transact([
      { type: "update", resource: pods, object: make(50, "other"), expectedResourceVersion: first!.metadata.resourceVersion! },
      { type: "delete", resource: pods, object: second!, expectedResourceVersion: second!.metadata.resourceVersion! },
      { type: "update", resource: pods, object: { ...third!, status: { phase: "Running" } },
        expectedResourceVersion: third!.metadata.resourceVersion! },
    ]);
    await store.create(pods, make(0, "api"));
    await store.update(pods, make(21, "api"));
    await store.create(pods, make(100, ""));
    const page = await store.listPage(pods, "default", { limit: 2, labelSelector: "app in (api)" });
    assert.deepEqual(page.items.map(item => item.metadata.name), ["pod-000", "pod-021"]);
    assert.equal(page.more, true);
    const rest = await store.listPage(pods, undefined, { ...options, after: { namespace: "default", name: "pod-021" } });
    assert.deepEqual(rest.items.map(item => [item.metadata.namespace, item.metadata.name]),
      [["default", "pod-150"], ["second", "pod-050"]]);
    assert.equal(rest.items[0]!.status?.phase, "Running");
    assert.equal(rest.more, false);
    for (const filter of [{ labelSelector: "app==api,tier=web" }, { labelSelector: "app=api", podNodeName: "node-a" }]) {
      const selected = await store.listPage(pods, "default", { limit: 10, ...filter });
      assert.deepEqual(selected.items.map(item => item.metadata.name), ["pod-021"]);
    }
    assert.equal((await store.listPage(pods, "default", { ...options, labelSelector: "app=" })).items[0]?.metadata.name, "pod-100");
    const original: KubernetesObject[] = [];
    for await (const batch of snapshot.pages) original.push(...batch);
    assert.deepEqual(original, [first, second, third]);
    const historical = await store.listPage(pods, "default", { ...options, revision: snapshot.revision });
    assert.deepEqual(historical.items, original);
  } finally { await store.close(); }
});

test("compound selectors visit only the narrowest indexed groups in page order", () => {
  const objects = new Map<string, KubernetesObject>();
  const collection = { objects };
  for (let i = 0; i < 300; i++) {
    const item = pod(i);
    item.metadata.labels = { env: i % 100 < 45 ? "prod" : "dev", app: String(i % 100) };
    objects.set(item.metadata.name!, item);
  }
  const keys = [...objects.keys()];
  const read = (selector: string, name?: string, limit = 300) => {
    const seen: string[] = [];
    const after = name === undefined ? undefined : { namespace: "default", name };
    visitListKeys(collection, keys, "default", parseLabelSelector(selector), after, (_, key) => {
      seen.push(key);
      return seen.length < limit;
    });
    return seen;
  };
  const query = "env=prod,app in (9,3,7,3,missing,1)";
  // Learn the labels by repeating the same query, with the broad term first.
  read(query);
  read(query);
  assert.deepEqual(read(query, undefined, 5), ["pod-001", "pod-003", "pod-007", "pod-009", "pod-101"]);
  assert.deepEqual(read(query, "pod-101"), ["pod-103", "pod-107", "pod-109", "pod-201", "pod-203", "pod-207", "pod-209"]);
  assert.deepEqual(read("app=3,env=prod"), ["pod-003", "pod-103", "pod-203"]);
  assert.deepEqual(read("env=prod,app in (absent,missing)"), []);
});

test("multi-value label pages preserve encoded namespace order and old membership across writes", async () => {
  const store = new MemoryObjectStore();
  const make = (namespace: string, index: number, app: string) => {
    const item = pod(index);
    item.metadata.namespace = namespace;
    item.metadata.labels = { app, tier: index === 44 ? "skip" : "web" };
    return item;
  };
  try {
    for (const namespace of ["a", "a-b"]) {
      for (let i = 149; i >= 0; i--) {
        await store.create(pods, make(namespace, i, ["", "api", "worker"][i % 40] ?? "other"));
      }
    }
    const labelSelector = "app in (worker,,api,api),tier!=skip";
    const options = { labelSelector, limit: 500 };
    const original = await store.listPage(pods, undefined, options);
    assert.equal(original.items[0]?.metadata.namespace, "a-b");
    const snapshot = await store.openListSnapshot(pods, undefined, { labelSelector, limit: 3 });
    const first = await store.listPage(pods, undefined, { labelSelector, limit: 2 });
    assert.deepEqual(first.items, original.items.slice(0, 2));
    assert.equal(first.more, true);
    await store.delete(pods, "a-b", "pod-002");
    await store.update(pods, make("a-b", 40, "other"));
    await store.update(pods, make("a-b", 41, "worker"));
    await store.update(pods, make("a", 39, "api"));
    await store.update(pods, make("a", 44, "worker"));
    await store.delete(pods, "a", "pod-122");
    const collected: KubernetesObject[] = [];
    for await (const batch of snapshot.pages) { collected.push(...batch); }
    assert.deepEqual(collected, original.items);
    const latest = (await store.listPage(pods, undefined, options)).items;
    const current = (await store.list(pods)).items.filter(({ metadata }) =>
      ["", "api", "worker"].includes(metadata.labels!.app!) && metadata.labels!.tier !== "skip");
    assert.deepEqual(latest, current);
    const paged = [...first.items];
    while (paged.length < original.items.length) {
      const { name, namespace } = paged.at(-1)!.metadata;
      const page = await store.listPage(pods, undefined, {
        labelSelector, limit: 3, revision: first.revision, after: { name: name!, namespace: namespace! },
      });
      assert.deepEqual(page.items, original.items.slice(paged.length, paged.length + 3));
      paged.push(...page.items);
      assert.equal(page.more, paged.length < original.items.length);
    }
    assert.deepEqual(paged, original.items);
  } finally { await store.close(); }
});

test("label lists fall back to a scan after write bursts and excessive distinct values", async () => {
  const store = new MemoryObjectStore(0);
  try {
    const read = async (labelSelector: string) =>
      (await store.listPage(pods, "default", { limit: 5000, labelSelector })).items.map(item => item.metadata.name);
    const add = async (i: number) => {
      const item = pod(i);
      item.metadata.labels!.id = String(i);
      await store.create(pods, item);
    };
    for (let i = 0; i < 150; i++) await add(i);
    await read("id=missing");
    assert.deepEqual(await read("id=149"), ["pod-149"]);
    for (let i = 150; i < 4096; i++) await add(i);
    assert.deepEqual(await read("id=4095"), ["pod-4095"]);
    await add(4096);
    assert.deepEqual(await read("id=4096"), ["pod-4096"]);
    await store.delete(pods, "default", "pod-149");
    assert.deepEqual(await read("id=149"), []);
    await add(4097);
    // Evict the skipped index and retry the build with more than 4,096 distinct values.
    for (const label of ["one", "two", "three", "four"]) {
      assert.deepEqual(await read(label + "="), []);
      assert.deepEqual(await read(label + "="), []);
    }
    for (let i = 0; i < 2; i++) assert.deepEqual(await read("id=4097"), ["pod-4097"]);
  } finally { await store.close(); }
});

test("label hints preserve historical versions, cursors and node selection", async () => {
  const store = new MemoryObjectStore(100);
  try {
    const created = [];
    for (let index = 0; index < 6; index++) created.push(await store.create(pods, pod(index)));
    const revision = await store.currentRevision();
    await store.update(pods, { ...created[1]!, metadata: { ...created[1]!.metadata, labels: { app: "changed" } } },
      created[1]!.metadata.resourceVersion);
    const snapshot = await store.openListSnapshot(pods, "default", {
      revision, limit: 1, labelSelector: "app in (0,1),!missing", podNodeName: "node-a",
      after: { namespace: "default", name: "pod-000" },
    });
    const items: KubernetesObject[] = [];
    for await (const page of snapshot.pages) items.push(...page);
    assert.deepEqual(items.map((item) => item.metadata.name), ["pod-001", "pod-003"]);
    assert.equal(items[0]?.metadata.labels?.app, "1");
    items[0]!.metadata.labels!.app = "changed again";
    assert.equal((await store.get(pods, "default", "pod-001"))?.metadata.labels?.app, "changed");
    await assert.rejects(store.openListSnapshot(pods, "default", { limit: 1, labelSelector: "app in (" }));
  } finally { await store.close(); }
});

test("API label hints preserve list representations and combined selectors", { timeout: 30_000 }, async () => {
  const store = new MemoryObjectStore();
  for (let index = 0; index < 300; index++) {
    const object = pod(index);
    object.metadata.labels!.cohort = index < 64 ? "first" : "other";
    await store.create(pods, object);
  }
  const open = store.openListSnapshot.bind(store);
  const hints: Array<string | undefined> = [];
  let useHints = true;
  store.openListSnapshot = async (resource, namespace, options) => {
    const { labelSelector, ...rest } = options;
    hints.push(labelSelector);
    return open(resource, namespace, useHints ? options : rest);
  };
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, bearerToken: "test", shutdownGracePeriodMs: 0 });
  try {
    await server.listen();
    const url = `http://127.0.0.1:${server.address!.port}/api/v1/namespaces/default/pods`;
    const labelSelector = "app in (0,1),!missing";
    const resourceVersion = await store.currentRevision();
    const query = new URLSearchParams({ labelSelector, resourceVersion, resourceVersionMatch: "Exact" });
    const combined = new URLSearchParams({ labelSelector, fieldSelector: "spec.nodeName=node-a", resourceVersion,
      resourceVersionMatch: "Exact" });
    const accepts = ["application/json", "application/json;as=PartialObjectMetadataList;g=meta.k8s.io;v=v1",
      "application/vnd.kubernetes.protobuf", "application/vnd.kubernetes.protobuf;as=PartialObjectMetadataList;g=meta.k8s.io;v=v1"];
    for (const accept of accepts) {
      for (const params of [query, combined]) {
        const read = async (): Promise<Buffer> => {
          const response = await fetch(url + "?" + params, { headers: { authorization: "Bearer test", accept } });
          assert.equal(response.status, 200);
          return Buffer.from(await response.arrayBuffer());
        };
        useHints = true;
        const selected = await read();
        useHints = false;
        assert.deepEqual(selected, await read());
      }
    }
    assert.deepEqual(hints, Array.from({ length: 16 }, () => labelSelector));
    useHints = true;
    const response = await fetch(url + "?labelSelector=cohort%3Dfirst", {
      headers: { authorization: "Bearer test", accept: "application/json" },
    });
    const selected = await response.json() as { items: KubernetesObject[] };
    assert.equal(selected.items.length, 64);
    assert.ok(selected.items.every((item) => item.metadata.labels?.cohort === "first"));
  } finally { await server.close(); await store.close(); }
});

test("name hints use the requested Pod version and respect node, namespace and cursor", async () => {
  const store = new MemoryObjectStore();
  try {
    const original = await store.create(pods, pod(1));
    const other = pod(1);
    other.metadata.namespace = "other";
    await store.create(pods, other);
    const revision = await store.currentRevision();
    await store.delete(pods, "default", "pod-001");
    const replacement = pod(1);
    replacement.spec!.nodeName = "node-b";
    await store.create(pods, replacement);
    await store.create(pods, pod(2));

    const options = { exactName: "pod-001", limit: 1, podNodeName: "node-a" };
    assert.deepEqual((await store.listPage(pods, "default", options)).items, []);
    const first = await store.listPage(pods, undefined, { ...options, revision });
    assert.deepEqual(first.items, [original]);
    assert.equal(first.more, true);
    const after = { namespace: "default", name: "pod-001" };
    const next = await store.listPage(pods, undefined, { ...options, revision, after });
    assert.deepEqual(next.items.map((item) => item.metadata.namespace), ["other"]);
    assert.equal(next.more, false);
    assert.deepEqual((await store.listPage(pods, "default", { ...options, revision, after })).items, []);
    assert.deepEqual((await store.listPage(pods, "default", { revision, exactName: "pod-002", limit: 1 })).items, []);

    const snapshot = await store.openListSnapshot(pods, "default", { ...options, revision });
    const items: KubernetesObject[] = [];
    for await (const page of snapshot.pages) items.push(...page);
    assert.deepEqual(items, [original]);
    items[0]!.metadata.labels!.app = "mutated";
    assert.deepEqual((await store.listPage(pods, "default", { ...options, revision })).items, [original]);
  } finally { await store.close(); }
});

test("API lists recheck name and label hints even when storage ignores them", async () => {
  const store = new MemoryObjectStore();
  for (let index = 0; index < 150; index++) await store.create(pods, pod(index));
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, bearerToken: "test", shutdownGracePeriodMs: 0 });
  try {
    await server.listen();
    const url = `http://127.0.0.1:${server.address!.port}/api/v1/namespaces/default/pods`;
    const page = store.listPage.bind(store);
    const open = store.openListSnapshot.bind(store);
    let useHints = true;
    const copied: number[] = [];
    store.listPage = async (resource, namespace, options) => {
      const { exactName, labelSelector, ...rest } = options;
      const result = await page(resource, namespace, useHints ? options : rest);
      if (exactName !== undefined || labelSelector !== undefined) copied.push(result.items.length);
      return result;
    };
    store.openListSnapshot = (resource, namespace, options) => {
      const { exactName: _name, labelSelector: _labels, ...rest } = options;
      return open(resource, namespace, useHints ? options : rest);
    };
    const read = async (query: Record<string, string>) => {
      const response = await fetch(url + "?" + new URLSearchParams(query), { headers: { authorization: "Bearer test" } });
      assert.equal(response.status, 200);
      return await response.json() as { items: KubernetesObject[] };
    };
    const named = { fieldSelector: "metadata.name==pod-149", limit: "1" };
    assert.deepEqual((await read(named)).items.map((item) => item.metadata.name), ["pod-149"]);
    assert.equal((await read({ labelSelector: "app=2", limit: "60" })).items.length, 50);
    assert.deepEqual(copied, [1, 50]);
    const queries: Record<string, string>[] = [named, { fieldSelector: "metadata.name=pod-001,metadata.name=pod-002" },
      { fieldSelector: "metadata.name=pod-149", labelSelector: "app=0" }, { fieldSelector: "metadata.name!=pod-001" }];
    for (const query of queries) {
      useHints = true;
      const result = await read(query);
      useHints = false;
      assert.deepEqual(result, await read(query));
    }
  } finally { await server.close(); await store.close(); }
});
