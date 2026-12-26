import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../src/api/resources.js";
import type { KubernetesObject } from "../src/api/types.js";
import { KubeApiServer } from "../src/server/kube-api-server.js";
import { MemoryObjectStore } from "../src/storage/memory-object-store.js";

const registry = new ResourceRegistry();
const pods = registry.getByPlural("pods")!;

function pod(index: number): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: {
    name: `pod-${String(index).padStart(3, "0")}`, namespace: "default", labels: { app: String(index % 3) },
  }, spec: { nodeName: index % 2 ? "node-a" : "node-b", containers: [{ name: "main", image: "example" }] } };
}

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
