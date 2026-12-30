import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

const registry = new ResourceRegistry();
const pods = registry.getByPlural("pods")!;

function pod(name: string, node: string): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: {
    name, namespace: "default", labels: { app: name }, annotations: { note: "original" },
  }, spec: { nodeName: node, containers: [{ name: "main", image: "example" }] } };
}

test("metadata snapshots retain versions and return independent metadata", async () => {
  const store = new MemoryObjectStore(0);
  try {
    await store.create(pods, pod("a", "node-a"));
    const second = await store.create(pods, pod("b", "node-a"));
    await store.create(pods, pod("c", "node-b"));
    const snapshot = await store.openListSnapshot(pods, "default", { limit: 1, podNodeName: "node-a", metadataOnly: true });
    await store.update(pods, { ...second, metadata: { ...second.metadata, labels: { app: "updated" } } }, second.metadata.resourceVersion);
    const items = [];
    for await (const page of snapshot.pages) items.push(...page);
    assert.deepEqual(items.map((item) => item.metadata.name), ["a", "b"]);
    assert.deepEqual(items.map((item) => item.metadata.labels?.app), ["a", "b"]);
    assert.deepEqual(Object.keys(items[0]!).sort(), ["apiVersion", "kind", "metadata"]);
    items[0]!.metadata.labels!.app = "changed";
    items[0]!.metadata.annotations!.note = "changed";
    const stored = await store.get(pods, "default", "a");
    assert.equal(stored?.metadata.labels?.app, "a");
    assert.equal(stored?.metadata.annotations?.note, "original");
    assert.equal(stored?.spec?.nodeName, "node-a");
  } finally { await store.close(); }
});

test("metadata snapshots preserve Status responses", async () => {
  const store = new MemoryObjectStore();
  const statuses = { ...registry.getByPlural("configmaps")!, kind: "Status", plural: "statuses" };
  try {
    await store.create(statuses, { apiVersion: "v1", kind: "Status", metadata: { name: "example", namespace: "default" }, message: "example" });
    const snapshot = await store.openListSnapshot(statuses, "default", { limit: 1, metadataOnly: true });
    for await (const page of snapshot.pages) assert.equal(page[0]?.message, "example");
  } finally { await store.close(); }
});

test("metadata lists retain full objects for selector evaluation", async () => {
  const store = new MemoryObjectStore();
  await store.create(pods, pod("a", "node-a"));
  await store.create(pods, pod("b", "node-b"));
  const open = store.openListSnapshot.bind(store);
  const hints: boolean[] = [];
  store.openListSnapshot = async (...args) => {
    hints.push(args[2].metadataOnly === true);
    return open(...args);
  };
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, bearerToken: "test", shutdownGracePeriodMs: 0 });
  try {
    await server.listen();
    const url = `http://127.0.0.1:${server.address!.port}/api/v1/namespaces/default/pods`;
    const headers = { authorization: "Bearer test", accept: "application/json;as=PartialObjectMetadataList;g=meta.k8s.io;v=v1" };
    const all = await (await fetch(url, { headers })).json() as { items: KubernetesObject[] };
    assert.deepEqual(all.items.map((item) => item.metadata.name), ["a", "b"]);
    const selected = await (await fetch(url + "?fieldSelector=spec.nodeName%3Dnode-b", { headers })).json() as { items: KubernetesObject[] };
    assert.deepEqual(selected.items.map((item) => item.metadata.name), ["b"]);
    assert.equal(selected.items[0]?.spec, undefined);
    const labels = await (await fetch(url + "?labelSelector=app%3Db", { headers })).json() as { items: KubernetesObject[] };
    assert.deepEqual(labels.items.map((item) => item.metadata.name), ["b"]);
    const names = await (await fetch(url + "?fieldSelector=metadata.name%3Da", { headers })).json() as { items: KubernetesObject[] };
    assert.deepEqual(names.items.map((item) => item.metadata.name), ["a"]);
    const head = await fetch(url, { method: "HEAD", headers: { authorization: "Bearer test", accept: "application/json" } });
    assert.equal(head.status, 200);
    assert.equal((await head.arrayBuffer()).byteLength, 0);
    const protobufHead = await fetch(url, { method: "HEAD", headers: {
      authorization: "Bearer test", accept: "application/vnd.kubernetes.protobuf",
    } });
    assert.equal(protobufHead.status, 200);
    assert.deepEqual(hints, [true, false, true, true, true, false]);
  } finally { await server.close(); await store.close(); }
});
