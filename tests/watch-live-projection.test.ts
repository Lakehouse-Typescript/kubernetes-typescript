import assert from "node:assert/strict";
import test from "node:test";
import { isDeepStrictEqual } from "node:util";
import { ResourceRegistry } from "../src/api/resources.js";
import type { KubernetesObject } from "../src/api/types.js";
import { projectEndpointPodChange } from "../src/cluster/endpoint-pod.js";
import { EtcdV3ObjectStore } from "../src/storage/etcd-v3-object-store.js";
import { MemoryObjectStore } from "../src/storage/memory-object-store.js";
import { podNodeNameFor, projectWatchChange, WatchProjectionError, type ObjectStore, type StoreChange, type StoreWatchEvent } from "../src/storage/object-store.js";
import { ReadCachingObjectStore } from "../src/storage/read-caching-object-store.js";
import { FakeEtcdGateway } from "./helpers/fake-etcd-gateway.js";

const pods = new ResourceRegistry().getByPlural("pods")!;
const pod = (name: string, nodeName = "node-a"): KubernetesObject => ({
  apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "default", uid: name, labels: { app: "web" } },
  spec: { nodeName, containers: [{ name: "web", env: [{ name: "VALUE", value: "full" }] }] },
  status: { phase: "Running" },
});
const project = (object: KubernetesObject): KubernetesObject => ({
  apiVersion: object.apiVersion, kind: object.kind,
  metadata: { name: object.metadata.name, namespace: object.metadata.namespace, labels: object.metadata.labels },
  spec: { nodeName: object.spec?.nodeName },
});
const projectChange = (projection: (object: KubernetesObject) => KubernetesObject, changesOnly = true) =>
  (change: StoreChange, node?: string): Pick<StoreChange, "object" | "previous"> | undefined => {
    const object = projection(change.object), previous = change.previous === undefined ? undefined : projection(change.previous);
    const moved = node !== undefined && change.previous !== undefined &&
      (podNodeNameFor(change.object) === node) !== (podNodeNameFor(change.previous) === node);
    if (changesOnly && change.type === "MODIFIED" && !moved && previous !== undefined && isDeepStrictEqual(object, previous)) return undefined;
    return { object, ...(previous === undefined ? {} : { previous }) };
  };

test("live projections copy mutable results on each event", () => {
  const result = pod("projected");
  const change: StoreChange = { type: "MODIFIED", revision: "1", object: pod("source") };
  const projectResult = () => ({ object: result });
  projectWatchChange(change, projectResult, false);
  const shared = { value: "original" };
  result.spec = { first: shared, second: shared, time: new Date(0) };
  const copy = projectWatchChange(change, projectResult, false)!.object;
  assert.equal(copy.spec?.first, copy.spec?.second);
  assert.deepEqual(copy.spec?.time, new Date(0));
  assert.notEqual(copy.spec?.first, shared);
});

async function nextEvent(events: AsyncIterable<StoreWatchEvent>): Promise<StoreWatchEvent> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    const result = await Promise.race([
      events[Symbol.asyncIterator]().next(),
      new Promise<never>((_resolve, reject) => { timer = setTimeout(() => reject(new Error("watch timed out")), 5_000); }),
    ]);
    if (result.done) throw new Error("watch closed");
    return result.value;
  } finally { if (timer !== undefined) clearTimeout(timer); }
}

async function checkProjection(store: ObjectStore, nodeScoped: boolean): Promise<void> {
  const initial = await store.create(pods, pod("first"));
  await store.list(pods);
  const watch = await store.watch({ resource: pods, includeInitialState: true,
    ...(nodeScoped ? { podNodeName: "node-a" } : {}), projectInitialObject: project,
    projectLiveChange: projectChange(project) });
  try {
    assert.equal(watch.initial[0]?.object.spec?.containers, undefined);
    watch.initial[0]!.object.metadata.labels!.app = "changed";
    const status = await store.update(pods, { ...initial, status: { phase: "Running", message: "ignored" } }, initial.metadata.resourceVersion);
    const moved = await store.update(pods, { ...status, spec: { ...status.spec, nodeName: "node-b" } }, status.metadata.resourceVersion);
    const event = await nextEvent(watch.events);
    assert.equal(event.type, "MODIFIED");
    if (event.type === "BOOKMARK") throw new Error("unexpected bookmark");
    assert.equal(event.object.spec?.nodeName, "node-b");
    assert.equal(event.previous?.spec?.nodeName, "node-a");
    assert.equal(event.object.status, undefined);
    assert.equal(event.object.spec?.containers, undefined);
    event.object.metadata.labels!.app = "changed";
    assert.equal((await store.get(pods, "default", "first"))?.metadata.labels?.app, "web");
    assert.equal(moved.spec?.nodeName, "node-b");
    const created = await store.create(pods, pod("second"));
    assert.equal((await nextEvent(watch.events)).type, "ADDED");
    await store.delete(pods, "default", "second", created.metadata.resourceVersion);
    assert.equal((await nextEvent(watch.events)).type, "DELETED");
  } finally { watch.close(); }
}

test("live projections filter and isolate events in memory and cached stores", { timeout: 20_000 }, async () => {
  for (const cached of [false, true]) for (const nodeScoped of [false, true]) {
    const backing = new MemoryObjectStore();
    const store = cached ? new ReadCachingObjectStore(backing) : backing;
    try { await checkProjection(store, nodeScoped); }
    finally { await store.close?.(); await backing.close(); }
  }
});

test("live projections filter and isolate etcd events with shared node watches", { timeout: 20_000 }, async () => {
  for (const nodeScoped of [false, true]) {
    const gateway = new FakeEtcdGateway();
    const store = new EtcdV3ObjectStore({ endpoints: [await gateway.listen()], compactionIntervalMs: 0 });
    try { await checkProjection(store, nodeScoped); }
    finally { await store.close(); await gateway.close(); }
  }
});

test("owned etcd projections reuse only the previous small decoded revision", { timeout: 20_000 }, async () => {
  for (const [owned, payload, transformed, expectedDecodes] of [
    [true, 0, false, 4], [false, 0, false, 7], [true, 50_000, false, 7], [true, 0, true, 7],
  ] as const) {
    const gateway = new FakeEtcdGateway();
    const options = { endpoints: [await gateway.listen()], compactionIntervalMs: 0 };
    const reader = new EtcdV3ObjectStore({ ...options, ...(transformed ? { transformer: {
      encode: (value: Buffer) => value, decode: (value: Buffer) => value, requiresMigration: () => false,
    } } : {}) }), writer = new EtcdV3ObjectStore(options);
    const decoder = reader as unknown as { decodeObject(value: unknown): Promise<KubernetesObject> };
    const decode = decoder.decodeObject.bind(decoder);
    let decodes = 0;
    decoder.decodeObject = async (value) => { decodes++; return decode(value); };
    let watch: Awaited<ReturnType<typeof reader.watch>> | undefined;
    try {
      let current = await writer.create(pods, { ...pod("first"), spec: { ...pod("first").spec, payload: "x".repeat(payload) },
        status: { phase: "Running", podIP: "10.0.0.1" } });
      watch = await reader.watch({ resource: pods, includeInitialState: false, projectLiveChange: projectEndpointPodChange,
        projectedObjectsOwned: owned });
      await gateway.waitForWatchCount(1);
      for (let index = 2; index <= 4; index++) {
        current = await writer.update(pods, { ...current, status: { ...current.status, podIP: `10.0.0.${index}` } }, current.metadata.resourceVersion);
        const event = await nextEvent(watch.events);
        if (event.type !== "MODIFIED") throw new Error("expected a Pod update");
        assert.equal(event.object.status?.podIP, `10.0.0.${index}`);
        assert.equal(event.previous, undefined);
        event.object.metadata.labels!.app = "local";
      }
      await writer.delete(pods, "default", "first", current.metadata.resourceVersion);
      const deleted = await nextEvent(watch.events);
      if (deleted.type !== "DELETED") throw new Error("expected a Pod deletion");
      assert.equal(deleted.object.metadata.labels?.app, "web");
      assert.equal(deleted.previous?.metadata.labels?.app, "web");
      assert.equal(decodes, expectedDecodes);
    } finally { watch?.close(); await Promise.all([reader.close(), writer.close()]); await gateway.close(); }
  }
});

test("projection failures close only their watch and leave writes and other watchers intact", { timeout: 20_000 }, async () => {
  const store = new MemoryObjectStore();
  const bad = await store.watch({ resource: pods, includeInitialState: false, projectLiveChange: () => { throw new Error("projection"); } });
  const good = await store.watch({ resource: pods, includeInitialState: false });
  try {
    await store.create(pods, pod("first"));
    await assert.rejects(nextEvent(bad.events), WatchProjectionError);
    assert.equal((await nextEvent(good.events)).type, "ADDED");
    await assert.rejects(store.watch({ resource: pods, includeInitialState: false, projectedObjectsOwned: true }));
    await assert.rejects(store.watch({ resource: pods, includeInitialState: false, projectLiveChange: projectChange(project), metadataFields: ["name"] }));
  } finally { bad.close(); good.close(); await store.close(); }
});

test("projected watch replay retains relevant changes", { timeout: 20_000 }, async () => {
  const store = new MemoryObjectStore();
  try {
    const created = await store.create(pods, pod("first"));
    const updated = await store.update(pods, { ...created, status: { phase: "Running", message: "ignored" } });
    await store.update(pods, { ...updated, spec: { ...updated.spec, nodeName: "node-b" } });
    const watch = await store.watch({ resource: pods, includeInitialState: false, resourceVersion: created.metadata.resourceVersion,
      projectLiveChange: projectChange(project) });
    try {
      const event = await nextEvent(watch.events);
      assert.equal(event.type === "MODIFIED" ? event.object.spec?.nodeName : undefined, "node-b");
    } finally { watch.close(); }
  } finally { await store.close(); }
});

async function checkNodeMove(store: ObjectStore): Promise<void> {
  const created = await store.create(pods, pod("moving"));
  const nameOnly = (object: KubernetesObject): KubernetesObject => ({
    apiVersion: object.apiVersion, kind: object.kind, metadata: { name: object.metadata.name },
  });
  const watch = await store.watch({ resource: pods, podNodeName: "node-a", includeInitialState: false,
    projectLiveChange: projectChange(nameOnly) });
  try {
    await store.update(pods, { ...created, spec: { ...created.spec, nodeName: "node-b" } }, created.metadata.resourceVersion);
    const event = await nextEvent(watch.events);
    assert.equal(event.type, "MODIFIED");
    if (event.type !== "MODIFIED") throw new Error("expected a move");
    assert.deepEqual(event.object, event.previous);
  } finally { watch.close(); }
}

test("projected node watches retain membership changes", { timeout: 20_000 }, async () => {
  const memory = new MemoryObjectStore();
  try { await checkNodeMove(memory); } finally { await memory.close(); }
  const gateway = new FakeEtcdGateway();
  const etcd = new EtcdV3ObjectStore({ endpoints: [await gateway.listen()], compactionIntervalMs: 0 });
  try { await checkNodeMove(etcd); } finally { await etcd.close(); await gateway.close(); }
});

test("projection failures leave other etcd and shared node watches intact", { timeout: 20_000 }, async () => {
  for (const nodeScoped of [false, true]) {
    const gateway = new FakeEtcdGateway();
    const store = new EtcdV3ObjectStore({ endpoints: [await gateway.listen()], compactionIntervalMs: 0 });
    const scope = nodeScoped ? { podNodeName: "node-a" } : {};
    const bad = await store.watch({ resource: pods, ...scope, includeInitialState: false,
      projectLiveChange: () => { throw new Error("projection"); } });
    const good = await store.watch({ resource: pods, ...scope, includeInitialState: false, projectLiveChange: projectChange(project, false) });
    try {
      await gateway.waitForWatchCount(1);
      await store.create(pods, pod("first"));
      await assert.rejects(nextEvent(bad.events), WatchProjectionError);
      const event = await nextEvent(good.events);
      assert.equal(event.type, "ADDED");
      if (event.type !== "ADDED") throw new Error("expected an addition");
      assert.equal(event.object.spec?.containers, undefined);
    } finally { bad.close(); good.close(); await store.close(); await gateway.close(); }
  }
});
