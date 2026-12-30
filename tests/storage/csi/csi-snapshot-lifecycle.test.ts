import assert from "node:assert/strict";
import test from "node:test";
import { status as grpcStatus } from "@grpc/grpc-js";
import { ResourceRegistry, type ResourceDefinition } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { CsiControllerManager } from "../../../src/cluster/csi-controller-manager.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

type Message = Record<string, unknown>;
function unary(handler: (request: Message) => Message) {
  return (request: Message, _metadata: unknown, _options: unknown, callback: (error: Error | null, response: Message) => void) => {
    queueMicrotask(() => { try { callback(null, handler(request)); } catch (error) { callback(error as Error, {}); } });
    return { cancel() {} };
  };
}

function fixture() {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore(), errors: unknown[] = [];
  for (const [plural, kind] of [["volumesnapshotcontents", "VolumeSnapshotContent"], ["volumesnapshotclasses", "VolumeSnapshotClass"]]) {
    registry.registerCustomResourceDefinition({ apiVersion: "apiextensions.k8s.io/v1", kind: "CustomResourceDefinition",
      metadata: { name: plural + ".snapshot.storage.k8s.io" }, spec: { group: "snapshot.storage.k8s.io", scope: "Cluster",
        names: { plural, kind }, versions: [{ name: "v1", served: true, storage: true, schema: { openAPIV3Schema: {
          type: "object", "x-kubernetes-preserve-unknown-fields": true,
        } }, subresources: { status: {} } }] } });
  }
  const contents = registry.getByPlural("volumesnapshotcontents", "snapshot.storage.k8s.io", "v1")!;
  const classes = registry.getByPlural("volumesnapshotclasses", "snapshot.storage.k8s.io", "v1")!;
  const secrets = registry.getByPlural("secrets")!;
  const manager = new CsiControllerManager(store, registry, { onError: (error) => errors.push(error) });
  const internal = manager as unknown as {
    reconcileCsiSnapshotContent(resource: ResourceDefinition, content: KubernetesObject, client: object, signal: AbortSignal): Promise<boolean>;
    deleteCsiSnapshotContent(resource: ResourceDefinition, content: KubernetesObject, client: object, signal: AbortSignal): Promise<void>;
    reconcileCsiSnapshotContents(resource: ResourceDefinition, contents: KubernetesObject[], signal: AbortSignal): Promise<void>;
    csiTimestampNanoseconds(value: unknown): number | undefined;
    clients: Map<string, object>;
    retryAfter: Map<string, number>;
  };
  const signal = new AbortController().signal;
  const content = (name: string, source: Message, extra: Message = {}) => store.create(contents, {
    apiVersion: "snapshot.storage.k8s.io/v1", kind: "VolumeSnapshotContent", metadata: { name,
      finalizers: ["snapshot.storage.kubernetes.io/volumesnapshotcontent-bound-protection"] }, spec: {
      driver: "example.csi.test", deletionPolicy: "Delete", source, volumeSnapshotRef: { name: "snapshot", namespace: "ns" }, ...extra,
    },
  });
  return { store, contents, classes, secrets, internal, signal, content, errors };
}

test("CSI snapshots create, poll and delete with class and secret references", async () => {
  const f = fixture(), calls: Array<[string, Message]> = [];
  const client = {
    controllerGetCapabilities: unary(() => ({ capabilities: ["CREATE_DELETE_SNAPSHOT", "GET_SNAPSHOT"].map((type) => ({ rpc: { type } })) })),
    createSnapshot: unary((request) => { calls.push(["create", request]); return { snapshot: {
      snapshot_id: "snap-1", ready_to_use: false, creation_time: { seconds: "1700000000", nanos: 20 }, size_bytes: "1024",
    } }; }),
    getSnapshot: unary((request) => { calls.push(["get", request]); return { snapshot: {
      snapshot_id: "snap-1", ready_to_use: true, creation_time: { seconds: "1700000000", nanos: 20 }, size_bytes: "2048",
    } }; }),
    deleteSnapshot: unary((request) => {
      calls.push(["delete", request]);
      throw Object.assign(new Error("already gone"), { code: grpcStatus.NOT_FOUND });
    }),
  };
  try {
    await f.store.create(f.secrets, { apiVersion: "v1", kind: "Secret", metadata: { name: "snapshot-secret", namespace: "ns" },
      data: { key: Buffer.from("sample").toString("base64") } });
    await f.store.create(f.classes, { apiVersion: "snapshot.storage.k8s.io/v1", kind: "VolumeSnapshotClass", metadata: { name: "fast" },
      driver: "example.csi.test", parameters: { tier: "fast",
        "csi.storage.k8s.io/snapshotter-secret-name": "${volumesnapshot.name}-secret",
        "csi.storage.k8s.io/snapshotter-secret-namespace": "${volumesnapshot.namespace}",
        "csi.storage.k8s.io/snapshotter-list-secret-name": "${volumesnapshot.name}-secret",
        "csi.storage.k8s.io/snapshotter-list-secret-namespace": "${volumesnapshot.namespace}" } });
    let content = await f.content("content", { volumeHandle: "volume-1" }, { volumeSnapshotClassName: "fast" });
    assert.equal(await f.internal.reconcileCsiSnapshotContent(f.contents, content, client, f.signal), false);
    content = (await f.store.get(f.contents, undefined, "content"))!;
    assert.equal(content.status?.snapshotHandle, "snap-1");
    assert.equal(content.status?.restoreSize, 1024);
    assert.deepEqual(calls[0], ["create", { source_volume_id: "volume-1", name: "content", parameters: { tier: "fast" }, secrets: { key: "sample" } }]);
    assert.equal(await f.internal.reconcileCsiSnapshotContent(f.contents, content, client, f.signal), true);
    content = (await f.store.get(f.contents, undefined, "content"))!;
    assert.equal(content.status?.readyToUse, true);
    assert.equal(content.status?.restoreSize, 2048);
    assert.deepEqual(calls[1], ["get", { snapshot_id: "snap-1", secrets: { key: "sample" } }]);
    await f.internal.deleteCsiSnapshotContent(f.contents, content, client, f.signal);
    assert.deepEqual(calls[2], ["delete", { snapshot_id: "snap-1", secrets: {} }]);
    assert.equal((await f.store.get(f.contents, undefined, "content"))?.metadata.finalizers, undefined);
  } finally { await f.store.close(); }
});

test("CSI pre-provisioned snapshots use list or accept the handle when discovery is unavailable", async () => {
  const f = fixture();
  let listed = 0;
  const listClient = {
    controllerGetCapabilities: unary(() => ({ capabilities: [{ rpc: { type: "LIST_SNAPSHOTS" } }] })),
    listSnapshots: unary((request) => { listed++; assert.equal(request.snapshot_id, "snap-list");
      return { entries: [{ snapshot: { snapshot_id: "other" } }, { snapshot: {
        snapshot_id: "snap-list", ready_to_use: true, size_bytes: "0",
      } }] }; }),
  };
  const noDiscovery = { controllerGetCapabilities: unary(() => ({ capabilities: [] })) };
  try {
    const listedContent = await f.content("listed", { snapshotHandle: "snap-list" });
    assert.equal(await f.internal.reconcileCsiSnapshotContent(f.contents, listedContent, listClient, f.signal), true);
    assert.equal(listed, 1);
    assert.equal((await f.store.get(f.contents, undefined, "listed"))?.status?.readyToUse, true);
    const imported = await f.content("imported", { snapshotHandle: "snap-imported" });
    assert.equal(await f.internal.reconcileCsiSnapshotContent(f.contents, imported, noDiscovery, f.signal), true);
    assert.equal((await f.store.get(f.contents, undefined, "imported"))?.status?.snapshotHandle, "snap-imported");
  } finally { await f.store.close(); }
});

test("CSI snapshot list discovery defers reconciliation until the snapshot appears", async () => {
  const f = fixture();
  let visible = false;
  let listCalls = 0;
  const client = {
    controllerGetCapabilities: unary(() => ({ capabilities: [{ rpc: { type: "LIST_SNAPSHOTS" } }] })),
    listSnapshots: unary(() => {
      listCalls++;
      return { entries: visible ? [{ snapshot: { snapshot_id: "snap-waiting", ready_to_use: true } }] : [] };
    }),
  };
  f.internal.clients.set("example.csi.test", client);
  try {
    const content = await f.content("waiting", { snapshotHandle: "snap-waiting" });
    await f.internal.reconcileCsiSnapshotContents(f.contents, [content], f.signal);
    assert.equal(listCalls, 1);
    assert.equal((await f.store.get(f.contents, undefined, "waiting"))?.status?.readyToUse, undefined);

    visible = true;
    f.internal.retryAfter.clear();
    await f.internal.reconcileCsiSnapshotContents(f.contents, [content], f.signal);
    assert.equal(listCalls, 2);
    assert.equal((await f.store.get(f.contents, undefined, "waiting"))?.status?.readyToUse, true);
  } finally { await f.store.close(); }
});

test("CSI snapshot deletion checks driver support and preserves other content finalizers", async () => {
  const f = fixture();
  const client = {
    controllerGetCapabilities: unary(() => ({ capabilities: [{ rpc: { type: "CREATE_DELETE_SNAPSHOT" } }] })),
    deleteSnapshot: unary(() => ({})),
  };
  try {
    const unsupported = await f.content("unsupported-delete", { snapshotHandle: "snap-unsupported" });
    await assert.rejects(f.internal.deleteCsiSnapshotContent(f.contents, unsupported, {
      controllerGetCapabilities: unary(() => ({ capabilities: [] })),
    }, f.signal), /does not advertise CREATE_DELETE_SNAPSHOT/);

    let retained = await f.content("retained", { snapshotHandle: "snap-retained" });
    const protectedFinalizer = retained.metadata.finalizers?.[0];
    assert.ok(protectedFinalizer);
    retained = await f.store.update(f.contents, { ...retained, metadata: { ...retained.metadata,
      deletionTimestamp: "2026-12-20T00:00:00Z", finalizers: [protectedFinalizer, "example.com/keep"],
    } }, retained.metadata.resourceVersion);
    await f.internal.deleteCsiSnapshotContent(f.contents, retained, client, f.signal);
    assert.deepEqual((await f.store.get(f.contents, undefined, "retained"))?.metadata.finalizers, ["example.com/keep"]);

    let noFinalizer = await f.content("no-finalizer", { snapshotHandle: "snap-unused" }, { deletionPolicy: "Retain" });
    noFinalizer = await f.store.update(f.contents, { ...noFinalizer, metadata: {
      ...noFinalizer.metadata, deletionTimestamp: "2026-12-20T00:00:00Z", finalizers: [],
    } }, noFinalizer.metadata.resourceVersion);
    await f.internal.deleteCsiSnapshotContent(f.contents, noFinalizer, client, f.signal);
    assert.equal(await f.store.get(f.contents, undefined, "no-finalizer"), undefined);
  } finally { await f.store.close(); }
});

test("CSI snapshot reconciliation records invalid sources and driver responses", async () => {
  const f = fixture();
  const client = {
    controllerGetCapabilities: unary(() => ({ capabilities: [{ rpc: { type: "GET_SNAPSHOT" } }] })),
    getSnapshot: unary(() => ({ snapshot: { snapshot_id: "different", ready_to_use: true } })),
  };
  f.internal.clients.set("example.csi.test", client);
  try {
    const invalid = await f.content("invalid", { volumeHandle: "volume", snapshotHandle: "snapshot" });
    const mismatch = await f.content("mismatch", { snapshotHandle: "expected" });
    await f.internal.reconcileCsiSnapshotContents(f.contents, [invalid, mismatch], f.signal);
    assert.equal(f.errors.length, 2);
    for (const [name, message] of [["invalid", /exactly one/], ["mismatch", /different snapshot handle/]] as const) {
      const status = (await f.store.get(f.contents, undefined, name))?.status;
      assert.equal(status?.readyToUse, false);
      assert.match(String((status?.error as Message)?.message), message);
    }
  } finally { await f.store.close(); }
});

test("CSI snapshot creation validates driver capabilities, classes, responses, and size cleanup", async () => {
  const f = fixture();
  try {
    await f.store.create(f.classes, { apiVersion: "snapshot.storage.k8s.io/v1", kind: "VolumeSnapshotClass",
      metadata: { name: "fast" }, driver: "example.csi.test" });
    await f.store.create(f.classes, { apiVersion: "snapshot.storage.k8s.io/v1", kind: "VolumeSnapshotClass",
      metadata: { name: "other" }, driver: "different.csi.test" });

    const wrongDriver = await f.content("wrong-driver", { volumeHandle: "volume-1" }, { volumeSnapshotClassName: "other" });
    await assert.rejects(f.internal.reconcileCsiSnapshotContent(f.contents, wrongDriver, {
      controllerGetCapabilities: unary(() => ({ capabilities: [{ rpc: { type: "CREATE_DELETE_SNAPSHOT" } }] })),
      createSnapshot: unary(() => ({ snapshot: { snapshot_id: "snap" } })),
    }, f.signal), /uses a different CSI driver/);

    const unsupported = await f.content("unsupported", { volumeHandle: "volume-2" }, { volumeSnapshotClassName: "fast" });
    await assert.rejects(f.internal.reconcileCsiSnapshotContent(f.contents, unsupported, {
      controllerGetCapabilities: unary(() => ({ capabilities: [] })),
    }, f.signal), /does not advertise CREATE_DELETE_SNAPSHOT/);

    const empty = await f.content("empty", { volumeHandle: "volume-3" }, { volumeSnapshotClassName: "fast" });
    await assert.rejects(f.internal.reconcileCsiSnapshotContent(f.contents, empty, {
      controllerGetCapabilities: unary(() => ({ capabilities: [{ rpc: { type: "CREATE_DELETE_SNAPSHOT" } }] })),
      createSnapshot: unary(() => ({ snapshot: { ready_to_use: true } })),
    }, f.signal), /returned an empty snapshot/);

    let zeroSized = await f.content("zero-sized", { volumeHandle: "volume-4" }, { volumeSnapshotClassName: "fast" });
    zeroSized = await f.store.update(f.contents, { ...zeroSized, status: { restoreSize: 2048 } }, zeroSized.metadata.resourceVersion);
    await f.internal.reconcileCsiSnapshotContent(f.contents, zeroSized, {
      controllerGetCapabilities: unary(() => ({ capabilities: [{ rpc: { type: "CREATE_DELETE_SNAPSHOT" } }] })),
      createSnapshot: unary(() => ({ snapshot: { snapshot_id: "snap-4", ready_to_use: true, size_bytes: "0" } })),
    }, f.signal);
    assert.equal((await f.store.get(f.contents, undefined, "zero-sized"))?.status?.restoreSize, undefined);
  } finally { await f.store.close(); }
});

test("CSI snapshot timestamps tolerate absent, invalid and zero values", async () => {
  const f = fixture();
  try {
    assert.equal(f.internal.csiTimestampNanoseconds(undefined), undefined);
    assert.equal(f.internal.csiTimestampNanoseconds({ seconds: "not-a-number", nanos: 0 }), undefined);
    assert.equal(f.internal.csiTimestampNanoseconds({ seconds: "0", nanos: 0 }), undefined);
    assert.equal(f.internal.csiTimestampNanoseconds({ seconds: 1, nanos: Number.NaN }), 1_000_000_000);
  } finally { await f.store.close(); }
});

test("CSI snapshot reconciliation skips list entries removed by a concurrent deletion", async () => {
  const f = fixture();
  f.internal.clients.set("example.csi.test", {});
  try {
    const content = await f.content("removed", { snapshotHandle: "snap-removed" });
    await f.store.delete(f.contents, undefined, "removed", content.metadata.resourceVersion);
    await f.internal.reconcileCsiSnapshotContents(f.contents, [content], f.signal);
    assert.equal(await f.store.get(f.contents, undefined, "removed"), undefined);
    assert.deepEqual(f.errors, []);
  } finally { await f.store.close(); }
});
