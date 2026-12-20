import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry, type ResourceDefinition } from "../src/api/resources.js";
import { CsiControllerManager } from "../src/cluster/csi-controller-manager.js";
import { MemoryObjectStore } from "../src/storage/memory-object-store.js";

type Message = Record<string, unknown>;
function unary(handler: (request: Message) => Message) {
  return (request: Message, _metadata: unknown, _options: unknown, callback: (error: Error | null, response: Message) => void) => {
    queueMicrotask(() => {
      try { callback(null, handler(request)); } catch (error) { callback(error as Error, {}); }
    });
    return { cancel() {} };
  };
}

test("CSI deletion waits for claims and attachments, retries failures, and preserves other finalizers", async (context) => {
  let now = Date.now(), fail = true;
  context.mock.method(Date, "now", () => now);
  const registry = new ResourceRegistry(), store = new MemoryObjectStore(), driver = "example.csi.test";
  const claims = registry.getByPlural("persistentvolumeclaims")!, volumes = registry.getByPlural("persistentvolumes")!;
  const attachments = registry.getByPlural("volumeattachments", "storage.k8s.io", "v1")!;
  const protection = "external-provisioner.volume.kubernetes.io/finalizer";
  const errors: unknown[] = [], deletions: string[] = [];
  const manager = new CsiControllerManager(store, registry, { retryIntervalMs: 100, onError: (error) => errors.push(error) });
  const internal = manager as unknown as {
    clients: Map<string, object>;
    reconcileProvisionedVolumeDeletion(claims: ResourceDefinition, volumes: ResourceDefinition,
      attachments: ResourceDefinition, signal: AbortSignal): Promise<void>;
  };
  internal.clients.set(driver, {
    controllerGetCapabilities: unary(() => ({ capabilities: [{ rpc: { type: "CREATE_DELETE_VOLUME" } }] })),
    deleteVolume: unary((request) => {
      deletions.push(String(request.volume_id));
      if (fail) throw new Error("driver temporarily unavailable");
      return {};
    }),
  });
  const sync = () => internal.reconcileProvisionedVolumeDeletion(claims, volumes, attachments, new AbortController().signal);
  const volume = async (name: string) => store.get(volumes, undefined, name);
  try {
    await store.create(claims, { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: { name: "data", namespace: "ns", uid: "claim" },
      spec: { volumeName: "disk" }, status: { phase: "Bound" } });
    await store.create(volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: {
      name: "disk", uid: "volume", finalizers: ["example.test/keep"],
    }, spec: { persistentVolumeReclaimPolicy: "Delete", claimRef: { name: "data", namespace: "ns", uid: "claim" },
      csi: { driver, volumeHandle: "handle" } }, status: { phase: "Bound" } });
    await sync();
    let disk = (await volume("disk"))!;
    assert.deepEqual(disk.metadata.finalizers, ["example.test/keep", protection]);
    await store.update(volumes, { ...disk, status: { phase: "Released" } });
    await sync();
    assert.equal((await volume("disk"))?.metadata.deletionTimestamp, undefined);
    await store.delete(claims, "ns", "data");
    await store.create(attachments, { apiVersion: "storage.k8s.io/v1", kind: "VolumeAttachment",
      metadata: { name: "attached" }, spec: { source: { persistentVolumeName: "disk" } } });
    await sync();
    assert.equal((await volume("disk"))?.metadata.deletionTimestamp, undefined);
    await store.delete(attachments, undefined, "attached");
    await sync();
    assert.ok((await volume("disk"))?.metadata.deletionTimestamp);
    await sync();
    assert.deepEqual(deletions, ["handle"]);
    assert.ok((await volume("disk"))?.metadata.finalizers?.includes(protection));
    assert.equal(errors.length, 1);
    await sync();
    assert.equal(deletions.length, 1);
    now += 101;
    fail = false;
    await sync();
    disk = (await volume("disk"))!;
    assert.deepEqual(disk.metadata.finalizers, ["example.test/keep"]);
    assert.deepEqual(deletions, ["handle", "handle"]);

    await store.create(volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: {
      name: "retained", uid: "retained", deletionTimestamp: new Date().toISOString(), finalizers: [protection],
    }, spec: { persistentVolumeReclaimPolicy: "Retain", csi: { driver, volumeHandle: "retained-handle" } }, status: { phase: "Released" } });
    await sync();
    assert.equal(await volume("retained"), undefined);
    assert.equal(deletions.length, 2);
  } finally { await store.close(); }
});

test("CSI removes its persistent-volume finalizer only when no attachment remains", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore(), driver = "example.csi.test";
  const volumes = registry.getByPlural("persistentvolumes")!;
  const attachments = registry.getByPlural("volumeattachments", "storage.k8s.io", "v1")!;
  const finalizer = "external-attacher/example-csi-test";
  const manager = new CsiControllerManager(store, registry) as unknown as {
    clients: Map<string, object>;
    reconcilePersistentVolumeFinalizers(
      volumeResource: ResourceDefinition,
      attachmentResource: ResourceDefinition,
      signal: AbortSignal,
    ): Promise<void>;
  };
  manager.clients.set(driver, {});

  try {
    await store.create(volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: {
      name: "unattached", uid: "unattached", deletionTimestamp: new Date().toISOString(), finalizers: [finalizer],
    }, spec: { csi: { driver, volumeHandle: "unattached-handle" } } });
    await store.create(volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: {
      name: "keep-other", uid: "keep-other", deletionTimestamp: new Date().toISOString(), finalizers: [finalizer, "example.test/keep"],
    }, spec: { csi: { driver, volumeHandle: "keep-handle" } } });
    await store.create(volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: {
      name: "attached", uid: "attached", deletionTimestamp: new Date().toISOString(), finalizers: [finalizer],
    }, spec: { csi: { driver, volumeHandle: "attached-handle" } } });
    await store.create(attachments, { apiVersion: "storage.k8s.io/v1", kind: "VolumeAttachment", metadata: { name: "active" },
      spec: { source: { persistentVolumeName: "attached" } } });

    await manager.reconcilePersistentVolumeFinalizers(volumes, attachments, new AbortController().signal);

    assert.equal(await store.get(volumes, undefined, "unattached"), undefined);
    assert.deepEqual((await store.get(volumes, undefined, "keep-other"))?.metadata.finalizers, ["example.test/keep"]);
    assert.deepEqual((await store.get(volumes, undefined, "attached"))?.metadata.finalizers, [finalizer]);
  } finally {
    await store.close();
  }
});
