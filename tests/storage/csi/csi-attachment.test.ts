import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import * as grpc from "@grpc/grpc-js";
import * as protoLoader from "@grpc/proto-loader";
import { ResourceRegistry, type ResourceDefinition } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { CsiControllerManager } from "../../../src/cluster/csi-controller-manager.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

async function waitFor(check: () => Promise<boolean>): Promise<void> {
  const deadline = Date.now() + 5_000;
  while (!await check()) {
    if (Date.now() > deadline) assert.fail("CSI attachment did not reach the expected state");
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
}

test("CSI preserves independent attachments and reconciles only its configured driver", { timeout: 15_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "csi-attachment-"));
  const server = new grpc.Server(), stop = new AbortController();
  let running: Promise<void> | undefined;
  const published: Record<string, unknown>[] = [], unpublished: Record<string, unknown>[] = [], errors: unknown[] = [];
  let failPublish = true, failUnpublish = true;
  try {
    const proto = fileURLToPath(new URL("../../../upstream/v1.37/csi/csi.proto", import.meta.url));
    const definition = protoLoader.loadSync(proto, { keepCase: true, longs: String, enums: String,
      defaults: true, arrays: true, objects: true, oneofs: true });
    const services = grpc.loadPackageDefinition(definition) as unknown as {
      csi: { v1: { Controller: grpc.ServiceClientConstructor } };
    };
    server.addService(services.csi.v1.Controller.service, {
      controllerGetCapabilities: (_call: grpc.ServerUnaryCall<object, object>, reply: grpc.sendUnaryData<object>) =>
        reply(null, { capabilities: [{ rpc: { type: "PUBLISH_READONLY" } }] }),
      controllerPublishVolume: (call: grpc.ServerUnaryCall<Record<string, unknown>, object>, reply: grpc.sendUnaryData<object>) => {
        published.push(call.request);
        if (failPublish) { reply({ code: grpc.status.UNAVAILABLE, message: "publish temporarily unavailable" }); return; }
        reply(null, { publish_context: { device: "disk" } });
      },
      controllerUnpublishVolume: (call: grpc.ServerUnaryCall<Record<string, unknown>, object>, reply: grpc.sendUnaryData<object>) => {
        unpublished.push(call.request);
        if (failUnpublish) { reply({ code: grpc.status.UNAVAILABLE, message: "unpublish temporarily unavailable" }); return; }
        reply(null, {});
      },
    });
    const endpoint = "unix://" + join(directory, "csi.sock");
    await new Promise<void>((resolve, reject) => server.bindAsync(endpoint, grpc.ServerCredentials.createInsecure(),
      (error) => error === null ? resolve() : reject(error)));
    const registry = new ResourceRegistry(), store = new MemoryObjectStore();
    const attachments = registry.getByPlural("volumeattachments", "storage.k8s.io", "v1")!;
    const volumes = registry.getByPlural("persistentvolumes", "", "v1")!;
    const nodes = registry.getByPlural("csinodes", "storage.k8s.io", "v1")!;
    const driver = "example.csi.test";
    await store.create(volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "disk" },
      spec: { accessModes: ["ReadWriteOnce"], csi: { driver, volumeHandle: "volume-1", readOnly: true } } });
    await store.create(volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "other-disk",
      deletionTimestamp: new Date().toISOString(), finalizers: ["external-attacher/other-csi-test"] },
      spec: { csi: { driver: "other.csi.test", volumeHandle: "volume-2" } } });
    await store.create(nodes, { apiVersion: "storage.k8s.io/v1", kind: "CSINode", metadata: { name: "node" },
      spec: { drivers: [{ name: driver, nodeID: "node-1" }] } });
    const attachment = (name: string, attacher: string) => ({ apiVersion: "storage.k8s.io/v1", kind: "VolumeAttachment",
      metadata: { name }, spec: { attacher, nodeName: "node", source: { persistentVolumeName: "disk" } }, status: { attached: false } });
    await store.create(attachments, attachment("independent", "other.csi.test"));
    await store.create(attachments, attachment("manual", driver));
    running = new CsiControllerManager(store, registry, { endpoints: { [driver]: endpoint }, retryIntervalMs: 50,
      requestTimeoutMs: 2_000, onError: (error) => errors.push(error) }).run(stop.signal);
    await waitFor(async () => (await store.get(attachments, undefined, "manual"))?.status?.attachError !== undefined);
    failPublish = false;
    await waitFor(async () => (await store.get(attachments, undefined, "manual"))?.status?.attached === true);
    assert.ok(published.length >= 2);
    assert.equal(published[0]?.volume_id, "volume-1");
    assert.equal(published[0]?.readonly, true);
    const manual = (await store.get(attachments, undefined, "manual"))!;
    assert.equal(manual.metadata.deletionTimestamp, undefined);
    assert.ok(manual.metadata.finalizers?.includes("external-attacher/example-csi-test"));
    assert.equal((await store.get(attachments, undefined, "independent"))?.metadata.deletionTimestamp, undefined);
    assert.ok(await store.get(attachments, undefined, "independent"));
    assert.deepEqual((await store.get(volumes, undefined, "other-disk"))?.metadata.finalizers, ["external-attacher/other-csi-test"]);
    await store.update(attachments, { ...manual, metadata: { ...manual.metadata, deletionTimestamp: new Date().toISOString() },
      status: { attached: false } }, manual.metadata.resourceVersion);
    await waitFor(async () => (await store.get(attachments, undefined, "manual"))?.status?.detachError !== undefined);
    failUnpublish = false;
    await waitFor(async () => await store.get(attachments, undefined, "manual") === undefined);
    assert.ok(unpublished.length >= 2);
    assert.equal(unpublished[0]?.node_id, "node-1");
    assert.ok(errors.length >= 2);
    assert.ok(errors.every((error) => String(error).includes("temporarily unavailable")));
  } finally {
    stop.abort();
    await running;
    server.forceShutdown();
    await rm(directory, { recursive: true, force: true });
  }
});

test("CSI attachment recovery handles source races, completed attaches, and cancellation", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const attachments = registry.getByPlural("volumeattachments", "storage.k8s.io", "v1")!;
  const volumes = registry.getByPlural("persistentvolumes", "", "v1")!;
  const csiNodes = registry.getByPlural("csinodes", "storage.k8s.io", "v1")!;
  const driver = "example.csi.test";
  const errors: unknown[] = [];
  const manager = new CsiControllerManager(store, registry, { onError: (error) => errors.push(error), retryIntervalMs: 1 });
  const internal = manager as unknown as {
    clients: Map<string, object>;
    attach(attachmentResource: ResourceDefinition, volumeResource: ResourceDefinition, nodeResource: ResourceDefinition,
      attachment: KubernetesObject, desired: { name: string; driver: string; nodeName: string; nodeId?: string;
        persistentVolumeName?: string; volumeHandle: string; readOnly: boolean }, client: object, signal: AbortSignal): Promise<void>;
  };
  const client = {
    controllerPublishVolume: (_request: unknown, _metadata: unknown, _options: unknown,
      callback: (error: Error | null, response: Record<string, unknown>) => void) => {
      queueMicrotask(() => callback(new Error("publish unavailable"), {}));
      return { cancel() {} };
    },
  };
  internal.clients.set(driver, client);
  const addVolume = (name: string, handle: string, deleting = false) => store.create(volumes, {
    apiVersion: "v1", kind: "PersistentVolume", metadata: { name, ...(deleting ? { deletionTimestamp: "2026-01-01T00:00:00Z" } : {}) },
    spec: { csi: { driver, volumeHandle: handle } },
  });
  const addAttachment = (name: string, volume: string, status: Record<string, unknown> = {}) => store.create(attachments, {
    apiVersion: "storage.k8s.io/v1", kind: "VolumeAttachment", metadata: { name },
    spec: { attacher: driver, nodeName: "node", source: { persistentVolumeName: volume } }, status,
  });
  const invoke = (attachment: KubernetesObject, volumeName: string, handle: string, options: {
    nodeId?: string; readOnly?: boolean; signal?: AbortSignal;
  } = {}) => internal.attach(attachments, volumes, csiNodes, attachment, {
    name: attachment.metadata.name!, driver, nodeName: "node", volumeHandle: handle,
    ...(options.nodeId === undefined ? {} : { nodeId: options.nodeId }),
    persistentVolumeName: volumeName, readOnly: options.readOnly ?? false,
  }, client, options.signal ?? new AbortController().signal);
  try {
    await addVolume("mismatch", "actual-handle");
    const mismatch = await addAttachment("mismatch", "mismatch");
    await invoke(mismatch, "mismatch", "expected-handle");
    const mismatchError = (await store.get(attachments, undefined, "mismatch"))?.status?.attachError as Record<string, unknown>;
    assert.match(String(mismatchError?.message), /does not match/);

    await addVolume("deleting", "deleting-handle", true);
    const deleting = await addAttachment("deleting", "deleting");
    await invoke(deleting, "deleting", "deleting-handle", { nodeId: "node-id" });
    assert.match(String(((await store.get(attachments, undefined, "deleting"))?.status?.attachError as Record<string, unknown>)?.message), /being deleted/);

    await addVolume("already-attached", "already-attached-handle");
    const attached = await addAttachment("already-attached", "already-attached", { attached: true });
    await invoke(attached, "already-attached", "already-attached-handle");
    assert.ok((await store.get(volumes, undefined, "already-attached"))?.metadata.finalizers?.includes("external-attacher/example-csi-test"));

    await addVolume("failed", "failed-handle");
    const failed = await addAttachment("failed", "failed");
    await invoke(failed, "failed", "failed-handle", { nodeId: "node-id" });
    assert.match(String(((await store.get(attachments, undefined, "failed"))?.status?.attachError as Record<string, unknown>)?.message), /publish unavailable/);
    assert.match(String(errors[0]), /publish unavailable/);

    await addVolume("cancelled", "cancelled-handle");
    const cancelled = await addAttachment("cancelled", "cancelled");
    const controller = new AbortController();
    controller.abort();
    await invoke(cancelled, "cancelled", "cancelled-handle", { nodeId: "node-id", signal: controller.signal });
    assert.equal((await store.get(attachments, undefined, "cancelled"))?.status?.attachError, undefined);
  } finally { await store.close(); }
});

test("CSI detach completion clears only its finalizer and deletes completed attachments", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const attachments = registry.getByPlural("volumeattachments", "storage.k8s.io", "v1")!;
  const driver = "example.csi.test";
  const manager = new CsiControllerManager(store, registry);
  const internal = manager as unknown as {
    finishDetach(resource: ResourceDefinition, attachment: KubernetesObject, driver: string): Promise<void>;
  };
  try {
    await internal.finishDetach(attachments, { apiVersion: "storage.k8s.io/v1", kind: "VolumeAttachment",
      metadata: { name: "missing" } }, driver);

    const retained = await store.create(attachments, { apiVersion: "storage.k8s.io/v1", kind: "VolumeAttachment",
      metadata: { name: "retained", finalizers: ["external-attacher/example-csi-test", "example.com/cleanup"] },
      status: { attached: true, attachmentMetadata: { device: "one" }, attachError: { message: "old attach" },
        detachError: { message: "old detach" } } });
    await internal.finishDetach(attachments, retained, driver);
    const updated = await store.get(attachments, undefined, "retained");
    assert.deepEqual(updated?.metadata.finalizers, ["example.com/cleanup"]);
    assert.deepEqual(updated?.status, { attached: false });

    const deleting = await store.create(attachments, { apiVersion: "storage.k8s.io/v1", kind: "VolumeAttachment",
      metadata: { name: "deleting", deletionTimestamp: "2026-12-20T00:00:00.000Z",
        finalizers: ["external-attacher/example-csi-test"] }, status: { attached: false } });
    await internal.finishDetach(attachments, deleting, driver);
    assert.equal(await store.get(attachments, undefined, "deleting"), undefined);

    const alreadyDone = await store.create(attachments, { apiVersion: "storage.k8s.io/v1", kind: "VolumeAttachment",
      metadata: { name: "already-done", deletionTimestamp: "2026-12-20T00:00:00.000Z" }, status: { attached: false } });
    await internal.finishDetach(attachments, alreadyDone, driver);
    assert.equal(await store.get(attachments, undefined, "already-done"), undefined);
  } finally { await store.close(); }
});

test("CSI detach records an error when the Node does not report a driver ID", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const attachments = registry.getByPlural("volumeattachments", "storage.k8s.io", "v1")!;
  const nodes = registry.getByPlural("nodes", "", "v1")!;
  const driver = "example.csi.test";
  const errors: unknown[] = [];
  const manager = new CsiControllerManager(store, registry, { onError: (error) => errors.push(error) });
  const internal = manager as unknown as {
    detach(attachmentResource: ResourceDefinition, nodeResource: ResourceDefinition, volume: KubernetesObject,
      attachment: KubernetesObject, client: object, signal: AbortSignal): Promise<void>;
  };
  const volume: KubernetesObject = { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "disk" },
    spec: { csi: { driver, volumeHandle: "volume-1" } } };
  try {
    const attachment = await store.create(attachments, { apiVersion: "storage.k8s.io/v1", kind: "VolumeAttachment",
      metadata: { name: "disk-node", finalizers: ["external-attacher/example-csi-test"] },
      spec: { attacher: driver, nodeName: "worker", source: { persistentVolumeName: "disk" } }, status: { attached: true } });
    await internal.detach(attachments, nodes, volume, attachment, {}, new AbortController().signal);
    const saved = await store.get(attachments, undefined, "disk-node");
    assert.match(String((saved?.status?.detachError as Record<string, unknown> | undefined)?.message), /CSI node ID is unavailable/);
    assert.equal(errors.length, 1);
    assert.match(String(errors[0]), /CSI node ID is unavailable/);
  } finally { await store.close(); }
});

test("CSI attachment deletion removes finalizer-free objects and marks protected ones", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const attachments = registry.getByPlural("volumeattachments", "storage.k8s.io", "v1")!;
  const manager = new CsiControllerManager(store, registry);
  const internal = manager as unknown as {
    requestAttachmentDeletion(resource: ResourceDefinition, attachment: KubernetesObject): Promise<void>;
  };
  try {
    await internal.requestAttachmentDeletion(attachments, { apiVersion: "storage.k8s.io/v1", kind: "VolumeAttachment",
      metadata: { name: "missing" } });
    for (const name of ["without-finalizers", "already-terminating"]) {
      await store.create(attachments, { apiVersion: "storage.k8s.io/v1", kind: "VolumeAttachment",
        metadata: { name, ...(name === "already-terminating" ? { deletionTimestamp: "2026-12-20T00:00:00.000Z" } : {}) } });
      await internal.requestAttachmentDeletion(attachments, { apiVersion: "storage.k8s.io/v1", kind: "VolumeAttachment",
        metadata: { name } });
      assert.equal(await store.get(attachments, undefined, name), undefined);
    }
    await store.create(attachments, { apiVersion: "storage.k8s.io/v1", kind: "VolumeAttachment",
      metadata: { name: "protected", finalizers: ["external-attacher/example-csi-test"] } });
    await internal.requestAttachmentDeletion(attachments, { apiVersion: "storage.k8s.io/v1", kind: "VolumeAttachment",
      metadata: { name: "protected" } });
    const protectedAttachment = await store.get(attachments, undefined, "protected");
    assert.ok(protectedAttachment?.metadata.deletionTimestamp);
    assert.deepEqual(protectedAttachment?.metadata.finalizers, ["external-attacher/example-csi-test"]);
  } finally { await store.close(); }
});
