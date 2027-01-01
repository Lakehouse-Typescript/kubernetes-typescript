import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { CsiControllerManager } from "../../../src/cluster/csi-controller-manager.js";
import { csiAttachmentName } from "../../../src/storage/csi-identifiers.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

type Message = Record<string, unknown>;
function unary(handler: (request: Message) => Message) {
  return (request: Message, _metadata: unknown, _options: unknown, callback: (error: Error | null, response: Message) => void) => {
    queueMicrotask(() => { try { callback(null, handler(request)); } catch (error) { callback(error as Error, {}); } });
    return { cancel() {} };
  };
}

test("CSI reconciles shared Pod attachments and detaches only after the last consumer", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const driver = "example.csi.test", node = "worker", handle = "disk-1";
  const resource = (plural: string, group = "") => registry.getByPlural(plural, group, "v1")!;
  const pods = resource("pods"), claims = resource("persistentvolumeclaims"), volumes = resource("persistentvolumes");
  const nodes = resource("csinodes", "storage.k8s.io"), drivers = resource("csidrivers", "storage.k8s.io");
  const attachments = resource("volumeattachments", "storage.k8s.io");
  const errors: unknown[] = [], published: Message[] = [], unpublished: Message[] = [];
  const manager = new CsiControllerManager(store, registry, { onError: (error) => errors.push(error), retryIntervalMs: 1 });
  const internal = manager as unknown as { clients: Map<string, object>; reconcile(signal: AbortSignal): Promise<void> };
  internal.clients.set(driver, {
    controllerGetCapabilities: unary(() => ({ capabilities: [{ rpc: { type: "PUBLISH_READONLY" } }] })),
    controllerPublishVolume: unary((request) => { published.push(request); return { publish_context: { device: "disk" } }; }),
    controllerUnpublishVolume: unary((request) => { unpublished.push(request); return {}; }),
  });
  const object = (apiVersion: string, kind: string, name: string, spec: Message, namespace?: string): KubernetesObject =>
    ({ apiVersion, kind, metadata: { name, ...(namespace === undefined ? {} : { namespace }) }, spec });
  const sync = () => internal.reconcile(new AbortController().signal);
  const pod = (name: string, readOnly: boolean) => object("v1", "Pod", name, {
    nodeName: node, volumes: [{ name: "disk", persistentVolumeClaim: { claimName: "claim", readOnly } }],
  }, "ns");
  try {
    await store.create(volumes, object("v1", "PersistentVolume", "pv", { accessModes: ["ReadOnlyMany", "ReadWriteOnce"],
      csi: { driver, volumeHandle: handle, volumeAttributes: { zone: "east" } } }));
    await store.create(claims, object("v1", "PersistentVolumeClaim", "claim", { volumeName: "pv" }, "ns"));
    await store.create(nodes, object("storage.k8s.io/v1", "CSINode", node, { drivers: [{ name: driver, nodeID: "node-id" }] }));
    await store.create(drivers, object("storage.k8s.io/v1", "CSIDriver", driver, { attachRequired: true }));
    for (const phase of ["Succeeded", "Failed"]) {
      await store.create(pods, { ...pod(phase.toLowerCase(), false), status: { phase } });
    }
    await sync();
    assert.deepEqual((await store.list(attachments)).items, []);
    assert.equal(published.length, 0);
    await store.create(pods, pod("a-read", true));
    await store.create(pods, pod("b-write", false));
    await store.create(pods, object("v1", "Pod", "unscheduled", { volumes: [{ name: "disk", persistentVolumeClaim: { claimName: "claim" } }] }, "ns"));
    await store.create(pods, object("v1", "Pod", "missing", { nodeName: node, volumes: [
      { name: "missing", persistentVolumeClaim: { claimName: "absent" } },
      { name: "scratch", ephemeral: { volumeClaimTemplate: {} } },
    ] }, "ns"));
    await sync();
    const name = csiAttachmentName(handle, driver, node);
    const attachment = (await store.get(attachments, undefined, name))!;
    assert.equal(attachment.status?.attached, true);
    assert.deepEqual(attachment.status?.attachmentMetadata, { device: "disk" });
    assert.equal(published.length, 1);
    assert.equal(published[0]?.readonly, false);
    assert.deepEqual((published[0]?.volume_capability as Message).access_mode, { mode: 1 });
    assert.equal(published[0]?.node_id, "node-id");
    await store.delete(pods, "ns", "b-write");
    await sync();
    assert.equal(published.length, 1);
    assert.equal(unpublished.length, 0);
    await store.delete(pods, "ns", "a-read");
    await sync();
    assert.ok((await store.get(attachments, undefined, name))?.metadata.deletionTimestamp);
    await sync();
    assert.equal(await store.get(attachments, undefined, name), undefined);
    assert.equal(unpublished[0]?.volume_id, handle);
    assert.equal(unpublished[0]?.node_id, "node-id");
    assert.deepEqual(errors, []);
  } finally { await store.close(); }
});

test("CSI reports missing sources and waits for node registration before attaching", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const resource = (plural: string, group = "") => registry.getByPlural(plural, group, "v1")!;
  const pods = resource("pods"), claims = resource("persistentvolumeclaims"), volumes = resource("persistentvolumes");
  const attachments = resource("volumeattachments", "storage.k8s.io");
  const driver = "example.csi.test";
  const manager = new CsiControllerManager(store, registry, { onError() {}, retryIntervalMs: 1 });
  const internal = manager as unknown as { clients: Map<string, object>; reconcile(signal: AbortSignal): Promise<void> };
  internal.clients.set(driver, {});
  const sync = () => internal.reconcile(new AbortController().signal);
  try {
    await store.create(volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "pv" },
      spec: { csi: { driver, volumeHandle: "disk" } } });
    await store.create(claims, { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: { name: "claim", namespace: "ns" }, spec: { volumeName: "pv" } });
    await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "pod", namespace: "ns" },
      spec: { nodeName: "node", volumes: [{ name: "disk", persistentVolumeClaim: { claimName: "claim" } }] } });
    await store.create(attachments, { apiVersion: "storage.k8s.io/v1", kind: "VolumeAttachment", metadata: { name: "broken" },
      spec: { attacher: driver, nodeName: "node", source: { persistentVolumeName: "missing" } }, status: { attached: false } });
    await sync();
    const name = csiAttachmentName("disk", driver, "node");
    const desired = await store.get(attachments, undefined, name);
    const broken = await store.get(attachments, undefined, "broken");
    assert.match(String((desired?.status?.attachError as Message)?.message), /does not report driver/);
    assert.match(String((broken?.status?.attachError as Message)?.message), /does not match/);
    const revision = broken?.metadata.resourceVersion;
    await sync();
    assert.equal((await store.get(attachments, undefined, "broken"))?.metadata.resourceVersion, revision);
    await syncWithAbort(internal);
  } finally { await store.close(); }
});

test("CSI reconciliation skips unbound, malformed and non-attachable Pod volumes", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const resource = (plural: string, group = "") => registry.getByPlural(plural, group, "v1")!;
  const pods = resource("pods"), claims = resource("persistentvolumeclaims"), volumes = resource("persistentvolumes");
  const drivers = resource("csidrivers", "storage.k8s.io"), attachments = resource("volumeattachments", "storage.k8s.io");
  const driver = "example.csi.test", noAttachDriver = "example.no-attach.test";
  const manager = new CsiControllerManager(store, registry);
  const internal = manager as unknown as { reconcile(signal: AbortSignal): Promise<void> };
  const object = (apiVersion: string, kind: string, name: string, spec: Message, namespace?: string): KubernetesObject =>
    ({ apiVersion, kind, metadata: { name, ...(namespace === undefined ? {} : { namespace }) }, spec });
  try {
    await store.create(volumes, object("v1", "PersistentVolume", "no-csi", {}));
    await store.create(volumes, object("v1", "PersistentVolume", "empty-driver", { csi: { driver: "", volumeHandle: "handle" } }));
    await store.create(volumes, object("v1", "PersistentVolume", "empty-handle", { csi: { driver, volumeHandle: "" } }));
    await store.create(volumes, object("v1", "PersistentVolume", "no-attach", { csi: { driver: noAttachDriver, volumeHandle: "handle" } }));
    await store.create(drivers, object("storage.k8s.io/v1", "CSIDriver", noAttachDriver, { attachRequired: false }));

    for (const [claimName, volumeName] of [
      ["no-volume", undefined], ["no-csi", "no-csi"], ["empty-driver", "empty-driver"],
      ["empty-handle", "empty-handle"], ["no-attach", "no-attach"],
    ] as const) {
      await store.create(claims, object("v1", "PersistentVolumeClaim", claimName,
        volumeName === undefined ? {} : { volumeName }, "ns"));
    }
    await store.create(claims, object("v1", "PersistentVolumeClaim", "pod-ephemeral",
      { volumeName: "no-csi" }, "ns"));
    await store.create(pods, object("v1", "Pod", "scheduled", { nodeName: "node", volumes: [
      ...["no-volume", "no-csi", "empty-driver", "empty-handle", "no-attach", "missing"].map((claimName) => ({
        name: claimName, persistentVolumeClaim: { claimName },
      })),
      { name: "ephemeral", ephemeral: { volumeClaimTemplate: {} } },
      { ephemeral: { volumeClaimTemplate: {} } },
      { name: "inline-missing", csi: {} },
    ] }, "ns"));
    await store.create(pods, object("v1", "Pod", "unscheduled", { volumes: [{ name: "disk", csi: {} }] }, "ns"));
    await internal.reconcile(new AbortController().signal);
    assert.deepEqual((await store.list(attachments)).items, []);
  } finally { await store.close(); }
});

async function syncWithAbort(manager: { reconcile(signal: AbortSignal): Promise<void> }) {
  await manager.reconcile(AbortSignal.abort());
}
