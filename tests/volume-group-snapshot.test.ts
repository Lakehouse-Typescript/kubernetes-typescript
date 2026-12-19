import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import test from "node:test";
import { ResourceRegistry, type ResourceDefinition } from "../src/api/resources.js";
import type { KubernetesObject } from "../src/api/types.js";
import { CsiControllerManager } from "../src/cluster/csi-controller-manager.js";
import { SnapshotCommonController } from "../src/cluster/snapshot-common-controller.js";
import { MemoryObjectStore } from "../src/storage/memory-object-store.js";

type Message = Record<string, unknown>;
function unary(handler: (request: Message) => Message) {
  return (request: Message, _metadata: unknown, _options: unknown, callback: (error: Error | null, response: Message) => void) => {
    queueMicrotask(() => { try { callback(null, handler(request)); } catch (error) { callback(error as Error, {}); } });
    return { cancel() {} };
  };
}

class ApiStore extends MemoryObjectStore {
  override async create(resource: ResourceDefinition, object: KubernetesObject): Promise<KubernetesObject> {
    return super.create(resource, { ...object, metadata: { ...object.metadata, uid: object.metadata.uid ?? randomUUID() } });
  }
}

function registerSnapshots(registry: ResourceRegistry): void {
  for (const [group, version, plural, kind, scope] of [
    ["snapshot.storage.k8s.io", "v1", "volumesnapshots", "VolumeSnapshot", "Namespaced"],
    ["snapshot.storage.k8s.io", "v1", "volumesnapshotcontents", "VolumeSnapshotContent", "Cluster"],
    ["snapshot.storage.k8s.io", "v1", "volumesnapshotclasses", "VolumeSnapshotClass", "Cluster"],
    ["groupsnapshot.storage.k8s.io", "v1beta2", "volumegroupsnapshots", "VolumeGroupSnapshot", "Namespaced"],
    ["groupsnapshot.storage.k8s.io", "v1beta2", "volumegroupsnapshotcontents", "VolumeGroupSnapshotContent", "Cluster"],
    ["groupsnapshot.storage.k8s.io", "v1beta2", "volumegroupsnapshotclasses", "VolumeGroupSnapshotClass", "Cluster"],
  ] as const) {
    registry.registerCustomResourceDefinition({ apiVersion: "apiextensions.k8s.io/v1", kind: "CustomResourceDefinition",
      metadata: { name: plural + "." + group }, spec: { group, scope, names: { plural, kind },
        versions: [{ name: version, served: true, storage: true, schema: { openAPIV3Schema: {
          type: "object", "x-kubernetes-preserve-unknown-fields": true,
        } }, subresources: { status: {} } }] } });
  }
}

test("group snapshots create members and delete the group through CSI", async () => {
  const registry = new ResourceRegistry(), store = new ApiStore(), driver = "example.csi.test";
  registerSnapshots(registry);
  const claims = registry.getByPlural("persistentvolumeclaims")!, volumes = registry.getByPlural("persistentvolumes")!;
  const groups = registry.getByPlural("volumegroupsnapshots", "groupsnapshot.storage.k8s.io", "v1beta2")!;
  const groupContents = registry.getByPlural("volumegroupsnapshotcontents", "groupsnapshot.storage.k8s.io", "v1beta2")!;
  const classes = registry.getByPlural("volumegroupsnapshotclasses", "groupsnapshot.storage.k8s.io", "v1beta2")!;
  const members = registry.getByPlural("volumesnapshots", "snapshot.storage.k8s.io", "v1")!;
  const memberContents = registry.getByPlural("volumesnapshotcontents", "snapshot.storage.k8s.io", "v1")!;
  const updateFinalizing = async (resource: ResourceDefinition, object: KubernetesObject) => {
    const saved = await store.update(resource, object, object.metadata.resourceVersion);
    if (saved.metadata.deletionTimestamp !== undefined && (saved.metadata.finalizers?.length ?? 0) === 0) {
      await store.delete(resource, resource.namespaced ? saved.metadata.namespace : undefined, saved.metadata.name!, saved.metadata.resourceVersion);
    }
  };
  const common = new SnapshotCommonController(store, registry, updateFinalizing, true);
  const errors: unknown[] = [], calls: Array<[string, Message]> = [];
  const groupClient = {
    groupControllerGetCapabilities: unary(() => ({ capabilities: [{ rpc: { type: "CREATE_DELETE_GET_VOLUME_GROUP_SNAPSHOT" } }] })),
    createVolumeGroupSnapshot: unary((request) => {
      calls.push(["create", request]);
      return { group_snapshot: { group_snapshot_id: "group-id", ready_to_use: true,
        creation_time: { seconds: "1700000000", nanos: 0 }, snapshots: (request.source_volume_ids as string[]).map((id) => ({
          source_volume_id: id, snapshot_id: "snap-" + id, group_snapshot_id: "group-id", ready_to_use: true,
          size_bytes: "1024", creation_time: { seconds: "1700000000", nanos: 0 },
        })) } };
    }),
    deleteVolumeGroupSnapshot: unary((request) => { calls.push(["delete", request]); return {}; }),
  };
  const manager = new CsiControllerManager(store, registry, { volumeGroupSnapshots: true, onError: (error) => errors.push(error) });
  const internal = manager as unknown as {
    groupClients: Map<string, object>; identityClients: Map<string, object>; clients: Map<string, object>;
    reconcileCsiVolumeGroupSnapshotContents(resource: ResourceDefinition, items: KubernetesObject[], signal: AbortSignal): Promise<void>;
    reconcileCsiSnapshotContents(resource: ResourceDefinition, items: KubernetesObject[], signal: AbortSignal): Promise<void>;
  };
  internal.groupClients.set(driver, groupClient);
  internal.clients.set(driver, {});
  internal.identityClients.set(driver, { getPluginCapabilities: unary(() => ({ capabilities: [{ service: { type: "GROUP_CONTROLLER_SERVICE" } }] })) });
  const signal = new AbortController().signal;
  const syncCsi = async () => {
    await internal.reconcileCsiVolumeGroupSnapshotContents(groupContents, (await store.list(groupContents)).items, signal);
    await internal.reconcileCsiSnapshotContents(memberContents, (await store.list(memberContents)).items, signal);
  };
  try {
    for (const name of ["one", "two"]) {
      await store.create(claims, { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: {
        name, namespace: "test", uid: "claim-" + name, labels: { app: "web" },
      }, spec: { volumeName: "pv-" + name }, status: { phase: "Bound" } });
      await store.create(volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "pv-" + name },
        spec: { claimRef: { name, namespace: "test", uid: "claim-" + name }, csi: { driver, volumeHandle: "vol-" + name } } });
    }
    await store.create(classes, { apiVersion: "groupsnapshot.storage.k8s.io/v1beta2", kind: "VolumeGroupSnapshotClass",
      metadata: { name: "fast", annotations: { "groupsnapshot.storage.kubernetes.io/is-default-class": "true" } }, driver, deletionPolicy: "Delete" });
    await store.create(groups, { apiVersion: "groupsnapshot.storage.k8s.io/v1beta2", kind: "VolumeGroupSnapshot",
      metadata: { name: "daily", namespace: "test", uid: "group-uid" }, spec: { source: { selector: { matchLabels: { app: "web" } } } } });
    await common.reconcile();
    assert.ok((await store.get(claims, "test", "one"))?.metadata.finalizers?.includes("snapshot.storage.kubernetes.io/pvc-as-source-protection"));
    await syncCsi();
    await common.reconcile();
    const group = (await store.get(groups, "test", "daily"))!;
    assert.equal(group.status?.readyToUse, true);
    assert.equal(group.spec?.volumeGroupSnapshotClassName, "fast");
    assert.equal((await store.list(members, "test")).items.length, 2);
    assert.equal((await store.list(memberContents)).items.length, 2);
    assert.deepEqual((calls[0]?.[1].source_volume_ids as string[]).sort(), ["vol-one", "vol-two"]);
    assert.equal((await store.get(claims, "test", "one"))?.metadata.finalizers, undefined);
    await store.update(groups, { ...group, metadata: { ...group.metadata, deletionTimestamp: new Date().toISOString() } });
    for (let i = 0; i < 4; i++) { await common.reconcile(); await syncCsi(); }
    await common.reconcile();
    assert.equal(await store.get(groups, "test", "daily"), undefined, JSON.stringify({
      groupContents: (await store.list(groupContents)).items, members: (await store.list(members)).items,
      memberContents: (await store.list(memberContents)).items, calls, errors,
    }));
    assert.equal((await store.list(members, "test")).items.length, 0);
    assert.equal((await store.list(memberContents)).items.length, 0);
    assert.deepEqual(calls.map(([operation]) => operation), ["create", "delete"]);
    assert.deepEqual(errors, []);
  } finally { await store.close(); }
});
