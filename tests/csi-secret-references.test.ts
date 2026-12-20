import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../src/api/resources.js";
import type { KubernetesObject } from "../src/api/types.js";
import { CsiControllerManager } from "../src/cluster/csi-controller-manager.js";
import { MemoryObjectStore } from "../src/storage/memory-object-store.js";

function fixture() {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const manager = new CsiControllerManager(store, registry) as unknown as {
    storageClassSecretReference(parameters: Record<string, string>, operation: string, pv: string, claim: KubernetesObject):
      { name: string; namespace: string } | undefined;
    snapshotSecretData(content: KubernetesObject, snapshotClass: KubernetesObject | undefined, operation: "create" | "delete" | "list"):
      Promise<Record<string, string>>;
    volumeGroupSnapshotSecretData(content: KubernetesObject, snapshotClass: KubernetesObject | undefined, operation: "create" | "delete" | "get"):
      Promise<Record<string, string>>;
  };
  return { registry, store, manager };
}

const claim: KubernetesObject = { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: {
  name: "data", namespace: "team", annotations: { "example.com/secret": "chosen" },
} };

test("CSI storage class secret references resolve operation, legacy and shared templates", async () => {
  const { manager, store } = fixture();
  const resolve = (parameters: Record<string, string>, operation = "provisioner") =>
    manager.storageClassSecretReference(parameters, operation, "pv-data", claim);
  try {
    assert.equal(resolve({}), undefined);
    assert.deepEqual(resolve({ "csi.storage.k8s.io/provisioner-secret-name": "${pv.name}-${pvc.name}-${pvc.annotations['example.com/secret']}",
      "csi.storage.k8s.io/provisioner-secret-namespace": "${pvc.namespace}" }), { name: "pv-data-data-chosen", namespace: "team" });
    assert.deepEqual(resolve({ csiNodeStageSecretName: "stage", csiNodeStageSecretNamespace: "${pvc.namespace}" }, "node-stage"),
      { name: "stage", namespace: "team" });
    assert.deepEqual(resolve({ "csi.storage.k8s.io/secret-name": "shared", "csi.storage.k8s.io/secret-namespace": "team" }, "node-expand"),
      { name: "shared", namespace: "team" });
    assert.throws(() => resolve({ "csi.storage.k8s.io/provisioner-secret-name": "one", csiProvisionerSecretName: "two" }), /multiple key formats/);
    assert.throws(() => resolve({ "csi.storage.k8s.io/provisioner-secret-name": "one" }), /both the name and namespace/);
    assert.throws(() => resolve({ "csi.storage.k8s.io/provisioner-secret-name": "${unknown}",
      "csi.storage.k8s.io/provisioner-secret-namespace": "team" }), /unresolved token/);
    assert.throws(() => resolve({ "csi.storage.k8s.io/provisioner-secret-name": "${pvc.namespace}",
      "csi.storage.k8s.io/provisioner-secret-namespace": "${pvc.annotations['missing']}" }), /unresolved token/);
  } finally { await store.close(); }
});

test("CSI snapshot references resolve per operation and preserve deletion references", async () => {
  const { registry, store, manager } = fixture();
  const secrets = registry.getByPlural("secrets")!;
  const content: KubernetesObject = { apiVersion: "snapshot.storage.k8s.io/v1", kind: "VolumeSnapshotContent",
    metadata: { name: "content" }, spec: { volumeSnapshotRef: { name: "daily", namespace: "team" },
      volumeGroupSnapshotRef: { name: "group", namespace: "team" } } };
  const snapshotClass: KubernetesObject = { apiVersion: "snapshot.storage.k8s.io/v1", kind: "VolumeSnapshotClass",
    metadata: { name: "fast" }, parameters: {
      "csi.storage.k8s.io/snapshotter-secret-name": "${volumesnapshot.name}",
      "csi.storage.k8s.io/snapshotter-secret-namespace": "${volumesnapshot.namespace}",
      "csi.storage.k8s.io/snapshotter-list-secret-name": "${volumesnapshotcontent.name}",
      "csi.storage.k8s.io/snapshotter-list-secret-namespace": "team",
    } };
  try {
    for (const name of ["daily", "content"]) await store.create(secrets, { apiVersion: "v1", kind: "Secret",
      metadata: { name, namespace: "team" }, data: { value: Buffer.from(name).toString("base64") } });
    assert.deepEqual(await manager.snapshotSecretData(content, snapshotClass, "create"), { value: "daily" });
    assert.deepEqual(await manager.snapshotSecretData(content, snapshotClass, "list"), { value: "content" });
    assert.deepEqual(await manager.snapshotSecretData(content, snapshotClass, "delete"), {});
    const annotated = { ...content, metadata: { ...content.metadata, annotations: {
      "snapshot.storage.kubernetes.io/deletion-secret-name": "daily", "snapshot.storage.kubernetes.io/deletion-secret-namespace": "team",
    } } };
    assert.deepEqual(await manager.snapshotSecretData(annotated, undefined, "delete"), { value: "daily" });
    await assert.rejects(manager.snapshotSecretData({ ...annotated, metadata: { ...annotated.metadata,
      annotations: { "snapshot.storage.kubernetes.io/deletion-secret-name": "daily" } } }, undefined, "delete"), /incomplete deletion/);
    const member = { ...annotated, metadata: { ...annotated.metadata, annotations: {
      ...annotated.metadata.annotations, "groupsnapshot.storage.k8s.io/volumeGroupSnapshotHandle": "group-handle",
    } } };
    assert.deepEqual(await manager.snapshotSecretData(member, undefined, "list"), { value: "daily" });
    const groupClass: KubernetesObject = { ...snapshotClass, parameters: {
      "csi.storage.k8s.io/group-snapshotter-secret-name": "${volumegroupsnapshot.name}",
      "csi.storage.k8s.io/group-snapshotter-secret-namespace": "${volumegroupsnapshot.namespace}",
      "csi.storage.k8s.io/group-snapshotter-get-secret-name": "${volumegroupsnapshotcontent.name}",
      "csi.storage.k8s.io/group-snapshotter-get-secret-namespace": "team",
    } };
    await store.create(secrets, { apiVersion: "v1", kind: "Secret", metadata: { name: "group", namespace: "team" },
      data: { value: Buffer.from("group").toString("base64") } });
    assert.deepEqual(await manager.volumeGroupSnapshotSecretData(content, groupClass, "create"), { value: "group" });
    assert.deepEqual(await manager.volumeGroupSnapshotSecretData(content, groupClass, "get"), { value: "content" });
    const groupDeleted = { ...content, metadata: { ...content.metadata, annotations: {
      "groupsnapshot.storage.kubernetes.io/deletion-secret-name": "daily", "groupsnapshot.storage.kubernetes.io/deletion-secret-namespace": "team",
    } } };
    assert.deepEqual(await manager.volumeGroupSnapshotSecretData(groupDeleted, undefined, "delete"), { value: "daily" });
    await assert.rejects(manager.volumeGroupSnapshotSecretData(groupDeleted, { ...groupClass, parameters: {
      "csi.storage.k8s.io/group-snapshotter-secret-name": "missing-namespace",
    } }, "create"), /incomplete create/);
    await assert.rejects(manager.volumeGroupSnapshotSecretData(content, { ...groupClass, parameters: {
      "csi.storage.k8s.io/group-snapshotter-secret-name": "Bad_Name", "csi.storage.k8s.io/group-snapshotter-secret-namespace": "team",
    } }, "create"), /reference is invalid/);
  } finally { await store.close(); }
});
