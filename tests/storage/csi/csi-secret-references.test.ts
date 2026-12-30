import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { CsiControllerManager } from "../../../src/cluster/csi-controller-manager.js";
import type { ObjectStore } from "../../../src/storage/object-store.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

function fixture() {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const manager = new CsiControllerManager(store, registry) as unknown as {
    storageClassSecretReference(parameters: Record<string, string>, operation: string, pv: string, claim: KubernetesObject):
      { name: string; namespace: string } | undefined;
    snapshotSecretData(content: KubernetesObject, snapshotClass: KubernetesObject | undefined, operation: "create" | "delete" | "list"):
      Promise<Record<string, string>>;
    volumeGroupSnapshotSecretData(content: KubernetesObject, snapshotClass: KubernetesObject | undefined, operation: "create" | "delete" | "get"):
      Promise<Record<string, string>>;
    getSnapshotClassForContent(content: KubernetesObject, required: boolean): Promise<KubernetesObject | undefined>;
    controllerModifySecrets(volume: KubernetesObject): Promise<Record<string, string>>;
    controllerPublishSecrets(volume: KubernetesObject): Promise<Record<string, string>>;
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

test("CSI controller modify secrets require a complete reference and resolve stored data", async () => {
  const { registry, manager, store } = fixture();
  const secrets = registry.getByPlural("secrets")!;
  try {
    assert.deepEqual(await manager.controllerModifySecrets({
      apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "volume" },
    }), {});
    await assert.rejects(manager.controllerModifySecrets({
      apiVersion: "v1", kind: "PersistentVolume", metadata: {
        name: "volume", annotations: { "volume.kubernetes.io/controller-modify-secret-name": "modify" },
      },
    }), /incomplete ControllerModifyVolume Secret reference/);

    await store.create(secrets, { apiVersion: "v1", kind: "Secret", metadata: { name: "modify", namespace: "team" },
      data: { token: Buffer.from("credential").toString("base64") } });
    assert.deepEqual(await manager.controllerModifySecrets({
      apiVersion: "v1", kind: "PersistentVolume", metadata: {
        name: "volume", annotations: {
          "volume.kubernetes.io/controller-modify-secret-name": "modify",
          "volume.kubernetes.io/controller-modify-secret-namespace": "team",
          ignored: 7 as unknown as string,
        },
      },
    }), { token: "credential" });
  } finally { await store.close(); }
});

test("CSI controller publish secrets decode stored data and handle missing references and APIs", async () => {
  const { registry, manager, store } = fixture();
  const secrets = registry.getByPlural("secrets")!;
  const volume = (reference?: Record<string, unknown>): KubernetesObject => ({
    apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "volume" },
    spec: { csi: { ...(reference === undefined ? {} : { controllerPublishSecretRef: reference }) } },
  });
  try {
    assert.deepEqual(await manager.controllerPublishSecrets(volume()), {});
    assert.deepEqual(await manager.controllerPublishSecrets(volume({ name: "publish" })), {});

    await store.create(secrets, { apiVersion: "v1", kind: "Secret", metadata: { name: "publish", namespace: "team" },
      data: { token: Buffer.from("credential").toString("base64") } });
    assert.deepEqual(await manager.controllerPublishSecrets(volume({ name: "publish", namespace: "team" })), { token: "credential" });
    await assert.rejects(manager.controllerPublishSecrets(volume({ name: "missing", namespace: "team" })), /was not found/);

    const malformedStore = {
      async get() {
        return { data: { token: Buffer.from("credential").toString("base64"), ignored: 7 } } as unknown as KubernetesObject;
      },
    } as unknown as ObjectStore;
    const malformedManager = new CsiControllerManager(malformedStore, registry) as unknown as typeof manager;
    assert.deepEqual(await malformedManager.controllerPublishSecrets(volume({ name: "publish", namespace: "team" })), {
      token: "credential",
    });

    const unavailableManager = new CsiControllerManager(store, new ResourceRegistry([])) as unknown as typeof manager;
    await assert.rejects(unavailableManager.controllerPublishSecrets(volume({ name: "publish", namespace: "team" })),
      /core\/v1 Secrets are not registered/);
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
    await assert.rejects(manager.snapshotSecretData(content, { ...snapshotClass, parameters: {
      "csi.storage.k8s.io/snapshotter-secret-name": "daily",
    } }, "create"), /incomplete create Secret reference/);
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
    await assert.rejects(manager.snapshotSecretData({ ...member, metadata: { ...member.metadata, annotations: {
      "groupsnapshot.storage.k8s.io/volumeGroupSnapshotHandle": "group-handle",
      "snapshot.storage.kubernetes.io/deletion-secret-name": "daily",
    } } }, undefined, "list"), /incomplete deletion Secret reference/);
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
    await assert.rejects(manager.volumeGroupSnapshotSecretData({ ...groupDeleted, metadata: { ...groupDeleted.metadata,
      annotations: { "groupsnapshot.storage.kubernetes.io/deletion-secret-name": "daily" },
    } }, undefined, "delete"), /incomplete deletion Secret reference/);
    await assert.rejects(manager.volumeGroupSnapshotSecretData(groupDeleted, { ...groupClass, parameters: {
      "csi.storage.k8s.io/group-snapshotter-secret-name": "missing-namespace",
    } }, "create"), /incomplete create/);
    await assert.rejects(manager.volumeGroupSnapshotSecretData(content, { ...groupClass, parameters: {
      "csi.storage.k8s.io/group-snapshotter-secret-name": "Bad_Name", "csi.storage.k8s.io/group-snapshotter-secret-namespace": "team",
    } }, "create"), /reference is invalid/);
  } finally { await store.close(); }
});

test("CSI snapshot class lookup reports an unavailable snapshot API", async () => {
  const { store } = fixture();
  const manager = new CsiControllerManager(store, new ResourceRegistry([])) as unknown as {
    getSnapshotClassForContent(content: KubernetesObject, required: boolean): Promise<KubernetesObject | undefined>;
  };
  try {
    await assert.rejects(manager.getSnapshotClassForContent({ apiVersion: "snapshot.storage.k8s.io/v1", kind: "VolumeSnapshotContent",
      metadata: { name: "content" }, spec: { volumeSnapshotClassName: "fast" } }, true), /VolumeSnapshotClass is not registered/);
  } finally { await store.close(); }
});
