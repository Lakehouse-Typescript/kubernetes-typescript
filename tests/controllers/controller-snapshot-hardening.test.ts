import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../src/api/errors.js";
import { ResourceRegistry, type ResourceDefinition } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { SnapshotCommonController } from "../../src/cluster/snapshot-common-controller.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

const group = "snapshot.storage.k8s.io";

test("a volume snapshot that cannot be updated does not stop other snapshots", async () => {
  const registry = new ResourceRegistry();
  for (const [plural, kind, scope] of [
    ["volumesnapshots", "VolumeSnapshot", "Namespaced"], ["volumesnapshotcontents", "VolumeSnapshotContent", "Cluster"],
    ["volumesnapshotclasses", "VolumeSnapshotClass", "Cluster"],
  ]) {
    registry.registerCustomResourceDefinition({
      apiVersion: "apiextensions.k8s.io/v1", kind: "CustomResourceDefinition", metadata: { name: plural + "." + group },
      spec: { group, scope, names: { plural, kind }, versions: [{ name: "v1", served: true, storage: true,
        schema: { openAPIV3Schema: { type: "object", "x-kubernetes-preserve-unknown-fields": true } } }] },
    });
  }
  class RejectingStore extends MemoryObjectStore {
    override async update(resource: ResourceDefinition, object: KubernetesObject, ...rest: [string?]): Promise<KubernetesObject> {
      if (object.kind === "VolumeSnapshot" && object.metadata.name === "a") throw new ApiError("Forbidden", "denied by policy");
      return super.update(resource, object, ...rest);
    }
  }
  const store = new RejectingStore();
  const snapshots = registry.getByPlural("volumesnapshots", group)!, contents = registry.getByPlural("volumesnapshotcontents", group)!;
  await store.create(registry.getByPlural("persistentvolumeclaims")!, { apiVersion: "v1", kind: "PersistentVolumeClaim",
    metadata: { name: "data", namespace: "ns", uid: "claim" }, spec: { volumeName: "pv" }, status: { phase: "Bound" } });
  await store.create(registry.getByPlural("persistentvolumes")!, { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "pv", uid: "pv" },
    spec: { claimRef: { name: "data", namespace: "ns", uid: "claim" }, csi: { driver: "example.csi.test", volumeHandle: "disk" } } });
  await store.create(registry.getByPlural("volumesnapshotclasses", group)!, { apiVersion: group + "/v1", kind: "VolumeSnapshotClass",
    metadata: { name: "fast" }, driver: "example.csi.test", deletionPolicy: "Retain" });
  for (const name of ["a", "b"]) {
    await store.create(snapshots, { apiVersion: group + "/v1", kind: "VolumeSnapshot", metadata: { name, namespace: "ns", uid: name },
      spec: { volumeSnapshotClassName: "fast", source: { persistentVolumeClaimName: "data" } } });
  }
  const controller = new SnapshotCommonController(store, registry, async () => {});
  await assert.rejects(controller.reconcile(), /denied by policy/);
  assert.ok(await store.get(contents, undefined, "snapcontent-b"));
  await store.close();
});
