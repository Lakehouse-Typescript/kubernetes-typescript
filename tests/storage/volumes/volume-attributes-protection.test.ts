import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { PersistentVolumeController } from "../../../src/cluster/persistent-volume-controller.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

test("volume attribute classes stay protected while referenced by volumes or claims", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const classes = registry.getByPlural("volumeattributesclasses", "storage.k8s.io", "v1")!;
  const protection = "kubernetes.io/vac-protection";
  const objects: KubernetesObject[] = [];
  for (const name of ["volume", "requested", "current", "target", "unused", "deleting", "stale"]) {
    objects.push(await store.create(classes, { apiVersion: "storage.k8s.io/v1", kind: "VolumeAttributesClass",
      metadata: { name, uid: name, finalizers: ["example.test/keep", ...(["unused", "deleting"].includes(name) ? [protection] : [])],
        ...(name === "deleting" ? { deletionTimestamp: "2020-01-01T00:00:00Z", finalizers: [protection] } : {}) } }));
  }
  const volume: KubernetesObject = { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "pv" },
    spec: { volumeAttributesClassName: "volume" } };
  const claim: KubernetesObject = { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: { name: "pvc", namespace: "ns" },
    spec: { volumeAttributesClassName: "requested" }, status: { currentVolumeAttributesClassName: "current",
      modifyVolumeStatus: { targetVolumeAttributesClassName: "target" } } };
  const snapshots = structuredClone(objects);
  snapshots.find((object) => object.metadata.name === "stale")!.metadata.uid = "old-uid";
  const controller = new PersistentVolumeController(store, registry) as unknown as {
    reconcileVolumeAttributesClassProtection(resource: typeof classes, existing: KubernetesObject[], volumes: KubernetesObject[],
      claims: KubernetesObject[], signal: AbortSignal): Promise<void>;
  };
  try {
    await controller.reconcileVolumeAttributesClassProtection(classes, snapshots, [volume], [claim], new AbortController().signal);
    for (const name of ["volume", "requested", "current", "target"]) {
      assert.deepEqual((await store.get(classes, undefined, name))?.metadata.finalizers, ["example.test/keep", protection]);
    }
    assert.deepEqual((await store.get(classes, undefined, "unused"))?.metadata.finalizers, ["example.test/keep"]);
    assert.equal(await store.get(classes, undefined, "deleting"), undefined);
    assert.deepEqual((await store.get(classes, undefined, "stale"))?.metadata.finalizers, ["example.test/keep"]);
  } finally { await store.close(); }
});
