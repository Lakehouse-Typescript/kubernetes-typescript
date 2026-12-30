import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import { PersistentVolumeController } from "../../../src/cluster/persistent-volume-controller.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

test("default storage classes preserve explicit choices and wait for a selected node", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const classes = registry.getByPlural("storageclasses", "storage.k8s.io", "v1")!;
  const claims = registry.getByPlural("persistentvolumeclaims")!, volumes = registry.getByPlural("persistentvolumes")!;
  const nodes = registry.getByPlural("nodes")!;
  const controller = new PersistentVolumeController(store, registry) as unknown as { reconcile(signal: AbortSignal): Promise<void> };
  const sync = () => controller.reconcile(new AbortController().signal);
  try {
    for (const [name, date, annotation] of [["old", "2024-01-01", "storageclass.beta.kubernetes.io/is-default-class"],
      ["new", "2025-01-01", "storageclass.kubernetes.io/is-default-class"]]) {
      await store.create(classes, { apiVersion: classes.apiVersion, kind: classes.kind, metadata: {
        name, creationTimestamp: date, annotations: { [annotation!]: "true" },
      }, provisioner: "example.csi.test", volumeBindingMode: "WaitForFirstConsumer" });
    }
    await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "worker", labels: { zone: "b" } } });
    for (const zone of ["a", "b"]) {
      await store.create(volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "disk-" + zone, uid: "disk-" + zone },
        spec: { storageClassName: "new", capacity: { storage: "2Gi" }, accessModes: ["ReadWriteOnce"],
          persistentVolumeReclaimPolicy: "Retain", nodeAffinity: { required: { nodeSelectorTerms: [
            { matchExpressions: [{ key: "zone", operator: "In", values: [zone] }] },
          ] } } }, status: { phase: "Available" } });
    }
    const spec = { accessModes: ["ReadWriteOnce"], resources: { requests: { storage: "1Gi" } } };
    for (const [name, extra, annotations] of [["default", {}, {}], ["none", { storageClassName: "" }, {}],
      ["legacy", {}, { "volume.beta.kubernetes.io/storage-class": "old" }]] as const) {
      await store.create(claims, { apiVersion: "v1", kind: "PersistentVolumeClaim",
        metadata: { name, namespace: "ns", uid: name, annotations }, spec: { ...spec, ...extra } });
    }
    await sync();
    assert.equal((await store.get(claims, "ns", "default"))?.status?.phase, "Pending");
    await sync();
    const selected = (await store.get(claims, "ns", "default"))!;
    assert.equal(selected.spec?.storageClassName, "new");
    assert.equal(selected.spec?.volumeName, undefined);
    assert.equal((await store.get(claims, "ns", "none"))?.spec?.storageClassName, "");
    assert.equal((await store.get(claims, "ns", "legacy"))?.spec?.storageClassName, undefined);
    await store.update(claims, { ...selected, metadata: { ...selected.metadata,
      annotations: { ...selected.metadata.annotations, "volume.kubernetes.io/selected-node": "worker" } } });
    await sync();
    const bound = (await store.get(claims, "ns", "default"))!;
    assert.equal(bound.status?.phase, "Bound");
    assert.equal(bound.spec?.volumeName, "disk-b");
    assert.equal((await store.get(volumes, undefined, "disk-a"))?.status?.phase, "Available");
    assert.equal((await store.get(volumes, undefined, "disk-b"))?.status?.phase, "Bound");
  } finally { await store.close(); }
});
