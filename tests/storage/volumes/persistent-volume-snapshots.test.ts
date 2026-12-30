import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry, type ResourceDefinition } from "../../../src/api/resources.js";
import { PersistentVolumeController } from "../../../src/cluster/persistent-volume-controller.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";
import type { StoreListOptions, StoreListProjection } from "../../../src/storage/object-store.js";

class CountingStore extends MemoryObjectStore {
  gets: Record<string, number> = {};
  lists: Record<string, number> = {};
  override async list(resource: ResourceDefinition, namespace?: string, projection?: StoreListProjection, options?: StoreListOptions) {
    this.lists[resource.plural] = (this.lists[resource.plural] ?? 0) + 1;
    return super.list(resource, namespace, projection, options);
  }
  override async get(resource: ResourceDefinition, namespace: string | undefined, name: string) {
    this.gets[resource.plural] = (this.gets[resource.plural] ?? 0) + 1;
    return super.get(resource, namespace, name);
  }
}

function fixture() {
  const registry = new ResourceRegistry(), store = new CountingStore(0), errors: unknown[] = [];
  const volumes = registry.getByPlural("persistentvolumes", "", "v1")!;
  const claims = registry.getByPlural("persistentvolumeclaims", "", "v1")!;
  const controller = new PersistentVolumeController(store, registry, { onError: (error) => errors.push(error) }) as unknown as {
    reconcile(signal: AbortSignal): Promise<void>;
  };
  async function boundPair() {
    await store.create(volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "volume", uid: "volume-uid",
      annotations: { "pv.kubernetes.io/bound-by-controller": "yes" } }, spec: { storageClassName: "fast", volumeAttributesClassName: "gold",
      capacity: { storage: "1Gi" }, accessModes: ["ReadWriteOnce"], persistentVolumeReclaimPolicy: "Retain",
      claimRef: { apiVersion: "v1", kind: "PersistentVolumeClaim", namespace: "ns", name: "claim", uid: "claim-uid" } }, status: { phase: "Bound" } });
    await store.create(claims, { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: { namespace: "ns", name: "claim", uid: "claim-uid",
      annotations: { "pv.kubernetes.io/bind-completed": "yes", "pv.kubernetes.io/bound-by-controller": "yes" } },
    spec: { volumeName: "volume", storageClassName: "fast", volumeAttributesClassName: "gold", accessModes: ["ReadWriteOnce"],
      resources: { requests: { storage: "1Gi" } } }, status: { phase: "Bound", accessModes: ["ReadWriteOnce"],
      capacity: { storage: "1Gi" }, currentVolumeAttributesClassName: "gold" } });
  }
  return { store, errors, volumes, claims, boundPair, reconcile: () => controller.reconcile(new AbortController().signal) };
}

test("bound volume pairs use snapshots and refresh changed binding fields", async () => {
  const f = fixture();
  try {
    await f.boundPair();
    await f.reconcile();
    assert.deepEqual(f.errors, []);
    assert.deepEqual(f.store.gets, {});
    assert.equal(f.store.lists.persistentvolumes, 1);
    assert.equal(f.store.lists.persistentvolumeclaims, 1);
    const volume = (await f.store.get(f.volumes, undefined, "volume"))!;
    await f.store.update(f.volumes, { ...volume, status: { phase: "Available" } }, volume.metadata.resourceVersion);
    const claim = (await f.store.get(f.claims, "ns", "claim"))!;
    await f.store.update(f.claims, { ...claim, metadata: { ...claim.metadata, annotations: {} },
      status: { phase: "Pending", accessModes: [], capacity: {} } }, claim.metadata.resourceVersion);
    f.store.gets = {};
    f.store.lists = {};
    await f.reconcile();
    assert.equal(f.store.gets.persistentvolumes, 1);
    assert.equal(f.store.gets.persistentvolumeclaims, 1);
    assert.equal(f.store.lists.persistentvolumes, 2);
    assert.equal(f.store.lists.persistentvolumeclaims, 2);
    const updated = (await f.store.get(f.claims, "ns", "claim"))!;
    assert.equal(updated.status?.phase, "Bound");
    assert.equal(updated.status?.currentVolumeAttributesClassName, "gold");
    assert.equal(updated.metadata.annotations?.["pv.kubernetes.io/bind-completed"], "yes");
    assert.equal((await f.store.get(f.volumes, undefined, "volume"))?.status?.phase, "Bound");
    f.store.gets = {};
    await f.reconcile();
    assert.deepEqual(f.store.gets, {});
    assert.deepEqual(f.errors, []);
  } finally { await f.store.close(); }
});

test("unbound claims preserve volumes reserved by other claims", async () => {
  const f = fixture();
  try {
    for (const [name, capacity] of [["reserved", "1Gi"], ["free", "2Gi"]]) {
      await f.store.create(f.volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: { name, uid: `${name}-uid` },
        spec: { storageClassName: "fast", capacity: { storage: capacity }, accessModes: ["ReadWriteOnce"], persistentVolumeReclaimPolicy: "Retain" },
        status: { phase: "Available" } });
    }
    for (const name of ["a-pending", "z-reserved"]) {
      await f.store.create(f.claims, { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: { namespace: "ns", name, uid: name },
        spec: { storageClassName: "fast", accessModes: ["ReadWriteOnce"], resources: { requests: { storage: "1Gi" } },
          ...(name === "z-reserved" ? { volumeName: "reserved" } : {}) }, status: { phase: "Pending" } });
    }
    await f.reconcile();
    assert.deepEqual(f.errors, []);
    assert.equal((await f.store.get(f.claims, "ns", "a-pending"))?.spec?.volumeName, "free");
    assert.equal((await f.store.get(f.claims, "ns", "z-reserved"))?.spec?.volumeName, "reserved");
  } finally { await f.store.close(); }
});
