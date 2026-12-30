import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { ResourceRegistry, type ResourceDefinition } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { PersistentVolumeController } from "../../../src/cluster/persistent-volume-controller.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

type ControllerProbe = {
  run(signal: AbortSignal): Promise<void>;
  reconcile(signal: AbortSignal): Promise<void>;
  requestReconcile(signal: AbortSignal): Promise<void>;
  assignDefaultStorageClass(resource: ResourceDefinition, claim: KubernetesObject, storageClassName: string): Promise<void>;
  bindPair(volumeResource: ResourceDefinition, claimResource: ResourceDefinition, volume: KubernetesObject,
    claim: KubernetesObject): Promise<void>;
  reconcileVolumeAttributesClassProtection(resource: ResourceDefinition, classes: KubernetesObject[], volumes: KubernetesObject[],
    claims: KubernetesObject[], signal: AbortSignal): Promise<void>;
  reconcileDeletionProtection(resource: ResourceDefinition, volume: KubernetesObject): Promise<boolean>;
  requestVolumeDeletion(resource: ResourceDefinition, volume: KubernetesObject): Promise<void>;
  deleteVolumeIfPresent(resource: ResourceDefinition, name: string, resourceVersion: string | undefined): Promise<void>;
  reclaimVolume(resource: ResourceDefinition, volume: KubernetesObject): Promise<void>;
  updateVolumePhase(resource: ResourceDefinition, volume: KubernetesObject, phase: string): Promise<KubernetesObject>;
};

function probe(controller: PersistentVolumeController): ControllerProbe {
  return controller as unknown as ControllerProbe;
}

test("reconciliation tolerates a missing optional VolumeAttributesClass resource", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const originalGet = registry.getByPlural.bind(registry);
  registry.getByPlural = (plural, group, version) => plural === "volumeattributesclasses"
    ? undefined
    : originalGet(plural, group, version);
  try {
    const controller = probe(new PersistentVolumeController(store, registry));
    await controller.reconcile(new AbortController().signal);
    const stopped = new AbortController();
    stopped.abort();
    await controller.run(stopped.signal);
  } finally {
    await store.close();
  }
});

test("PV controller exits when a required resource is unavailable", async () => {
  const registry = new ResourceRegistry([]), store = new MemoryObjectStore();
  try {
    const controller = probe(new PersistentVolumeController(store, registry));
    await controller.reconcile(new AbortController().signal);
    await controller.run(new AbortController().signal);
  } finally {
    await store.close();
  }
});

test("VolumeAttributesClass protection tracks references and completes deleting objects", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const classes = registry.getByPlural("volumeattributesclasses", "storage.k8s.io", "v1")!;
  const controller = probe(new PersistentVolumeController(store, registry));
  const finalizer = "kubernetes.io/vac-protection";
  try {
    const referenced: KubernetesObject[] = [];
    for (const [name, finalizers] of [
      ["from-volume", []], ["from-spec", [finalizer]], ["from-status", []], ["from-modify", []],
      ["unused", [finalizer, "example.test/keep"]], ["deleting", [finalizer]], ["stale", [finalizer]],
    ] as const) {
      referenced.push(await store.create(classes, { apiVersion: classes.apiVersion, kind: classes.kind, metadata: {
        name, uid: name === "stale" ? "current" : name + "-uid", ...(finalizers.length === 0 ? {} : { finalizers: [...finalizers] }),
        ...(name === "deleting" ? { deletionTimestamp: "2026-12-01T00:00:00Z" } : {}),
      } }));
    }
    const staleListedVersion = { ...referenced.find((item) => item.metadata.name === "stale")!, metadata: {
      ...referenced.find((item) => item.metadata.name === "stale")!.metadata, uid: "old",
    } };
    const podClaim: KubernetesObject = { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: { name: "claim", namespace: "ns" },
      spec: { volumeAttributesClassName: "from-spec" }, status: { currentVolumeAttributesClassName: "from-status",
        modifyVolumeStatus: { targetVolumeAttributesClassName: "from-modify" } } };

    await controller.reconcileVolumeAttributesClassProtection(classes,
      [...referenced.filter((item) => item.metadata.name !== "stale"), staleListedVersion,
        { apiVersion: classes.apiVersion, kind: classes.kind, metadata: {} }],
      [{ apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "disk" }, spec: { volumeAttributesClassName: "from-volume" } }],
      [podClaim], new AbortController().signal);

    for (const name of ["from-volume", "from-spec", "from-status", "from-modify"]) {
      assert.ok((await store.get(classes, undefined, name))?.metadata.finalizers?.includes(finalizer), name);
    }
    assert.deepEqual((await store.get(classes, undefined, "unused"))?.metadata.finalizers, ["example.test/keep"]);
    assert.equal(await store.get(classes, undefined, "deleting"), undefined);
    assert.deepEqual((await store.get(classes, undefined, "stale"))?.metadata.finalizers, [finalizer]);

    const stopped = new AbortController();
    stopped.abort();
    await controller.reconcileVolumeAttributesClassProtection(classes, referenced, [], [], stopped.signal);
  } finally {
    await store.close();
  }
});

test("failed reconciliation reports the error and stops retrying after abort", async () => {
  const failure = new Error("temporary list failure");
  const store = new class extends MemoryObjectStore {
    private failed = false;
    override async list(...args: Parameters<MemoryObjectStore["list"]>) {
      if (!this.failed) {
        this.failed = true;
        throw failure;
      }
      return super.list(...args);
    }
  }();
  const registry = new ResourceRegistry(), stop = new AbortController(), errors: unknown[] = [];
  try {
    await probe(new PersistentVolumeController(store, registry, { onError: (error) => {
      errors.push(error);
      stop.abort();
    } })).requestReconcile(stop.signal);
    assert.deepEqual(errors, [failure]);
  } finally {
    stop.abort();
    await store.close();
  }
});

test("binding chooses the smallest matching volume and copies its attributes class", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const volumes = registry.getByPlural("persistentvolumes")!;
  const claims = registry.getByPlural("persistentvolumeclaims")!;
  const addVolume = (name: string, storage: string, attributesClass?: string) => store.create(volumes, {
    apiVersion: "v1", kind: "PersistentVolume", metadata: { name, uid: name + "-uid" },
    spec: { storageClassName: "manual", capacity: { storage }, accessModes: ["ReadWriteOnce"],
      persistentVolumeReclaimPolicy: "Retain", ...(attributesClass === undefined ? {} : { volumeAttributesClassName: attributesClass }) },
    status: { phase: "Available" },
  });
  try {
    await addVolume("z-small", "1Gi", "gold");
    await addVolume("large", "2Gi", "gold");
    await addVolume("a-small", "1Gi", "gold");
    await store.create(claims, { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: {
      name: "claim", namespace: "ns", uid: "claim-uid",
    }, spec: { storageClassName: "manual", volumeAttributesClassName: "gold", accessModes: ["ReadWriteOnce"],
      resources: { requests: { storage: "1Gi" } } },
    status: { phase: "Pending" } });

    await probe(new PersistentVolumeController(store, registry)).reconcile(new AbortController().signal);

    const claim = await store.get(claims, "ns", "claim");
    assert.equal(claim?.spec?.volumeName, "a-small");
    assert.equal(claim?.status?.currentVolumeAttributesClassName, "gold");
  } finally {
    await store.close();
  }
});

test("reclaim updates a volume with an incomplete claim reference", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const volumes = registry.getByPlural("persistentvolumes")!;
  try {
    await store.create(volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "stale", uid: "stale-uid" },
      spec: { claimRef: { uid: "old-claim-uid" }, persistentVolumeReclaimPolicy: "Retain" },
      status: { phase: "Bound" } });

    await probe(new PersistentVolumeController(store, registry)).reconcile(new AbortController().signal);

    assert.equal((await store.get(volumes, undefined, "stale"))?.status?.phase, "Released");
  } finally {
    await store.close();
  }
});

test("deletion protection removes its finalizer from a retained deleting volume", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const volumes = registry.getByPlural("persistentvolumes")!;
  try {
    const volume = await store.create(volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: {
      name: "retained", uid: "retained-uid", deletionTimestamp: "2026-12-01T00:00:00Z",
      finalizers: ["kubernetes.io/pv-controller"],
      annotations: { "pv.kubernetes.io/provisioned-by": "kubernetes.io/host-path" },
    }, spec: { persistentVolumeReclaimPolicy: "Retain" } });

    assert.equal(await probe(new PersistentVolumeController(store, registry)).reconcileDeletionProtection(volumes, volume), true);
    assert.equal(await store.get(volumes, undefined, "retained"), undefined);
  } finally {
    await store.close();
  }
});

test("volume deletion waits on finalizers and treats an already missing volume as complete", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const volumes = registry.getByPlural("persistentvolumes")!;
  const controller = probe(new PersistentVolumeController(store, registry));
  try {
    const held = await store.create(volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: {
      name: "held", uid: "held-uid", finalizers: ["example.test/hold"],
    }, spec: {} });
    await controller.requestVolumeDeletion(volumes, held);
    const deleting = await store.get(volumes, undefined, "held");
    assert.ok(deleting?.metadata.deletionTimestamp);
    assert.deepEqual(deleting?.metadata.finalizers, ["example.test/hold"]);

    await controller.deleteVolumeIfPresent(volumes, "already-gone", undefined);
    const noFinalizers = await store.create(volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: {
      name: "deleting", uid: "deleting-uid", deletionTimestamp: "2026-12-01T00:00:00Z",
    }, spec: {} });
    await controller.requestVolumeDeletion(volumes, noFinalizers);
    assert.equal(await store.get(volumes, undefined, "deleting"), undefined);
  } finally {
    await store.close();
  }
});

test("PV finalizer cleanup preserves unrelated annotations when unbinding a displaced volume", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const volumes = registry.getByPlural("persistentvolumes")!;
  const claims = registry.getByPlural("persistentvolumeclaims")!;
  try {
    await store.create(claims, { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: {
      name: "claim", namespace: "ns", uid: "claim-uid",
    }, spec: { volumeName: "new-volume" }, status: { phase: "Bound" } });
    await store.create(volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "old-volume", uid: "old-volume-uid",
      annotations: { "pv.kubernetes.io/bound-by-controller": "yes", "example.test/keep": "yes" } },
    spec: { persistentVolumeReclaimPolicy: "Retain", claimRef: { name: "claim", namespace: "ns", uid: "claim-uid" } },
    status: { phase: "Bound" } });

    await probe(new PersistentVolumeController(store, registry)).reconcile(new AbortController().signal);

    const oldVolume = await store.get(volumes, undefined, "old-volume");
    assert.deepEqual(oldVolume?.metadata.annotations, { "example.test/keep": "yes" });
    assert.equal((oldVolume?.spec?.claimRef as { uid?: string } | undefined)?.uid, undefined);
  } finally {
    await store.close();
  }
});

test("missing volume deletion is ignored only for NotFound errors", async () => {
  const registry = new ResourceRegistry(), volume = registry.getByPlural("persistentvolumes")!;
  const store = new class extends MemoryObjectStore {
    override async delete(..._args: Parameters<MemoryObjectStore["delete"]>): Promise<never> {
      throw new ApiError("Conflict", "changed");
    }
  }();
  const controller = probe(new PersistentVolumeController(store, registry));
  try {
    await assert.rejects(controller.deleteVolumeIfPresent(volume, "changed", "1"), /changed/);
  } finally {
    await store.close();
  }
});

test("PV controller ignores objects without identity and stale no-op updates", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const volumes = registry.getByPlural("persistentvolumes")!;
  const claims = registry.getByPlural("persistentvolumeclaims")!;
  const controller = probe(new PersistentVolumeController(store, registry));
  const incomplete: KubernetesObject = { apiVersion: "v1", kind: "PersistentVolume", metadata: {} };
  const missing: KubernetesObject = { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "missing", uid: "old" } };
  try {
    await controller.assignDefaultStorageClass(claims, incomplete, "fast");
    await controller.assignDefaultStorageClass(claims, { ...incomplete, metadata: { name: "claim" } }, "fast");
    await controller.assignDefaultStorageClass(claims, {
      ...incomplete, metadata: { name: "claim", namespace: "ns" },
    }, "fast");
    assert.equal(await controller.updateVolumePhase(volumes, incomplete, "Released"), incomplete);
    assert.equal(await controller.updateVolumePhase(volumes, missing, "Released"), missing);
    await controller.requestVolumeDeletion(volumes, incomplete);
    await controller.requestVolumeDeletion(volumes, missing);
    await controller.bindPair(volumes, claims, incomplete, incomplete);
    await controller.bindPair(volumes, claims, missing, missing);
    await controller.reclaimVolume(volumes, incomplete);
    await controller.reclaimVolume(volumes, missing);

    const retained = await store.create(volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: {
      name: "retained", uid: "retained-uid",
    }, spec: { persistentVolumeReclaimPolicy: "Retain" } });
    await controller.reclaimVolume(volumes, retained);
    assert.equal((await store.get(volumes, undefined, "retained"))?.metadata.deletionTimestamp, undefined);
  } finally {
    await store.close();
  }
});

test("PV binding prefers the matching claim reference and leaves a deleting claim reservation alone", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const volumes = registry.getByPlural("persistentvolumes")!;
  const claims = registry.getByPlural("persistentvolumeclaims")!;
  const makeClaim = (name: string, uid: string, volumeName?: string, deleting = false): KubernetesObject => ({
    apiVersion: "v1", kind: "PersistentVolumeClaim",
    metadata: { name, namespace: "ns", uid, ...(deleting ? { deletionTimestamp: "2026-12-01T00:00:00Z" } : {}) },
    spec: { storageClassName: "manual", accessModes: ["ReadWriteOnce"], resources: { requests: { storage: "1Gi" } },
      ...(volumeName === undefined ? {} : { volumeName }) },
    status: { phase: "Pending" },
  });
  try {
    await store.create(claims, makeClaim("claim", "claim-uid"));
    await store.create(claims, makeClaim("other", "other-uid", "occupied"));
    await store.create(claims, makeClaim("deleting", "deleting-uid", "occupied", true));
    const volume = (name: string, claimRef?: Record<string, unknown>) => ({
      apiVersion: "v1", kind: "PersistentVolume", metadata: { name, uid: name + "-uid" },
      spec: { storageClassName: "manual", capacity: { storage: "2Gi" }, accessModes: ["ReadWriteOnce"],
        persistentVolumeReclaimPolicy: "Retain", ...(claimRef === undefined ? {} : { claimRef }) },
      status: { phase: "Available" },
    } satisfies KubernetesObject);
    await store.create(volumes, volume("occupied"));
    await store.create(volumes, volume("reserved", { name: "claim", namespace: "ns", uid: "claim-uid" }));

    await probe(new PersistentVolumeController(store, registry)).reconcile(new AbortController().signal);

    assert.equal((await store.get(claims, "ns", "claim"))?.spec?.volumeName, "reserved");
    assert.equal((await store.get(claims, "ns", "other"))?.spec?.volumeName, "occupied");
    assert.equal((await store.get(claims, "ns", "deleting"))?.spec?.volumeName, "occupied");
    const reservedReference = (await store.get(volumes, undefined, "reserved"))?.spec?.claimRef as { uid?: string } | undefined;
    assert.equal(reservedReference?.uid, "claim-uid");
  } finally {
    await store.close();
  }
});
