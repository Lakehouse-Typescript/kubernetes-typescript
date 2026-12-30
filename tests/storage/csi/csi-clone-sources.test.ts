import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry, type ResourceDefinition } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { CsiControllerManager } from "../../../src/cluster/csi-controller-manager.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

type Message = Record<string, unknown>;
function claim(name: string, namespace = "ns", spec: Message = {}): KubernetesObject {
  return { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: { name, namespace, uid: name + "-uid" },
    spec: { resources: { requests: { storage: "2Gi" } }, ...spec } };
}

function fixture() {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const claims = registry.getByPlural("persistentvolumeclaims")!, volumes = registry.getByPlural("persistentvolumes")!;
  const manager = new CsiControllerManager(store, registry);
  const internal = manager as unknown as {
    claimDataSource(spec: Message, namespace: string): unknown;
    resolveCloneVolumeSource(claim: KubernetesObject, source: { namespace: string; name: string }, driver: string): Promise<unknown>;
    resolveSnapshotVolumeSource(claim: KubernetesObject, source: { namespace: string; name: string }, driver: string): Promise<unknown>;
    reconcileCloneSourceProtections(resource: ResourceDefinition, claims: KubernetesObject[], signal: AbortSignal): Promise<void>;
    ensureSourceProtection(resource: ResourceDefinition, namespace: string, name: string, uid: string, finalizer: string): Promise<void>;
  };
  return { registry, store, claims, volumes, internal };
}

test("CSI resolves matching clone data sources and reports inconsistent references", () => {
  const f = fixture();
  const source = { kind: "PersistentVolumeClaim", name: "original" };
  assert.equal(f.internal.claimDataSource({}, "ns"), undefined);
  assert.deepEqual(f.internal.claimDataSource({ dataSource: source, dataSourceRef: source }, "ns"),
    { kind: "clone", namespace: "ns", name: "original" });
  assert.deepEqual(f.internal.claimDataSource({ dataSourceRef: { ...source, namespace: "other" } }, "ns"),
    { kind: "clone", namespace: "other", name: "original" });
  assert.deepEqual(f.internal.claimDataSource({ dataSource: { kind: "Other", name: "source" } }, "ns"), { kind: "unsupported" });
  assert.throws(() => f.internal.claimDataSource({ dataSource: source, dataSourceRef: { ...source, namespace: "other" } }, "ns"), /namespace requires/);
  assert.throws(() => f.internal.claimDataSource({ dataSource: source, dataSourceRef: { ...source, name: "other" } }, "ns"), /same object/);
  assert.throws(() => f.internal.claimDataSource({ dataSource: { kind: "VolumeSnapshot", name: "snap" } }, "ns"), /apiGroup/);
  assert.throws(() => f.internal.claimDataSource({ dataSource: { kind: "PersistentVolumeClaim" } }, "ns"), /requires a name/);
  assert.throws(() => f.internal.claimDataSource({ dataSourceRef: { ...source, namespace: 1 } }, "ns"), /namespace name/);
});

test("CSI clone resolution checks binding, driver, size and source protection", async () => {
  const f = fixture(), target = claim("copy"), source = { namespace: "ns", name: "original" }, driver = "example.csi";
  try {
    assert.equal(await f.internal.resolveCloneVolumeSource(target, source, driver), undefined);
    let original = await f.store.create(f.claims, claim("original", "ns", { volumeName: "pv" }));
    assert.equal(await f.internal.resolveCloneVolumeSource(target, source, driver), undefined);
    original = await f.store.update(f.claims, { ...original, status: { phase: "Bound" } }, original.metadata.resourceVersion);
    const volume = await f.store.create(f.volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "pv" },
      spec: { volumeMode: "Filesystem", claimRef: { name: "original", namespace: "ns", uid: "original-uid" },
        csi: { driver, volumeHandle: "handle" } }, status: { phase: "Bound" } });
    const resolved = await f.internal.resolveCloneVolumeSource(target, source, driver) as Message;
    assert.equal(resolved.volumeHandle, "handle");
    assert.equal(resolved.uid, "original-uid");
    await assert.rejects(f.internal.resolveCloneVolumeSource(target, source, "other.csi"), /must use CSI driver/);
    await assert.rejects(f.internal.resolveCloneVolumeSource(claim("copy", "ns", { volumeMode: "Block" }), source, driver), /same volume mode/);
    await assert.rejects(f.internal.resolveCloneVolumeSource(claim("copy", "ns", { resources: { requests: { storage: "1Gi" } } }), source, driver), /at least/);
    await assert.rejects(f.internal.resolveCloneVolumeSource(claim("copy", "other"), source, driver), /ReferenceGrant/);
    await f.internal.ensureSourceProtection(f.claims, "ns", "original", "original-uid", "example.com/protection");
    await assert.rejects(f.internal.ensureSourceProtection(f.claims, "ns", "original", "wrong", "example.com/protection"), /changed/);
    await f.store.update(f.volumes, { ...volume, spec: { ...volume.spec, claimRef: { name: "other", namespace: "ns", uid: "other" } } });
    await assert.rejects(f.internal.resolveCloneVolumeSource(target, source, driver), /different claim/);
    original = (await f.store.get(f.claims, "ns", "original"))!;
    await f.store.update(f.claims, { ...original, metadata: { ...original.metadata, deletionTimestamp: "2026-01-01T00:00:00Z" } });
    await assert.rejects(f.internal.resolveCloneVolumeSource(target, source, driver), /being deleted/);
  } finally { await f.store.close(); }
});

test("CSI clone resolution waits for a missing, deleting or unbound source volume", async () => {
  const scenarios: Array<{
    name: string;
    createVolume: boolean;
    deletionTimestamp?: string;
    phase?: string;
  }> = [
    { name: "missing", createVolume: false },
    { name: "deleting", createVolume: true, deletionTimestamp: "2026-12-22T00:00:00Z", phase: "Bound" },
    { name: "unbound", createVolume: true, phase: "Available" },
  ];
  for (const scenario of scenarios) {
    const f = fixture();
    const sourceName = "original-" + scenario.name;
    const source = { namespace: "ns", name: sourceName };
    try {
      await f.store.create(f.claims, claim(sourceName, "ns", { volumeName: "pv-" + scenario.name }));
      const sourceClaim = (await f.store.get(f.claims, "ns", sourceName))!;
      await f.store.update(f.claims, { ...sourceClaim, status: { phase: "Bound" } }, sourceClaim.metadata.resourceVersion);
      if (scenario.createVolume) {
        await f.store.create(f.volumes, {
          apiVersion: "v1", kind: "PersistentVolume",
          metadata: { name: "pv-" + scenario.name, ...(scenario.deletionTimestamp === undefined ? {} : { deletionTimestamp: scenario.deletionTimestamp }) },
          spec: { claimRef: { name: sourceName, namespace: "ns", uid: sourceName + "-uid" }, csi: {
            driver: "example.csi", volumeHandle: "handle-" + scenario.name,
          } },
          status: { phase: scenario.phase },
        });
      }

      assert.equal(await f.internal.resolveCloneVolumeSource(claim("copy"), source, "example.csi"), undefined, scenario.name);
    } finally {
      await f.store.close();
    }
  }
});

test("CSI clone resolution treats omitted volume modes as Filesystem", async () => {
  const f = fixture();
  const source = { namespace: "ns", name: "original" };
  try {
    const original = await f.store.create(f.claims, claim("original", "ns", { volumeName: "disk" }));
    await f.store.update(f.claims, { ...original, status: { phase: "Bound" } }, original.metadata.resourceVersion);
    await f.store.create(f.volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "disk" },
      spec: { claimRef: { name: "original", namespace: "ns", uid: "original-uid" },
        csi: { driver: "example.csi", volumeHandle: "disk-handle" } }, status: { phase: "Bound" } });

    const resolved = await f.internal.resolveCloneVolumeSource(claim("copy"), source, "example.csi") as Message;
    assert.equal(resolved.volumeHandle, "disk-handle");
  } finally {
    await f.store.close();
  }
});

test("CSI clone resolution handles absent optional claim and volume fields", async () => {
  const f = fixture();
  const driver = "example.csi";
  const target = (name: string): KubernetesObject => ({
    apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: { name, namespace: "ns", uid: name + "-uid" },
  });
  try {
    await f.store.create(f.claims, { apiVersion: "v1", kind: "PersistentVolumeClaim",
      metadata: { name: "no-spec", namespace: "ns", uid: "no-spec-uid" }, status: { phase: "Bound" } });
    assert.equal(await f.internal.resolveCloneVolumeSource(target("copy"), { namespace: "ns", name: "no-spec" }, driver), undefined);
    await f.store.create(f.claims, claim("empty-volume-name", "ns", { volumeName: "" }));
    const emptyName = (await f.store.get(f.claims, "ns", "empty-volume-name"))!;
    await f.store.update(f.claims, { ...emptyName, status: { phase: "Bound" } }, emptyName.metadata.resourceVersion);
    assert.equal(await f.internal.resolveCloneVolumeSource(target("copy"), { namespace: "ns", name: "empty-volume-name" }, driver), undefined);

    await f.store.create(f.claims, claim("missing-volume-spec", "ns", { volumeName: "missing-spec" }));
    const malformedSource = (await f.store.get(f.claims, "ns", "missing-volume-spec"))!;
    await f.store.update(f.claims, { ...malformedSource, status: { phase: "Bound" } }, malformedSource.metadata.resourceVersion);
    await f.store.create(f.volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "missing-spec" },
      status: { phase: "Bound" } });
    await assert.rejects(f.internal.resolveCloneVolumeSource(target("copy"),
      { namespace: "ns", name: "missing-volume-spec" }, driver), /different claim/);

    await f.store.create(f.claims, claim("no-csi", "ns", { volumeName: "plain-pv" }));
    const noCsi = (await f.store.get(f.claims, "ns", "no-csi"))!;
    await f.store.update(f.claims, { ...noCsi, status: { phase: "Bound" } }, noCsi.metadata.resourceVersion);
    await f.store.create(f.volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "plain-pv" },
      spec: { claimRef: { name: "no-csi", namespace: "ns", uid: "no-csi-uid" } }, status: { phase: "Bound" } });
    await assert.rejects(f.internal.resolveCloneVolumeSource(target("copy"), { namespace: "ns", name: "no-csi" }, driver), /must use CSI driver/);

    await f.store.create(f.claims, { apiVersion: "v1", kind: "PersistentVolumeClaim",
      metadata: { name: "no-target-spec", namespace: "ns", uid: "no-target-spec-uid" },
      spec: { volumeName: "target-pv" }, status: { phase: "Bound" } });
    await f.store.create(f.volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "target-pv" },
      spec: { claimRef: { name: "no-target-spec", namespace: "ns", uid: "no-target-spec-uid" },
        csi: { driver, volumeHandle: "target-handle" } }, status: { phase: "Bound" } });
    await assert.rejects(f.internal.resolveCloneVolumeSource(target("copy"),
      { namespace: "ns", name: "no-target-spec" }, driver), /at least the source request/);
    await assert.rejects(f.internal.resolveCloneVolumeSource({ apiVersion: "v1", kind: "PersistentVolumeClaim",
      metadata: { name: "copy" }, spec: {} }, { namespace: "ns", name: "no-spec" }, driver), /ReferenceGrant/);
  } finally {
    await f.store.close();
  }
});

test("CSI snapshot restore uses the snapshot size when its content omits restore size", async () => {
  const f = fixture(), group = "snapshot.storage.k8s.io";
  for (const [plural, kind, scope] of [
    ["volumesnapshots", "VolumeSnapshot", "Namespaced"],
    ["volumesnapshotcontents", "VolumeSnapshotContent", "Cluster"],
  ] as const) {
    if (f.registry.getByPlural(plural, group, "v1") !== undefined) continue;
    f.registry.registerCustomResourceDefinition({ apiVersion: "apiextensions.k8s.io/v1", kind: "CustomResourceDefinition",
      metadata: { name: plural + "." + group }, spec: { group, scope, names: { plural, kind }, versions: [{ name: "v1",
        served: true, storage: true, schema: { openAPIV3Schema: { type: "object", "x-kubernetes-preserve-unknown-fields": true } },
      }] } });
  }
  const snapshots = f.registry.getByPlural("volumesnapshots", group, "v1")!;
  const contents = f.registry.getByPlural("volumesnapshotcontents", group, "v1")!;
  try {
    await f.store.create(snapshots, { apiVersion: group + "/v1", kind: "VolumeSnapshot", metadata: {
      name: "original", namespace: "ns", uid: "snapshot-uid",
    }, status: { readyToUse: true, boundVolumeSnapshotContentName: "content", restoreSize: "3Gi" } });
    await f.store.create(contents, { apiVersion: group + "/v1", kind: "VolumeSnapshotContent", metadata: { name: "content" },
      spec: { driver: "example.csi", volumeSnapshotRef: { name: "original", namespace: "ns", uid: "snapshot-uid" } },
      status: { readyToUse: true, snapshotHandle: "snapshot-handle" } });

    await assert.rejects(f.internal.resolveSnapshotVolumeSource(claim("restore"), { namespace: "ns", name: "original" }, "example.csi"),
      /storage request is smaller than the snapshot restore size/);
  } finally { await f.store.close(); }
});

test("clone source protection remains until the destination is bound", async () => {
  const f = fixture(), finalizer = "provisioner.storage.kubernetes.io/cloning-protection";
  try {
    const source = await f.store.create(f.claims, { ...claim("original"), metadata: {
      ...claim("original").metadata, finalizers: [finalizer, "example.com/keep"],
    } });
    let copy = await f.store.create(f.claims, claim("copy", "ns", { dataSource: { kind: "PersistentVolumeClaim", name: "original" } }));
    const signal = new AbortController().signal;
    await f.internal.reconcileCloneSourceProtections(f.claims, [source, copy], signal);
    assert.ok((await f.store.get(f.claims, "ns", "original"))?.metadata.finalizers?.includes(finalizer));
    copy = await f.store.update(f.claims, { ...copy, status: { phase: "Bound" } }, copy.metadata.resourceVersion);
    await f.internal.reconcileCloneSourceProtections(f.claims, [source, copy], signal);
    assert.deepEqual((await f.store.get(f.claims, "ns", "original"))?.metadata.finalizers, ["example.com/keep"]);
  } finally { await f.store.close(); }
});

test("snapshot source protection remains through restore and releases after binding", async () => {
  const f = fixture();
  const group = "snapshot.storage.k8s.io", finalizer = "provisioner.storage.kubernetes.io/volumesnapshot-as-source-protection";
  f.registry.registerCustomResourceDefinition({ apiVersion: "apiextensions.k8s.io/v1", kind: "CustomResourceDefinition",
    metadata: { name: "volumesnapshots." + group }, spec: { group, scope: "Namespaced",
      names: { plural: "volumesnapshots", kind: "VolumeSnapshot" }, versions: [{ name: "v1", served: true, storage: true,
        schema: { openAPIV3Schema: { type: "object", "x-kubernetes-preserve-unknown-fields": true } } }] } });
  const snapshots = f.registry.getByPlural("volumesnapshots", group, "v1")!;
  const manager = new CsiControllerManager(f.store, f.registry) as unknown as {
    reconcileSnapshotSourceProtections(resource: ResourceDefinition, snapshots: KubernetesObject[], claims: KubernetesObject[], signal: AbortSignal): Promise<void>;
  };
  try {
    const snapshot = await f.store.create(snapshots, { apiVersion: group + "/v1", kind: "VolumeSnapshot",
      metadata: { name: "original", namespace: "ns", uid: "snapshot-uid", finalizers: [finalizer] } });
    let restore = await f.store.create(f.claims, claim("restore", "ns", {
      dataSource: { apiGroup: group, kind: "VolumeSnapshot", name: "original" },
    }));
    const signal = new AbortController().signal;
    await manager.reconcileSnapshotSourceProtections(snapshots, [snapshot], [restore], signal);
    assert.deepEqual((await f.store.get(snapshots, "ns", "original"))?.metadata.finalizers, [finalizer]);
    restore = await f.store.update(f.claims, { ...restore, status: { phase: "Bound" } }, restore.metadata.resourceVersion);
    await manager.reconcileSnapshotSourceProtections(snapshots, [snapshot], [restore], signal);
    assert.equal((await f.store.get(snapshots, "ns", "original"))?.metadata.finalizers, undefined);
  } finally { await f.store.close(); }
});
