import assert from "node:assert/strict";
import test from "node:test";
import type { KubernetesObject } from "../src/api/types.js";
import {
  nodeVolumeLimitsAllow, volumePreFilterAllows, volumeRestrictionsAllow, volumeZoneAllows, type VolumeSchedulingState,
} from "../src/scheduler/scheduler-volume-filters.js";

const driver = "example.csi.test";
function object(kind: string, name: string, fields: Record<string, unknown> = {}): KubernetesObject {
  return { apiVersion: "v1", kind, metadata: { name, namespace: "app", uid: name }, ...fields };
}
function pod(name: string, volumes: Record<string, unknown>[], nodeName?: string): KubernetesObject {
  return object("Pod", name, { spec: { volumes, ...(nodeName === undefined ? {} : { nodeName }) } });
}
function state(): VolumeSchedulingState {
  return { claimsByKey: new Map(), volumesByName: new Map(), storageClassesByName: new Map(),
    csiDriversByName: new Map(), csiNodesByName: new Map(), volumeAttachments: [] };
}
function addClaim(s: VolumeSchedulingState, name: string, volumeName: string, modes = ["ReadWriteOnce"]) {
  const claim = object("PersistentVolumeClaim", name, { spec: { volumeName, accessModes: modes } });
  claim.metadata.annotations = { "pv.kubernetes.io/bind-completed": "yes" };
  s.claimsByKey.set("app/" + name, claim);
  return claim;
}
function addVolume(s: VolumeSchedulingState, name: string, handle: string) {
  const volume = object("PersistentVolume", name, { spec: { csi: { driver, volumeHandle: handle } } });
  s.volumesByName.set(name, volume);
  return volume;
}
const claimVolume = (name: string) => ({ name, persistentVolumeClaim: { claimName: name } });

test("volume prefilter waits for binding and verifies ephemeral claim ownership", () => {
  const s = state(), filters = { binding: true, restrictions: true, zone: true };
  const consumer = pod("web", [claimVolume("data")]);
  assert.equal(volumePreFilterAllows(consumer, s, filters), false);
  const claim = object("PersistentVolumeClaim", "data", { spec: { storageClassName: "local" } });
  s.claimsByKey.set("app/data", claim);
  assert.equal(volumePreFilterAllows(consumer, s, filters), false);
  s.storageClassesByName.set("local", object("StorageClass", "local", { volumeBindingMode: "WaitForFirstConsumer" }));
  assert.equal(volumePreFilterAllows(consumer, s, filters), true);
  claim.spec!.volumeName = "disk";
  assert.equal(volumePreFilterAllows(consumer, s, filters), false);
  claim.metadata.annotations = { "pv.kubernetes.io/bind-completed": "yes" };
  assert.equal(volumePreFilterAllows(consumer, s, filters), false);
  addVolume(s, "disk", "handle");
  assert.equal(volumePreFilterAllows(consumer, s, filters), true);
  claim.metadata.deletionTimestamp = "2026-01-01T00:00:00Z";
  assert.equal(volumePreFilterAllows(consumer, s, filters), false);

  const ephemeral = pod("temp", [{ name: "scratch", ephemeral: { volumeClaimTemplate: {} } }]);
  const scratch = addClaim(s, "temp-scratch", "scratch-disk");
  addVolume(s, "scratch-disk", "scratch-handle");
  scratch.metadata.ownerReferences = [{ apiVersion: "v1", kind: "Pod", name: "temp", uid: "other", controller: true }];
  assert.equal(volumePreFilterAllows(ephemeral, s, filters), false);
  scratch.metadata.ownerReferences[0]!.uid = "temp";
  assert.equal(volumePreFilterAllows(ephemeral, s, filters), true);

  const defaultNamespacePod = object("Pod", "default-pod", {
    metadata: { name: "default-pod" }, spec: { volumes: [claimVolume("default-data")] },
  });
  const defaultNamespaceClaim = object("PersistentVolumeClaim", "default-data", { spec: { storageClassName: "local" } });
  s.claimsByKey.set("default/default-data", defaultNamespaceClaim);
  assert.equal(volumePreFilterAllows(defaultNamespacePod, s, { binding: true, restrictions: false, zone: false }), true);
  const skippedUnboundClaim = pod("unchecked", [claimVolume("missing")]);
  assert.equal(volumePreFilterAllows(skippedUnboundClaim, s, { binding: false, restrictions: false, zone: false }), true);
  const immediateClaim = object("PersistentVolumeClaim", "immediate", { spec: { storageClassName: "immediate" } });
  s.claimsByKey.set("app/immediate", immediateClaim);
  s.storageClassesByName.set("immediate", object("StorageClass", "immediate", { volumeBindingMode: "Immediate" }));
  assert.equal(volumePreFilterAllows(pod("immediate", [claimVolume("immediate")]), s,
    { binding: false, restrictions: false, zone: true }), false);
});

test("volume prefilter waits for default storage class assignment but respects an explicit empty class", () => {
  const s = state();
  s.storageClassesByName.set("default-fast", object("StorageClass", "default-fast", {
    metadata: { name: "default-fast", annotations: { "storageclass.kubernetes.io/is-default-class": "true" } },
    volumeBindingMode: "WaitForFirstConsumer",
  }));
  const filters = { binding: true, restrictions: false, zone: true };
  const unassigned = object("PersistentVolumeClaim", "data", { spec: { accessModes: ["ReadWriteOnce"] } });
  s.claimsByKey.set("app/data", unassigned);
  assert.equal(volumePreFilterAllows(pod("consumer", [claimVolume("data")]), s, filters), true);

  const explicitEmpty = object("PersistentVolumeClaim", "opt-out", { spec: { storageClassName: "" } });
  s.claimsByKey.set("app/opt-out", explicitEmpty);
  assert.equal(volumePreFilterAllows(pod("opt-out", [claimVolume("opt-out")]), s, filters), false);

  const legacyClass = object("PersistentVolumeClaim", "legacy-class", {
    metadata: { name: "legacy-class", namespace: "app", annotations: { "volume.beta.kubernetes.io/storage-class": "default-fast" } },
    spec: {},
  });
  s.claimsByKey.set("app/legacy-class", legacyClass);
  assert.equal(volumePreFilterAllows(pod("legacy", [claimVolume("legacy-class")]), s, filters), true);
});

test("volume zone and exclusive access filters honor existing placement", () => {
  const s = state();
  addClaim(s, "data", "disk", ["ReadWriteOncePod"]);
  const volume = addVolume(s, "disk", "handle");
  volume.metadata.labels = { "failure-domain.beta.kubernetes.io/zone": "east__north" };
  const east = object("Node", "east", { metadata: { name: "east", labels: { "topology.kubernetes.io/zone": "east" } } });
  const west = object("Node", "west", { metadata: { name: "west", labels: { "topology.kubernetes.io/zone": "west" } } });
  const consumer = pod("new", [claimVolume("data")]);
  assert.equal(volumeZoneAllows(consumer, east, s), true);
  assert.equal(volumeZoneAllows(consumer, west, s), false);
  const existing = pod("old", [claimVolume("data")], "east");
  assert.equal(volumeRestrictionsAllow(consumer, "west", [existing], s), false);
  const otherNamespace = structuredClone(existing);
  otherNamespace.metadata.namespace = "other";
  assert.equal(volumeRestrictionsAllow(consumer, "west", [otherNamespace], s), true);
  const inline = pod("inline", [{ name: "disk", iscsi: { iqn: "iqn.example:disk" } }]);
  const inUse = pod("using", [{ name: "disk", iscsi: { iqn: "iqn.example:disk" } }], "east");
  assert.equal(volumeRestrictionsAllow(inline, "east", [inUse], s), false);
  assert.equal(volumeRestrictionsAllow(inline, "west", [inUse], s), true);
});

test("inline volume restrictions honor provider identifiers and read-only modes", () => {
  const s = state();
  const conflicts = (left: Record<string, unknown>, right: Record<string, unknown>) =>
    !volumeRestrictionsAllow(pod("new", [left]), "node", [pod("old", [right], "node")], s);

  const gce = (readOnly: boolean) => ({ name: "disk", gcePersistentDisk: { pdName: "shared", readOnly } });
  assert.equal(conflicts(gce(false), gce(false)), true);
  assert.equal(conflicts(gce(true), gce(true)), false);

  const aws = { name: "disk", awsElasticBlockStore: { volumeID: "aws://zone/volume" } };
  assert.equal(conflicts(aws, structuredClone(aws)), true);

  const iscsi = (readOnly: boolean) => ({ name: "disk", iscsi: { iqn: "iqn.example:shared", readOnly } });
  assert.equal(conflicts(iscsi(false), iscsi(true)), true);
  assert.equal(conflicts(iscsi(true), iscsi(true)), false);

  const rbd = (readOnly: boolean, monitors: string[]) => ({ name: "disk", rbd: {
    pool: "images", image: "shared", readOnly, monitors,
  } });
  assert.equal(conflicts(rbd(false, ["mon-a"]), rbd(false, ["mon-a", "mon-b"])), true);
  assert.equal(conflicts(rbd(true, ["mon-a"]), rbd(true, ["mon-a"])), false);
  assert.equal(conflicts(rbd(false, ["mon-a"]), rbd(false, ["mon-b"])), false);
  assert.equal(conflicts({ name: "disk", rbd: { pool: "images", image: "shared" } },
    { name: "disk", rbd: { pool: "images", image: "shared" } }), false);
});

test("volume zone filtering handles missing claims, unbound claims, and unlabelled volumes", () => {
  const s = state();
  const topologyNode = object("Node", "east", { metadata: { name: "east", labels: { "topology.kubernetes.io/zone": "east" } } });
  const unlabelledNode = object("Node", "plain");
  const consumer = pod("consumer", [claimVolume("data")]);
  assert.equal(volumeZoneAllows(consumer, unlabelledNode, s), true);
  assert.equal(volumeZoneAllows(consumer, topologyNode, s), false);
  assert.equal(volumeZoneAllows(pod("inline", [{ name: "scratch", emptyDir: {} }]), topologyNode, s), true);

  s.storageClassesByName.set("delayed", object("StorageClass", "delayed", { volumeBindingMode: "WaitForFirstConsumer" }));
  const delayedClaim = object("PersistentVolumeClaim", "data", { spec: { storageClassName: "delayed" } });
  s.claimsByKey.set("app/data", delayedClaim);
  assert.equal(volumeZoneAllows(consumer, topologyNode, s), true);

  delayedClaim.spec!.storageClassName = "immediate";
  assert.equal(volumeZoneAllows(consumer, topologyNode, s), false);
  delayedClaim.spec!.volumeName = "disk";
  s.volumesByName.set("disk", object("PersistentVolume", "disk"));
  assert.equal(volumeZoneAllows(consumer, topologyNode, s), true);
  s.volumesByName.set("disk", object("PersistentVolume", "disk", {
    metadata: { name: "disk", labels: { "topology.kubernetes.io/zone": "west" } },
  }));
  assert.equal(volumeZoneAllows(consumer, topologyNode, s), false);
});

test("volume restrictions use the default namespace and ignore unassigned Pods", () => {
  const s = state();
  const withoutNamespace = object("Pod", "new", { metadata: { name: "new", uid: "new" }, spec: { volumes: [] } });
  const unassigned = object("Pod", "old", { metadata: { name: "old", uid: "old" }, spec: { volumes: [] } });
  assert.equal(withoutNamespace.metadata.namespace, undefined);
  assert.equal(unassigned.metadata.namespace, undefined);
  assert.equal(volumeRestrictionsAllow(withoutNamespace, "node", [unassigned], s), true);
  unassigned.spec!.nodeName = "node";
  assert.equal(volumeRestrictionsAllow(withoutNamespace, "node", [unassigned], s), true);
});

test("CSI volume limits count unique handles and existing attachments", () => {
  const s = state();
  addClaim(s, "first", "pv-first"); addVolume(s, "pv-first", "first-handle");
  addClaim(s, "same", "pv-same"); addVolume(s, "pv-same", "first-handle");
  addClaim(s, "second", "pv-second"); addVolume(s, "pv-second", "second-handle");
  s.csiDriversByName.set(driver, object("CSIDriver", driver, { spec: { preventPodSchedulingIfMissing: true } }));
  const existing = pod("old", [claimVolume("first")], "node");
  const same = pod("same-pod", [claimVolume("same")]);
  const second = pod("new", [claimVolume("second")]);
  assert.equal(nodeVolumeLimitsAllow(same, "node", [existing], s, true), false);
  assert.equal(nodeVolumeLimitsAllow(same, "node", [existing], s, false), true);
  s.csiNodesByName.set("node", object("CSINode", "node", { spec: { drivers: [{ name: driver, allocatable: { count: 1 } }] } }));
  assert.equal(nodeVolumeLimitsAllow(same, "node", [existing], s, true), true);
  assert.equal(nodeVolumeLimitsAllow(second, "node", [existing], s, true), false);
  s.volumeAttachments.push(object("VolumeAttachment", "attached", { spec: { nodeName: "node", attacher: driver,
    source: { persistentVolumeName: "pv-first" } } }));
  s.volumeAttachments.push(object("VolumeAttachment", "inline-attached", { spec: { nodeName: "node", attacher: driver,
    source: { inlineVolumeSpec: { csi: { driver, volumeHandle: "second-handle" } } } } }));
  s.volumeAttachments.push(object("VolumeAttachment", "other-node", { spec: { nodeName: "other", attacher: driver,
    source: { inlineVolumeSpec: { csi: { driver, volumeHandle: "unused-handle" } } } } }));
  s.volumeAttachments.push(object("VolumeAttachment", "missing-spec"));
  assert.equal(nodeVolumeLimitsAllow(same, "node", [existing], s, true), true);
  assert.equal(nodeVolumeLimitsAllow(second, "node", [], s, true), true);
});

test("CSI volume limits account for migrated inline sources and missing claims", () => {
  const s = state();
  const legacy = object("Pod", "legacy", { metadata: { name: "legacy" }, spec: {
    volumes: [{ name: "disk", awsElasticBlockStore: { volumeID: "aws://us-east-1a/vol-123" } }],
  } });
  assert.equal(nodeVolumeLimitsAllow(legacy, "node", [], s, false), true);

  const missingClaim = pod("missing", [claimVolume("unlisted")]);
  assert.equal(nodeVolumeLimitsAllow(missingClaim, "node", [], s, false), false);

  const invalidMigration = pod("invalid", [{ name: "disk", azureDisk: { kind: "Shared", diskURI: "https://example/disk" } }]);
  assert.equal(nodeVolumeLimitsAllow(invalidMigration, "node", [], s, false), true);
  assert.equal(nodeVolumeLimitsAllow(pod("unnamed", [{ awsElasticBlockStore: { volumeID: "volume" } }]), "node", [], s, false), true);
  assert.equal(nodeVolumeLimitsAllow(pod("unsupported", [{ name: "network", nfs: { server: "example", path: "/data" } }]),
    "node", [], s, false), true);

  const unbound = object("Pod", "unbound", { metadata: { name: "unbound" }, spec: { volumes: [claimVolume("data")] } });
  const claim = object("PersistentVolumeClaim", "data", { metadata: { name: "data" }, spec: { storageClassName: "fast" } });
  s.claimsByKey.set("default/data", claim);
  s.storageClassesByName.set("fast", object("StorageClass", "fast", { provisioner: "example.csi.test" }));
  assert.equal(nodeVolumeLimitsAllow(unbound, "node", [], s, false), true);

  claim.spec!.volumeName = "invalid-pv";
  s.volumesByName.set("invalid-pv", object("PersistentVolume", "invalid-pv", {
    spec: { azureDisk: { kind: "Shared", diskURI: "https://example/disk" } },
  }));
  assert.equal(nodeVolumeLimitsAllow(unbound, "node", [], s, false), true);

  claim.spec!.volumeName = "empty-csi-pv";
  s.volumesByName.set("empty-csi-pv", object("PersistentVolume", "empty-csi-pv", { spec: { csi: { driver: "", volumeHandle: "" } } }));
  assert.equal(nodeVolumeLimitsAllow(unbound, "node", [], s, false), true);

  claim.spec!.volumeName = undefined;
  s.storageClassesByName.set("fast", object("StorageClass", "fast"));
  assert.equal(nodeVolumeLimitsAllow(unbound, "node", [], s, false), true);
  s.storageClassesByName.set("fast", object("StorageClass", "fast", { provisioner: "kubernetes.io/no-provisioner" }));
  assert.equal(nodeVolumeLimitsAllow(unbound, "node", [], s, false), true);

  assert.equal(nodeVolumeLimitsAllow(object("Pod", "empty-spec", { metadata: { name: "empty-spec" }, spec: {} }),
    "node", [], s, false), true);
});

test("CSI volume limits skip unattached Pods and malformed attachment PVs", () => {
  const s = state();
  s.csiNodesByName.set("node", object("CSINode", "node", { spec: { drivers: [{ name: driver, allocatable: { count: 1 } }] } }));
  const candidateClaim = addClaim(s, "candidate", "candidate-pv");
  const candidatePv = addVolume(s, "candidate-pv", "candidate-handle");
  candidatePv.spec!.csi = { driver, volumeHandle: "candidate-handle" };
  const unlimitedClaim = addClaim(s, "unlimited", "unlimited-pv");
  const unlimitedPv = addVolume(s, "unlimited-pv", "unlimited-handle");
  unlimitedPv.spec!.csi = { driver: "without-limit.csi.test", volumeHandle: "unlimited-handle" };
  s.volumesByName.set("invalid-attachment-pv", object("PersistentVolume", "invalid-attachment-pv", {
    spec: { azureDisk: { kind: "Shared", diskURI: "https://example/disk" } },
  }));
  s.volumeAttachments.push(object("VolumeAttachment", "malformed-pv", { spec: {
    nodeName: "node", attacher: driver, source: { persistentVolumeName: "invalid-attachment-pv" },
  } }));
  s.volumeAttachments.push(object("VolumeAttachment", "missing-pv", { spec: {
    nodeName: "node", attacher: driver, source: { persistentVolumeName: "not-present" },
  } }));

  const candidate = pod("consumer", [claimVolume("candidate"), claimVolume("unlimited")]);
  const pending = object("Pod", "pending", { metadata: { name: "pending" }, spec: { volumes: [] } });
  assert.equal(nodeVolumeLimitsAllow(candidate, "node", [pending], s, true), true);
  assert.equal(candidateClaim.spec?.volumeName, "candidate-pv");
  assert.equal(unlimitedClaim.spec?.volumeName, "unlimited-pv");
});
