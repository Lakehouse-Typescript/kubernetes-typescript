import assert from "node:assert/strict";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import {
  nodeVolumeLimitsAllow, nodeVolumeRequestForPod, volumeChecksForPod, volumePreFilterAllows, volumeRestrictionsAllow, volumeRestrictionsForPod, volumeStorageChanged,
  volumeZoneAllows, VolumePodIndex, type VolumeSchedulingState,
} from "../../../src/scheduler/scheduler-volume-filters.js";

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

test("a prepared CSI request can be reused across nodes without changing it", () => {
  const s = state();
  for (const name of ["first", "second"]) {
    addClaim(s, name, `pv-${name}`);
    addVolume(s, `pv-${name}`, `handle-${name}`);
  }
  for (const [name, count] of [["node-a", 1], ["node-b", 2]] as const) {
    s.csiNodesByName.set(name, object("CSINode", name, { spec: { drivers: [{ name: driver, allocatable: { count } }] } }));
  }
  const assigned = [pod("resident", [claimVolume("first")], "node-a")];
  const incoming = pod("incoming", [claimVolume("first"), claimVolume("second"), claimVolume("second")]);
  const request = nodeVolumeRequestForPod(incoming, s);
  assert.ok(request);
  const original = [...request.volumes];
  const index = new VolumePodIndex(assigned);
  const check = (name: string) => nodeVolumeLimitsAllow(incoming, name, assigned, s, true, () => index, () => request);
  assert.equal(check("node-a"), false);
  assert.equal(check("node-b"), true);
  assert.equal(check("node-a"), false);
  assert.deepEqual([...request.volumes], original);
  assert.equal(nodeVolumeRequestForPod(pod("missing", [claimVolume("missing")]), s), null);
  assert.equal(nodeVolumeLimitsAllow(incoming, "no-csi-node", assigned, s, false, undefined, () => {
    throw new Error("CSI request is unnecessary without a registered node");
  }), true);
});

test("CSI node limits and attachment counts follow storage and Pod changes", () => {
  const s = state();
  for (const name of ["first", "second"]) {
    addClaim(s, name, `pv-${name}`);
    addVolume(s, `pv-${name}`, `handle-${name}`);
  }
  const node = object("CSINode", "node", { spec: { drivers: [{ name: driver, allocatable: { count: 1 } }] } });
  s.csiNodesByName.set("node", node);
  const assigned = [pod("resident", [claimVolume("first")], "node")];
  const incoming = pod("incoming", [claimVolume("second")]);
  const index = new VolumePodIndex(assigned), request = nodeVolumeRequestForPod(incoming, s);
  const check = () => nodeVolumeLimitsAllow(incoming, "node", assigned, s, true, () => index, () => request);
  assert.equal(check(), false);
  const attached = index.attachedForNode("node", s);
  assert.equal(index.countsForAttachments(attached).get(driver), 1);
  assert.equal(index.countsForAttachments(attached), index.countsForAttachments(attached));

  node.spec!.drivers = [{ name: driver, allocatable: { count: 2 } }];
  volumeStorageChanged(s);
  assert.equal(check(), true);
  s.csiNodesByName.set("node", object("CSINode", "node", {
    spec: { drivers: [{ name: driver, allocatable: { count: 1 } }] },
  }));
  assert.equal(check(), false);
  const moved = pod("resident", [claimVolume("first")], "other");
  index.update(assigned[0], moved, 0);
  assigned[0] = moved;
  assert.equal(check(), true);
  assert.equal(index.countsForAttachments(index.attachedForNode("node", s)).get(driver), undefined);
});

test("prepared volume checks agree with full Pod scans for each node", () => {
  const s = state();
  addClaim(s, "exclusive", "exclusive-pv", ["ReadWriteOncePod"]); addVolume(s, "exclusive-pv", "exclusive-handle");
  addClaim(s, "shared", "shared-pv"); addVolume(s, "shared-pv", "shared-handle");
  const inline = (name: string) => ({ name: "disk", iscsi: { iqn: `iqn.example:${name}` } });
  const assigned = Array.from({ length: 160 }, (_, index) => {
    const item = pod(`resident-${index}`, [claimVolume(index === 150 ? "exclusive" : "shared"), inline(String(index % 3))],
      index % 11 === 0 ? undefined : `node-${index % 4}`);
    if (index % 7 === 0) item.metadata.namespace = "other";
    return item;
  });
  const volumeIndex = new VolumePodIndex(assigned);
  for (let index = 0; index < 4; index++) {
    const name = `node-${index}`;
    s.csiNodesByName.set(name, object("CSINode", name, { spec: { drivers: [{ name: driver, allocatable: { count: 2 } }] } }));
  }
  for (const incoming of [
    pod("exclusive-consumer", [claimVolume("exclusive")]),
    pod("mixed-consumer", [claimVolume("exclusive"), inline("1")]),
    pod("shared-consumer", [claimVolume("shared"), inline("missing")]),
    { ...pod("resident-150", [claimVolume("exclusive"), inline("1")]), metadata: { name: "resident-150", namespace: "app", uid: "resident-150" } },
  ]) {
    const restrictions = volumeRestrictionsForPod(incoming, assigned, s);
    for (let index = 0; index < 4; index++) {
      const name = `node-${index}`;
      const lookup = (node: string) => assigned.filter((item) => item.spec?.nodeName === node);
      assert.equal(volumeRestrictionsAllow(incoming, name, lookup(name), s, restrictions),
        volumeRestrictionsAllow(incoming, name, assigned, s));
      assert.equal(nodeVolumeLimitsAllow(incoming, name, assigned, s, true, () => volumeIndex),
        nodeVolumeLimitsAllow(incoming, name, assigned, s, true));
    }
  }
});

test("CSI attachment cache follows Pod and storage changes", () => {
  const s = state();
  addClaim(s, "first", "first-pv"); addVolume(s, "first-pv", "first-handle");
  addClaim(s, "second", "second-pv"); addVolume(s, "second-pv", "second-handle");
  const pods = [pod("one", [claimVolume("first")], "node-a"), pod("two", [claimVolume("second")], "node-b")];
  const index = new VolumePodIndex(pods);
  const first = index.attachedForNode("node-a", s), other = index.attachedForNode("node-b", s);
  assert.equal(index.attachedForNode("node-a", s), first);
  const moved = pod("one", [claimVolume("second")], "node-b");
  index.update(pods[0], moved, 0);
  pods[0] = moved;
  assert.notEqual(index.attachedForNode("node-a", s), first);
  assert.notEqual(index.attachedForNode("node-b", s), other);
  assert.deepEqual([...index.attachedForNode("node-b", s)], [[`${driver}/second-handle`, driver]]);
  const changed = pod("one", [claimVolume("first")], "node-b");
  index.update(moved, changed, 0);
  pods[0] = changed;
  assert.deepEqual([...index.attachedForNode("node-b", s)], [
    [`${driver}/first-handle`, driver], [`${driver}/second-handle`, driver],
  ]);
  addVolume(s, "second-pv", "updated-handle");
  s.volumeAttachments.push(object("VolumeAttachment", "extra", { spec: { nodeName: "node-b", attacher: driver,
    source: { inlineVolumeSpec: { csi: { driver, volumeHandle: "extra-handle" } } } } }));
  volumeStorageChanged(s);
  assert.deepEqual([...index.attachedForNode("node-b", s)], [
    [`${driver}/first-handle`, driver], [`${driver}/updated-handle`, driver], [`${driver}/extra-handle`, driver],
  ]);
});

test("volume Pod indexes follow replacements and appends in snapshot order", () => {
  const pods = Array.from({ length: 140 }, (_, index) => pod(`pod-${index}`, [claimVolume(`claim-${index % 5}`)],
    index % 9 === 0 ? undefined : `node-${index % 4}`));
  const index = new VolumePodIndex(pods);
  const compare = () => {
    for (let node = 0; node < 4; node++) {
      const name = `node-${node}`;
      assert.deepEqual(index.forNode(name), pods.filter((item) => item.spec?.nodeName === name));
    }
    for (const namespace of ["app", "other"]) for (let claim = 0; claim < 5; claim++) {
      const name = `claim-${claim}`;
      const expected = pods.filter((item) => typeof item.spec?.nodeName === "string" && item.metadata.namespace === namespace &&
        Array.isArray(item.spec.volumes) && item.spec.volumes.some((volume: { persistentVolumeClaim?: { claimName?: string } }) =>
          volume.persistentVolumeClaim?.claimName === name));
      assert.deepEqual(new Set(index.forClaim(namespace, name)), new Set(expected));
    }
  };
  compare();
  for (let position = 0; position < 70; position++) {
    const previous = pods[position]!;
    const next = pod(previous.metadata.name!, [claimVolume(`claim-${(position + 2) % 5}`)],
      position % 6 === 0 ? undefined : `node-${(position + 1) % 4}`);
    if (position % 3 === 0) next.metadata.namespace = "other";
    index.update(previous, next, position);
    pods[position] = next;
    if (position % 10 === 0) compare();
  }
  const added = pod("added", [claimVolume("claim-2")], "node-2");
  index.update(undefined, added);
  pods.push(added);
  compare();
  const previous = pods[0]!, replacement = pod("replacement", [claimVolume("claim-1")], "node-1");
  index.update(previous, replacement);
  pods[0] = replacement;
  compare();
});

test("Pod volume checks retain every filter that can reject a node", () => {
  const sources: Array<[unknown, boolean, boolean, boolean]> = [
    [null, false, false, false],
    [{ name: "scratch", emptyDir: {} }, false, false, false],
    [{ name: "config", configMap: { name: "config" } }, false, false, false],
    [claimVolume("data"), true, true, true],
    [{ name: "scratch", ephemeral: { volumeClaimTemplate: {} } }, false, true, false],
    [{ name: "disk", awsElasticBlockStore: { volumeID: "vol-1" } }, true, true, false],
    [{ name: "disk", gcePersistentDisk: { pdName: "disk" } }, true, true, false],
    [{ name: "disk", iscsi: { iqn: "iqn.example:disk" } }, true, false, false],
    [{ name: "disk", rbd: { image: "disk" } }, true, false, false],
    ...["azureDisk", "azureFile", "cinder", "portworxVolume", "vsphereVolume", "csi"].map(
      (source): [unknown, boolean, boolean, boolean] => [{ name: "disk", [source]: {} }, false, true, false],
    ),
    [{ persistentVolumeClaim: null, ephemeral: null, azureDisk: null }, false, false, false],
  ];
  for (const [source, restrictions, nodeLimits, zone] of sources) {
    const candidate = object("Pod", "new", { spec: { volumes: [source] } });
    assert.deepEqual(volumeChecksForPod(candidate), { restrictions, nodeLimits, zone });
  }
  assert.deepEqual(volumeChecksForPod(object("Pod", "empty", { spec: { volumes: "invalid" } })),
    { restrictions: false, nodeLimits: false, zone: false });

  const s = state();
  addClaim(s, "data", "disk", ["ReadWriteOncePod"]);
  const volume = addVolume(s, "disk", "handle");
  volume.metadata.labels = { "topology.kubernetes.io/zone": "west" };
  s.csiNodesByName.set("node", object("CSINode", "node", {
    spec: { drivers: [{ name: driver, allocatable: { count: 0 } }] },
  }));
  const node = object("Node", "node", { metadata: { name: "node", labels: { "topology.kubernetes.io/zone": "east" } } });
  const assigned = pod("assigned", [claimVolume("data"),
    { name: "disk", awsElasticBlockStore: { volumeID: "vol-1" } },
    { name: "disk", iscsi: { iqn: "iqn.example:disk" } }], "node");
  for (const [left] of sources) for (const [right] of sources) {
    const candidate = object("Pod", "new", { spec: { volumes: [left, right] } });
    const checks = volumeChecksForPod(candidate);
    if (!checks.restrictions) assert.equal(volumeRestrictionsAllow(candidate, "node", [assigned], s), true);
    if (!checks.nodeLimits) assert.equal(nodeVolumeLimitsAllow(candidate, "node", [assigned], s, true), true);
    if (!checks.zone) assert.equal(volumeZoneAllows(candidate, node, s), true);
  }
});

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

test("volume restrictions skip assigned Pods when no requested volume can conflict", () => {
  const s = state();
  addClaim(s, "shared", "disk");
  const assignedPods = new Proxy<KubernetesObject[]>([], {
    get() { throw new Error("Assigned Pods should not be scanned"); },
  });
  for (const volumes of [
    [],
    [{ name: "scratch", emptyDir: {} }, { name: "config", configMap: { name: "settings" } }],
    [claimVolume("shared")],
    [claimVolume("missing")],
    [{ name: "invalid", iscsi: { iqn: "" } }],
  ]) {
    assert.equal(volumeRestrictionsAllow(pod("new", volumes), "node", assignedPods, s), true);
  }
});

test("inline volume restrictions skip Pods assigned to other nodes", () => {
  const existing = pod("old", [], "other");
  Object.defineProperty(existing.spec!, "volumes", {
    get() { throw new Error("Volumes on another node should not be read"); },
  });
  const candidate = pod("new", [{ name: "disk", iscsi: { iqn: "iqn.example:disk" } }]);
  assert.equal(volumeRestrictionsAllow(candidate, "node", [existing], state()), true);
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

test("volume limits validate claims without a registered CSI node", () => {
  const s = state();
  const direct = pod("consumer", [claimVolume("data")]);
  const ephemeral = pod("consumer", [{ name: "scratch", ephemeral: { volumeClaimTemplate: {} } }]);
  assert.equal(nodeVolumeLimitsAllow(direct, "node", [], s, true), false);
  assert.equal(nodeVolumeLimitsAllow(ephemeral, "node", [], s, true), false);
  addClaim(s, "data", "disk");
  const scratch = addClaim(s, "consumer-scratch", "scratch-disk");
  scratch.metadata.ownerReferences = [{ apiVersion: "v1", kind: "Pod", name: "consumer", uid: "other", controller: true }];
  assert.equal(nodeVolumeLimitsAllow(direct, "node", [], s, true), true);
  assert.equal(nodeVolumeLimitsAllow(ephemeral, "node", [], s, true), false);
  scratch.metadata.ownerReferences[0]!.uid = "consumer";
  assert.equal(nodeVolumeLimitsAllow(ephemeral, "node", [], s, true), true);

  const legacy = pod("legacy", [{ name: "disk", awsElasticBlockStore: { volumeID: "vol-123" } }]);
  const driverName = "ebs.csi.aws.com";
  s.csiDriversByName.set(driverName, object("CSIDriver", driverName, { spec: { preventPodSchedulingIfMissing: true } }));
  assert.equal(nodeVolumeLimitsAllow(legacy, "node", [], s, false), true);
  assert.equal(nodeVolumeLimitsAllow(legacy, "node", [], s, true), false);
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
