import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry, type ResourceDefinition } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { CsiControllerManager } from "../../../src/cluster/csi-controller-manager.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

type Message = Record<string, unknown>;
function unary(handler: (request: Message) => Message) {
  return (request: Message, _metadata: unknown, _options: unknown, callback: (error: Error | null, response: Message) => void) => {
    queueMicrotask(() => { try { callback(null, handler(request)); } catch (error) { callback(error as Error, {}); } });
    return { cancel() {} };
  };
}

test("CSI topology requirements validate selected nodes and deduplicate immediate placements", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore(), driver = "example.csi.test";
  const manager = new CsiControllerManager(store, registry) as unknown as {
    accessibilityRequirements(driver: string, storageClass: KubernetesObject, selected: string | undefined,
      csiNodes: Map<string, KubernetesObject>, nodes: Map<string, KubernetesObject>): unknown;
  };
  const storageClass = (allowedTopologies?: unknown): KubernetesObject => ({ apiVersion: "storage.k8s.io/v1", kind: "StorageClass",
    metadata: { name: "fast" }, ...(allowedTopologies === undefined ? {} : { allowedTopologies }) });
  const node = (name: string, labels: Record<string, string>): KubernetesObject => ({ apiVersion: "v1", kind: "Node", metadata: { name, labels } });
  const csiNode = (name: string, keys: string[], registeredDriver = driver): KubernetesObject => ({
    apiVersion: "storage.k8s.io/v1", kind: "CSINode", metadata: { name }, spec: { drivers: [{ name: registeredDriver, topologyKeys: keys }] },
  });
  const nodes = new Map(["one", "two", "three"].map((name) => [name, node(name, { zone: "east" })]));
  const csiNodes = new Map(["one", "two", "three"].map((name) => [name, csiNode(name, ["zone"])]));
  const allowed = storageClass([{ matchLabelExpressions: [{ key: "zone", values: ["west"] }] }]);
  try {
    const requirements = { requisite: [{ segments: { zone: "east" } }], preferred: [{ segments: { zone: "east" } }] };
    assert.deepEqual(manager.accessibilityRequirements(driver, storageClass(), "one", csiNodes, nodes), requirements);
    assert.deepEqual(manager.accessibilityRequirements(driver, storageClass(), undefined, csiNodes, nodes), requirements);
    assert.throws(() => manager.accessibilityRequirements(driver, allowed, "one", csiNodes, nodes), /does not match/);
    assert.throws(() => manager.accessibilityRequirements(driver, allowed, undefined, csiNodes, nodes), /no registered CSI node topology/);
    assert.throws(() => manager.accessibilityRequirements(driver, storageClass(), "missing", csiNodes, nodes), /has not registered CSI topology/);
    csiNodes.set("one", csiNode("one", [], "other.csi.test"));
    assert.throws(() => manager.accessibilityRequirements(driver, storageClass(), "one", csiNodes, nodes), /has not registered CSI driver/);
    csiNodes.set("one", csiNode("one", []));
    assert.equal(manager.accessibilityRequirements(driver, storageClass(), "one", csiNodes, nodes), undefined);
    assert.throws(() => manager.accessibilityRequirements(driver, storageClass([{ matchLabelExpressions: [
      { key: "zone", values: ["east"] },
    ] }]), "one", csiNodes, nodes), /has no CSI topology/);
    csiNodes.set("one", csiNode("one", ["region"]));
    assert.throws(() => manager.accessibilityRequirements(driver, storageClass(), "one", csiNodes, nodes), /missing CSI topology label/);
    csiNodes.set("one", csiNode("one", ["constructor"]));
    assert.throws(() => manager.accessibilityRequirements(driver, storageClass(), "one", csiNodes, nodes), /missing CSI topology label/);
    nodes.set("one", node("one", { constructor: "east" }));
    const term = { segments: { constructor: "east" } };
    assert.deepEqual(manager.accessibilityRequirements(driver, storageClass(), "one", csiNodes, nodes),
      { requisite: [term], preferred: [term] });
  } finally { await store.close(); }
});

test("CSI snapshot restore reports missing snapshot APIs", async () => {
  const store = new MemoryObjectStore();
  const manager = new CsiControllerManager(store, new ResourceRegistry([])) as unknown as {
    resolveSnapshotVolumeSource(claim: KubernetesObject, source: { namespace: string; name: string }, driver: string): Promise<unknown>;
  };
  try {
    await assert.rejects(manager.resolveSnapshotVolumeSource({ apiVersion: "v1", kind: "PersistentVolumeClaim",
      metadata: { name: "restore", namespace: "ns" }, spec: {} }, { namespace: "ns", name: "daily" }, "example.csi.test"),
    /VolumeSnapshot and VolumeSnapshotContent APIs must be registered/);
  } finally {
    await store.close();
  }
});

test("CSI restores snapshots with selected topology and cleans up invalid allocations", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore(), driver = "example.csi.test";
  const snapshotGroup = "snapshot.storage.k8s.io";
  for (const [plural, kind, scope] of [
    ["volumesnapshots", "VolumeSnapshot", "Namespaced"], ["volumesnapshotcontents", "VolumeSnapshotContent", "Cluster"],
  ]) {
    registry.registerCustomResourceDefinition({ apiVersion: "apiextensions.k8s.io/v1", kind: "CustomResourceDefinition",
      metadata: { name: plural + "." + snapshotGroup }, spec: { group: snapshotGroup, scope, names: { plural, kind },
        versions: [{ name: "v1", served: true, storage: true,
          schema: { openAPIV3Schema: { type: "object", "x-kubernetes-preserve-unknown-fields": true } } }] } });
  }
  const claims = registry.getByPlural("persistentvolumeclaims")!, volumes = registry.getByPlural("persistentvolumes")!;
  const attachments = registry.getByPlural("volumeattachments", "storage.k8s.io", "v1")!;
  const snapshots = registry.getByPlural("volumesnapshots", snapshotGroup, "v1")!;
  const contents = registry.getByPlural("volumesnapshotcontents", snapshotGroup, "v1")!;
  const secrets = registry.getByPlural("secrets")!;
  const errors: unknown[] = [], created: Message[] = [], deleted: Message[] = [];
  let invalidTopology = false;
  const client = {
    controllerGetCapabilities: unary(() => ({ capabilities: ["CREATE_DELETE_VOLUME", "CREATE_DELETE_SNAPSHOT"]
      .map((type) => ({ rpc: { type } })) })),
    createVolume: unary((request) => {
      created.push(request);
      return { volume: { volume_id: "handle-" + String(request.name), capacity_bytes: "2147483648",
        accessible_topology: [{ segments: { zone: invalidTopology ? "west" : "east" } }],
        volume_context: { disk: "ssd" }, content_source: request.volume_content_source } };
    }),
    deleteVolume: unary((request) => { deleted.push(request); return {}; }),
  };
  const manager = new CsiControllerManager(store, registry, { onError: (error) => errors.push(error), retryIntervalMs: 1 });
  const internal = manager as unknown as {
    clients: Map<string, object>; identityClients: Map<string, object>;
    reconcileProvisioning(claims: ResourceDefinition, volumes: ResourceDefinition, attachments: ResourceDefinition,
      claimItems: KubernetesObject[], classes: KubernetesObject[], attributes: KubernetesObject[],
      csiNodes: KubernetesObject[], nodes: KubernetesObject[], signal: AbortSignal): Promise<void>;
    resolveSnapshotVolumeSource(claim: KubernetesObject, source: { namespace: string; name: string }, driver: string): Promise<unknown>;
  };
  internal.clients.set(driver, client);
  internal.identityClients.set(driver, { getPluginCapabilities: unary(() => ({
    capabilities: [{ service: { type: "VOLUME_ACCESSIBILITY_CONSTRAINTS" } }],
  })) });
  const storageClass: KubernetesObject = { apiVersion: "storage.k8s.io/v1", kind: "StorageClass", metadata: { name: "fast" },
    provisioner: driver, volumeBindingMode: "WaitForFirstConsumer", reclaimPolicy: "Delete", mountOptions: ["noatime"],
    allowedTopologies: [{ matchLabelExpressions: [{ key: "zone", values: ["east"] }] }],
    parameters: { "csi.storage.k8s.io/fstype": "ext4", tier: "fast",
      "csi.storage.k8s.io/provisioner-secret-name": "secret-${pvc.name}",
      "csi.storage.k8s.io/provisioner-secret-namespace": "${pvc.namespace}",
      "csi.storage.k8s.io/node-stage-secret-name": "stage",
      "csi.storage.k8s.io/node-stage-secret-namespace": "${pvc.namespace}" } };
  const node: KubernetesObject = { apiVersion: "v1", kind: "Node", metadata: { name: "node", labels: { zone: "east" } } };
  const csiNode: KubernetesObject = { apiVersion: "storage.k8s.io/v1", kind: "CSINode", metadata: { name: "node" },
    spec: { drivers: [{ name: driver, topologyKeys: ["zone"], nodeID: "node-id" }] } };
  const claim = (name: string, restore: boolean): KubernetesObject => ({ apiVersion: "v1", kind: "PersistentVolumeClaim",
    metadata: { name, namespace: "ns", uid: name, annotations: { "volume.kubernetes.io/selected-node": "node" } },
    spec: { storageClassName: "fast", accessModes: ["ReadWriteOnce"], resources: { requests: { storage: "2Gi" } },
      ...(restore ? { dataSource: { apiGroup: snapshotGroup, kind: "VolumeSnapshot", name: "snap" } } : {}) } });
  const sync = async () => internal.reconcileProvisioning(claims, volumes, attachments, (await store.list(claims)).items,
    [storageClass], [], [csiNode], [node], new AbortController().signal);
  try {
    await store.create(snapshots, { apiVersion: snapshotGroup + "/v1", kind: "VolumeSnapshot",
      metadata: { name: "snap", namespace: "ns", uid: "snap-uid" },
      status: { readyToUse: true, boundVolumeSnapshotContentName: "content", restoreSize: "1Gi" } });
    const content = await store.create(contents, { apiVersion: snapshotGroup + "/v1", kind: "VolumeSnapshotContent",
      metadata: { name: "content" }, spec: { driver, sourceVolumeMode: "Filesystem",
        volumeSnapshotRef: { name: "snap", namespace: "ns", uid: "snap-uid" } },
      status: { readyToUse: true, snapshotHandle: "snapshot-id", restoreSize: "1Gi" } });
    await store.create(secrets, { apiVersion: "v1", kind: "Secret", metadata: { name: "secret-copy", namespace: "ns" },
      data: { token: Buffer.from("value").toString("base64") } });
    await store.create(secrets, { apiVersion: "v1", kind: "Secret", metadata: { name: "secret-invalid", namespace: "ns" }, data: {} });
    await store.create(claims, claim("copy", true));
    await sync();
    assert.equal(created.length, 1, JSON.stringify(errors));
    assert.deepEqual(created[0]?.volume_content_source, { snapshot: { snapshot_id: "snapshot-id" } });
    assert.deepEqual(created[0]?.accessibility_requirements, { requisite: [{ segments: { zone: "east" } }],
      preferred: [{ segments: { zone: "east" } }] });
    assert.deepEqual(created[0]?.secrets, { token: "value" });
    assert.deepEqual(created[0]?.parameters, { tier: "fast" });
    assert.deepEqual(created[0]?.volume_capabilities, [{ mount: { fs_type: "ext4", mount_flags: ["noatime"] }, access_mode: { mode: 1 } }]);
    const pv = (await store.get(volumes, undefined, "pvc-copy"))!;
    assert.deepEqual(pv.spec?.nodeAffinity, { required: { nodeSelectorTerms: [
      { matchExpressions: [{ key: "zone", operator: "In", values: ["east"] }] },
    ] } });
    assert.deepEqual((pv.spec?.csi as Message).nodeStageSecretRef, { name: "stage", namespace: "ns" });
    assert.ok((await store.get(snapshots, "ns", "snap"))?.metadata.finalizers
      ?.includes("provisioner.storage.kubernetes.io/volumesnapshot-as-source-protection"));
    await assert.rejects(internal.resolveSnapshotVolumeSource({ ...claim("small", true),
      spec: { ...claim("small", true).spec, resources: { requests: { storage: "512Mi" } } } },
    { namespace: "ns", name: "snap" }, driver), /smaller than the snapshot/);
    await assert.rejects(internal.resolveSnapshotVolumeSource({ ...claim("block", true),
      spec: { ...claim("block", true).spec, volumeMode: "Block" } }, { namespace: "ns", name: "snap" }, driver), /volumeMode/);
    const resolveSnapshot = (name: string, namespace = "ns") => internal.resolveSnapshotVolumeSource(
      claim("copy", true), { namespace, name }, driver,
    );
    assert.equal(await resolveSnapshot("missing"), undefined);
    await assert.rejects(resolveSnapshot("missing", "other"), /cross-namespace VolumeSnapshot/);
    await store.create(snapshots, { apiVersion: snapshotGroup + "/v1", kind: "VolumeSnapshot",
      metadata: { name: "deleting", namespace: "ns", uid: "deleting-uid", deletionTimestamp: new Date().toISOString() },
      status: { readyToUse: true, boundVolumeSnapshotContentName: "deleting-content" } });
    await assert.rejects(resolveSnapshot("deleting"), /is being deleted/);
    await store.create(snapshots, { apiVersion: snapshotGroup + "/v1", kind: "VolumeSnapshot",
      metadata: { name: "pending", namespace: "ns", uid: "pending-uid" }, status: { readyToUse: false } });
    assert.equal(await resolveSnapshot("pending"), undefined);
    await store.create(snapshots, { apiVersion: snapshotGroup + "/v1", kind: "VolumeSnapshot",
      metadata: { name: "unbound", namespace: "ns", uid: "unbound-uid" }, status: { readyToUse: true } });
    assert.equal(await resolveSnapshot("unbound"), undefined);
    await store.create(snapshots, { apiVersion: snapshotGroup + "/v1", kind: "VolumeSnapshot",
      metadata: { name: "lost", namespace: "ns", uid: "lost-uid" },
      status: { readyToUse: true, boundVolumeSnapshotContentName: "missing-content" } });
    assert.equal(await resolveSnapshot("lost"), undefined);
    await store.create(snapshots, { apiVersion: snapshotGroup + "/v1", kind: "VolumeSnapshot",
      metadata: { name: "content-pending", namespace: "ns", uid: "content-pending-uid" },
      status: { readyToUse: true, boundVolumeSnapshotContentName: "content-pending" } });
    await store.create(contents, { apiVersion: snapshotGroup + "/v1", kind: "VolumeSnapshotContent",
      metadata: { name: "content-pending" }, spec: { driver, volumeSnapshotRef: {
        name: "content-pending", namespace: "ns", uid: "content-pending-uid",
      } }, status: { readyToUse: false } });
    assert.equal(await resolveSnapshot("content-pending"), undefined);
    await store.create(snapshots, { apiVersion: snapshotGroup + "/v1", kind: "VolumeSnapshot",
      metadata: { name: "handle-pending", namespace: "ns", uid: "handle-pending-uid" },
      status: { readyToUse: true, boundVolumeSnapshotContentName: "handle-pending" } });
    await store.create(contents, { apiVersion: snapshotGroup + "/v1", kind: "VolumeSnapshotContent",
      metadata: { name: "handle-pending" }, spec: { driver, volumeSnapshotRef: {
        name: "handle-pending", namespace: "ns", uid: "handle-pending-uid",
      } }, status: { readyToUse: true } });
    assert.equal(await resolveSnapshot("handle-pending"), undefined);
    await store.create(snapshots, { apiVersion: snapshotGroup + "/v1", kind: "VolumeSnapshot",
      metadata: { name: "wrong-reference", namespace: "ns", uid: "wrong-reference-uid" },
      status: { readyToUse: true, boundVolumeSnapshotContentName: "wrong-reference" } });
    await store.create(contents, { apiVersion: snapshotGroup + "/v1", kind: "VolumeSnapshotContent",
      metadata: { name: "wrong-reference" }, spec: { driver, volumeSnapshotRef: {
        name: "other", namespace: "ns", uid: "wrong-reference-uid",
      } }, status: { readyToUse: true, snapshotHandle: "wrong-reference-handle" } });
    await assert.rejects(resolveSnapshot("wrong-reference"), /is not bound to VolumeSnapshot/);
    await store.update(contents, { ...content, spec: { ...content.spec, driver: "other.csi.test" } });
    await assert.rejects(internal.resolveSnapshotVolumeSource(claim("copy", true), { namespace: "ns", name: "snap" }, driver), /CSI driver/);
    invalidTopology = true;
    await store.create(claims, claim("invalid", false));
    await sync();
    assert.equal(await store.get(volumes, undefined, "pvc-invalid"), undefined);
    assert.equal(deleted[0]?.volume_id, "handle-pvc-invalid");
    assert.ok(errors.some((error) => String(error).includes("accessible topologies")));
  } finally {
    await store.close();
  }
});
