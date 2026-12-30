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

test("CSI provisions immediate volumes using registered topologies and cleans up incomplete allocations", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore(), driver = "example.csi.test";
  const claims = registry.getByPlural("persistentvolumeclaims")!, volumes = registry.getByPlural("persistentvolumes")!;
  const attachments = registry.getByPlural("volumeattachments", "storage.k8s.io", "v1")!;
  const errors: unknown[] = [], requests: Message[] = [], deletions: Message[] = [];
  const responses = new Map<string, Message>();
  const manager = new CsiControllerManager(store, registry, { onError: (error) => errors.push(error), retryIntervalMs: 1 });
  const internal = manager as unknown as {
    clients: Map<string, object>; identityClients: Map<string, object>;
    reconcileProvisioning(claims: ResourceDefinition, volumes: ResourceDefinition, attachments: ResourceDefinition,
      claimItems: KubernetesObject[], classes: KubernetesObject[], attributes: KubernetesObject[],
      csiNodes: KubernetesObject[], nodes: KubernetesObject[], signal: AbortSignal): Promise<void>;
  };
  internal.clients.set(driver, {
    controllerGetCapabilities: unary(() => ({ capabilities: ["CREATE_DELETE_VOLUME", "MODIFY_VOLUME"].map((type) => ({ rpc: { type } })) })),
    createVolume: unary((request) => { requests.push(request); return { volume: responses.get(String(request.name)) }; }),
    deleteVolume: unary((request) => { deletions.push(request); return {}; }),
  });
  internal.identityClients.set(driver, { getPluginCapabilities: unary(() => ({
    capabilities: [{ service: { type: "VOLUME_ACCESSIBILITY_CONSTRAINTS" } }],
  })) });
  const storageClass: KubernetesObject = { apiVersion: "storage.k8s.io/v1", kind: "StorageClass", metadata: { name: "fast" },
    provisioner: driver, volumeBindingMode: "Immediate", reclaimPolicy: "Delete" };
  const nodes: KubernetesObject[] = ["east", "east", "west"].map((zone, index) => ({
    apiVersion: "v1", kind: "Node", metadata: { name: `node-${index}`, labels: { zone } },
  }));
  const csiNodes: KubernetesObject[] = nodes.map((node) => ({ apiVersion: "storage.k8s.io/v1", kind: "CSINode",
    metadata: { name: node.metadata.name! }, spec: { drivers: [{ name: driver, topologyKeys: ["zone"] }] } }));
  const provision = async (name: string, count: number, response: Message, attributes: KubernetesObject[] = []) => {
    responses.set("pvc-" + name, response);
    const volumeAttributesClassName = attributes.length === 0 ? undefined : "gold";
    const claim = await store.create(claims, { apiVersion: "v1", kind: "PersistentVolumeClaim",
      metadata: { name, namespace: "ns", uid: name }, spec: { storageClassName: "fast", accessModes: ["ReadWriteOnce"],
        resources: { requests: { storage: "2Gi" } }, ...(volumeAttributesClassName === undefined ? {} : { volumeAttributesClassName }) } });
    await internal.reconcileProvisioning(claims, volumes, attachments, [claim], [storageClass], attributes,
      csiNodes.slice(0, count), nodes.slice(0, count), new AbortController().signal);
    return store.get(volumes, undefined, "pvc-" + name);
  };
  try {
    const single = await provision("single", 2, { volume_id: "single", capacity_bytes: "0" });
    assert.deepEqual(requests[0]?.accessibility_requirements, { requisite: [{ segments: { zone: "east" } }],
      preferred: [{ segments: { zone: "east" } }] });
    assert.deepEqual(single?.spec?.capacity, { storage: "2147483648" });
    assert.deepEqual(single?.spec?.nodeAffinity, { required: { nodeSelectorTerms: [
      { matchExpressions: [{ key: "zone", operator: "In", values: ["east"] }] },
    ] } });

    const multiple = await provision("multiple", 3, { volume_id: "multiple", capacity_bytes: "2147483648",
      accessible_topology: [{ segments: { zone: "west" } }] });
    assert.ok(multiple);
    assert.deepEqual(requests[1]?.accessibility_requirements, { requisite: [{ segments: { zone: "east" } }, { segments: { zone: "west" } }],
      preferred: [{ segments: { zone: "east" } }, { segments: { zone: "west" } }] });

    const attributeClass: KubernetesObject = { apiVersion: "storage.k8s.io/v1", kind: "VolumeAttributesClass",
      metadata: { name: "gold" }, driverName: driver, parameters: { iops: "5000" } };
    const attributed = await provision("attributed", 2, { volume_id: "attributed", capacity_bytes: "2147483648" }, [attributeClass]);
    assert.deepEqual(requests[2]?.mutable_parameters, { iops: "5000" });
    assert.equal(attributed?.spec?.volumeAttributesClassName, "gold");

    assert.equal(await provision("no-topology", 3, { volume_id: "no-topology", capacity_bytes: "2147483648" }), undefined);
    assert.equal(await provision("too-small", 2, { volume_id: "too-small", capacity_bytes: "1" }), undefined);
    assert.equal(await provision("empty", 2, {}), undefined);
    assert.deepEqual(deletions.map((request) => request.volume_id), ["no-topology", "too-small"]);
    assert.match(String(errors[0]), /no accessible topology/);
    assert.match(String(errors[1]), /smaller than the requested capacity/);
    assert.match(String(errors[2]), /empty volume/);
  } finally { await store.close(); }
});

test("CSI provisioning checks driver capabilities before allocating a volume", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const volumes = registry.getByPlural("persistentvolumes")!, claims = registry.getByPlural("persistentvolumeclaims")!;
  const manager = new CsiControllerManager(store, registry);
  const internal = manager as unknown as {
    provisionClaim(volume: ResourceDefinition, claim: object, storageClass: object, driver: string, client: object,
      csiNodes: Map<string, object>, nodes: Map<string, object>, name: string, selectedNode: undefined,
      source: object | undefined, attributes: object | undefined, signal: AbortSignal): Promise<void>;
  };
  const claim = { metadata: { name: "claim" }, spec: { resources: { requests: { storage: "1Gi" } } } };
  const snapshot = { namespace: "ns", name: "snap", uid: "snap-uid", snapshotHandle: "snapshot", resource: claims };
  const clone = { namespace: "ns", name: "source", uid: "source-uid", volumeHandle: "volume", resource: claims };
  const attempt = (capabilities: string[], source?: object, attributes?: object, targetClaim: object = claim) => internal.provisionClaim(
    volumes, targetClaim, {}, "example.csi.test", { controllerGetCapabilities: unary(() => ({
      capabilities: capabilities.map((type) => ({ rpc: { type } })),
    })) }, new Map(), new Map(), "pvc-uid", undefined, source, attributes, new AbortController().signal,
  );
  try {
    await assert.rejects(attempt([]), /CREATE_DELETE_VOLUME/);
    await assert.rejects(attempt(["CREATE_DELETE_VOLUME"], snapshot), /CREATE_DELETE_SNAPSHOT/);
    await assert.rejects(attempt(["CREATE_DELETE_VOLUME"], clone), /CLONE_VOLUME/);
    await assert.rejects(attempt(["CREATE_DELETE_VOLUME"], undefined, undefined,
      { metadata: { name: "claim" }, spec: { resources: { requests: { storage: "0" } } } }), /positive storage quantity/);
    await assert.rejects(attempt(["CREATE_DELETE_VOLUME"], undefined, undefined,
      { metadata: { name: "claim" }, spec: { resources: { requests: { storage: "1Gi" } } } }), /has no accessModes/);
    await assert.rejects(attempt(["CREATE_DELETE_VOLUME"], undefined, undefined,
      { metadata: { name: "claim" }, spec: { accessModes: ["Unknown"], resources: { requests: { storage: "1Gi" } } } }),
    /unsupported PersistentVolumeClaim access mode Unknown/);
    await assert.rejects(attempt(["CREATE_DELETE_VOLUME"], undefined, { metadata: { name: "other" }, driverName: "other.csi.test" }), /different CSI driver/);
    await assert.rejects(attempt(["CREATE_DELETE_VOLUME"], undefined, { metadata: { name: "fast" }, driverName: "example.csi.test" }), /MODIFY_VOLUME/);
  } finally { await store.close(); }
});

test("CSI provisioning skips stale claims and refuses conflicting storage assignments", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore(), driver = "example.csi.test";
  const claims = registry.getByPlural("persistentvolumeclaims")!, volumes = registry.getByPlural("persistentvolumes")!;
  const attachments = registry.getByPlural("volumeattachments", "storage.k8s.io", "v1")!;
  const errors: unknown[] = [];
  const manager = new CsiControllerManager(store, registry, { onError: (error) => errors.push(error) });
  const internal = manager as unknown as {
    clients: Map<string, object>;
    reconcileProvisioning(claimResource: ResourceDefinition, volumeResource: ResourceDefinition,
      attachmentResource: ResourceDefinition, claimItems: KubernetesObject[], classes: KubernetesObject[], attributes: KubernetesObject[],
      csiNodes: KubernetesObject[], nodes: KubernetesObject[], signal: AbortSignal): Promise<void>;
  };
  internal.clients.set(driver, {});
  const claim = (name: string, storageClassName?: string, options: {
    annotations?: Record<string, string>;
    spec?: Record<string, unknown>;
  } = {}): KubernetesObject => ({ apiVersion: "v1", kind: "PersistentVolumeClaim",
    metadata: { name, namespace: "ns", uid: name, ...(options.annotations === undefined ? {} : { annotations: options.annotations }) },
    spec: { accessModes: ["ReadWriteOnce"], resources: { requests: { storage: "1Gi" } },
      ...(storageClassName === undefined ? {} : { storageClassName }), ...options.spec },
  });
  const classes: KubernetesObject[] = [
    { apiVersion: "storage.k8s.io/v1", kind: "StorageClass", metadata: { name: "fast" }, provisioner: driver },
    { apiVersion: "storage.k8s.io/v1", kind: "StorageClass", metadata: { name: "waiting" }, provisioner: driver,
      volumeBindingMode: "WaitForFirstConsumer" },
    { apiVersion: "storage.k8s.io/v1", kind: "StorageClass", metadata: { name: "deleted", deletionTimestamp: "2026-01-01T00:00:00Z" },
      provisioner: driver },
    { apiVersion: "storage.k8s.io/v1", kind: "StorageClass", metadata: { name: "external" }, provisioner: "example.com/external" },
    { apiVersion: "storage.k8s.io/v1", kind: "StorageClass", metadata: { name: "missing-client" }, provisioner: "other.csi.test" },
    { apiVersion: "storage.k8s.io/v1", kind: "StorageClass", metadata: {} },
  ];
  const attributes: KubernetesObject[] = [
    { apiVersion: "storage.k8s.io/v1", kind: "VolumeAttributesClass", metadata: { name: "deleted", deletionTimestamp: "2026-01-01T00:00:00Z" },
      driverName: driver },
    { apiVersion: "storage.k8s.io/v1", kind: "VolumeAttributesClass", metadata: { name: "foreign" }, driverName: "other.csi.test" },
    { apiVersion: "storage.k8s.io/v1", kind: "VolumeAttributesClass", metadata: {} },
  ];
  const skipped = [
    (() => { const value = claim("deleting", "fast"); value.metadata.deletionTimestamp = "2026-01-01T00:00:00Z"; return value; })(),
    (() => { const value = claim("bound", "fast"); value.status = { phase: "Bound" }; return value; })(),
    claim("prebound", "fast", { spec: { volumeName: "static" } }),
    claim("selected-by-selector", "fast", { spec: { selector: { matchLabels: { app: "web" } } } }),
    claim("no-class"),
    claim("unknown-class", "unknown"),
    claim("deleted-class", "deleted"),
    claim("external-class", "external"),
    claim("missing-client", "missing-client"),
    claim("provisioner-mismatch", "fast", { annotations: { "volume.kubernetes.io/storage-provisioner": "other.csi.test" } }),
    claim("missing-attributes-class", "fast", { spec: { volumeAttributesClassName: "absent" } }),
    claim("deleted-attributes-class", "fast", { spec: { volumeAttributesClassName: "deleted" } }),
    claim("foreign-attributes-class", "fast", { spec: { volumeAttributesClassName: "foreign" } }),
    claim("wait-for-consumer", "waiting"),
    claim("unknown-selected-node", "fast", { annotations: { "volume.kubernetes.io/selected-node": "missing" } }),
    claim("unsupported-source", "fast", { spec: { dataSource: { kind: "Other", name: "source" } } }),
    claim("beta-storage-class", undefined, { annotations: { "volume.beta.kubernetes.io/storage-class": "fast" } }),
    (() => { const value = claim("missing-uid", "fast"); delete value.metadata.uid; return value; })(),
    (() => { const value = claim("missing-name", "fast"); delete value.metadata.name; return value; })(),
    (() => { const value = claim("missing-namespace", "fast"); delete value.metadata.namespace; return value; })(),
  ];
  const staticClaim = claim("static-match", "fast");
  const conflictClaim = claim("conflict", "fast");
  const malformedExistingClaim = claim("malformed-existing", "fast");
  try {
    await store.create(volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "static-volume" },
      spec: { storageClassName: "fast", capacity: { storage: "2Gi" }, accessModes: ["ReadWriteOnce"] }, status: { phase: "Available" } });
    await store.create(volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "pvc-conflict" },
      spec: { persistentVolumeReclaimPolicy: "Retain", claimRef: { name: "conflict", namespace: "ns", uid: "someone-else" },
        csi: { driver: "other.csi.test", volumeHandle: "conflict-handle" } }, status: { phase: "Bound" } });
    await store.create(volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "pvc-malformed-existing" },
      spec: { claimRef: { name: "malformed-existing", namespace: "ns", uid: "malformed-existing" },
        awsElasticBlockStore: { volumeID: "aws://broken/path/extra" } } });
    await internal.reconcileProvisioning(claims, volumes, attachments,
      [...skipped, staticClaim, conflictClaim, malformedExistingClaim], classes, attributes, [], [], new AbortController().signal);
    assert.equal(await store.get(volumes, undefined, "pvc-beta-storage-class"), undefined);
    assert.equal(await store.get(volumes, undefined, "pvc-static-match"), undefined);
    const existingConflict = await store.get(volumes, undefined, "pvc-conflict");
    assert.equal((existingConflict?.spec?.claimRef as Record<string, unknown> | undefined)?.uid, "someone-else");
    assert.equal(errors.length, 4);
    assert.match(String(errors[0]), /VolumeAttributesClass foreign uses a different CSI driver/);
    assert.match(String(errors[1]), /PersistentVolume pvc-conflict already exists for a different claim or CSI driver/);
    assert.match(String(errors[2]), /Invalid AWS EBS volume ID/);
    assert.match(String(errors[3]), /PersistentVolume pvc-malformed-existing already exists for a different claim or CSI driver/);
  } finally { await store.close(); }
});

test("CSI volume creation validates claim identity and reuses only the same allocation", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const volumes = registry.getByPlural("persistentvolumes")!;
  const manager = new CsiControllerManager(store, registry);
  const internal = manager as unknown as {
    createPersistentVolume(resource: ResourceDefinition, claim: KubernetesObject, storageClass: KubernetesObject,
      driver: string, pvName: string, volumeHandle: string, capacityBytes: bigint, volumeAttributes: Record<string, string>,
      fsType: string, nodeAffinity: Record<string, unknown> | undefined, secretReferences: Record<string, unknown>,
      provisionerSecret: { name: string; namespace: string } | undefined, volumeAttributesClassName: string | undefined,
      controllerModifySecret: { name: string; namespace: string } | undefined): Promise<void>;
  };
  const storageClass: KubernetesObject = { apiVersion: "storage.k8s.io/v1", kind: "StorageClass",
    metadata: { name: "fast" }, provisioner: "example.com/migrated", reclaimPolicy: "Retain", mountOptions: ["noatime"] };
  const claim: KubernetesObject = { apiVersion: "v1", kind: "PersistentVolumeClaim",
    metadata: { name: "data", namespace: "ns", uid: "claim-uid" },
    spec: { accessModes: ["ReadWriteOnce"], volumeMode: "Block" } };
  const create = (pvName: string, target: KubernetesObject = claim) => internal.createPersistentVolume(
    volumes, target, storageClass, "example.csi.test", pvName, "handle", 1024n, { zone: "east" }, "ext4", undefined,
    {}, { name: "provisioner-secret", namespace: "ns" }, undefined,
    { name: "modify-secret", namespace: "ns" },
  );
  try {
    await assert.rejects(create("invalid", { apiVersion: "v1", kind: "PersistentVolumeClaim",
      metadata: { name: "data", namespace: "ns" } }), /identity is incomplete/);

    await create("pv-data");
    const created = await store.get(volumes, undefined, "pv-data");
    assert.equal(created?.spec?.volumeMode, "Block");
    assert.equal(created?.spec?.persistentVolumeReclaimPolicy, "Retain");
    assert.equal(created?.metadata.annotations?.["pv.kubernetes.io/migrated-to"], "example.csi.test");
    assert.equal(created?.metadata.annotations?.["pv.kubernetes.io/provisioned-by"], "example.com/migrated");
    assert.equal(created?.metadata.annotations?.["volume.kubernetes.io/controller-modify-secret-name"], "modify-secret");
    await create("pv-data");

    await store.create(volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "pv-conflict" },
      spec: { claimRef: { uid: "other-claim" }, csi: { driver: "example.csi.test", volumeHandle: "handle" } } });
    await assert.rejects(create("pv-conflict"), /already exists with a different CSI allocation/);
  } finally { await store.close(); }
});

test("CSI storage provisioner annotations preserve migration and conflict states", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const claims = registry.getByPlural("persistentvolumeclaims")!;
  const manager = new CsiControllerManager(store, registry);
  const internal = manager as unknown as {
    ensureStorageProvisionerAnnotation(resource: ResourceDefinition, claim: KubernetesObject,
      provisioner: string, driver: string): Promise<KubernetesObject | undefined>;
  };
  const createClaim = (name: string, annotations?: Record<string, string>) => store.create(claims, {
    apiVersion: "v1", kind: "PersistentVolumeClaim",
    metadata: { name, namespace: "ns", ...(annotations === undefined ? {} : { annotations }) },
  });
  try {
    const migratedClaim = await createClaim("migrated");
    const migrated = await internal.ensureStorageProvisionerAnnotation(claims, migratedClaim, "example.com/provisioner", "example.csi.test");
    assert.equal(migrated?.metadata.annotations?.["volume.kubernetes.io/storage-provisioner"], "example.csi.test");
    assert.equal(migrated?.metadata.annotations?.["volume.beta.kubernetes.io/storage-provisioner"], "example.csi.test");
    assert.equal(migrated?.metadata.annotations?.["pv.kubernetes.io/migrated-to"], undefined);

    const annotatedClaim = await createClaim("annotated", { "volume.kubernetes.io/storage-provisioner": "example.com/provisioner" });
    const annotated = await internal.ensureStorageProvisionerAnnotation(claims, annotatedClaim, "example.com/provisioner", "example.csi.test");
    assert.equal(annotated?.metadata.annotations?.["volume.kubernetes.io/storage-provisioner"], "example.com/provisioner");
    assert.equal(annotated?.metadata.annotations?.["pv.kubernetes.io/migrated-to"], "example.csi.test");

    const directClaim = await createClaim("direct");
    const direct = await internal.ensureStorageProvisionerAnnotation(claims, directClaim, "example.csi.test", "example.csi.test");
    assert.equal(direct?.metadata.annotations?.["volume.kubernetes.io/storage-provisioner"], "example.csi.test");
    assert.equal(direct?.metadata.annotations?.["pv.kubernetes.io/migrated-to"], undefined);
    const unchanged = await internal.ensureStorageProvisionerAnnotation(claims, direct!, "example.csi.test", "example.csi.test");
    assert.equal(unchanged?.metadata.resourceVersion, direct?.metadata.resourceVersion);

    const conflictingClaim = await createClaim("conflicting", { "volume.kubernetes.io/storage-provisioner": "other.csi.test" });
    assert.equal(await internal.ensureStorageProvisionerAnnotation(claims, conflictingClaim, "example.csi.test", "example.csi.test"), undefined);
    assert.equal(await internal.ensureStorageProvisionerAnnotation(claims,
      { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: { name: "missing", namespace: "ns" } },
      "example.csi.test", "example.csi.test"), undefined);
  } finally { await store.close(); }
});
