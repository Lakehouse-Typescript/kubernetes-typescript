import assert from "node:assert/strict";
import { status as grpcStatus } from "@grpc/grpc-js";
import { setTimeout as delay } from "node:timers/promises";
import test from "node:test";
import { ResourceRegistry, type ResourceDefinition } from "../src/api/resources.js";
import type { KubernetesObject } from "../src/api/types.js";
import { CsiControllerManager } from "../src/cluster/csi-controller-manager.js";
import { MemoryObjectStore } from "../src/storage/memory-object-store.js";

type Message = Record<string, unknown>;
type Callback = (error: Error | null, response: Message) => void;
const driver = "example.csi.test";

function unary(handler: (request: Message) => Message) {
  return (request: Message, _metadata: unknown, _options: unknown, callback: Callback) => {
    queueMicrotask(() => { try { callback(null, handler(request)); } catch (error) { callback(error as Error, {}); } });
    return { cancel() {} };
  };
}

async function fixture(expansion = "ONLINE", nodeExpansionRequired = false,
  capabilities = ["CREATE_DELETE_VOLUME", "EXPAND_VOLUME", "MODIFY_VOLUME"], retryIntervalMs = 1) {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore(), errors: unknown[] = [];
  const claims = registry.getByPlural("persistentvolumeclaims")!, volumes = registry.getByPlural("persistentvolumes")!;
  const classes = registry.getByPlural("storageclasses", "storage.k8s.io", "v1")!;
  const requests: Array<[string, Message]> = [];
  let invalidCapacity = false;
  let modifyError: Error | undefined;
  let expandError: Error | undefined;
  const client = {
    controllerGetCapabilities: unary(() => ({ capabilities: capabilities.map((type) => ({ rpc: { type } })) })),
    controllerExpandVolume: unary((request) => { requests.push(["expand", request]);
      if (expandError !== undefined) throw expandError;
      return {
      capacity_bytes: invalidCapacity ? "1" : "3221225472", node_expansion_required: nodeExpansionRequired,
    }; }),
    controllerModifyVolume: unary((request) => {
      requests.push(["modify", request]);
      if (modifyError !== undefined) throw modifyError;
      return {};
    }),
  };
  const identity = { getPluginCapabilities: unary(() => ({ capabilities: [{ volume_expansion: { type: expansion } }] })) };
  const manager = new CsiControllerManager(store, registry, { retryIntervalMs, onError: (error) => errors.push(error) });
  const internal = manager as unknown as {
    clients: Map<string, object>; identityClients: Map<string, object>;
    reconcileVolumeExpansion(claims: ResourceDefinition, volumes: ResourceDefinition, claimItems: KubernetesObject[],
      volumeItems: KubernetesObject[], classes: KubernetesObject[], pods: KubernetesObject[], attachments: KubernetesObject[], signal: AbortSignal): Promise<void>;
    updatePersistentVolumeCapacity(resource: ResourceDefinition, volume: KubernetesObject, driver: string,
      volumeHandle: string, capacityBytes: bigint): Promise<KubernetesObject | undefined>;
    reconcileVolumeAttributesClassChanges(claims: ResourceDefinition, volumes: ResourceDefinition, claimItems: KubernetesObject[],
      volumeItems: KubernetesObject[], classes: KubernetesObject[], signal: AbortSignal): Promise<void>;
  };
  internal.clients.set(driver, client);
  internal.identityClients.set(driver, identity);
  await store.create(classes, { apiVersion: "storage.k8s.io/v1", kind: "StorageClass", metadata: { name: "fast" },
    provisioner: driver, allowVolumeExpansion: true });
  await store.create(claims, { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: { name: "data", namespace: "test", uid: "claim" },
    spec: { storageClassName: "fast", volumeName: "disk", resources: { requests: { storage: "2Gi" } } },
    status: { phase: "Bound", capacity: { storage: "1Gi" } } });
  await store.create(volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "disk", uid: "volume" },
    spec: { capacity: { storage: "1Gi" }, accessModes: ["ReadWriteOnce"],
      claimRef: { name: "data", namespace: "test", uid: "claim" }, csi: { driver, volumeHandle: "handle" } } });
  const claim = async () => (await store.get(claims, "test", "data"))!;
  const volume = async () => (await store.get(volumes, undefined, "disk"))!;
  const items = async (resource: ResourceDefinition) => (await store.list(resource)).items;
  const signal = new AbortController().signal;
  const expand = async (pods: KubernetesObject[] = [], attachmentItems: KubernetesObject[] = []) => internal.reconcileVolumeExpansion(claims, volumes,
    await items(claims), await items(volumes), await items(classes), pods, attachmentItems, signal);
  const modify = async (attributes: KubernetesObject[]) => internal.reconcileVolumeAttributesClassChanges(claims, volumes,
    await items(claims), await items(volumes), attributes, signal);
  return { store, registry, claims, volumes, claim, volume, expand, modify, requests, errors,
    updateCapacity: (current: KubernetesObject, bytes: bigint) => internal.updatePersistentVolumeCapacity(
      volumes, current, driver, "handle", bytes),
    setInvalidCapacity: () => { invalidCapacity = true; }, setModifyError: (error?: Error) => { modifyError = error; },
    setExpandError: (error?: Error) => { expandError = error; } };
}

test("CSI expansion updates capacities and reports node work when required", async () => {
  for (const nodeRequired of [false, true]) {
    const f = await fixture("ONLINE", nodeRequired);
    try {
      await f.expand();
      assert.equal(f.requests[0]?.[0], "expand");
      assert.deepEqual(f.requests[0]?.[1].capacity_range, { required_bytes: "2147483648" });
      assert.deepEqual((await f.volume()).spec?.capacity, { storage: "3221225472" });
      const status = (await f.claim()).status!;
      if (nodeRequired) {
        assert.deepEqual(status.allocatedResourceStatuses, { storage: "NodeResizePending" });
        assert.ok((status.conditions as Array<{ type: string }>).some((condition) => condition.type === "FileSystemResizePending"));
        assert.deepEqual(status.capacity, { storage: "1Gi" });
      } else {
        assert.deepEqual(status.capacity, { storage: "3221225472" });
        assert.equal((await f.claim()).metadata.annotations?.["volume.kubernetes.io/node-expansion-not-required"], "true");
      }
      await f.expand();
      assert.equal(f.requests.length, 1);
      assert.deepEqual(f.errors, []);
    } finally { await f.store.close(); }
  }
});

test("CSI controller expansion receives the referenced Secret data", async () => {
  const f = await fixture();
  const secrets = f.registry.getByPlural("secrets")!;
  try {
    await f.store.create(secrets, { apiVersion: "v1", kind: "Secret", metadata: { name: "expand", namespace: "test" },
      data: { token: Buffer.from("controller-credential").toString("base64") } });
    const volume = await f.volume();
    const csi = volume.spec?.csi as Record<string, unknown>;
    await f.store.update(f.volumes, { ...volume, spec: { ...volume.spec,
      csi: { ...csi, controllerExpandSecretRef: { name: "expand", namespace: "test" } },
    } }, volume.metadata.resourceVersion);

    await f.expand();

    assert.deepEqual(f.requests[0]?.[1].secrets, { token: "controller-credential" });
  } finally { await f.store.close(); }
});

test("CSI capacity updates verify the live volume and only grow its capacity", async () => {
  const f = await fixture();
  const oneGi = 1_073_741_824n;
  const twoGi = 2_147_483_648n;
  try {
    const original = await f.volume();
    assert.equal(await f.updateCapacity({ ...original, metadata: { ...original.metadata, name: "" } }, twoGi), undefined);
    assert.equal(await f.updateCapacity({ ...original, metadata: { ...original.metadata, name: "missing" } }, twoGi), undefined);

    const deleting = await f.store.create(f.volumes, { apiVersion: "v1", kind: "PersistentVolume",
      metadata: { name: "deleting", deletionTimestamp: "2026-12-01T00:00:00Z" },
      spec: { csi: { driver, volumeHandle: "handle" }, capacity: { storage: "1Gi" } } });
    assert.equal(await f.updateCapacity(deleting, twoGi), undefined);

    const mismatched = await f.store.create(f.volumes, { apiVersion: "v1", kind: "PersistentVolume",
      metadata: { name: "mismatched" }, spec: { csi: { driver: "other.csi.test", volumeHandle: "handle" },
        capacity: { storage: "1Gi" } } });
    assert.equal(await f.updateCapacity(mismatched, twoGi), undefined);

    const missingSpec = await f.store.create(f.volumes, { apiVersion: "v1", kind: "PersistentVolume",
      metadata: { name: "missing-spec" } });
    assert.equal(await f.updateCapacity(missingSpec, twoGi), undefined);

    const same = await f.updateCapacity(original, oneGi);
    assert.equal(same?.metadata.resourceVersion, original.metadata.resourceVersion);
    const grown = await f.updateCapacity(original, twoGi);
    assert.equal((grown?.spec?.capacity as Message | undefined)?.storage, "2147483648");
    const kept = await f.updateCapacity(original, oneGi);
    assert.equal(kept?.metadata.resourceVersion, grown?.metadata.resourceVersion);

    const emptyCapacity = await f.store.create(f.volumes, { apiVersion: "v1", kind: "PersistentVolume",
      metadata: { name: "empty-capacity" }, spec: { csi: { driver, volumeHandle: "handle" }, capacity: {} } });
    const initialized = await f.updateCapacity(emptyCapacity, oneGi);
    assert.equal((initialized?.spec?.capacity as Message | undefined)?.storage, "1073741824");
    const absentCapacity = await f.store.create(f.volumes, { apiVersion: "v1", kind: "PersistentVolume",
      metadata: { name: "absent-capacity" }, spec: { csi: { driver, volumeHandle: "handle" } } });
    const initializedAbsent = await f.updateCapacity(absentCapacity, oneGi);
    assert.equal((initializedAbsent?.spec?.capacity as Message | undefined)?.storage, "1073741824");
  } finally { await f.store.close(); }
});

test("offline expansion waits for the volume to be unused and rejects invalid capacity", async () => {
  const f = await fixture("OFFLINE");
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "test" },
    spec: { nodeName: "node", volumes: [{ name: "data", persistentVolumeClaim: { claimName: "data" } }] }, status: { phase: "Running" } };
  try {
    await f.expand([pod]);
    assert.equal(f.requests.length, 0);
    await delay(5);
    f.setInvalidCapacity();
    await f.expand([{ ...pod, status: { phase: "Succeeded" } }]);
    assert.equal((await f.volume()).spec?.capacity && ((await f.volume()).spec?.capacity as Message).storage, "1Gi");
    assert.deepEqual((await f.claim()).status?.allocatedResourceStatuses, { storage: "ControllerResizeInfeasible" });
    assert.match(String(f.errors[0]), /invalid expanded capacity/);
  } finally { await f.store.close(); }
});

test("offline expansion waits for an attached PersistentVolume to detach", async () => {
  const f = await fixture("OFFLINE");
  const attachment: KubernetesObject = { apiVersion: "storage.k8s.io/v1", kind: "VolumeAttachment",
    metadata: { name: "disk-node" }, spec: { source: { persistentVolumeName: "disk" } }, status: { attached: true } };
  try {
    await f.expand([], [attachment]);
    assert.equal(f.requests.length, 0);
  } finally { await f.store.close(); }
});

test("CSI volume attribute changes progress from pending to applied", async () => {
  const f = await fixture();
  try {
    const claim = await f.claim();
    await f.store.update(f.claims, { ...claim, spec: { ...claim.spec, volumeAttributesClassName: "gold" } });
    await f.modify([]);
    assert.deepEqual((await f.claim()).status?.modifyVolumeStatus, { targetVolumeAttributesClassName: "gold", status: "Pending" });
    await delay(5);
    const attributes: KubernetesObject = { apiVersion: "storage.k8s.io/v1", kind: "VolumeAttributesClass",
      metadata: { name: "gold" }, driverName: driver, parameters: { iops: "5000" } };
    await f.modify([attributes]);
    assert.deepEqual(f.requests[0]?.[1], { volume_id: "handle", mutable_parameters: { iops: "5000" }, secrets: {} });
    assert.equal((await f.volume()).spec?.volumeAttributesClassName, "gold");
    assert.equal((await f.claim()).status?.currentVolumeAttributesClassName, "gold");
    assert.equal((await f.claim()).status?.modifyVolumeStatus, undefined);
    assert.deepEqual(f.errors, []);
  } finally { await f.store.close(); }
});

test("CSI volume attribute reconciliation repairs a volume already reported by the claim", async () => {
  const f = await fixture();
  try {
    const claim = await f.claim();
    await f.store.update(f.claims, {
      ...claim,
      spec: { ...claim.spec, volumeAttributesClassName: "gold" },
      status: { ...claim.status, currentVolumeAttributesClassName: "gold" },
    });
    await f.modify([]);
    assert.equal((await f.volume()).spec?.volumeAttributesClassName, "gold");
    assert.equal((await f.claim()).status?.currentVolumeAttributesClassName, "gold");
    assert.equal((await f.claim()).status?.modifyVolumeStatus, undefined);
    assert.deepEqual(f.errors, []);
  } finally { await f.store.close(); }
});

test("CSI volume attribute reconciliation reports malformed migrated PersistentVolumes", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore(), errors: unknown[] = [];
  const claims = registry.getByPlural("persistentvolumeclaims")!;
  const volumes = registry.getByPlural("persistentvolumes")!;
  const manager = new CsiControllerManager(store, registry, { onError: (error) => errors.push(error) });
  const internal = manager as unknown as {
    reconcileVolumeAttributesClassChanges(claimResource: ResourceDefinition, volumeResource: ResourceDefinition,
      claimItems: KubernetesObject[], volumeItems: KubernetesObject[], classes: KubernetesObject[], signal: AbortSignal): Promise<void>;
  };
  const claim: KubernetesObject = { apiVersion: "v1", kind: "PersistentVolumeClaim",
    metadata: { name: "data", namespace: "test", uid: "claim" },
    spec: { volumeName: "broken", volumeAttributesClassName: "gold" }, status: { phase: "Bound" } };
  const volume: KubernetesObject = { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "broken" },
    spec: { claimRef: { name: "data", namespace: "test", uid: "claim" },
      azureDisk: { kind: "unmanaged", diskURI: "disk" } } };
  try {
    await internal.reconcileVolumeAttributesClassChanges(claims, volumes, [claim], [volume], [], new AbortController().signal);
    assert.equal(errors.length, 1);
    assert.match(String(errors[0]), /cannot be migrated to CSI/);
  } finally { await store.close(); }
});

test("CSI volume attribute changes retry temporary failures and record terminal errors", async () => {
  const f = await fixture();
  const attributes: KubernetesObject = { apiVersion: "storage.k8s.io/v1", kind: "VolumeAttributesClass",
    metadata: { name: "gold" }, driverName: driver, parameters: { iops: "5000" } };
  try {
    const claim = await f.claim();
    await f.store.update(f.claims, { ...claim, spec: { ...claim.spec, volumeAttributesClassName: "gold" } });
    f.setModifyError(Object.assign(new Error("temporarily unavailable"), { code: grpcStatus.UNAVAILABLE }));
    await f.modify([attributes]);
    assert.equal((await f.claim()).status?.modifyVolumeStatus &&
      ((await f.claim()).status?.modifyVolumeStatus as Message).status, "InProgress");
    assert.equal((await f.volume()).spec?.volumeAttributesClassName, undefined);
    await delay(5);
    f.setModifyError(Object.assign(new Error("invalid parameters"), { code: grpcStatus.INVALID_ARGUMENT }));
    await f.modify([attributes]);
    assert.deepEqual((await f.claim()).status?.modifyVolumeStatus, { targetVolumeAttributesClassName: "gold", status: "Infeasible" });
    assert.equal(f.requests.length, 2);
    f.setModifyError();
    await f.modify([attributes]);
    assert.equal(f.requests.length, 2);
    const updated = await f.claim();
    await f.store.update(f.claims, { ...updated, spec: { ...updated.spec, volumeAttributesClassName: "platinum" } });
    await f.modify([{ ...attributes, metadata: { name: "platinum" } }]);
    assert.equal((await f.claim()).status?.currentVolumeAttributesClassName, "platinum");
    assert.equal((await f.volume()).spec?.volumeAttributesClassName, "platinum");
    assert.equal(f.errors.length, 2);
  } finally { await f.store.close(); }
});

test("CSI rejects a volume attributes class from a different driver", async () => {
  const f = await fixture();
  try {
    const claim = await f.claim();
    await f.store.update(f.claims, { ...claim, spec: { ...claim.spec, volumeAttributesClassName: "gold" } });
    await f.modify([{ apiVersion: "storage.k8s.io/v1", kind: "VolumeAttributesClass", metadata: { name: "gold" },
      driverName: "another.csi.test", parameters: {} }]);
    assert.deepEqual((await f.claim()).status?.modifyVolumeStatus, { targetVolumeAttributesClassName: "gold", status: "Infeasible" });
    assert.equal(f.requests.length, 0);
    assert.match(String(f.errors[0]), /different CSI driver/);
  } finally { await f.store.close(); }
});

test("controller expansion retries transient failures and resumes after an infeasible request changes", async () => {
  const f = await fixture();
  try {
    f.setExpandError(Object.assign(new Error("unavailable"), { code: grpcStatus.UNAVAILABLE }));
    await f.expand();
    assert.deepEqual((await f.claim()).status?.allocatedResourceStatuses, { storage: "ControllerResizeInProgress" });
    assert.equal(((await f.volume()).spec?.capacity as Message).storage, "1Gi");
    await delay(5);
    f.setExpandError(Object.assign(new Error("unsupported size"), { code: grpcStatus.OUT_OF_RANGE }));
    await f.expand();
    const failed = await f.claim();
    assert.deepEqual(failed.status?.allocatedResourceStatuses, { storage: "ControllerResizeInfeasible" });
    assert.ok((failed.status?.conditions as Array<{ type: string }>).some((entry) => entry.type === "ControllerResizeError"));
    await f.expand();
    assert.equal(f.requests.length, 2);
    await f.store.update(f.claims, { ...failed, spec: { ...failed.spec, resources: { requests: { storage: "3Gi" } } } });
    f.setExpandError();
    await f.expand();
    assert.equal(f.requests.length, 3);
    assert.deepEqual((await f.claim()).status?.capacity, { storage: "3221225472" });
    assert.equal(f.errors.length, 2);
  } finally { await f.store.close(); }
});

test("online node-only expansion handles block volumes and offline drivers wait", async () => {
  for (const expansion of ["ONLINE", "OFFLINE"]) {
    const f = await fixture(expansion, false, ["CREATE_DELETE_VOLUME"]);
    try {
      const claim = await f.claim();
      await f.store.update(f.claims, { ...claim, spec: { ...claim.spec, volumeMode: "Block" } });
      await f.expand();
      assert.equal(f.requests.length, 0);
      if (expansion === "ONLINE") {
        assert.deepEqual((await f.claim()).status?.allocatedResourceStatuses, { storage: "NodeResizePending" });
        assert.ok(!( ((await f.claim()).status?.conditions ?? []) as Array<{ type: string }>).some((entry) => entry.type === "FileSystemResizePending"));
        assert.equal(((await f.volume()).spec?.capacity as Message).storage, "2147483648");
      } else {
        assert.equal((await f.claim()).status?.allocatedResourceStatuses, undefined);
        assert.equal(((await f.volume()).spec?.capacity as Message).storage, "1Gi");
      }
    } finally { await f.store.close(); }
  }
});

test("volume attributes can be cleared and unsupported drivers report infeasibility", async () => {
  const attributes: KubernetesObject = { apiVersion: "storage.k8s.io/v1", kind: "VolumeAttributesClass",
    metadata: { name: "gold" }, driverName: driver, parameters: { iops: "5000" } };
  const f = await fixture();
  try {
    const claim = await f.claim();
    await f.store.update(f.claims, { ...claim, spec: { ...claim.spec, volumeAttributesClassName: "gold" } });
    await f.modify([attributes]);
    const applied = await f.claim();
    await f.store.update(f.claims, { ...applied, spec: { ...applied.spec, volumeAttributesClassName: "" } });
    await f.modify([attributes]);
    assert.deepEqual(f.requests[1]?.[1].mutable_parameters, {});
    assert.equal((await f.claim()).status?.currentVolumeAttributesClassName, undefined);
    assert.equal((await f.volume()).spec?.volumeAttributesClassName, undefined);
  } finally { await f.store.close(); }
  const unsupported = await fixture("ONLINE", false, ["CREATE_DELETE_VOLUME"]);
  try {
    const claim = await unsupported.claim();
    await unsupported.store.update(unsupported.claims, { ...claim, spec: { ...claim.spec, volumeAttributesClassName: "gold" } });
    await unsupported.modify([attributes]);
    assert.equal((await unsupported.claim()).status?.modifyVolumeStatus &&
      ((await unsupported.claim()).status?.modifyVolumeStatus as Message).status, "Infeasible");
    assert.equal(unsupported.requests.length, 0);
    assert.match(String(unsupported.errors[0]), /does not advertise MODIFY_VOLUME/);
  } finally { await unsupported.store.close(); }
});

test("node resize states wait for node work and retry when the requested size changes", async () => {
  for (const [state, allocated, shouldExpand] of [
    ["NodeResizePending", "2Gi", false],
    ["NodeResizeInProgress", "2Gi", false],
    ["NodeResizeInfeasible", "2Gi", false],
    ["NodeResizeFailed", "2Gi", false],
    ["NodeResizeFailed", "3Gi", false],
    ["NodeResizeInfeasible", "1Gi", true],
  ] as const) {
    const f = await fixture("ONLINE", true);
    try {
      const claim = await f.claim();
      await f.store.update(f.claims, { ...claim, status: { ...claim.status,
        allocatedResources: { storage: allocated }, allocatedResourceStatuses: { storage: state },
        conditions: [{ type: "NodeResizeError", status: "True", message: "node resize failed" }] } });
      await f.expand();
      assert.equal(f.requests.length, shouldExpand ? 1 : 0, `${state} with ${allocated}`);
      if (shouldExpand) {
        const status = (await f.claim()).status!;
        assert.deepEqual(status.allocatedResourceStatuses, { storage: "NodeResizePending" });
        assert.deepEqual(status.allocatedResources, { storage: "2Gi" });
        assert.ok(!(status.conditions as Array<{ type: string }>).some((entry) => entry.type === "NodeResizeError"));
      }
      assert.deepEqual(f.errors, []);
    } finally { await f.store.close(); }
  }
});

test("expansion waits for a matching bound volume and an expandable storage class", async () => {
  for (const change of ["claim-reference", "volume-reference", "storage-class"] as const) {
    const f = await fixture();
    try {
      if (change === "claim-reference") {
        const volume = await f.volume();
        await f.store.update(f.volumes, { ...volume, spec: { ...volume.spec,
          claimRef: { name: "data", namespace: "test", uid: "previous-claim" } } });
      } else if (change === "volume-reference") {
        const claim = await f.claim();
        await f.store.update(f.claims, { ...claim, spec: { ...claim.spec, volumeName: "other-disk" } });
      } else {
        const classes = f.registry.getByPlural("storageclasses", "storage.k8s.io", "v1")!;
        const storageClass = (await f.store.get(classes, undefined, "fast"))!;
        await f.store.update(classes, { ...storageClass, allowVolumeExpansion: false });
      }
      await f.expand();
      assert.equal(f.requests.length, 0, change);
      assert.deepEqual((await f.volume()).spec?.capacity, { storage: "1Gi" });
      assert.deepEqual(f.errors, []);
    } finally { await f.store.close(); }
  }
});

test("CSI expansion skips invalid capacity and unsupported driver expansion modes", async () => {
  const unsupported = await fixture("UNSUPPORTED");
  try {
    await unsupported.expand();
    assert.equal(unsupported.requests.length, 0);
    assert.equal((await unsupported.claim()).status?.allocatedResourceStatuses, undefined);
  } finally { await unsupported.store.close(); }

  const invalidRequest = await fixture();
  try {
    const claim = await invalidRequest.claim();
    await invalidRequest.store.update(invalidRequest.claims, { ...claim,
      spec: { ...claim.spec, resources: { requests: { storage: "invalid" } } } });
    await invalidRequest.expand();
    assert.equal(invalidRequest.requests.length, 0);
    assert.deepEqual(invalidRequest.errors, []);
  } finally { await invalidRequest.store.close(); }

  const invalidVolumeCapacity = await fixture();
  try {
    const volume = await invalidVolumeCapacity.volume();
    await invalidVolumeCapacity.store.update(invalidVolumeCapacity.volumes, { ...volume,
      spec: { ...volume.spec, capacity: { storage: "0" } } });
    await invalidVolumeCapacity.expand();
    assert.equal(invalidVolumeCapacity.requests.length, 0);
    assert.deepEqual(invalidVolumeCapacity.errors, []);
  } finally { await invalidVolumeCapacity.store.close(); }
});

test("CSI expansion returns immediately when its reconciliation signal is already aborted", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const claims = registry.getByPlural("persistentvolumeclaims")!, volumes = registry.getByPlural("persistentvolumes")!;
  const manager = new CsiControllerManager(store, registry) as unknown as {
    reconcileVolumeExpansion(claimResource: ResourceDefinition, volumeResource: ResourceDefinition,
      claimItems: KubernetesObject[], volumeItems: KubernetesObject[], classes: KubernetesObject[],
      pods: KubernetesObject[], attachments: KubernetesObject[], signal: AbortSignal): Promise<void>;
  };
  const controller = new AbortController();
  controller.abort();
  try {
    await manager.reconcileVolumeExpansion(claims, volumes, [{} as KubernetesObject], [], [], [], [], controller.signal);
    assert.deepEqual((await store.list(volumes)).items, []);
  } finally { await store.close(); }
});

test("CSI expansion reports malformed migrated volumes and skips missing CSI identities", async () => {
  for (const scenario of ["malformed-migration", "missing-driver", "missing-handle", "unknown-driver"] as const) {
    const f = await fixture();
    try {
      const volume = await f.volume();
      if (scenario === "malformed-migration") {
        await f.store.update(f.volumes, { ...volume, spec: {
          capacity: volume.spec?.capacity,
          claimRef: volume.spec?.claimRef,
          azureDisk: { kind: "unmanaged", diskURI: "disk" },
        } }, volume.metadata.resourceVersion);
      } else {
        const csi = { ...(volume.spec?.csi as Message) };
        if (scenario === "missing-driver") delete csi.driver;
        if (scenario === "missing-handle") delete csi.volumeHandle;
        if (scenario === "unknown-driver") csi.driver = "unregistered.csi.test";
        await f.store.update(f.volumes, { ...volume, spec: { ...volume.spec, csi } }, volume.metadata.resourceVersion);
      }

      await f.expand();

      assert.equal(f.requests.length, 0, scenario);
      assert.equal(f.errors.length, scenario === "malformed-migration" ? 1 : 0, scenario);
      if (scenario === "malformed-migration") assert.match(String(f.errors[0]), /cannot be migrated to CSI/);
    } finally { await f.store.close(); }
  }
});

test("CSI expansion preserves a larger PV when the PVC has no reported capacity", async () => {
  const f = await fixture();
  try {
    const claim = await f.claim();
    const volume = await f.volume();
    await f.store.update(f.claims, { ...claim, status: { phase: "Bound" } });
    await f.store.update(f.volumes, { ...volume, spec: {
      ...volume.spec,
      capacity: { storage: "3Gi" },
    } }, volume.metadata.resourceVersion);

    await f.expand();

    assert.equal(f.requests.length, 1);
    assert.deepEqual((await f.volume()).spec?.capacity, { storage: "3Gi" });
    assert.deepEqual((await f.claim()).status?.capacity, { storage: "3221225472" });
    assert.deepEqual(f.errors, []);
  } finally { await f.store.close(); }
});

test("offline expansion suppresses repeated work while a volume remains in use", async () => {
  const f = await fixture("OFFLINE", false, ["CREATE_DELETE_VOLUME", "EXPAND_VOLUME"], 10_000);
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "test" },
    spec: { nodeName: "node", volumes: [{ name: "data", persistentVolumeClaim: { claimName: "data" } }] }, status: { phase: "Running" } };
  try {
    await f.expand([pod]);
    await f.expand([pod]);

    assert.equal(f.requests.length, 0);
    assert.deepEqual((await f.claim()).status?.allocatedResourceStatuses, undefined);
    assert.deepEqual(f.errors, []);
  } finally { await f.store.close(); }
});
