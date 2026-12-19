import assert from "node:assert/strict";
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

async function fixture(expansion = "ONLINE", nodeExpansionRequired = false) {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore(), errors: unknown[] = [];
  const claims = registry.getByPlural("persistentvolumeclaims")!, volumes = registry.getByPlural("persistentvolumes")!;
  const classes = registry.getByPlural("storageclasses", "storage.k8s.io", "v1")!;
  const requests: Array<[string, Message]> = [];
  let invalidCapacity = false;
  const client = {
    controllerGetCapabilities: unary(() => ({ capabilities: ["CREATE_DELETE_VOLUME", "EXPAND_VOLUME", "MODIFY_VOLUME"].map((type) => ({ rpc: { type } })) })),
    controllerExpandVolume: unary((request) => { requests.push(["expand", request]); return {
      capacity_bytes: invalidCapacity ? "1" : "3221225472", node_expansion_required: nodeExpansionRequired,
    }; }),
    controllerModifyVolume: unary((request) => { requests.push(["modify", request]); return {}; }),
  };
  const identity = { getPluginCapabilities: unary(() => ({ capabilities: [{ volume_expansion: { type: expansion } }] })) };
  const manager = new CsiControllerManager(store, registry, { retryIntervalMs: 1, onError: (error) => errors.push(error) });
  const internal = manager as unknown as {
    clients: Map<string, object>; identityClients: Map<string, object>;
    reconcileVolumeExpansion(claims: ResourceDefinition, volumes: ResourceDefinition, claimItems: KubernetesObject[],
      volumeItems: KubernetesObject[], classes: KubernetesObject[], pods: KubernetesObject[], attachments: KubernetesObject[], signal: AbortSignal): Promise<void>;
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
  const expand = async (pods: KubernetesObject[] = []) => internal.reconcileVolumeExpansion(claims, volumes,
    await items(claims), await items(volumes), await items(classes), pods, [], signal);
  const modify = async (attributes: KubernetesObject[]) => internal.reconcileVolumeAttributesClassChanges(claims, volumes,
    await items(claims), await items(volumes), attributes, signal);
  return { store, registry, claims, volumes, claim, volume, expand, modify, requests, errors,
    setInvalidCapacity: () => { invalidCapacity = true; } };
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
