import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../src/api/errors.js";
import { normalizeObject, ResourceRegistry } from "../../src/api/resources.js";

const registry = new ResourceRegistry();
const pods = registry.getByPlural("pods")!, volumes = registry.getByPlural("persistentvolumes")!;

function pod(kind: string, source: object) {
  return { metadata: { name: "app" }, spec: { containers: [{ name: "app", image: "app" }], volumes: [{ name: "data", [kind]: source }] } };
}

function volume(kind: string, source: object) {
  return { metadata: { name: "pv" }, spec: { accessModes: ["ReadWriteOnce"], capacity: { storage: "1Gi" }, [kind]: source } };
}

function invalid(field: string) {
  return (error: unknown) => error instanceof ApiError && error.details.causes?.some((cause) => cause.field === field) === true;
}

test("Legacy volume sources validate required fields in Pods and PersistentVolumes", () => {
  for (const [kind, field] of [
    ["glusterfs", "endpoints"], ["rbd", "monitors"], ["cephfs", "monitors"], ["photonPersistentDisk", "pdID"],
    ["scaleIO", "gateway"], ["quobyte", "registry"], ["storageos", "volumeName"],
  ] as const) {
    assert.throws(() => normalizeObject(pod(kind, {}), pods, "ns"), invalid(`spec.volumes[0].${kind}.${field}`));
    assert.throws(() => normalizeObject(volume(kind, {}), volumes, undefined), invalid(`spec.${kind}.${field}`));
  }
  assert.throws(() => normalizeObject(pod("flocker", {}), pods, "ns"), invalid("spec.volumes[0].flocker"));
  assert.throws(() => normalizeObject(volume("flocker", { datasetName: "a/b" }), volumes, undefined), invalid("spec.flocker.datasetName"));
  assert.throws(() => normalizeObject(volume("flocker", { datasetName: "a", datasetUUID: "b" }), volumes, undefined), invalid("spec.flocker"));
});

test("Legacy volume validation handles addresses, namespaces and references", () => {
  assert.doesNotThrow(() => normalizeObject(pod("quobyte", { registry: "host:123,[::1]:456", volume: "data" }), pods, "ns"));
  assert.throws(() => normalizeObject(pod("quobyte", { registry: "host", volume: "data" }), pods, "ns"), invalid("spec.volumes[0].quobyte.registry"));
  assert.throws(() => normalizeObject(volume("glusterfs", { endpoints: "ep", path: "data", endpointsNamespace: "BAD" }), volumes, undefined),
    invalid("spec.glusterfs.endpointsNamespace"));
  assert.throws(() => normalizeObject(volume("storageos", { volumeName: "data", secretRef: { name: "secret" } }), volumes, undefined),
    invalid("spec.storageos.secretRef.namespace"));
  assert.doesNotThrow(() => normalizeObject(pod("storageos", { volumeName: "data", secretRef: { name: "secret" } }), pods, "ns"));
});

test("Legacy volume warnings follow the upstream Pod and PersistentVolume paths", () => {
  const podWarnings: string[] = [], volumeWarnings: string[] = [];
  const source = { monitors: ["host"], image: "image" };
  normalizeObject(pod("rbd", source), pods, "ns", { warnings: podWarnings });
  normalizeObject(volume("rbd", source), volumes, undefined, { warnings: volumeWarnings });
  assert.deepEqual(podWarnings, ["spec.volumes[0].rbd: deprecated in v1.28, non-functional in v1.31+"]);
  assert.deepEqual(volumeWarnings, ["spec.rbd: deprecated in v1.28, non-functional in v1.31+"]);
  const storagePodWarnings: string[] = [], storageVolumeWarnings: string[] = [];
  normalizeObject(pod("storageos", { volumeName: "data" }), pods, "ns", { warnings: storagePodWarnings });
  normalizeObject(volume("storageos", { volumeName: "disk" }), volumes, undefined, { warnings: storageVolumeWarnings });
  assert.deepEqual(storagePodWarnings, ["spec.volumes[0].storageOS: deprecated in v1.22, non-functional in v1.25+"]);
  assert.deepEqual(storageVolumeWarnings, ["spec.storageOS: deprecated in v1.22, non-functional in v1.25+"]);
});
