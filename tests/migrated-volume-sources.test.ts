import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../src/api/errors.js";
import { normalizeObject, ResourceRegistry } from "../src/api/resources.js";
import type { KubernetesObject } from "../src/api/types.js";
import { csiDriverForProvisioner, translateInTreeVolume, translatedPersistentVolume, translatedStorageClass } from "../src/storage/csi-migration.js";

const registry = new ResourceRegistry();
const pods = registry.getByPlural("pods")!, volumes = registry.getByPlural("persistentvolumes")!;

function invalid(field: string) {
  return (error: unknown) => error instanceof ApiError && error.details.causes?.some((cause) => cause.field === field) === true;
}

test("Migrated sources validate the upstream Pod and PersistentVolume fields", () => {
  for (const [kind, field] of [
    ["awsElasticBlockStore", "volumeID"], ["gcePersistentDisk", "pdName"], ["azureDisk", "diskName"],
    ["azureFile", "secretName"], ["cinder", "volumeID"], ["portworxVolume", "volumeID"], ["vsphereVolume", "volumePath"],
  ] as const) {
    const pod = { metadata: { name: "app" }, spec: { containers: [{ name: "app", image: "app" }], volumes: [{ name: "data", [kind]: {} }] } };
    const volume = { metadata: { name: "pv" }, spec: { [kind]: {} } };
    assert.throws(() => normalizeObject(pod, pods, "ns"), invalid(`spec.volumes[0].${kind}.${field}`));
    assert.throws(() => normalizeObject(volume, volumes), invalid(`spec.${kind}.${field}`));
  }
  const pv = (kind: string, value: object) => ({ metadata: { name: "pv" }, spec: { [kind]: value } });
  assert.throws(() => normalizeObject(pv("awsElasticBlockStore", { volumeID: "vol", partition: 256 }), volumes),
    invalid("spec.awsElasticBlockStore.partition"));
  assert.throws(() => normalizeObject(pv("azureDisk", { diskName: "disk", diskURI: "https://blob", kind: "Managed" }), volumes),
    invalid("spec.azureDisk.diskURI"));
  assert.throws(() => normalizeObject(pv("azureDisk", { diskName: "disk", diskURI: "/subscriptions/id", kind: "Managed", cachingMode: "bad" }), volumes),
    invalid("spec.azureDisk.cachingMode"));
  assert.throws(() => normalizeObject(pv("cinder", { volumeID: "id", secretRef: { name: "secret" } }), volumes),
    invalid("spec.cinder.secretRef.namespace"));
  assert.throws(() => normalizeObject(pv("azureFile", { secretName: "secret", shareName: "share", secretNamespace: "" }), volumes),
    invalid("spec.azureFile.secretNamespace"));
});

test("In-tree sources translate their handles, attributes and access modes", () => {
  const cases = [
    { source: { awsElasticBlockStore: { volumeID: "aws://us-east-1a/vol-123", partition: 2, readOnly: true } },
      driver: "ebs.csi.aws.com", handle: "vol-123", attributes: { partition: "2" }, readOnly: true },
    { source: { gcePersistentDisk: { pdName: "disk", readOnly: true } }, driver: "pd.csi.storage.gke.io",
      handle: "projects/UNSPECIFIED/zones/UNSPECIFIED/disks/disk", attributes: { partition: "" }, readOnly: true, mode: "ReadOnlyMany" },
    { source: { azureDisk: { diskName: "disk", diskURI: "/subscriptions/id", kind: "Managed", cachingMode: "ReadWrite", fsType: "ext4" } },
      driver: "disk.csi.azure.com", handle: "/subscriptions/id", attributes: { kind: "managed", cachingmode: "ReadWrite", fstype: "ext4" }, readOnly: false },
    { source: { azureFile: { secretName: "azure-storage-account-acct-secret", shareName: "share" } }, driver: "file.csi.azure.com",
      handle: "#acct#share#data#ns", attributes: { sharename: "share" }, readOnly: false, mode: "ReadWriteMany" },
    { source: { cinder: { volumeID: "disk", fsType: "xfs" } }, driver: "cinder.csi.openstack.org", handle: "disk", attributes: {}, readOnly: false },
    { source: { portworxVolume: { volumeID: "disk", readOnly: true } }, driver: "pxd.portworx.com", handle: "disk", attributes: {}, readOnly: false, mode: "ReadOnlyMany" },
    { source: { vsphereVolume: { volumePath: "[ds] disk.vmdk", storagePolicyName: "gold" } }, driver: "csi.vsphere.vmware.com",
      handle: "[ds] disk.vmdk", attributes: { storagepolicyname: "gold" }, readOnly: false },
  ];
  for (const entry of cases) {
    const translated = translateInTreeVolume(entry.source, undefined, { name: "data", namespace: "ns" })!;
    assert.equal(translated.csi.driver, entry.driver);
    assert.equal(translated.csi.volumeHandle, entry.handle);
    assert.deepEqual(translated.csi.volumeAttributes, entry.attributes);
    assert.equal(translated.csi.readOnly, entry.readOnly);
    assert.deepEqual(translated.accessModes, [entry.mode ?? "ReadWriteOnce"]);
  }
  assert.throws(() => translateInTreeVolume({ azureDisk: { kind: "Shared", diskURI: "https://blob" } }), /cannot be migrated/);
});

test("Migration translates PV topology and StorageClass parameters", () => {
  const volume: KubernetesObject = { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "pv", labels: {
    "topology.kubernetes.io/zone": "us-central1-a__us-central1-b",
  } }, spec: { gcePersistentDisk: { pdName: "disk", partition: 2 }, accessModes: ["ReadWriteMany", "ReadOnlyMany"] } };
  const translated = translatedPersistentVolume(volume)!;
  assert.deepEqual(translated.spec?.accessModes, ["ReadWriteOnce"]);
  assert.equal((translated.spec?.csi as Record<string, unknown>).volumeHandle, "projects/UNSPECIFIED/regions/us-central1/disks/disk");
  assert.equal(translated.spec?.gcePersistentDisk, undefined);
  const storageClass: KubernetesObject = { apiVersion: "storage.k8s.io/v1", kind: "StorageClass", metadata: { name: "fast" },
    provisioner: "kubernetes.io/aws-ebs", parameters: { zone: "us-east-1a", fsType: "xfs", iopsPerGB: "10" } };
  const result = translatedStorageClass(storageClass);
  assert.equal(csiDriverForProvisioner("kubernetes.io/aws-ebs"), "ebs.csi.aws.com");
  assert.deepEqual(result.parameters, { "csi.storage.k8s.io/fstype": "xfs", iopsPerGB: "10", allowautoiopspergbincrease: "true" });
  assert.deepEqual(result.allowedTopologies, [{ matchLabelExpressions: [{ key: "topology.ebs.csi.aws.com/zone", values: ["us-east-1a"] }] }]);
});
