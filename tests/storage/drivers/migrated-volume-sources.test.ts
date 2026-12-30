import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { normalizeObject, ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { csiDriverForProvisioner, inlineMigrationVolume, translateInTreeVolume, translatedPersistentVolume,
  translatedStorageClass } from "../../../src/storage/csi-migration.js";

const registry = new ResourceRegistry();
const storageClassBase = { apiVersion: "storage.k8s.io/v1", kind: "StorageClass", metadata: { name: "sc" } };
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
    assert.throws(() => normalizeObject(volume, volumes, undefined), invalid(`spec.${kind}.${field}`));
  }
  const pv = (kind: string, value: object) => ({ metadata: { name: "pv" }, spec: { [kind]: value } });
  assert.throws(() => normalizeObject(pv("awsElasticBlockStore", { volumeID: "vol", partition: 256 }), volumes, undefined),
    invalid("spec.awsElasticBlockStore.partition"));
  assert.throws(() => normalizeObject(pv("azureDisk", { diskName: "disk", diskURI: "https://blob", kind: "Managed" }), volumes, undefined),
    invalid("spec.azureDisk.diskURI"));
  assert.throws(() => normalizeObject(pv("azureDisk", { diskName: "disk", diskURI: "/subscriptions/id", kind: "Managed", cachingMode: "bad" }), volumes, undefined),
    invalid("spec.azureDisk.cachingMode"));
  assert.throws(() => normalizeObject(pv("cinder", { volumeID: "id", secretRef: { name: "secret" } }), volumes, undefined),
    invalid("spec.cinder.secretRef.namespace"));
  assert.throws(() => normalizeObject(pv("azureFile", { secretName: "secret", shareName: "share", secretNamespace: "" }), volumes, undefined),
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

test("StorageClass migration translates Azure zones and vSphere parameters", () => {
  const azure = translatedStorageClass({ apiVersion: "storage.k8s.io/v1", kind: "StorageClass", metadata: { name: "azure" },
    provisioner: "kubernetes.io/azure-disk", allowedTopologies: [{ matchLabelExpressions: [
      { key: "failure-domain.beta.kubernetes.io/zone", values: ["1", "east"] },
    ] }] });
  assert.deepEqual(azure.allowedTopologies, [{ matchLabelExpressions: [
    { key: "topology.disk.csi.azure.com/zone", values: ["", "east"] },
  ] }]);

  const vsphere = translatedStorageClass({ apiVersion: "storage.k8s.io/v1", kind: "StorageClass", metadata: { name: "vsphere" },
    provisioner: "kubernetes.io/vsphere-volume", parameters: { datastore: "fast", diskFormat: "thin", fsType: "xfs" } });
  assert.deepEqual(vsphere.parameters, {
    "datastore-migrationparam": "fast", "diskformat-migrationparam": "thin", "csi.storage.k8s.io/fstype": "xfs",
    csimigration: "true",
  });

  assert.throws(() => translatedStorageClass({ ...storageClassBase, provisioner: "kubernetes.io/aws-ebs", parameters: { zone: "a", zones: "b" } }),
    /both zone and zones/);
  assert.throws(() => translatedStorageClass({ ...storageClassBase, provisioner: "kubernetes.io/gce-pd", parameters: { zone: "a" },
    allowedTopologies: [{ matchLabelExpressions: [] }] }), /both allowedTopologies and zone parameters/);

  const portworx = translatedStorageClass({ ...storageClassBase, provisioner: "kubernetes.io/portworx-volume", parameters: {
    "openstorage.io/auth-secret-name": "storage-auth", "openstorage.io/auth-secret-namespace": "team",
  } });
  assert.equal((portworx.parameters as Record<string, string>)?.["csi.storage.k8s.io/provisioner-secret-name"], "storage-auth");
  assert.equal((portworx.parameters as Record<string, string>)?.["csi.storage.k8s.io/node-stage-secret-namespace"], "team");
});

test("in-tree volume migration retains Azure File and Portworx secret references", () => {
  const azureVolume: KubernetesObject = { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "file" },
    spec: { claimRef: { namespace: "team" } } };
  const file = translateInTreeVolume({ azureFile: { secretName: "azure-secret", shareName: "shared" } }, azureVolume)!;
  assert.equal(file.csi.volumeHandle, "#azure-secret#shared#file#team");
  assert.deepEqual(file.csi.nodeStageSecretRef, { name: "azure-secret", namespace: "team" });

  const portworxVolume: KubernetesObject = { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "px", annotations: {
    "openstorage.io/auth-secret-name": "storage-auth", "openstorage.io/auth-secret-namespace": "team",
  } } };
  const portworx = translateInTreeVolume({ portworxVolume: { volumeID: "disk" } }, portworxVolume)!;
  for (const reference of ["controllerPublishSecretRef", "nodeStageSecretRef", "nodePublishSecretRef",
    "controllerExpandSecretRef", "nodeExpandSecretRef"]) {
    assert.deepEqual(portworx.csi[reference], { name: "storage-auth", namespace: "team" });
  }
  assert.throws(() => translateInTreeVolume({ awsElasticBlockStore: { volumeID: "aws://[" } }), /Invalid AWS EBS volume ID/);
});

test("in-tree volume topology migration replaces legacy zone and region keys", () => {
  const gce: KubernetesObject = { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "gce" }, spec: {
    gcePersistentDisk: { pdName: "disk" }, nodeAffinity: { required: { nodeSelectorTerms: [{ matchExpressions: [
      { key: "failure-domain.beta.kubernetes.io/zone", operator: "In", values: ["us-central1-a"] },
      { key: "failure-domain.beta.kubernetes.io/region", operator: "In", values: ["us-central1"] },
    ] }] } },
  } };
  const translatedGce = translatedPersistentVolume(gce)!;
  assert.deepEqual((translatedGce.spec?.nodeAffinity as { required: { nodeSelectorTerms: Array<{ matchExpressions: unknown[] }> } })
    .required.nodeSelectorTerms[0]?.matchExpressions, [
    { key: "topology.gke.io/zone", operator: "In", values: ["us-central1-a"] },
    { key: "topology.kubernetes.io/region", operator: "In", values: ["us-central1"] },
  ]);

  const vsphere: KubernetesObject = { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "vsphere" }, spec: {
    vsphereVolume: { volumePath: "[datastore] disk.vmdk" }, nodeAffinity: { required: { nodeSelectorTerms: [{ matchExpressions: [
      { key: "topology.kubernetes.io/zone", operator: "In", values: ["zone-a"] },
      { key: "topology.kubernetes.io/region", operator: "In", values: ["region-a"] },
    ] }] } },
  } };
  const translatedVsphere = translatedPersistentVolume(vsphere)!;
  assert.deepEqual((translatedVsphere.spec?.nodeAffinity as { required: { nodeSelectorTerms: Array<{ matchExpressions: unknown[] }> } })
    .required.nodeSelectorTerms[0]?.matchExpressions, [
    { key: "topology.csi.vmware.com/zone", operator: "In", values: ["zone-a"] },
    { key: "topology.csi.vmware.com/region", operator: "In", values: ["region-a"] },
  ]);

  const labeledVsphere: KubernetesObject = { ...vsphere, metadata: { ...vsphere.metadata, labels: {
    "topology.kubernetes.io/zone": "zone-b", "topology.kubernetes.io/region": "region-b",
  } }, spec: { vsphereVolume: { volumePath: "[datastore] labeled.vmdk" } } };
  const translatedLabeledVsphere = translatedPersistentVolume(labeledVsphere)!;
  assert.deepEqual((translatedLabeledVsphere.spec?.nodeAffinity as { required: { nodeSelectorTerms: Array<{ matchExpressions: unknown[] }> } })
    .required.nodeSelectorTerms[0]?.matchExpressions, [
    { key: "topology.csi.vmware.com/zone", operator: "In", values: ["zone-b"] },
    { key: "topology.csi.vmware.com/region", operator: "In", values: ["region-b"] },
  ]);

  const inline = inlineMigrationVolume({ azureFile: { secretName: "storage-secret", shareName: "shared" } },
    { name: "inline-file", namespace: "team" });
  assert.equal((inline?.spec?.csi as Record<string, unknown>).volumeHandle, "#storage-secret#shared#inline-file#team");
});
