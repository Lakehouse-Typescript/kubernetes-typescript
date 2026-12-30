import assert from "node:assert/strict";
import test from "node:test";
import { validateMigratedVolumeSources } from "../../../src/api/migrated-volume-sources.js";
import type { StatusCause } from "../../../src/api/types.js";

test("migrated volume source validation checks required fields and storage-specific options", () => {
  const validCauses: StatusCause[] = [];
  validateMigratedVolumeSources({
    awsElasticBlockStore: { volumeID: "aws-volume", partition: 1 },
    gcePersistentDisk: { pdName: "gce-volume", partition: 255 },
    azureDisk: { diskName: "disk", diskURI: "/subscriptions/one/disk", cachingMode: "ReadOnly", kind: "Managed" },
    azureFile: { secretName: "credentials", shareName: "share", secretNamespace: "storage" },
    cinder: { volumeID: "cinder-volume", secretRef: { name: "credentials", namespace: "storage" } },
    portworxVolume: { volumeID: "px-volume" },
    vsphereVolume: { volumePath: "[store] volume/disk.vmdk" },
  }, "spec", validCauses, true);
  assert.deepEqual(validCauses, []);

  const invalidCauses: StatusCause[] = [];
  validateMigratedVolumeSources({
    awsElasticBlockStore: { volumeID: "", partition: 1.5 },
    azureDisk: { diskName: "disk", diskURI: "wrong", cachingMode: "Fast", kind: "Unknown" },
    azureFile: { secretName: "credentials", shareName: "share", secretNamespace: "" },
    cinder: { volumeID: "cinder-volume", secretRef: { name: "", namespace: "" } },
  }, "spec", invalidCauses, true);
  assert.deepEqual(invalidCauses.map((cause) => cause.field), [
    "spec.awsElasticBlockStore.volumeID",
    "spec.awsElasticBlockStore.partition",
    "spec.azureDisk.cachingMode",
    "spec.azureDisk.kind",
    "spec.azureDisk.diskURI",
    "spec.azureFile.secretNamespace",
    "spec.cinder.secretRef.name",
    "spec.cinder.secretRef.namespace",
  ]);

  const optionalCauses: StatusCause[] = [];
  validateMigratedVolumeSources({ azureFile: { secretName: "credentials", shareName: "share", secretNamespace: "" },
    cinder: { volumeID: "cinder-volume", secretRef: { name: "" } } },
    "spec", optionalCauses, false);
  assert.deepEqual(optionalCauses.map((cause) => cause.field), ["spec.cinder.secretRef.name"]);
});

test("migrated volume validation skips non-object optional source shapes", () => {
  const causes: StatusCause[] = [];
  validateMigratedVolumeSources({ awsElasticBlockStore: "invalid", azureDisk: null, cinder: [] }, "spec", causes, false);
  assert.deepEqual(causes, []);
});
