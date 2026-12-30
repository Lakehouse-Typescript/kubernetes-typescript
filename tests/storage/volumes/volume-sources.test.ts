import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { validateLegacyVolumeSources } from "../../../src/api/legacy-volume-sources.js";
import { normalizeObject, ResourceRegistry } from "../../../src/api/resources.js";
import { validateVolumeSource } from "../../../src/api/volume-sources.js";
import type { StatusCause } from "../../../src/api/types.js";

const registry = new ResourceRegistry();
const pods = registry.getByPlural("pods")!, volumes = registry.getByPlural("persistentvolumes")!;

function invalid(field: string, reason?: string) {
  return (error: unknown) => error instanceof ApiError && error.details.causes?.some((cause) =>
    cause.field === field && (reason === undefined || cause.reason === reason)) === true;
}

function pod(volumes: unknown[]) {
  return { metadata: { name: "app" }, spec: { containers: [{ name: "app", image: "app" }], volumes } };
}

function pv(spec: Record<string, unknown>) {
  return { metadata: { name: "disk" }, spec: { accessModes: ["ReadWriteOnce"], capacity: { storage: "1Gi" }, ...spec } };
}

test("Volume sources require one source and unique DNS label names", () => {
  const defaulted = normalizeObject(pod([{ name: "data" }]), pods, "ns");
  assert.deepEqual(defaulted.spec?.volumes, [{ name: "data", emptyDir: {} }]);
  assert.throws(() => normalizeObject(pod([{ name: "data", emptyDir: {}, csi: { driver: "example.com" } }]), pods, "ns"),
    invalid("spec.volumes[0].csi", "FieldValueForbidden"));
  assert.throws(() => normalizeObject(pod([{ name: "Bad", emptyDir: {} }]), pods, "ns"), invalid("spec.volumes[0].name"));
  assert.throws(() => normalizeObject(pod([{ name: "data", emptyDir: {} }, { name: "data", emptyDir: {} }]), pods, "ns"),
    invalid("spec.volumes[1].name", "FieldValueDuplicate"));
  assert.throws(() => normalizeObject(pv({}), volumes, undefined), invalid("spec", "FieldValueRequired"));
  assert.throws(() => normalizeObject(pv({ local: { path: "/mnt/data" }, csi: { driver: "example.com", volumeHandle: "id" } }), volumes, undefined),
    invalid("spec.csi", "FieldValueForbidden"));
});

test("CSI volume sources validate driver, handles and secret references", () => {
  const inline = (csi: object) => normalizeObject(pod([{ name: "data", csi }]), pods, "ns");
  assert.doesNotThrow(() => inline({ driver: "Example.COM", nodePublishSecretRef: { name: "secret" } }));
  assert.throws(() => inline({}), invalid("spec.volumes[0].csi.driver", "FieldValueRequired"));
  assert.throws(() => inline({ driver: "bad_driver" }), invalid("spec.volumes[0].csi.driver"));
  assert.throws(() => inline({ driver: "x".repeat(64) }), invalid("spec.volumes[0].csi.driver", "FieldValueTooLong"));
  assert.throws(() => inline({ driver: "example.com", nodePublishSecretRef: { name: "Bad" } }),
    invalid("spec.volumes[0].csi.nodePublishSecretRef.name"));
  assert.throws(() => normalizeObject(pv({ csi: { driver: "example.com" } }), volumes, undefined), invalid("spec.csi.volumeHandle"));
  assert.throws(() => normalizeObject(pv({ csi: { driver: "example.com", volumeHandle: "id", nodeExpandSecretRef: { name: "secret" } } }), volumes, undefined),
    invalid("spec.csi.nodeExpandSecretRef.namespace"));
  assert.doesNotThrow(() => normalizeObject(pv({ csi: { driver: "example.com", volumeHandle: "id",
    controllerPublishSecretRef: { name: "secret", namespace: "ns" } } }), volumes, undefined));
});

test("Local, host, object and iSCSI volume fields follow their source rules", () => {
  const inline = (source: object) => normalizeObject(pod([{ name: "data", ...source }]), pods, "ns");
  assert.throws(() => inline({ hostPath: { path: "/data/../other" } }), invalid("spec.volumes[0].hostPath.path"));
  assert.throws(() => inline({ hostPath: { path: "/data", type: "Unknown" } }), invalid("spec.volumes[0].hostPath.type"));
  assert.throws(() => inline({ persistentVolumeClaim: {} }), invalid("spec.volumes[0].persistentVolumeClaim.claimName"));
  assert.throws(() => inline({ secret: { secretName: "s", items: [{ key: "a", path: "../file" }] } }),
    invalid("spec.volumes[0].secret.items[0].path"));
  assert.throws(() => inline({ configMap: { name: "c", defaultMode: 0o1000 } }), invalid("spec.volumes[0].configMap.defaultMode"));
  assert.throws(() => inline({ emptyDir: { sizeLimit: "-1Gi" } }), invalid("spec.volumes[0].emptyDir.sizeLimit"));
  assert.throws(() => inline({ iscsi: { targetPortal: "server", iqn: "bad", lun: 256, chapAuthDiscovery: true } }),
    invalid("spec.volumes[0].iscsi.iqn"));
  assert.throws(() => inline({ iscsi: { targetPortal: "server", iqn: "iqn.2016-04.example.com:disk", lun: 0, chapAuthSession: true } }),
    invalid("spec.volumes[0].iscsi.secretRef"));
  assert.doesNotThrow(() => inline({ iscsi: { targetPortal: "server", iqn: "iqn.2016-04.example.com:disk", lun: 1,
    chapAuthSession: true, secretRef: { name: "secret" } } }));
  assert.throws(() => normalizeObject(pv({ local: { path: "/mnt/../disk" } }), volumes, undefined), invalid("spec.local.path"));
});

test("legacy volume sources validate required fields, names and endpoint forms", () => {
  const causes: Array<{ field: string; reason: string }> = [];
  validateLegacyVolumeSources({
    glusterfs: { endpoints: [], path: "", endpointsNamespace: "invalid_name" },
    quobyte: { registry: "bad", volume: "data", tenant: "x".repeat(65) },
    storageos: { volumeName: "Bad Name", volumeNamespace: "Bad_Name", secretRef: {} },
  }, "spec", causes, true);
  const fields = causes.map((cause) => cause.field);
  for (const field of ["spec.glusterfs.endpoints", "spec.glusterfs.path", "spec.glusterfs.endpointsNamespace",
    "spec.quobyte.tenant", "spec.storageos.volumeName", "spec.storageos.volumeNamespace",
    "spec.storageos.secretRef.name", "spec.storageos.secretRef.namespace"]) assert.ok(fields.includes(field), field);
  assert.ok(causes.some((cause) => cause.field === "spec.quobyte.tenant" && cause.reason === "FieldValueRequired"));
});

test("volume sources validate iSCSI initiators, secret namespaces, and malformed items", () => {
  const causes: StatusCause[] = [];
  validateVolumeSource({ hostPath: "invalid" }, "spec.volumes[0]", causes, false, "data");
  validateVolumeSource({ hostPath: {} }, "spec.volumes[1]", causes, false, "data");
  validateVolumeSource({ hostPath: { path: "/data/../other", type: "Unknown" } }, "spec.volumes[2]", causes, false, "data");
  validateVolumeSource({ secret: { secretName: "secret", items: [null, { key: "token", path: "token", mode: 1_000 }] } },
    "spec.volumes[3]", causes, false, "data");
  validateVolumeSource({ iscsi: {
    targetPortal: "x".repeat(70), iqn: "iqn.2016-04.example.com:disk", lun: 0, initiatorName: "invalid",
  } }, "spec.volumes[4]", causes, false, "data");
  validateVolumeSource({ csi: {
    driver: "example.com", volumeHandle: "disk", nodePublishSecretRef: { name: "secret", namespace: "Bad_Name" },
  } }, "spec.volumes[5]", causes, true, "data");
  validateVolumeSource({ emptyDir: { sizeLimit: "1Gi" } }, "spec.volumes[6]", causes, false, "data");
  validateVolumeSource({ emptyDir: { sizeLimit: "-0" } }, "spec.volumes[7]", causes, false, "data");

  for (const field of [
    "spec.volumes[1].hostPath.path",
    "spec.volumes[2].hostPath.path",
    "spec.volumes[2].hostPath.type",
    "spec.volumes[3].secret.items[1].mode",
    "spec.volumes[4].iscsi.initiatorName",
    "spec.volumes[4].iscsi.targetPortal",
    "spec.volumes[5].csi.nodePublishSecretRef.namespace",
  ]) assert.ok(causes.some((cause) => cause.field === field), field);
});
