import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { normalizeObject, ResourceRegistry, type NormalizeObjectOptions } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { validateImmutableResourceFields } from "../../../src/server/immutable-resource-fields.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";
import { admitPersistentVolumeClaimResize, validatePersistentVolumeClaimAttributesClassUpdate } from "../../../src/server/pvc-update-validation.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

type Fields = Record<string, unknown>;

const registry = new ResourceRegistry();
const claims = registry.getByPlural("persistentvolumeclaims")!, volumes = registry.getByPlural("persistentvolumes")!;
const betaClass = "volume.beta.kubernetes.io/storage-class";

function claim(spec: Fields = {}, status?: Fields, annotations?: Record<string, string>): KubernetesObject {
  return { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: { name: "data", ...(annotations === undefined ? {} : { annotations }) },
    spec: { accessModes: ["ReadWriteOnce"], resources: { requests: { storage: "1Gi" } }, ...spec }, ...(status === undefined ? {} : { status }) };
}

function volume(spec: Fields = {}): KubernetesObject {
  return { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "disk" },
    spec: { capacity: { storage: "1Gi" }, accessModes: ["ReadWriteOnce"], csi: { driver: "example.com", volumeHandle: "id" }, ...spec } };
}

function normalize(object: KubernetesObject, options: NormalizeObjectOptions = {}): KubernetesObject {
  return object.kind === "PersistentVolume" ? normalizeObject(object, volumes, undefined, options) : normalizeObject(object, claims, "ns", options);
}

function causesOf(action: () => unknown): string[] {
  try {
    action();
    return [];
  } catch (error) {
    assert.ok(error instanceof ApiError && error.reason === "Invalid", String(error));
    return (error.details.causes ?? []).map((cause) => `${cause.reason?.replace("FieldValue", "")} ${cause.field}`);
  }
}

function changes(previous: KubernetesObject, next: KubernetesObject): string[] {
  const resource = next.kind === "PersistentVolume" ? volumes : claims;
  return causesOf(() => validateImmutableResourceFields(resource, next, previous, previous, "example"));
}

const affinity = (key: string, value = "a"): Fields =>
  ({ required: { nodeSelectorTerms: [{ matchExpressions: [{ key, operator: "In", values: [value] }] }] } });

test("claims are checked like upstream when they are created", () => {
  for (const [spec, expected] of [
    [{ accessModes: undefined }, "Required spec.accessModes"],
    [{ accessModes: ["Other"] }, "NotSupported spec.accessModes"],
    [{ accessModes: ["ReadWriteOncePod", "ReadWriteOnce"] }, "Forbidden spec.accessModes"],
    [{ resources: {} }, "Required spec.resources[storage]"],
    [{ resources: { requests: { storage: "0" } } }, "Invalid spec.resources[storage]"],
    [{ resources: { requests: { storage: "-1Gi" } } }, "Invalid spec.resources[storage]"],
    [{ volumeMode: "Other" }, "NotSupported spec.volumeMode"],
    [{ storageClassName: "Bad_Name" }, "Invalid spec.storageClassName"],
    [{ volumeAttributesClassName: "Bad_Name" }, "Invalid spec.volumeAttributesClassName"],
    [{ selector: { matchExpressions: [{ key: "tier", operator: "Near" }] } }, "Invalid spec.selector.matchExpressions[0].operator"],
  ] as const) assert.deepEqual(causesOf(() => normalize(claim(spec))), [expected]);
  assert.deepEqual(causesOf(() => normalize(claim({ storageClassName: "", volumeAttributesClassName: "", volumeName: "disk" }))), []);
});

test("volumes are checked like upstream when they are created", () => {
  const withoutCsi = (spec: Fields): Fields => ({ csi: undefined, ...spec });
  for (const [spec, ...expected] of [
    [{ accessModes: [] }, "Required spec.accessModes"],
    [{ capacity: {} }, "Required spec.capacity", "NotSupported spec.capacity"],
    [{ capacity: { storage: "1Gi", cpu: "1" } }, "NotSupported spec.capacity"],
    [{ capacity: { storage: "0" } }, "Invalid spec.capacity[storage]"],
    [{ persistentVolumeReclaimPolicy: "Keep" }, "NotSupported spec.persistentVolumeReclaimPolicy"],
    [{ storageClassName: "Bad_Name" }, "Invalid spec.storageClassName"],
    [{ volumeMode: "Other" }, "NotSupported spec.volumeMode"],
    [{ volumeAttributesClassName: "" }, "Required spec.volumeAttributesClassName"],
    [withoutCsi({ hostPath: { path: "/data" }, volumeAttributesClassName: "gold" }), "Required spec.csi"],
    [withoutCsi({ hostPath: { path: "//" }, persistentVolumeReclaimPolicy: "Recycle" }), "Forbidden spec.persistentVolumeReclaimPolicy"],
    [withoutCsi({ local: { path: "/mnt" } }), "Required spec.nodeAffinity"],
    [{ nodeAffinity: {} }, "Required spec.nodeAffinity.required"],
    [{ nodeAffinity: { required: { nodeSelectorTerms: [] } } }, "Required spec.nodeAffinity.required.nodeSelectorTerms"],
    [{ nodeAffinity: { required: { nodeSelectorTerms: [{ matchExpressions: [
      { key: "bad key", operator: "In", values: ["bad value"] }, { key: "zone", operator: "Near" }, { key: "zone", operator: "Exists", values: ["a"] },
      { key: "zone", operator: "In" }, { key: "zone", operator: "Gt", values: ["1", "2"] }],
    matchFields: [{ key: "metadata.uid", operator: "In", values: ["a"] }, { key: "metadata.name", operator: "Exists" },
      { key: "metadata.name", operator: "In", values: ["Bad_Name"] }, { key: "metadata.name", operator: "NotIn" }] }] } } },
    ...["Invalid matchExpressions[0].key", "Invalid matchExpressions[0].values[0]", "Invalid matchExpressions[1].operator",
      "Forbidden matchExpressions[2].values", "Required matchExpressions[3].values", "Required matchExpressions[4].values",
      "Invalid matchFields[0].key", "Invalid matchFields[1].operator", "Invalid matchFields[2].values[0]", "Required matchFields[3].values"]
      .map((cause) => cause.replace(" ", " spec.nodeAffinity.required.nodeSelectorTerms[0]."))],
  ] as Array<[Fields, ...string[]]>) assert.deepEqual(causesOf(() => normalize(volume(spec))), expected);
  assert.deepEqual(causesOf(() => normalize(volume({ csi: undefined, local: { path: "/mnt" }, nodeAffinity: affinity("zone"),
    persistentVolumeReclaimPolicy: "Recycle", volumeMode: "Block" }))), []);
});

test("volume and claim specs get the upstream defaults", () => {
  assert.equal(normalize(claim()).spec?.volumeMode, "Filesystem");
  assert.equal(normalize(claim({ volumeMode: "Block" })).spec?.volumeMode, "Block");
  const defaulted = normalize(volume()).spec;
  assert.deepEqual([defaulted?.volumeMode, defaulted?.persistentVolumeReclaimPolicy], ["Filesystem", "Retain"]);
});

test("objects stored with an invalid spec stay updatable, and admission may still complete a new one", () => {
  const legacy = claim({ accessModes: undefined });
  assert.deepEqual(causesOf(() => normalize(legacy, { previous: legacy })), []);
  assert.deepEqual(causesOf(() => normalize(claim({ accessModes: undefined, storageClassName: "Bad_Name" }), { previous: legacy })),
    ["Invalid spec.storageClassName"]);
  assert.deepEqual(causesOf(() => normalize(legacy, { statusOnly: true })), []);
  assert.deepEqual(causesOf(() => normalize(legacy, { deferMetadataValidation: true })), []);
});

test("a claim spec is fixed except for the binding, an unset class and the size of a bound claim", () => {
  const fixed = ["Forbidden spec"], bound = { phase: "Bound" };
  assert.deepEqual(changes(claim(), claim({ volumeMode: "Filesystem", volumeName: "", resources: { requests: { storage: "1024Mi" } } })), []);
  assert.deepEqual(changes(claim(), claim({ volumeName: "disk" })), []);
  assert.deepEqual(changes(claim({ volumeName: "disk" }, bound), claim({ volumeName: "other" })), fixed);
  assert.deepEqual(changes(claim(), claim({ accessModes: ["ReadWriteMany"] })), fixed);
  assert.deepEqual(changes(claim({}, bound), claim({ selector: { matchLabels: { tier: "gold" } } })), fixed);
  assert.deepEqual(changes(claim(), claim({ volumeMode: "Block" })), [...fixed, "Invalid volumeMode"]);

  const grown = claim({ resources: { requests: { storage: "2Gi" } }, volumeAttributesClassName: "gold" });
  assert.deepEqual(changes(claim(), grown), fixed);
  assert.deepEqual(changes(claim({}, bound), grown), []);
  assert.deepEqual(changes(claim({}, bound), claim({ resources: { requests: { storage: "2Gi" }, limits: { storage: "3Gi" } } })), fixed);

  assert.deepEqual(changes(claim(), claim({ storageClassName: "fast" })), []);
  assert.deepEqual(changes(claim({ storageClassName: "slow" }), claim({ storageClassName: "fast" })), fixed);
  const annotated = claim({}, undefined, { [betaClass]: "slow" });
  assert.deepEqual(changes(annotated, claim({ storageClassName: "slow" })), []);
  assert.deepEqual(changes(annotated, claim({ storageClassName: "slow" }, undefined, { [betaClass]: "slow" })), []);
  assert.deepEqual(changes(annotated, claim({ storageClassName: "fast" }, undefined, { [betaClass]: "slow" })), fixed);
  assert.deepEqual(changes(annotated, claim()), ["Invalid metadata.annotations." + betaClass]);
});

test("a volume source, mode and node affinity are fixed", () => {
  const fixed = ["Forbidden spec.persistentvolumesource"], csi = { driver: "example.com", volumeHandle: "id" };
  assert.deepEqual(changes(volume(), volume({ capacity: { storage: "2Gi" }, accessModes: ["ReadWriteMany"], mountOptions: ["ro"], claimRef: { name: "data" },
    persistentVolumeReclaimPolicy: "Delete", storageClassName: "fast", volumeAttributesClassName: "gold", volumeMode: "Filesystem" })), []);
  assert.deepEqual(changes(volume(), volume({ csi: { ...csi, fsType: "", readOnly: false } })), []);
  assert.deepEqual(changes(volume(), volume({ csi: { ...csi, volumeHandle: "other" } })), fixed);
  assert.deepEqual(changes(volume(), volume({ csi: { ...csi, readOnly: true } })), fixed);
  assert.deepEqual(changes(volume({ csi: undefined, fc: { targetWWNs: ["5001"], lun: 0 } }), volume({ csi: undefined, fc: { targetWWNs: ["5001"] } })), fixed);
  const secret = { controllerExpandSecretRef: { name: "secret", namespace: "ns" } };
  assert.deepEqual(changes(volume(), volume({ csi: { ...csi, ...secret } })), []);
  assert.deepEqual(changes(volume({ csi: { ...csi, ...secret } }), volume()), fixed);
  assert.deepEqual(changes(volume(), volume({ volumeMode: "Block" })), ["Invalid volumeMode"]);
  assert.deepEqual(changes(volume({ volumeAttributesClassName: "gold" }), volume()), ["Forbidden spec.volumeAttributesClassName"]);

  const beta = "failure-domain.beta.kubernetes.io/zone", stable = "topology.kubernetes.io/zone";
  assert.deepEqual(changes(volume(), volume({ nodeAffinity: affinity(beta) })), []);
  assert.deepEqual(changes(volume({ nodeAffinity: affinity(beta) }), volume({ nodeAffinity: affinity(stable) })), []);
  for (const next of [affinity(stable, "b"), affinity("other"), undefined]) {
    assert.deepEqual(changes(volume({ nodeAffinity: affinity(beta) }), volume({ nodeAffinity: next })), ["Invalid nodeAffinity"]);
  }
});

test("an applied attributes class cannot be removed", () => {
  const status = { phase: "Bound", currentVolumeAttributesClassName: "gold" };
  const previous = claim({ volumeName: "disk", volumeAttributesClassName: "gold" }, status);
  for (const [next, expected] of [[undefined, ["Forbidden spec.volumeAttributesClassName"]], ["", ["Forbidden spec.volumeAttributesClassName"]],
    ["silver", []]] as const) {
    assert.deepEqual(causesOf(() => validatePersistentVolumeClaimAttributesClassUpdate(
      claim({ volumeName: "disk", volumeAttributesClassName: next }, status), previous)), expected);
  }
});

test("only bound claims of an expandable class may grow", async () => {
  const store = new MemoryObjectStore(), classes = registry.getByPlural("storageclasses", "storage.k8s.io", "v1")!;
  const grow = async (storageClassName: string | undefined, phase = "Bound", storage = "2Gi", annotations?: Record<string, string>) => {
    const spec = storageClassName === undefined ? {} : { storageClassName };
    try {
      await admitPersistentVolumeClaimResize(claims, claim({ ...spec, resources: { requests: { storage } } }, undefined, annotations),
        claim(spec, { phase }, annotations), store, registry);
      return undefined;
    } catch (error) {
      assert.ok(error instanceof ApiError && error.reason === "Forbidden" && error.code === 403, String(error));
      return error.message;
    }
  };
  try {
    for (const [name, allowVolumeExpansion] of [["growing", true], ["fixed", false], ["unset", undefined]] as const) {
      await store.create(classes, { apiVersion: classes.apiVersion, kind: classes.kind, metadata: { name }, provisioner: "example.com",
        ...(allowVolumeExpansion === undefined ? {} : { allowVolumeExpansion }) });
    }
    assert.equal(await grow("growing"), undefined);
    assert.equal(await grow(undefined, "Bound", "2Gi", { [betaClass]: "growing" }), undefined);
    assert.equal(await grow("fixed", "Pending", "1Gi"), undefined);
    assert.match((await grow("growing", "Pending"))!, /^persistentvolumeclaims "data" is forbidden: Only bound persistent volume claims can be expanded$/);
    for (const name of ["fixed", "unset", "missing", "", undefined]) {
      assert.match((await grow(name))!, /only dynamically provisioned pvc can be resized/, String(name));
    }
    await admitPersistentVolumeClaimResize(volumes, volume({ capacity: { storage: "2Gi" } }), volume(), store, registry);
  } finally { await store.close(); }
});

test("the API server defaults claims and rejects changes to fixed fields", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "test" });
  await server.listen();
  const native = (server as unknown as { server: { address(): { port: number } } }).server;
  const request = async (method: string, path: string, body: unknown): Promise<{ status: number; body: KubernetesObject }> => {
    const response = await fetch(`http://127.0.0.1:${native.address().port}/api/v1/${path}`, { method, headers: {
      authorization: "Bearer test", "content-type": method === "PATCH" ? "application/merge-patch+json" : "application/json",
    }, body: JSON.stringify(body) });
    return { status: response.status, body: await response.json() as KubernetesObject };
  };
  try {
    await request("POST", "namespaces", { apiVersion: "v1", kind: "Namespace", metadata: { name: "ns" } });
    const path = "namespaces/ns/persistentvolumeclaims";
    const created = await request("POST", path, claim());
    assert.deepEqual([created.status, created.body.status, created.body.spec?.volumeMode], [201, { phase: "Pending" }, "Filesystem"]);
    assert.equal((await request("POST", path, claim({ accessModes: [] }))).status, 422);
    assert.equal((await request("PATCH", path + "/data", { spec: { volumeName: "disk" } })).status, 200);
    assert.equal((await request("PATCH", path + "/data", { spec: { volumeName: "other" } })).status, 422);
    assert.equal((await request("PUT", path + "/data", claim({ volumeName: "disk" }))).status, 200);
    assert.equal((await request("POST", "persistentvolumes", volume())).status, 201);
    assert.equal((await request("PATCH", "persistentvolumes/disk", { spec: { csi: { volumeHandle: "other" } } })).status, 422);
    assert.equal((await request("PATCH", "persistentvolumes/disk", { metadata: { labels: { tier: "gold" } } })).status, 200);
  } finally { await server.close(); }
});
