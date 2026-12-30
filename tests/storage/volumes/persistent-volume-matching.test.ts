import assert from "node:assert/strict";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import {
  getDefaultStorageClassName,
  persistentVolumeClaimStorageClass,
  persistentVolumeClaimVolumeName,
  persistentVolumeMatchesClaim,
  persistentVolumeNodeAffinityMatches,
  persistentVolumeStorageBytes,
} from "../../../src/storage/persistent-volume-matching.js";

function volume(spec: Record<string, unknown> = {}, metadata: KubernetesObject["metadata"] = {}): KubernetesObject {
  return { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "disk", ...metadata },
    spec: { capacity: { storage: "2Gi" }, accessModes: ["ReadWriteOnce"], storageClassName: "fast", ...spec },
    status: { phase: "Available" } };
}

function claim(spec: Record<string, unknown> = {}, metadata: KubernetesObject["metadata"] = {}): KubernetesObject {
  return { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: { name: "data", namespace: "ns", uid: "claim-uid", ...metadata },
    spec: { resources: { requests: { storage: "1Gi" } }, accessModes: ["ReadWriteOnce"], storageClassName: "fast", ...spec } };
}

function matches(selector: unknown): boolean {
  return persistentVolumeMatchesClaim(volume({ capacity: { storage: "2Gi" } }, { labels: {
    zone: "west", tier: "gold", score: "10",
  } }), claim({ selector }));
}

test("persistent volume class, name, capacity and default-class helpers handle optional values", () => {
  assert.equal(persistentVolumeClaimStorageClass(claim({ storageClassName: "" }, {
    annotations: { "volume.beta.kubernetes.io/storage-class": "legacy" },
  })), "");
  assert.equal(persistentVolumeClaimStorageClass(claim({ storageClassName: undefined }, {
    annotations: { "volume.beta.kubernetes.io/storage-class": "legacy" },
  })), "legacy");
  assert.equal(persistentVolumeClaimStorageClass(claim({ storageClassName: undefined }, { annotations: undefined })), "");
  assert.equal(persistentVolumeClaimVolumeName(claim({ volumeName: "disk" })), "disk");
  assert.equal(persistentVolumeClaimVolumeName(claim({ volumeName: "" })), undefined);
  assert.equal(persistentVolumeStorageBytes(volume()), 2n * 1024n * 1024n * 1024n);
  assert.equal(persistentVolumeStorageBytes(volume({ capacity: { storage: "invalid" } })), undefined);

  const classes = [
    { apiVersion: "storage.k8s.io/v1", kind: "StorageClass", metadata: { name: "beta", creationTimestamp: "2024-01-01",
      annotations: { "storageclass.beta.kubernetes.io/is-default-class": "true" } } },
    { apiVersion: "storage.k8s.io/v1", kind: "StorageClass", metadata: { name: "zeta", creationTimestamp: "2025-01-01",
      annotations: { "storageclass.kubernetes.io/is-default-class": "true" } } },
    { apiVersion: "storage.k8s.io/v1", kind: "StorageClass", metadata: { name: "alpha", creationTimestamp: "2025-01-01",
      annotations: { "storageclass.kubernetes.io/is-default-class": "true" } } },
    { apiVersion: "storage.k8s.io/v1", kind: "StorageClass", metadata: { name: "invalid-date", creationTimestamp: "bad",
      annotations: { "storageclass.kubernetes.io/is-default-class": "true" } } },
    { apiVersion: "storage.k8s.io/v1", kind: "StorageClass", metadata: { annotations: {
      "storageclass.kubernetes.io/is-default-class": "true",
    } } },
    { apiVersion: "storage.k8s.io/v1", kind: "StorageClass", metadata: { name: "disabled", annotations: {
      "storageclass.kubernetes.io/is-default-class": "false",
    } } },
  ] as KubernetesObject[];
  assert.equal(getDefaultStorageClassName(classes), "alpha");
  assert.equal(getDefaultStorageClassName([]), undefined);
});

test("persistent volume matching rejects invalid bindings and accepts an exact claim reference", () => {
  assert.equal(persistentVolumeMatchesClaim(volume({}, { deletionTimestamp: "2026-01-01T00:00:00Z" }), claim()), false);
  assert.equal(persistentVolumeMatchesClaim(volume({}, { name: undefined }), claim()), false);
  assert.equal(persistentVolumeMatchesClaim(volume(), claim({ volumeName: "other" })), false);
  assert.equal(persistentVolumeMatchesClaim(volume({ claimRef: null }), claim()), true);
  assert.equal(persistentVolumeMatchesClaim(volume({ claimRef: { name: "elsewhere", namespace: "ns" } }), claim()), false);
  assert.equal(persistentVolumeMatchesClaim(volume({ claimRef: { name: "data", namespace: "other" } }), claim()), false);
  assert.equal(persistentVolumeMatchesClaim(volume({ claimRef: { name: "data", namespace: "ns", uid: "old" } }), claim()), false);
  assert.equal(persistentVolumeMatchesClaim(volume({ claimRef: { name: "data", namespace: "ns", uid: "claim-uid" },
    volumeAttributesClassName: "gold" }, { name: "disk" }), claim({ volumeAttributesClassName: "gold",
    volumeMode: "Filesystem" }, { name: "data", namespace: "ns" })), true);

  assert.equal(persistentVolumeMatchesClaim(volume({ capacity: {} }), claim()), false);
  assert.equal(persistentVolumeMatchesClaim(volume({ capacity: { storage: "500Mi" } }), claim()), false);
  assert.equal(persistentVolumeMatchesClaim(volume(), claim({ resources: { requests: {} } })), false);
  assert.equal(persistentVolumeMatchesClaim(volume({ volumeAttributesClassName: "silver" }),
    claim({ volumeAttributesClassName: "gold" })), false);
  assert.equal(persistentVolumeMatchesClaim(volume({ volumeMode: "Block" }), claim()), false);
  assert.equal(persistentVolumeMatchesClaim(volume(), claim({ volumeMode: "Block" })), false);
  assert.equal(persistentVolumeMatchesClaim(volume({ storageClassName: undefined }, {
    annotations: { "volume.beta.kubernetes.io/storage-class": "legacy" },
  }),
    claim()), false);
  assert.equal(persistentVolumeMatchesClaim(volume({}, { labels: { environment: "prod" } }),
    claim({ accessModes: [] })), false);
  assert.equal(persistentVolumeMatchesClaim(volume(), claim({ accessModes: ["ReadWriteMany"] })), false);
  assert.equal(persistentVolumeMatchesClaim(volume(), claim({ selector: { matchLabels: { environment: "prod" } } })), false);
  assert.equal(persistentVolumeMatchesClaim(volume(), claim(),), true);
  assert.equal(persistentVolumeMatchesClaim(volume({}, { labels: { "failure-domain.beta.kubernetes.io/zone": "west" } }),
    claim({ selector: null })), true);
  assert.equal(persistentVolumeMatchesClaim(volume(), claim(),), true);
});

test("persistent volume claim selectors validate labels and every supported expression operator", () => {
  const cases: Array<[unknown, boolean]> = [
    [undefined, true],
    [null, true],
    ["malformed", false],
    [{ matchLabels: { zone: "west", tier: "gold" } }, true],
    [{ matchLabels: { zone: "east" } }, false],
    [{ matchLabels: { zone: 3 } }, false],
    [{ matchLabels: [] }, false],
    [{ matchExpressions: [] }, true],
    [{ matchExpressions: {} }, false],
    [{ matchExpressions: [{ key: "zone", operator: "In", values: ["west"] }] }, true],
    [{ matchExpressions: [{ key: "zone", operator: "In", values: ["east"] }] }, false],
    [{ matchExpressions: [{ key: "zone", operator: "NotIn", values: ["east"] }] }, true],
    [{ matchExpressions: [{ key: "absent", operator: "NotIn", values: ["east"] }] }, true],
    [{ matchExpressions: [{ key: "zone", operator: "NotIn", values: ["west"] }] }, false],
    [{ matchExpressions: [{ key: "zone", operator: "Exists" }] }, true],
    [{ matchExpressions: [{ key: "absent", operator: "Exists" }] }, false],
    [{ matchExpressions: [{ key: "absent", operator: "DoesNotExist" }] }, true],
    [{ matchExpressions: [{ key: "zone", operator: "DoesNotExist" }] }, false],
    [{ matchExpressions: [{ key: "score", operator: "Gt", values: ["2"] }] }, true],
    [{ matchExpressions: [{ key: "score", operator: "Lt", values: ["20"] }] }, true],
    [{ matchExpressions: [{ key: "score", operator: "Gt", values: ["20"] }] }, false],
    [{ matchExpressions: [{ key: "score", operator: "Lt", values: ["2"] }] }, false],
    [{ matchExpressions: [{ key: "score", operator: "Gt", values: ["x"] }] }, false],
    [{ matchExpressions: [{ key: "score", operator: "Gt", values: ["1", "2"] }] }, false],
    [{ matchExpressions: [{ key: "score", operator: "Gt", values: ["1"] }] }, true],
    [{ matchExpressions: [{ key: "score", operator: "Lt", values: ["20"] }] }, true],
    [{ matchExpressions: [{ key: "score", operator: "Other", values: [] }] }, false],
    [{ matchExpressions: [{ key: "", operator: "Exists" }] }, false],
    [{ matchExpressions: [{ key: "zone" }] }, false],
    [{ matchExpressions: [null] }, false],
  ];
  for (const [selector, expected] of cases) {
    assert.equal(matches(selector), expected, JSON.stringify(selector));
  }
});

test("persistent volume node affinity supports alternative terms, fields and translated volumes", () => {
  const node: KubernetesObject = { apiVersion: "v1", kind: "Node", metadata: { name: "worker", labels: { zone: "west" } } };
  assert.equal(persistentVolumeNodeAffinityMatches(volume({}), node), true);
  assert.equal(persistentVolumeNodeAffinityMatches(volume({ nodeAffinity: {} }), node), true);
  assert.equal(persistentVolumeNodeAffinityMatches(volume({ nodeAffinity: { required: { nodeSelectorTerms: [] } } }), node), false);
  assert.equal(persistentVolumeNodeAffinityMatches(volume({ nodeAffinity: { required: { nodeSelectorTerms: [null] } } }), node), false);
  assert.equal(persistentVolumeNodeAffinityMatches(volume({ nodeAffinity: { required: { nodeSelectorTerms: [
    { matchExpressions: [{ key: "zone", operator: "In", values: ["east"] }] },
    { matchExpressions: [{ key: "zone", operator: "In", values: ["west"] }] },
  ] } } }), node), true);
  assert.equal(persistentVolumeNodeAffinityMatches(volume({ nodeAffinity: { required: { nodeSelectorTerms: [
    { matchExpressions: [{ key: "zone", operator: "In", values: ["west"] }, { key: "missing", operator: "Exists" }] },
  ] } } }), node), false);
  assert.equal(persistentVolumeNodeAffinityMatches(volume({ nodeAffinity: { required: { nodeSelectorTerms: [
    { matchExpressions: [], matchFields: [] },
  ] } } }), node), false);
  assert.equal(persistentVolumeNodeAffinityMatches(volume({ nodeAffinity: { required: { nodeSelectorTerms: [
    { matchFields: [{ key: "metadata.name", operator: "In", values: ["worker"] }] },
  ] } } }), node), true);
  assert.equal(persistentVolumeNodeAffinityMatches(volume({ nodeAffinity: { required: { nodeSelectorTerms: [
    { matchFields: [{ key: "spec.unsupported", operator: "In", values: ["worker"] }] },
  ] } } }), node), false);

  const migrated: KubernetesObject = { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "bad" },
    spec: { awsElasticBlockStore: { volumeID: "aws://zone/%ZZ" }, nodeAffinity: { required: { nodeSelectorTerms: [
      { matchExpressions: [{ key: "zone", operator: "Exists" }] },
    ] } } } };
  assert.equal(persistentVolumeNodeAffinityMatches(migrated, node), false);
});
