import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { validatePersistentVolumeClaimAttributesClassUpdate, validatePersistentVolumeClaimResize } from "../../../src/server/pvc-update-validation.js";

test("PVC resize ignores malformed and unchanged request maps", () => {
  const candidate: KubernetesObject = { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: { name: "claim" },
    spec: { resources: { requests: [] } } };
  const baseline: KubernetesObject = { ...candidate, spec: { resources: { requests: "invalid" } } };
  assert.doesNotThrow(() => validatePersistentVolumeClaimResize(candidate, baseline));
  assert.doesNotThrow(() => validatePersistentVolumeClaimResize(
    { ...candidate, spec: { resources: { requests: { storage: "2Gi" } } } },
    { ...baseline, spec: { resources: { requests: { storage: "1Gi" } } } }));
});

test("PVC resize covers malformed nested fields and storage capacity boundaries", () => {
  const claim = (spec: unknown, status?: unknown, name?: string): KubernetesObject => ({
    apiVersion: "v1",
    kind: "PersistentVolumeClaim",
    metadata: name === undefined ? {} : { name },
    spec: spec as Record<string, unknown> | undefined,
    ...(status === undefined ? {} : { status: status as Record<string, unknown> }),
  });

  assert.doesNotThrow(() => validatePersistentVolumeClaimResize(claim("invalid"), claim(null)));
  assert.doesNotThrow(() => validatePersistentVolumeClaimResize(
    claim({ resources: "invalid" }), claim({ resources: [] })));
  assert.doesNotThrow(() => validatePersistentVolumeClaimResize(
    claim({ resources: { requests: { storage: "invalid" } } }),
    claim({ resources: { requests: { storage: "5Gi" } } })));
  assert.doesNotThrow(() => validatePersistentVolumeClaimResize(
    claim({ resources: { requests: { storage: "4Gi" } } }),
    claim({ resources: { requests: { storage: "invalid" } } })));

  const tooSmall = claim({ resources: { requests: { storage: "1Gi" } } },
    { capacity: { storage: "2Gi" } }, "claim");
  const baseline = claim({ resources: { requests: { storage: "5Gi" } } },
    { capacity: { storage: "2Gi" } }, "claim");
  assert.throws(() => validatePersistentVolumeClaimResize(tooSmall, baseline),
    (error: unknown) => error instanceof ApiError &&
      error.details.causes?.[0]?.field === "spec.resources.requests.storage");
  assert.throws(() => validatePersistentVolumeClaimResize(
    claim({ resources: { requests: { storage: "1Gi" } } }, { capacity: { storage: "2Gi" } }),
    claim({ resources: { requests: { storage: "5Gi" } } }, { capacity: { storage: "2Gi" } })), ApiError);

  assert.doesNotThrow(() => validatePersistentVolumeClaimResize(
    claim({ resources: { requests: { storage: "4Gi" } } }, { capacity: { storage: "3Gi" } }),
    claim({ resources: { requests: { storage: "5Gi" } } }, { capacity: { storage: "3Gi" } })));
  assert.doesNotThrow(() => validatePersistentVolumeClaimResize(
    claim({ resources: { requests: { storage: "1Gi" } } }, "invalid"),
    claim({ resources: { requests: { storage: "5Gi" } } }, "invalid")));
  assert.doesNotThrow(() => validatePersistentVolumeClaimResize(
    claim({ resources: { requests: { storage: "1Gi" } } }, { capacity: { storage: "invalid" } }),
    claim({ resources: { requests: { storage: "5Gi" } } }, { capacity: { storage: "invalid" } })));
});

test("PVC attributes class can change after binding and rejects unbound changes", () => {
  const candidate: KubernetesObject = { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: { name: "claim" },
    spec: { volumeAttributesClassName: "new" } };
  const unbound: KubernetesObject = { ...candidate, spec: { volumeAttributesClassName: "old" }, status: { phase: "Pending" } };
  assert.throws(() => validatePersistentVolumeClaimAttributesClassUpdate(candidate, unbound),
    (error: unknown) => error instanceof ApiError && error.reason === "Invalid");
  const bound: KubernetesObject = { ...unbound, spec: { volumeAttributesClassName: "old", volumeName: "pv" },
    status: { phase: "Bound" } };
  assert.doesNotThrow(() => validatePersistentVolumeClaimAttributesClassUpdate(candidate, bound));
  const malformed: KubernetesObject = { ...candidate, spec: { volumeAttributesClassName: 42 } };
  const malformedBaseline: KubernetesObject = { ...candidate, spec: { volumeAttributesClassName: false } };
  assert.doesNotThrow(() => validatePersistentVolumeClaimAttributesClassUpdate(malformed, malformedBaseline));
});

test("PVC attributes class update handles empty names and bound claims without a volume", () => {
  const candidate = (value: unknown, name?: string): KubernetesObject => ({
    apiVersion: "v1",
    kind: "PersistentVolumeClaim",
    metadata: name === undefined ? {} : { name },
    spec: { volumeAttributesClassName: value },
  });
  const baseline = (value: unknown, volumeName?: unknown, status?: unknown): KubernetesObject => ({
    apiVersion: "v1",
    kind: "PersistentVolumeClaim",
    metadata: { name: "claim" },
    spec: { volumeAttributesClassName: value, volumeName },
    ...(status === undefined ? {} : { status: status as Record<string, unknown> }),
  });

  assert.doesNotThrow(() => validatePersistentVolumeClaimAttributesClassUpdate(
    { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: {} },
    { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: {}, spec: null as unknown as undefined, status: "invalid" as unknown as Record<string, unknown> }));

  assert.doesNotThrow(() => validatePersistentVolumeClaimAttributesClassUpdate(
    candidate("", "claim"), baseline("old", "pv", { phase: "Bound" })));
  assert.doesNotThrow(() => validatePersistentVolumeClaimAttributesClassUpdate(
    candidate("new"), baseline("", "pv", { phase: "Bound" })));
  assert.throws(() => validatePersistentVolumeClaimAttributesClassUpdate(
    candidate("new"), baseline("old", undefined, { phase: "Bound" })), ApiError);
  assert.throws(() => validatePersistentVolumeClaimAttributesClassUpdate(
    candidate("new"), baseline("old", 17, { phase: "Bound" })), ApiError);
  assert.throws(() => validatePersistentVolumeClaimAttributesClassUpdate(
    candidate("new"), baseline("old", "", { phase: "Bound" })), ApiError);
  assert.throws(() => validatePersistentVolumeClaimAttributesClassUpdate(
    candidate("new"), baseline("old", "pv")), ApiError);
  assert.doesNotThrow(() => validatePersistentVolumeClaimAttributesClassUpdate(
    candidate("new"), baseline("old", "pv", { phase: "Bound" })));
});
