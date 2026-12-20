import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../src/api/errors.js";
import type { KubernetesObject } from "../src/api/types.js";
import { validatePersistentVolumeClaimAttributesClassUpdate, validatePersistentVolumeClaimResize } from "../src/server/pvc-update-validation.js";

test("PVC resize ignores malformed and unchanged request maps", () => {
  const candidate: KubernetesObject = { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: { name: "claim" },
    spec: { resources: { requests: [] } } };
  const baseline: KubernetesObject = { ...candidate, spec: { resources: { requests: "invalid" } } };
  assert.doesNotThrow(() => validatePersistentVolumeClaimResize(candidate, baseline));
  assert.doesNotThrow(() => validatePersistentVolumeClaimResize(
    { ...candidate, spec: { resources: { requests: { storage: "2Gi" } } } },
    { ...baseline, spec: { resources: { requests: { storage: "1Gi" } } } }));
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
