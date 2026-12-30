import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { nodeDisablesResizePreemption, podResizeDeferred } from "../../../src/cluster/pod-resize.js";
import {
  mergePodResizeFields, replacePodEphemeralContainers, validateMirrorPodUpdate,
  validatePodEphemeralContainersOnCreate, validatePodEphemeralContainersUpdate,
  validatePodResize, validatePodResourcesImmutable,
} from "../../../src/server/pod-update-validation.js";

function pod(): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { name: "app", resourceVersion: "7" }, spec: {
    containers: [{ name: "app", image: "app:v1", resources: { requests: { cpu: "1", memory: "1Gi" }, limits: { cpu: "2", memory: "2Gi" } } }],
    initContainers: [{ name: "setup", image: "setup:v1" }, { name: "sidecar", image: "sidecar:v1", restartPolicy: "Always" }],
  }, status: { phase: "Running", containerStatuses: [{ name: "app", state: { running: {} }, resources: {} }] } };
}

function causes(action: () => void): string[] {
  try { action(); } catch (error) {
    assert.ok(error instanceof ApiError && error.reason === "Invalid");
    return (error.details.causes ?? []).map((cause) => cause.field ?? "");
  }
  assert.fail("expected an invalid Pod");
}

test("resize scheduling helpers read deferred status and node policy", () => {
  assert.equal(podResizeDeferred({ ...pod(), status: {} }), false);
  assert.equal(podResizeDeferred({ ...pod(), status: { conditions: [{ type: "PodResizePending", reason: "Deferred" }] } }), true);
  assert.equal(nodeDisablesResizePreemption({ ...pod(), spec: { podPreemptionPolicy: { disableResizePreemption: ["owner"] } } }), true);
});

test("ephemeral container updates preserve existing entries and mirror Pods remain managed by their node", () => {
  const old = pod();
  old.spec!.ephemeralContainers = [{ name: "debug", image: "debug:v1" }];
  const next = structuredClone(old);
  next.metadata.resourceVersion = "8";
  next.metadata.labels = { changed: "yes" };
  next.spec!.ephemeralContainers = [{ name: "debug", image: "debug:v1" }, { name: "trace", image: "trace:v1" }];
  assert.doesNotThrow(() => validatePodEphemeralContainersUpdate(next, old));
  const merged = replacePodEphemeralContainers(old, next, true);
  assert.deepEqual(merged.metadata, old.metadata);
  assert.deepEqual(merged.spec!.ephemeralContainers, next.spec!.ephemeralContainers);
  assert.equal(replacePodEphemeralContainers(old, next, false).metadata.resourceVersion, "7");
  next.spec!.ephemeralContainers = [{ name: "debug", image: "debug:v2" }];
  assert.deepEqual(causes(() => validatePodEphemeralContainersUpdate(next, old)), ["spec.ephemeralContainers"]);
  delete next.spec!.ephemeralContainers;
  assert.deepEqual(causes(() => validatePodEphemeralContainersUpdate(next, old)), ["spec.ephemeralContainers"]);
  assert.equal(Object.hasOwn(replacePodEphemeralContainers(old, next, true).spec!, "ephemeralContainers"), false);
  assert.deepEqual(causes(() => validatePodEphemeralContainersOnCreate(old)), ["spec.ephemeralContainers"]);
  assert.doesNotThrow(() => validatePodEphemeralContainersOnCreate(pod()));
  old.metadata.annotations = { "kubernetes.io/config.mirror": "hash" };
  assert.deepEqual(causes(() => validateMirrorPodUpdate(next, old)), [""]);
  assert.deepEqual(causes(() => validatePodEphemeralContainersUpdate(next, old)), ["", "spec.ephemeralContainers"]);
});

test("resize merging keeps other fields and rejects container changes", () => {
  const old = pod(), next = structuredClone(old);
  const containers = next.spec!.containers as Array<Record<string, unknown>>;
  containers[0]!.image = "other:v2";
  containers[0]!.resources = { requests: { cpu: "1500m", memory: "1Gi" }, limits: { cpu: "2", memory: "2Gi" } };
  containers[0]!.resizePolicy = [{ resourceName: "cpu", restartPolicy: "NotRequired" }];
  const merged = mergePodResizeFields(next, old);
  assert.equal((merged.spec!.containers as typeof containers)[0]!.image, "app:v1");
  assert.deepEqual(merged.status, old.status);
  assert.doesNotThrow(() => validatePodResize(merged, old));
  assert.deepEqual(causes(() => validatePodResourcesImmutable(merged, old)), ["spec.containers[0].resources", "spec.containers[0].resizePolicy"]);
  next.spec!.containers = [];
  assert.deepEqual(causes(() => mergePodResizeFields(next, old)), ["spec.containers"]);
  next.spec!.containers = [{ name: "renamed" }];
  assert.deepEqual(causes(() => mergePodResizeFields(next, old)), ["spec.containers[0].name"]);
});

test("resize reports invalid quantities, removed resources, policy errors and unsupported nodes", () => {
  const old = pod(), next = structuredClone(old);
  const container = (next.spec!.containers as Array<Record<string, unknown>>)[0]!;
  container.resources = { requests: { cpu: "3", memory: "-1", "example.com/device": "1" }, limits: { cpu: "2" } };
  container.resizePolicy = [{ resourceName: "cpu", restartPolicy: "NotRequired" },
    { resourceName: "cpu", restartPolicy: "bad" }, { resourceName: "gpu", restartPolicy: "bad" }];
  const init = next.spec!.initContainers as Array<Record<string, unknown>>;
  init[0]!.resources = { requests: { cpu: "1" } };
  const fields = causes(() => validatePodResize(next, old));
  for (const field of ["spec.containers[0].resources", "spec.containers[0].resources.limits.memory",
    "spec.containers[0].resources.requests.memory", "spec.containers[0].resources.requests.cpu",
    "spec.containers[0].resizePolicy[1].resourceName", "spec.containers[0].resizePolicy[1].restartPolicy",
    "spec.containers[0].resizePolicy[2].resourceName", "spec.initContainers[0]"]) assert.ok(fields.includes(field), field);
  container.resizePolicy = "invalid";
  old.status = { containerStatuses: [{ name: "app", state: { running: {} } }] };
  old.metadata.annotations = { "kubernetes.io/config.mirror": "hash" };
  next.spec!.os = { name: "windows" };
  const unsupported = causes(() => validatePodResize(next, old));
  for (const field of ["", "spec.os", "spec.containers[0].resizePolicy", "status.containerStatuses.resources"]) assert.ok(unsupported.includes(field), field);
});

test("resize rejects a change to the Pod QoS class", () => {
  const old = pod();
  delete old.spec!.initContainers;
  const next = structuredClone(old);
  (next.spec!.containers as Array<Record<string, unknown>>)[0]!.resources = {
    requests: { cpu: "2", memory: "2Gi" }, limits: { cpu: "2", memory: "2Gi" },
  };
  assert.deepEqual(causes(() => validatePodResize(next, old)), ["spec"]);
});
