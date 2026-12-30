import assert from "node:assert/strict";
import test from "node:test";
import { validateContainerPortsAndVolumes } from "../../../src/api/container-ports-volumes.js";
import type { StatusCause } from "../../../src/api/types.js";

test("container port and device validation covers malformed records and optional fields", () => {
  const causes: StatusCause[] = [];
  validateContainerPortsAndVolumes({
    volumes: [{ name: "disk", persistentVolumeClaim: { claimName: "claim" } }],
    containers: [{
      ports: [null, { containerPort: 80, hostPort: 8080, hostIP: "127.0.0.1" }],
      volumeDevices: [null, {}, { name: "disk", devicePath: "/dev/one" }, { name: "disk", devicePath: "/dev/two" },
        { name: "missing", devicePath: "/dev/missing" }],
    }],
  }, "spec", causes, true);
  assert.ok(causes.some((cause) => cause.field === "spec.containers[0].volumeDevices[1].name" && cause.reason === "FieldValueRequired"));
  assert.ok(causes.some((cause) => cause.field === "spec.containers[0].volumeDevices[1].devicePath" && cause.reason === "FieldValueRequired"));
  assert.ok(causes.some((cause) => cause.field === "spec.containers[0].volumeDevices[3].name" && cause.message === "must be unique"));
  assert.ok(causes.some((cause) => cause.field === "spec.containers[0].volumeDevices[4].name" && cause.reason === "FieldValueNotFound"));
});

test("container port validation skips invalid records and non-array collections", () => {
  const causes: StatusCause[] = [];
  validateContainerPortsAndVolumes({
    volumes: "invalid",
    containers: "invalid",
    initContainers: [null, { ports: "invalid", volumeMounts: "invalid", volumeDevices: "invalid" }],
    ephemeralContainers: [{ ports: [null, { containerPort: 80, hostPort: 8080 }], volumeDevices: [null] }],
  }, "spec", causes, false);
  assert.deepEqual(causes, []);
});

test("volume mount validation reports missing names, sources, and paths", () => {
  const causes: StatusCause[] = [];
  validateContainerPortsAndVolumes({ volumes: [], containers: [{ volumeMounts: [null, {}, { name: "absent", mountPath: "/data" }] }] },
    "spec", causes, true);
  assert.ok(causes.some((cause) => cause.field === "spec.containers[0].volumeMounts[1].name" && cause.reason === "FieldValueRequired"));
  assert.ok(causes.some((cause) => cause.field === "spec.containers[0].volumeMounts[1].mountPath" && cause.reason === "FieldValueRequired"));
  assert.ok(causes.some((cause) => cause.field === "spec.containers[0].volumeMounts[2].name" && cause.reason === "FieldValueNotFound"));
});
