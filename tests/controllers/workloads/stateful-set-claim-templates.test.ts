import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { normalizeObject, ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { validateImmutableResourceFields } from "../../../src/server/immutable-resource-fields.js";

const statefulSets = new ResourceRegistry().getByPlural("statefulsets", "apps", "v1")!;
const claim = (name = "data", spec: Record<string, unknown> = {}) => ({
  metadata: { name }, spec: { accessModes: ["ReadWriteOnce"], resources: { requests: { storage: "1Gi" } }, ...spec },
});

function statefulSet(podSpec: Record<string, unknown>, spec: Record<string, unknown> = {}, name = "db") {
  return { metadata: { name }, spec: {
    serviceName: "db", selector: { matchLabels: { app: "db" } }, volumeClaimTemplates: [claim()],
    template: { metadata: { labels: { app: "db" } }, spec: {
      containers: [{ name: "db", image: "example/db", volumeMounts: [{ name: "data", mountPath: "/data" }] }], ...podSpec,
    } }, ...spec,
  } };
}

function normalize(value: unknown, previous?: KubernetesObject) {
  return normalizeObject(value, statefulSets, "default", previous === undefined ? {} : { previous });
}

function fields(action: () => unknown): string[] {
  try { action(); } catch (error) {
    assert.ok(error instanceof ApiError);
    return (error.details.causes ?? []).map((cause) => cause.field ?? "");
  }
  return [];
}

test("containers may mount and map the volumes of claim templates", () => {
  assert.deepEqual(fields(() => normalize(statefulSet({}))), []);
  assert.deepEqual(fields(() => normalize(statefulSet({ containers: [{ name: "db", image: "example/db",
    volumeDevices: [{ name: "data", devicePath: "/dev/data" }] }] }, { volumeClaimTemplates: [claim("data", { volumeMode: "Block" })] }))), []);
  // The claim replaces a pod volume with the same name.
  assert.deepEqual(fields(() => normalize(statefulSet({ volumes: [{ name: "data", emptyDir: {} }] }))), []);
  assert.deepEqual(fields(() => normalize(statefulSet({ hostname: "Not_Used", subdomain: "Not_Used" }))), []);
  assert.deepEqual(fields(() => normalize(statefulSet({}, { volumeClaimTemplates: [claim("other")] }))),
    ["spec.template.spec.containers[0].volumeMounts[0].name"]);
  const stored = normalize(statefulSet({}));
  assert.equal(Object.hasOwn((stored.spec!.template as { spec: object }).spec, "volumes"), false);
});

test("claim templates get the defaults that upstream reports", () => {
  const stored = normalize(statefulSet({}));
  assert.deepEqual(stored.spec!.volumeClaimTemplates, [{
    apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: { name: "data" },
    spec: { accessModes: ["ReadWriteOnce"], resources: { requests: { storage: "1Gi" } }, volumeMode: "Filesystem" },
    status: { phase: "Pending" },
  }]);
  assert.equal(Object.hasOwn(stored.spec!, "ordinals"), false);

  // Stored before the defaults existed.
  const old = structuredClone(stored);
  old.spec!.volumeClaimTemplates = [claim()];
  const unchanged = normalize(statefulSet({}), old);
  assert.doesNotThrow(() => validateImmutableResourceFields(statefulSets, unchanged, old, old, "db"));
  const resized = normalize(statefulSet({}, { volumeClaimTemplates: [claim("data", { resources: { requests: { storage: "2Gi" } } })] }), old);
  assert.deepEqual(fields(() => validateImmutableResourceFields(statefulSets, resized, old, old, "db")), ["spec.volumeClaimTemplates"]);
});

test("names and claim templates are only checked on creation", () => {
  const invalid = statefulSet({}, { serviceName: "db.example", volumeClaimTemplates: [claim("data", { accessModes: [], resources: {} })] }, "db.v1");
  assert.deepEqual(fields(() => normalize(invalid)).sort(), ["metadata.name", "spec.serviceName",
    "spec.volumeClaimTemplates[0].spec.accessModes", "spec.volumeClaimTemplates[0].spec.resources[storage]"]);
  assert.deepEqual(fields(() => normalize(invalid, { apiVersion: "apps/v1", kind: "StatefulSet", ...structuredClone(invalid) })), []);
});
