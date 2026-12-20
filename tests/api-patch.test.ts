import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../src/api/errors.js";
import { applyJsonPatch, applyServerSideApply, applyStrategicMergePatch, mergePatch } from "../src/api/patch.js";
import { ResourceRegistry } from "../src/api/resources.js";
import type { KubernetesObject } from "../src/api/types.js";

const podResource = new ResourceRegistry().getByPlural("pods");
if (podResource === undefined) throw new Error("core Pod resource is not registered");

function podManifest(image: string): KubernetesObject {
  return {
    apiVersion: "v1",
    kind: "Pod",
    metadata: { name: "web", namespace: "default" },
    spec: { containers: [{ name: "main", image }] },
  };
}

test("strategic merge patch merges Pod containers by name and preserves siblings", () => {
  const current = {
    ...podManifest("web:v1"),
    spec: { containers: [{ name: "main", image: "web:v1" }, { name: "sidecar", image: "log:v1" }] },
  };
  const result = applyStrategicMergePatch(current, {
    spec: { containers: [{ name: "main", image: "web:v2" }] },
  }, podResource) as KubernetesObject;

  assert.deepEqual(result.spec?.containers, [
    { name: "main", image: "web:v2" },
    { name: "sidecar", image: "log:v1" },
  ]);
});

test("strategic merge patch supports deleting a keyed list entry", () => {
  const current = {
    ...podManifest("web:v1"),
    spec: { containers: [{ name: "main", image: "web:v1" }, { name: "sidecar", image: "log:v1" }] },
  };
  const result = applyStrategicMergePatch(current, {
    spec: { containers: [{ name: "sidecar", $patch: "delete" }] },
  }, podResource) as KubernetesObject;

  assert.deepEqual(result.spec?.containers, [{ name: "main", image: "web:v1" }]);
});

test("strategic merge patch merges and deletes primitive list entries", () => {
  const current = podManifest("web:v1");
  current.metadata.finalizers = ["example.com/first", "example.com/second"];
  const result = applyStrategicMergePatch(current, {
    metadata: { finalizers: ["example.com/third"], "$deleteFromPrimitiveList/finalizers": ["example.com/first"] },
  }, podResource) as KubernetesObject;
  assert.deepEqual(result.metadata.finalizers, ["example.com/third", "example.com/second"]);
});

test("strategic merge patch follows upstream ordering for new and existing entries", () => {
  const current = { ...podManifest("web:v1"), spec: { containers: [{ name: "a" }, { name: "b" }, { name: "c" }] } };
  const merged = applyStrategicMergePatch(current, {
    spec: { containers: [{ name: "b", image: "web:v2" }, { name: "d" }] },
  }, podResource) as KubernetesObject;
  assert.deepEqual(merged.spec?.containers, [{ name: "a" }, { name: "b", image: "web:v2" }, { name: "d" }, { name: "c" }]);
  const reordered = applyStrategicMergePatch(current, {
    spec: { containers: [{ name: "c" }, { name: "a" }] },
  }, podResource) as KubernetesObject;
  assert.deepEqual(reordered.spec?.containers, [{ name: "b" }, { name: "c" }, { name: "a" }]);
  const added = applyStrategicMergePatch(current, {
    spec: { containers: [{ name: "new" }] },
  }, podResource) as KubernetesObject;
  assert.deepEqual(added.spec?.containers, [{ name: "new" }, { name: "a" }, { name: "b" }, { name: "c" }]);
});

test("strategic merge patch respects the requested list order", () => {
  const current = {
    ...podManifest("web:v1"),
    spec: { containers: [{ name: "main", image: "web:v1" }, { name: "sidecar", image: "log:v1" }] },
  };
  const result = applyStrategicMergePatch(current, {
    spec: { "$setElementOrder/containers": [{ name: "sidecar" }, { name: "main" }] },
  }, podResource) as KubernetesObject;
  assert.deepEqual(result.spec?.containers, [{ name: "sidecar", image: "log:v1" }, { name: "main", image: "web:v1" }]);
});

test("strategic list ordering preserves the position of live-only entries", () => {
  const current = { ...podManifest("web:v1"), spec: { containers: ["a", "b", "c", "d"].map((name) => ({ name })) } };
  const result = applyStrategicMergePatch(current, {
    spec: { "$setElementOrder/containers": [{ name: "c" }, { name: "a" }] },
  }, podResource) as KubernetesObject;
  assert.deepEqual(result.spec?.containers, ["b", "c", "a", "d"].map((name) => ({ name })));
});

test("strategic list patches follow their order directive", () => {
  const current = { ...podManifest("web:v1"), spec: { containers: ["a", "b", "c"].map((name) => ({ name })) } };
  assert.throws(() => applyStrategicMergePatch(current, {
    spec: { containers: [{ name: "a" }, { name: "b" }], "$setElementOrder/containers": [{ name: "b" }, { name: "a" }] },
  }, podResource), (error: unknown) => error instanceof ApiError && error.reason === "BadRequest");
  const result = applyStrategicMergePatch(current, {
    spec: { containers: [{ name: "a", $patch: "delete" }, { name: "c", image: "new" }], "$setElementOrder/containers": [{ name: "c" }] },
  }, podResource) as KubernetesObject;
  assert.deepEqual(result.spec?.containers, [{ name: "b" }, { name: "c", image: "new" }]);
});

test("strategic list directives preserve upstream ordering after deletions", () => {
  const current = { ...podManifest("web:v1"), spec: { containers: ["d", "a"].map((name) => ({ name })) } };
  const result = applyStrategicMergePatch(current, {
    spec: { containers: [{ name: "d", $patch: "delete" }, { name: "c", $patch: "delete" }, { name: "b" }],
      "$setElementOrder/containers": ["b", "e", "g", "d"].map((name) => ({ name })) },
  }, podResource) as KubernetesObject;
  assert.deepEqual(result.spec?.containers, ["a", "b"].map((name) => ({ name })));
});

test("an empty strategic order follows the upstream live order", () => {
  const current = { ...podManifest("web:v1"), spec: { containers: ["a", "c"].map((name) => ({ name })) } };
  const result = applyStrategicMergePatch(current, {
    spec: { containers: ["g", "e", "b"].map((name) => ({ name })), "$setElementOrder/containers": [] },
  }, podResource) as KubernetesObject;
  assert.deepEqual(result.spec?.containers, ["a", "c", "b", "e", "g"].map((name) => ({ name })));
  assert.throws(() => applyStrategicMergePatch({ spec: { containers: [] } }, {
    spec: { containers: [], "$setElementOrder/containers": [{ name: "a" }] },
  }, podResource), (error: unknown) => error instanceof ApiError && error.reason === "BadRequest");
});

test("strategic list replacement accepts the directive at any position", () => {
  const current = { ...podManifest("web:v1"), spec: { containers: [{ name: "old" }] } };
  const result = applyStrategicMergePatch(current, {
    spec: { containers: [{ name: "new" }, { $patch: "replace" }, { name: "other" }] },
  }, podResource) as KubernetesObject;
  assert.deepEqual(result.spec?.containers, [{ name: "new" }, { name: "other" }]);
  assert.throws(() => applyStrategicMergePatch(current, {
    spec: { containers: [{ name: "old", $patch: "merge" }] },
  }, podResource), (error: unknown) => error instanceof ApiError && error.reason === "BadRequest");
});

test("strategic patches retain selected keys and reject invalid list directives", () => {
  const deployment = new ResourceRegistry().getByPlural("deployments", "apps", "v1")!;
  const original = { spec: { strategy: { type: "RollingUpdate", rollingUpdate: { maxSurge: 1 } } } };
  assert.deepEqual(applyStrategicMergePatch(original, { spec: { strategy: { $retainKeys: ["type"], type: "Recreate" } } }, deployment),
    { spec: { strategy: { type: "Recreate" } } });
  assert.deepEqual(original.spec.strategy.rollingUpdate, { maxSurge: 1 });
  const current = podManifest("web:v1");
  for (const patch of [
    { spec: { containers: [42] } }, { spec: { containers: [{ image: "web:v2" }] } },
    { spec: { "$setElementOrder/containers": "main" } },
    { spec: { "$deleteFromPrimitiveList/containers": ["main"] } },
    { metadata: { "$deleteFromPrimitiveList/finalizers": [{}] } },
    { spec: { containers: "invalid", "$setElementOrder/containers": [{ name: "main" }] } },
    { $patch: "delete" },
  ]) assert.throws(() => applyStrategicMergePatch(current, patch, podResource),
    (error: unknown) => error instanceof ApiError && error.reason === "BadRequest");
});

test("server-side apply protects managed fields and isolates status updates", () => {
  const current = { ...podManifest("web:v1"), status: { phase: "Pending" } };
  assert.throws(() => applyServerSideApply(undefined, { ...current, kind: "Service" }, podResource, "manager", false), /must match/);
  assert.throws(() => applyServerSideApply(undefined, { ...current, metadata: { ...current.metadata, managedFields: [] } },
    podResource, "manager", false), /managedFields cannot be set/);
  const result = applyServerSideApply(current, { ...podManifest("web:v2"), status: { phase: "Running" } },
    podResource, "status-manager", false, "status");
  assert.deepEqual(result.spec, current.spec);
  assert.deepEqual(result.status, { phase: "Running" });
  assert.equal(result.metadata.managedFields?.[0]?.subresource, "status");
});

test("server-side apply records field ownership and reports ownership conflicts", () => {
  const first = applyServerSideApply(undefined, podManifest("web:v1"), podResource, "manager-a", false);
  assert.equal(first.metadata.managedFields?.[0]?.manager, "manager-a");
  assert.equal(first.metadata.managedFields?.[0]?.operation, "Apply");

  assert.throws(
    () => applyServerSideApply(first, podManifest("web:v2"), podResource, "manager-b", false),
    (error: unknown) => error instanceof ApiError && error.reason === "Conflict",
  );

  const forced = applyServerSideApply(first, podManifest("web:v2"), podResource, "manager-b", true);
  assert.deepEqual(forced.spec?.containers, [{ name: "main", image: "web:v2" }]);
  assert.deepEqual(forced.metadata.managedFields?.map((entry) => entry.manager), ["manager-a", "manager-b"]);
  assert.deepEqual(forced.metadata.managedFields?.[0]?.fieldsV1, {
    "f:spec": { "f:containers": { 'k:{"name":"main"}': { ".": {}, "f:name": {} } } },
  });
});

test("server-side apply removes fields that its manager stops declaring", () => {
  const initial = applyServerSideApply(undefined, {
    ...podManifest("web:v1"),
    metadata: { name: "web", namespace: "default", labels: { app: "web" } },
  }, podResource, "manager-a", false);
  const updated = applyServerSideApply(initial, podManifest("web:v1"), podResource, "manager-a", false);

  assert.equal(updated.metadata.labels, undefined);
});

test("apply removes omitted list entries and preserves unrelated empty maps", () => {
  const initial = applyServerSideApply(undefined, {
    ...podManifest("web:v1"),
    spec: { containers: [{ name: "main", image: "web:v1" }, { name: "sidecar", image: "log:v1" }] },
  }, podResource, "manager-a", false);
  initial.metadata.annotations = {};
  const updated = applyServerSideApply(initial, podManifest("web:v1"), podResource, "manager-a", false);
  assert.deepEqual(updated.spec?.containers, [{ name: "main", image: "web:v1" }]);
  assert.deepEqual(updated.metadata.annotations, {});
});

test("apply preserves a list key while another manager owns fields in the entry", () => {
  const initial = applyServerSideApply(undefined, podManifest("web:v1"), podResource, "manager-a", false);
  const shared = applyServerSideApply(initial, {
    apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "default" },
    spec: { containers: [{ name: "main", env: [{ name: "MODE", value: "production" }] }] },
  }, podResource, "manager-b", false);
  const updated = applyServerSideApply(shared, {
    apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "default" }, spec: {},
  }, podResource, "manager-a", false);
  assert.deepEqual(updated.spec?.containers, [{ name: "main", env: [{ name: "MODE", value: "production" }] }]);
});

test("apply uses schema defaults for associative list keys", () => {
  const manifest = (ports: unknown[]): KubernetesObject => ({
    ...podManifest("web:v1"),
    spec: { containers: [{ name: "main", image: "web:v1", ports }] },
  });
  const initial = applyServerSideApply(undefined, manifest([{ containerPort: 80, name: "http" }]), podResource, "first", false);
  const shared = applyServerSideApply(initial, manifest([{ containerPort: 80, protocol: "TCP", name: "http" }]), podResource, "second", false);
  assert.deepEqual(shared.spec?.containers, [{ name: "main", image: "web:v1", ports: [{ containerPort: 80, protocol: "TCP", name: "http" }] }]);
  assert.throws(() => applyServerSideApply(undefined, manifest([
    { containerPort: 80 }, { containerPort: 80, protocol: "TCP" },
  ]), podResource, "first", false), (error: unknown) => error instanceof ApiError && error.reason === "BadRequest");
});

test("JSON Patch only traverses own properties and validates array indices", () => {
  const target = { data: { values: ["one"] } };
  assert.throws(() => applyJsonPatch(target, [{ op: "add", path: "/__proto__/polluted", value: true }]));
  assert.throws(() => applyJsonPatch(target, [{ op: "add", path: "/constructor/prototype/polluted", value: true }]));
  assert.throws(() => applyJsonPatch(target, [{ op: "replace", path: "/data/values/01", value: "two" }]));
  assert.throws(() => applyJsonPatch(target, [{ op: "add", path: "/data/~2", value: "two" }]));
  assert.equal(Object.hasOwn(Object.prototype, "polluted"), false);
});

test("patches preserve special object keys without changing prototypes", () => {
  const patch: unknown = JSON.parse('{"data":{"__proto__":{"value":"one"},"constructor":"two"}}');
  const merged = mergePatch({}, patch) as { data: Record<string, unknown> };
  assert.equal(Object.getPrototypeOf(merged.data), Object.prototype);
  assert.deepEqual(Object.getOwnPropertyDescriptor(merged.data, "__proto__")?.value, { value: "one" });
  const patched = applyJsonPatch(merged, [{ op: "replace", path: "/data/__proto__/value", value: "three" }]);
  assert.equal(JSON.stringify(patched), '{"data":{"__proto__":{"value":"three"},"constructor":"two"}}');
});
