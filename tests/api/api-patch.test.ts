import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../src/api/errors.js";
import {
  applyJsonPatch, applyServerSideApply, applyStrategicMergePatch, mergeAppliedValue, mergePatch, mergeStatusPatch, trackUpdateManagedFields,
} from "../../src/api/patch.js";
import { ResourceRegistry, type ResourceDefinition } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";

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

const patchTestResource: ResourceDefinition = {
  apiVersion: "testing.example/v1", group: "testing.example", version: "v1", plural: "widgets", singularName: "widget",
  kind: "Widget", namespaced: true, verbs: ["get"], openApiSchema: { type: "object", properties: { spec: {
    type: "object", properties: {
      atomicMap: { type: "object", "x-kubernetes-map-type": "atomic" },
      mapList: { type: "array", "x-kubernetes-list-type": "map", "x-kubernetes-list-map-keys": ["id"], items: { type: "object", properties: {
        id: { type: "string" }, value: { type: "string" },
      } } },
      setList: { type: "array", "x-kubernetes-list-type": "set", items: { type: "string" } },
      atomicList: { type: "array", "x-kubernetes-list-type": "atomic", items: { type: "string" } },
    },
  } } },
};

test("status merge patches preserve the fields used by status preparation", () => {
  const current: KubernetesObject = { ...podManifest("web:v1"), metadata: {
    name: "web", namespace: "default", labels: { app: "web" },
  }, status: { phase: "Running", conditions: [{ type: "Ready", status: "True" }] } };
  const original = structuredClone(current);
  for (const patch of [
    {}, { spec: { containers: null } }, { metadata: null }, { metadata: { labels: { app: null, tier: "web" } } },
    { status: null }, { status: { phase: "Failed", conditions: [] } }, { metadata: "invalid", status: 3 }, null, [],
  ]) {
    const full = mergePatch(current, patch);
    const projected = mergeStatusPatch(current, patch);
    if (full !== null && typeof full === "object" && !Array.isArray(full)) {
      const { metadata, status } = full as Record<string, unknown>;
      assert.deepEqual(projected, {
        ...(Object.hasOwn(full, "metadata") ? { metadata } : {}),
        ...(Object.hasOwn(full, "status") ? { status } : {}),
      });
    } else assert.deepEqual(projected, full);
  }
  assert.deepEqual(current, original);
});

test("status merge patches preserve shared values and special types", () => {
  const shared = { value: "original" };
  const current: KubernetesObject = { ...podManifest("web:v1"), metadata: {
    name: "web", namespace: "default", managedFields: [{ fieldsV1: { shared } }],
  }, status: { shared, time: new Date(0) } };
  const result = mergeStatusPatch(current, {}) as KubernetesObject;
  assert.equal(result.metadata.managedFields?.[0]?.fieldsV1?.shared, result.status?.shared);
  assert.notEqual(result.status?.shared, shared);
  assert.deepEqual(result.status?.time, new Date(0));
});

test("merge patches detach changed branches of shared target graphs", () => {
  const shared = { nested: { value: 1 }, other: { value: 2 } };
  const target = { first: shared, second: shared };
  const result = mergePatch(target, { first: { nested: { value: 3 } } }) as typeof target;
  assert.equal(result.first.nested.value, 3);
  assert.equal(result.second.nested.value, 1);
  assert.notEqual(result.first, result.second);
  assert.notEqual(result.first.other, result.second.other);
  assert.deepEqual(target, { first: shared, second: shared });
});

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

test("strategic merge patch orders primitive lists and deletes nested map values", () => {
  const current = { metadata: { finalizers: ["first", "second", "third"] },
    spec: { securityContext: { runAsUser: 1000 } } };
  const result = applyStrategicMergePatch(current, {
    metadata: { finalizers: ["third", "first"], "$setElementOrder/finalizers": ["third", "first"] },
    spec: { securityContext: { $patch: "delete" } },
  }, podResource) as KubernetesObject;
  assert.deepEqual(result.metadata.finalizers, ["second", "third", "first"]);
  assert.deepEqual(result.spec, {});
  assert.deepEqual(applyStrategicMergePatch({ spec: {} }, { spec: { "$setElementOrder/containers": [] } }, podResource),
    { spec: {} });
});

test("strategic merge patch handles replacement and malformed live lists", () => {
  assert.deepEqual(applyStrategicMergePatch({ spec: { strategy: { type: "RollingUpdate", rollingUpdate: { maxSurge: 1 } } } }, {
    spec: { strategy: { $patch: "replace", type: "Recreate" } },
  }, new ResourceRegistry().getByPlural("deployments", "apps", "v1")!), {
    spec: { strategy: { type: "Recreate" } },
  });
  assert.deepEqual(applyStrategicMergePatch({ metadata: { finalizers: "invalid" } }, {
    metadata: { finalizers: ["new"] },
  }, podResource), { metadata: { finalizers: ["new"] } });
  assert.throws(() => applyStrategicMergePatch({}, { metadata: { finalizers: [{ name: "not-scalar" }] } }, podResource),
    (error: unknown) => error instanceof ApiError && error.reason === "BadRequest");
  assert.deepEqual(applyStrategicMergePatch({ spec: { containers: [undefined] } }, {
    spec: { containers: [{ name: "main" }] },
  }, podResource), { spec: { containers: [{ name: "main" }, undefined] } });
  assert.deepEqual(applyStrategicMergePatch("invalid", {
    spec: { containers: [{ name: "main" }], "$setElementOrder/containers": [{ name: "main" }] },
  }, podResource), { spec: { containers: [{ name: "main" }] } });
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
  const orderedReplacement = applyStrategicMergePatch(current, {
    spec: { containers: [{ name: "new" }, { $patch: "replace" }, { name: "other" }],
      "$setElementOrder/containers": [{ name: "new" }, { name: "other" }] },
  }, podResource) as KubernetesObject;
  assert.deepEqual(orderedReplacement.spec?.containers, [{ name: "new" }, { name: "other" }]);
});

test("strategic patches retain selected keys and reject invalid list directives", () => {
  const deployment = new ResourceRegistry().getByPlural("deployments", "apps", "v1")!;
  const original = { spec: { strategy: { type: "RollingUpdate", rollingUpdate: { maxSurge: 1 } } } };
  assert.deepEqual(applyStrategicMergePatch(original, { spec: { strategy: { $retainKeys: ["type"], type: "Recreate" } } }, deployment),
    { spec: { strategy: { type: "Recreate" } } });
  assert.deepEqual(original.spec.strategy.rollingUpdate, { maxSurge: 1 });
  // Volumes declare retainKeys on the list, so the directive applies to each merged item.
  const volumes = { spec: { template: { spec: { volumes: [{ name: "data", configMap: { name: "settings" } }, { name: "cache", emptyDir: {} }] } } } };
  assert.deepEqual(applyStrategicMergePatch(volumes, { spec: { template: { spec: { volumes: [
    { name: "data", secret: { secretName: "credentials" }, $retainKeys: ["name", "secret"] },
  ] } } } }, deployment), { spec: { template: { spec: { volumes: [
    { name: "data", secret: { secretName: "credentials" } }, { name: "cache", emptyDir: {} },
  ] } } } });
  for (const strategy of [{ type: "Recreate", $retainKeys: "type" }, { type: "Recreate", $retainKeys: ["rollingUpdate"] }]) {
    assert.throws(() => applyStrategicMergePatch(original, { spec: { strategy } }, deployment),
      (error: unknown) => error instanceof ApiError && error.reason === "BadRequest");
  }
  assert.deepEqual(applyStrategicMergePatch(original, { spec: { strategy: { type: "Recreate", rollingUpdate: null,
    $retainKeys: ["type"] } } }, deployment), { spec: { strategy: { type: "Recreate" } } });
  assert.deepEqual(applyStrategicMergePatch({ metadata: { name: "web", finalizers: ["a", "b"], labels: { app: "web" } },
    spec: { hostname: "web", containers: [{ name: "a" }, { name: "b" }] } }, {
    metadata: { $retainKeys: ["name", "finalizers"], "$deleteFromPrimitiveList/finalizers": ["a"] },
    spec: { $retainKeys: ["containers"], "$setElementOrder/containers": [{ name: "b" }, { name: "a" }] },
  }, podResource), { metadata: { name: "web", finalizers: ["b"] }, spec: { containers: [{ name: "b" }, { name: "a" }] } });
  assert.deepEqual(applyStrategicMergePatch(original, { spec: { strategy: { $patch: "replace", type: "Recreate",
    $retainKeys: ["type"] } } }, deployment), { spec: { strategy: { type: "Recreate" } } });
  assert.deepEqual(applyStrategicMergePatch({ spec: { labels: { old: true } } }, { spec: { labels: null } }, podResource),
    { spec: {} });
  assert.throws(() => applyStrategicMergePatch({ spec: { containers: [{ name: "main" }] } }, {
    spec: { "$setElementOrder/containers": [{}] },
  }, podResource), (error: unknown) => error instanceof ApiError && error.reason === "BadRequest");
  assert.deepEqual(applyStrategicMergePatch({ values: ["old"] }, { values: ["new"] }, patchTestResource),
    { values: ["new"] });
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
  const running = { ...podManifest("web:v2"), status: { phase: "Running" } };
  assert.throws(() => applyServerSideApply(current, running, podResource, "status-manager", false, "status"),
    /conflict with "before-first-apply" with subresource "status" using v1: \.status\.phase/);
  const result = applyServerSideApply(current, running, podResource, "status-manager", true, "status");
  assert.deepEqual(result.spec, current.spec);
  assert.deepEqual(result.status, { phase: "Running" });
  assert.equal(result.metadata.managedFields?.[0]?.subresource, "status");
});

test("server-side apply filters certificate approval fields to status conditions", () => {
  const resource = new ResourceRegistry().getByPlural("certificatesigningrequests", "certificates.k8s.io", "v1")!;
  const result = applyServerSideApply(undefined, {
    apiVersion: resource.apiVersion,
    kind: resource.kind,
    metadata: { name: "request", uid: "ignored" },
    spec: { request: "ignored", signerName: "ignored" },
    status: { conditions: [{ type: "Approved", status: "True" }], certificate: "ignored", other: "ignored" },
    extra: "ignored",
  }, resource, "approver", false, "approval");
  assert.equal(result.spec, undefined);
  assert.deepEqual(result.status, { conditions: [{ type: "Approved", status: "True" }] });
  assert.equal(result.metadata.uid, undefined);
  assert.equal(result.metadata.managedFields?.[0]?.subresource, "approval");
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

test("apply merges schema map and set lists while replacing atomic values", () => {
  const current = { spec: { atomicMap: { old: true, shared: "before" },
    mapList: [{ id: "one", value: "before" }], setList: ["old", "shared"], atomicList: ["old"] } };
  const merged = mergeAppliedValue(current, { spec: {
    atomicMap: { shared: "after" }, mapList: [{ id: "one", value: "after" }, { id: "two", value: "new" }],
    setList: ["shared", "new"], atomicList: ["new"],
  } }, patchTestResource) as typeof current;
  assert.deepEqual(merged, { spec: { atomicMap: { shared: "after" },
    mapList: [{ id: "one", value: "after" }, { id: "two", value: "new" }],
    setList: ["old", "shared", "new"], atomicList: ["new"] } });
  assert.throws(() => mergeAppliedValue({}, { spec: { mapList: [{ value: "missing-key" }] } }, patchTestResource),
    (error: unknown) => error instanceof ApiError && error.reason === "BadRequest");
  assert.throws(() => mergeAppliedValue({}, { spec: { mapList: [{ id: "one" }, { id: "one" }] } }, patchTestResource),
    (error: unknown) => error instanceof ApiError && error.reason === "BadRequest");
  assert.deepEqual(mergeAppliedValue({}, { arbitraryList: ["one"] }, patchTestResource), { arbitraryList: ["one"] });
  assert.deepEqual(mergeAppliedValue({ metadata: { managedFields: ["current"] } },
    { metadata: { managedFields: ["incoming"] }, managedFields: "a field like any other" }, patchTestResource),
  { metadata: { managedFields: ["current"] }, managedFields: "a field like any other" });
  assert.deepEqual(mergeAppliedValue({}, { spec: { setList: ["new"] } }, patchTestResource),
    { spec: { setList: ["new"] } });
  const applied = applyServerSideApply(undefined, { apiVersion: patchTestResource.apiVersion, kind: patchTestResource.kind,
    metadata: { name: "widget" }, spec: { atomicList: ["new"] } }, patchTestResource, "atomic-list-manager", false);
  assert.deepEqual(applied.spec?.atomicList, ["new"]);
  assert.deepEqual(mergeAppliedValue({ spec: { mapList: [42] } }, {
    spec: { mapList: [{ id: "one", value: "new" }] },
  }, patchTestResource), { spec: { mapList: [42, { id: "one", value: "new" }] } });
  assert.throws(() => applyServerSideApply(undefined, {
    apiVersion: patchTestResource.apiVersion, kind: patchTestResource.kind,
    metadata: { name: "widget" }, spec: { mapList: [{ value: "missing-key" }] },
  }, patchTestResource, "manager-no-list-key", false),
  (error: unknown) => error instanceof ApiError && error.reason === "BadRequest");
});

test("update tracking tolerates incomplete associative lists and compares list ownership", () => {
  const incomplete: KubernetesObject = {
    apiVersion: patchTestResource.apiVersion, kind: patchTestResource.kind,
    metadata: { name: "widget" }, spec: { mapList: [{ value: "incomplete" }] },
  };
  trackUpdateManagedFields(undefined, incomplete, patchTestResource, "manager-incomplete-map");
  assert.ok(incomplete.metadata.managedFields?.length);

  const current = {
    apiVersion: patchTestResource.apiVersion, kind: patchTestResource.kind,
    metadata: { name: "widget", managedFields: [{ manager: "list-owner", operation: "Apply" as const,
      apiVersion: patchTestResource.apiVersion, fieldsType: "FieldsV1" as const,
      fieldsV1: { "f:spec": { "f:mapList": { ".": {} } } } }] },
    spec: { mapList: [{ id: "one", value: "before" }] },
  } as KubernetesObject;
  const updated = structuredClone(current);
  updated.spec!.mapList = [{ id: "one", value: "after" }];
  trackUpdateManagedFields(current, updated, patchTestResource, "manager-update-list");
  assert.deepEqual(updated.spec?.mapList, [{ id: "one", value: "after" }]);
});

test("status tracking preserves canonical spec owners with malformed and retained fields", () => {
  const current = {
    ...podManifest("web:v1"),
    status: { phase: "Pending", message: "waiting" },
    metadata: { ...podManifest("web:v1").metadata, managedFields: [
      { manager: "invalid-spec", operation: "Apply" as const, apiVersion: "v1", fieldsType: "FieldsV1" as const,
        fieldsV1: { "f:spec": "invalid" as never, "f:status": { "f:message": {} } } },
      { manager: "unknown-spec", operation: "Apply" as const, apiVersion: "v1", fieldsType: "FieldsV1" as const,
        fieldsV1: { "f:spec": { unknown: {} }, "f:metadata": { "f:labels": { "f:team": {} } } } },
      { manager: "owned-spec", operation: "Apply" as const, apiVersion: "v1", fieldsType: "FieldsV1" as const,
        fieldsV1: { "f:spec": { ".": {} }, "f:metadata": { "f:annotations": { "f:team": {} } } },
      },
    ] },
  } as unknown as KubernetesObject;
  const updated = structuredClone(current);
  updated.status!.phase = "Running";
  trackUpdateManagedFields(current, updated, podResource, "status-manager", "status");
  assert.equal(updated.status?.phase, "Running");
  assert.deepEqual(updated.metadata.managedFields?.find((entry) => entry.manager === "owned-spec")?.fieldsV1?.["f:spec"], {});
});

test("server-side apply reports a conflict when the manifest omits metadata", () => {
  const current = applyServerSideApply(undefined, podManifest("web:v1"), podResource, "manager-a", false);
  assert.throws(() => applyServerSideApply(current, {
    apiVersion: podResource.apiVersion, kind: podResource.kind,
    spec: { containers: [{ name: "main", image: "web:v2" }] },
  }, podResource, "manager-b", false), (error: unknown) =>
    error instanceof ApiError && error.reason === "Conflict" && error.details.name === undefined);
});

test("apply retains default-keyed list entries and encodes unusual field names", () => {
  const defaultKeyResource: ResourceDefinition = {
    ...patchTestResource,
    openApiSchema: { type: "object", properties: { spec: { type: "object", properties: {
      mapList: { type: "array", "x-kubernetes-list-type": "map", "x-kubernetes-list-map-keys": ["id"], items: { type: "object", properties: {
        id: { type: "string", default: "one" }, value: { type: "string" },
      } } },
    } } } },
  };
  const current = {
    apiVersion: defaultKeyResource.apiVersion, kind: defaultKeyResource.kind,
    metadata: { name: "widget", managedFields: [
      { manager: "manager-a", operation: "Apply" as const, apiVersion: defaultKeyResource.apiVersion,
        fieldsType: "FieldsV1" as const, fieldsV1: { "f:spec": { "f:mapList": { 'k:{"id":"one"}': { "f:id": {} } } } } },
      { manager: "manager-b", operation: "Apply" as const, apiVersion: defaultKeyResource.apiVersion,
        fieldsType: "FieldsV1" as const, fieldsV1: { "f:spec": { "f:mapList": { 'k:{"id":"one"}': { "f:value": {} } } } },
      },
    ] }, spec: { mapList: [{ id: "one", value: "old" }] },
  } as KubernetesObject;
  const applied = applyServerSideApply(current, {
    apiVersion: defaultKeyResource.apiVersion, kind: defaultKeyResource.kind,
    metadata: { name: "widget" }, spec: { mapList: [{}] },
  }, defaultKeyResource, "manager-a", false);
  // The manager gave up the key that it had set, so the server's defaulting has to fill it in again.
  assert.deepEqual(applied.spec?.mapList, [{ value: "old" }]);

  const unusual = applyServerSideApply(undefined, {
    apiVersion: patchTestResource.apiVersion, kind: patchTestResource.kind,
    metadata: { name: "widget" }, "f:custom": "value",
  }, patchTestResource, "manager-unusual", false);
  assert.equal((unusual as unknown as Record<string, unknown>)['f:custom'], "value");
});

test("server-side apply handles malformed historical owners and fully forced ownership", () => {
  assert.throws(() => applyServerSideApply(undefined, null, patchTestResource, "manager", false),
    (error: unknown) => error instanceof ApiError && error.reason === "BadRequest");
  const current = applyServerSideApply(undefined, {
    apiVersion: patchTestResource.apiVersion, kind: patchTestResource.kind,
    metadata: { name: "widget" }, spec: { atomicMap: { value: "old" } },
  }, patchTestResource, "manager-a", false);
  const forced = applyServerSideApply(current, {
    apiVersion: patchTestResource.apiVersion, kind: patchTestResource.kind,
    metadata: { name: "widget" }, spec: { atomicMap: { value: "new" } },
  }, patchTestResource, "manager-b", true);
  assert.deepEqual(forced.metadata.managedFields?.map((entry) => entry.manager), ["manager-b"]);
  assert.deepEqual(forced.spec?.atomicMap, { value: "new" });

  const withoutMetadata = applyServerSideApply(undefined, {
    apiVersion: patchTestResource.apiVersion, kind: patchTestResource.kind, spec: { setList: ["value"] },
  }, patchTestResource, "manager-no-metadata", false);
  assert.deepEqual(withoutMetadata.metadata.managedFields?.map((entry) => entry.manager), ["manager-no-metadata"]);
});

test("server-side apply ignores stale managed paths and reports conflicts without a manifest name", () => {
  const staleFields = {
    manager: "manager-a", operation: "Apply" as const, apiVersion: patchTestResource.apiVersion,
    fieldsType: "FieldsV1" as const,
    fieldsV1: { "f:spec": { "f:mapList": { 'k:{"id":"old"}': { ".": {} } }, "f:ghost": { ".": {} } } },
  };
  const staleCurrent = {
    apiVersion: patchTestResource.apiVersion, kind: patchTestResource.kind,
    metadata: { name: "widget", managedFields: [staleFields] }, spec: { mapList: "invalid" },
  } as unknown as KubernetesObject;
  assert.doesNotThrow(() => applyServerSideApply(staleCurrent, {
    apiVersion: patchTestResource.apiVersion, kind: patchTestResource.kind, spec: {},
  }, patchTestResource, "manager-a", false));

  const current = applyServerSideApply(undefined, {
    apiVersion: patchTestResource.apiVersion, kind: patchTestResource.kind,
    metadata: { name: "widget" }, spec: { atomicMap: { value: "old" } },
  }, patchTestResource, "manager-a", false);
  assert.throws(() => applyServerSideApply(current, {
    apiVersion: patchTestResource.apiVersion, kind: patchTestResource.kind, spec: { atomicMap: { value: "new" } },
  }, patchTestResource, "manager-b", false), (error: unknown) => error instanceof ApiError &&
    error.reason === "Conflict" && error.details?.name === undefined);
});

test("update managed fields retains unrelated owners and records changed values", () => {
  const managedFields: NonNullable<KubernetesObject["metadata"]["managedFields"]> = [
    { manager: "manager-a", operation: "Update", apiVersion: "v1", fieldsType: "FieldsV1", fieldsV1: {
      "f:spec": { "f:containers": { 'k:{"name":"main"}': { ".": {}, "f:name": {}, "f:image": {} } } },
    } },
    { manager: "manager-c", operation: "Apply", apiVersion: "v1", fieldsType: "FieldsV1", fieldsV1: {
      "f:metadata": { "f:labels": { "f:team": {} } },
    } },
  ];
  const current = { ...podManifest("web:v1"), metadata: { ...podManifest("web:v1").metadata,
    labels: { team: "platform" }, managedFields } };
  const updated = structuredClone(current);
  updated.spec!.containers = [{ name: "main", image: "web:v2" }];
  trackUpdateManagedFields(current, updated, podResource, "manager-a");

  assert.deepEqual(updated.metadata.managedFields?.map((entry) => [entry.manager, entry.operation]), [
    ["manager-c", "Apply"], ["manager-a", "Update"],
  ]);
  const imageManager = updated.metadata.managedFields?.find((entry) => entry.manager === "manager-a");
  assert.deepEqual(imageManager?.fieldsV1, {
    "f:spec": { "f:containers": { 'k:{"name":"main"}': { ".": {}, "f:name": {}, "f:image": {} } } },
  });

  const unchanged = structuredClone(updated);
  trackUpdateManagedFields(updated, unchanged, podResource, "manager-a");
  assert.deepEqual(unchanged.metadata.managedFields, updated.metadata.managedFields);

  const reset = structuredClone(unchanged);
  reset.metadata.managedFields = [];
  trackUpdateManagedFields(unchanged, reset, podResource, "manager-a");
  assert.equal(reset.metadata.managedFields, undefined);

  const removed = { ...podManifest("web:v1"), metadata: { ...podManifest("web:v1").metadata,
    managedFields: [{ manager: "only-owner", operation: "Apply" as const, apiVersion: "v1", fieldsType: "FieldsV1" as const,
      fieldsV1: { "f:spec": { "f:containers": { 'k:{"name":"main"}': { "f:image": {} } } } } }] } };
  const cleared = { ...podManifest("web:v1"), spec: {} };
  trackUpdateManagedFields(removed, cleared, podResource, "another-manager");
  assert.equal(cleared.metadata.managedFields, undefined);

  const incomplete = { ...podManifest("web:v1"), spec: { containers: [{ image: "web:v1" }] } };
  const trackedIncomplete = structuredClone(incomplete);
  trackUpdateManagedFields(undefined, trackedIncomplete, podResource, "manager-incomplete");
  assert.ok(trackedIncomplete.metadata.managedFields?.length);
});

test("apply ignores malformed historical list ownership markers safely", () => {
  for (const marker of ["k:bad-json", "k:[]", "v:bad-json", "v:\"other\"", "i:99"]) {
    const current = { ...podManifest("web:v1"), metadata: { ...podManifest("web:v1").metadata,
      managedFields: [{ manager: "manager-a", operation: "Apply" as const, apiVersion: "v1", fieldsType: "FieldsV1" as const,
        fieldsV1: { "f:spec": { "f:containers": { [marker]: { "f:image": {} } } } } }] } };
    const result = applyServerSideApply(current, podManifest("web:v1"), podResource, "manager-a", false);
    assert.deepEqual(result.spec?.containers, [{ name: "main", image: "web:v1" }]);
  }

  const malformedWithOtherOwner = { ...podManifest("web:v1"), metadata: { ...podManifest("web:v1").metadata,
    managedFields: [
      { manager: "manager-a", operation: "Apply" as const, apiVersion: "v1", fieldsType: "FieldsV1" as const,
        fieldsV1: { "f:spec": { "f:containers": { "k:bad-json": { "f:image": {} } } } } },
      { manager: "manager-b", operation: "Apply" as const, apiVersion: "v1", fieldsType: "FieldsV1" as const,
        fieldsV1: { "f:spec": { "f:containers": { "k:bad-json": { "f:name": {} } } } } },
    ] } };
  assert.doesNotThrow(() => applyServerSideApply(malformedWithOtherOwner, podManifest("web:v1"), podResource, "manager-a", false));

  const unknownMarker = { ...podManifest("web:v1"), metadata: { ...podManifest("web:v1").metadata,
    managedFields: [{ manager: "manager-a", operation: "Apply" as const, apiVersion: "v1", fieldsType: "FieldsV1" as const,
      fieldsV1: { "f:spec": { "f:containers": { "x:unknown": { "f:image": {} } } } } }] } };
  assert.doesNotThrow(() => applyServerSideApply(unknownMarker, podManifest("web:v1"), podResource, "manager-a", false));
});

test("update managed fields compares positional list entries and scalar-to-object transitions", () => {
  const fieldsV1 = { "f:spec": { "f:atomicList": { "i:0": { ".": {} } } } };
  const current = { apiVersion: patchTestResource.apiVersion, kind: patchTestResource.kind,
    metadata: { name: "widget", managedFields: [{ manager: "manager-a", operation: "Update" as const,
      apiVersion: patchTestResource.apiVersion, fieldsType: "FieldsV1" as const, fieldsV1 }] },
    spec: { atomicList: ["first"] } } as KubernetesObject;
  const updated = structuredClone(current);
  trackUpdateManagedFields(current, updated, patchTestResource, "manager-a");
  assert.deepEqual(updated.metadata.managedFields, current.metadata.managedFields);

  const scalar = { apiVersion: "v1", kind: "Pod", metadata: { name: "web" }, spec: "opaque" } as unknown as KubernetesObject;
  const structured = { ...podManifest("web:v1"), spec: { value: true } };
  assert.doesNotThrow(() => trackUpdateManagedFields(scalar, structured, podResource, "manager-b"));
});

test("update managed fields tracks status changes independently", () => {
  const current = { ...podManifest("web:v1"), status: { phase: "Pending" } };
  const updated = { ...podManifest("web:v1"), status: { phase: "Running" } };
  trackUpdateManagedFields(current, updated, podResource, "status-manager", "status");
  const initialFields = updated.metadata.managedFields;
  assert.equal(initialFields, undefined, "an object without managed fields stays untracked until the first apply");
  current.metadata.managedFields = [{ manager: "creator", operation: "Update", apiVersion: "v1", fieldsType: "FieldsV1",
    fieldsV1: { "f:status": { "f:phase": {} } } }];
  trackUpdateManagedFields(current, updated, podResource, "status-manager", "status");
  assert.equal(updated.metadata.managedFields?.length, 1);
  assert.equal(updated.metadata.managedFields?.[0]?.subresource, "status");
  assert.equal((updated.metadata.managedFields?.[0]?.fieldsV1?.["f:status"] as Record<string, unknown> | undefined)?.["f:phase"] !== undefined, true);
});

test("status field tracking skips the reset spec and preserves its owner", () => {
  const current = { ...podManifest("web:v1"), status: { phase: "Pending" } };
  current.metadata.managedFields = [{ manager: "spec-manager", operation: "Apply", apiVersion: "v1",
    fieldsType: "FieldsV1", fieldsV1: { "f:spec": { "f:containers": {} } } }];
  const updated = { ...podManifest("web:v1"), status: { phase: "Running" } };
  for (const pod of [current, updated]) {
    Object.defineProperty(pod.spec!, "containers", {
      enumerable: true, get() { throw new Error("Status tracking read the reset spec"); },
    });
  }
  trackUpdateManagedFields(current, updated, podResource, "status-manager", "status");
  assert.deepEqual(updated.metadata.managedFields?.find((entry) => entry.manager === "spec-manager")?.fieldsV1,
    current.metadata.managedFields[0]?.fieldsV1);
  assert.equal(updated.metadata.managedFields?.find((entry) => entry.manager === "status-manager")?.subresource, "status");
});

test("status tracking preserves canonical spec ownership from historical entries", () => {
  const current = { ...podManifest("web:v1"), status: { phase: "Pending" } };
  current.metadata.managedFields = [
    { manager: "legacy", operation: "Apply", apiVersion: "v1", fieldsType: "FieldsV1", fieldsV1: {
      "f:spec": { ".": {}, "f:containers": { 'k:{"name":"main"}': { ".": {}, "f:image": {}, unknown: {} } }, unknown: {} },
      "f:status": { "f:phase": {} },
    } },
    { manager: "empty", operation: "Apply", apiVersion: "v1", fieldsType: "FieldsV1",
      fieldsV1: { "f:spec": { unknown: {} } } },
  ];
  const updated = structuredClone(current);
  updated.status.phase = "Running";
  trackUpdateManagedFields(current, updated, podResource, "status-manager", "status");
  assert.deepEqual(updated.metadata.managedFields?.find((entry) => entry.manager === "legacy")?.fieldsV1, {
    "f:spec": { "f:containers": { 'k:{"name":"main"}': { "f:image": {}, ".": {} } }, ".": {} },
  });
  assert.equal(updated.metadata.managedFields?.some((entry) => entry.manager === "empty"), false);
  assert.ok(updated.metadata.managedFields?.some((entry) => entry.manager === "status-manager"));
  assert.ok((current.metadata.managedFields[0]?.fieldsV1?.["f:spec"] as Record<string, unknown> | undefined)?.["unknown"]);
});

test("status tracking removes reset spec ownership from the same manager", () => {
  const current = { ...podManifest("web:v1"), status: { phase: "Pending", message: "ready" } };
  current.metadata.managedFields = [{ manager: "status-manager", operation: "Update", apiVersion: "v1",
    fieldsType: "FieldsV1", subresource: "status",
    fieldsV1: { "f:spec": { "f:containers": {} }, "f:status": { "f:message": {} } } }];
  const updated = structuredClone(current);
  updated.status.phase = "Running";
  trackUpdateManagedFields(current, updated, podResource, "status-manager", "status");
  assert.deepEqual(updated.metadata.managedFields?.[0]?.fieldsV1, {
    "f:status": { "f:message": {}, "f:phase": {} },
  });
});

test("main resource field tracking skips the reset status", () => {
  const current = { ...podManifest("web:v1"), status: { phase: "Pending" } };
  current.metadata.managedFields = [{ manager: "creator", operation: "Update", apiVersion: "v1", fieldsType: "FieldsV1",
    fieldsV1: { "f:spec": { "f:containers": { 'k:{"name":"main"}': { "f:image": {} } } } } }];
  const updated = { ...podManifest("web:v2"), status: { phase: "Running" } };
  for (const pod of [current, updated]) {
    Object.defineProperty(pod.status, "phase", {
      enumerable: true, get() { throw new Error("Main resource tracking read the reset status"); },
    });
  }
  trackUpdateManagedFields(current, updated, podResource, "spec-manager");
  assert.ok(updated.metadata.managedFields?.some((entry) => entry.manager === "spec-manager"));
});

test("update managed fields ignores stale entry data and compares map lists", () => {
  const current = { ...podManifest("web:v1"), metadata: { ...podManifest("web:v1").metadata,
    managedFields: [
      { manager: "stale", operation: "Apply" as const, apiVersion: "v1", fieldsType: "FieldsV1" as const },
      { manager: "malformed", operation: "Apply" as const, apiVersion: "v1", fieldsType: "FieldsV1" as const,
        fieldsV1: { "f:spec": null as never } },
      { manager: "missing-item", operation: "Apply" as const, apiVersion: "v1", fieldsType: "FieldsV1" as const,
        fieldsV1: { "f:spec": { "f:containers": { 'k:{"name":"gone"}': { "f:image": {} } } } },
      },
      { manager: "map-owner", operation: "Apply" as const, apiVersion: patchTestResource.apiVersion,
        fieldsType: "FieldsV1" as const, fieldsV1: { "f:spec": { "f:mapList": { ".": {} } } },
      },
    ] } };
  const updated = { ...podManifest("web:v1"), spec: { ...podManifest("web:v1").spec,
    mapList: [{ id: "one", value: "before" }] } } as unknown as KubernetesObject;
  trackUpdateManagedFields(current, updated, patchTestResource, "manager-update");
  assert.ok(updated.metadata.managedFields?.some((entry) => entry.manager === "manager-update"));
});

test("JSON Patch only traverses own properties and validates array indices", () => {
  const target = { data: { values: ["one"] } };
  assert.throws(() => applyJsonPatch(target, [{ op: "add", path: "/__proto__/polluted", value: true }]));
  assert.throws(() => applyJsonPatch(target, [{ op: "add", path: "/constructor/prototype/polluted", value: true }]));
  assert.throws(() => applyJsonPatch(target, [{ op: "replace", path: "/data/values/01", value: "two" }]));
  assert.throws(() => applyJsonPatch(target, [{ op: "add", path: "/data/values/999999999999999999999999", value: "two" }]));
  assert.throws(() => applyJsonPatch(target, [{ op: "add", path: "/data/values/3", value: "two" }]));
  assert.throws(() => applyJsonPatch(target, [{ op: "replace", path: "/data/values/1", value: "two" }]));
  assert.throws(() => applyJsonPatch(target, [{ op: "test", path: "/data/values/1", value: "two" }]));
  assert.throws(() => applyJsonPatch(target, [{ op: "add", path: "/data/~2", value: "two" }]));
  assert.throws(() => applyJsonPatch(target, [{ op: "remove", path: "/data/missing" }]));
  assert.deepEqual(applyJsonPatch(target, [{ op: "remove", path: "/data/values/0" }]), { data: { values: [] } });
  assert.throws(() => applyJsonPatch(target, [{ op: "remove", path: "/data/values/999" }]));
  assert.deepEqual(applyJsonPatch(target, [{ op: "remove", path: "/data/values" }]), { data: {} });
  assert.throws(() => applyJsonPatch(target, [{ op: "add", path: "data/values", value: "two" }]));
  assert.deepEqual(applyJsonPatch(target, [{ op: "add", path: "/data/values/-", value: "two" }]),
    { data: { values: ["one", "two"] } });
  assert.deepEqual(applyJsonPatch(target, [{ op: "replace", path: "/data/values/0", value: "two" }]),
    { data: { values: ["two"] } });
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

test("list items that share a key are owned and compared as one value", () => {
  const pod = (ports: object[]): KubernetesObject => ({
    apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "default" }, spec: { containers: [{ name: "app", image: "nginx", ports }] },
  });
  const element = 'k:{"containerPort":80,"protocol":"TCP"}';
  const ports = (object: KubernetesObject, manager: string): Record<string, unknown> | undefined => {
    const entry = object.metadata.managedFields?.find((candidate) => candidate.manager === manager);
    const spec = (entry?.fieldsV1 as Record<string, Record<string, Record<string, Record<string, Record<string, unknown>>>>> | undefined)?.["f:spec"];
    return spec?.["f:containers"]?.['k:{"name":"app"}']?.["f:ports"];
  };
  const update = (current: KubernetesObject | undefined, next: KubernetesObject, manager: string): KubernetesObject => {
    const updated = structuredClone(next);
    if (current !== undefined) updated.metadata.managedFields = structuredClone(current.metadata.managedFields);
    trackUpdateManagedFields(current, updated, podResource!, manager);
    return updated;
  };
  const first = { containerPort: 80, protocol: "TCP", name: "a" }, second = { containerPort: 80, protocol: "TCP", name: "b" };
  const created = update(undefined, pod([first, second]), "creator");
  assert.deepEqual(ports(created, "creator"), { ".": {}, [element]: {} });
  const same = update(created, pod([first, second]), "editor");
  assert.equal(ports(same, "editor"), undefined);
  const changed = update(created, pod([first, { ...second, name: "c" }]), "editor");
  assert.deepEqual(ports(changed, "editor"), { [element]: {} });
  assert.equal(ports(changed, "creator")?.[element], undefined);
  const single = update(created, pod([first]), "editor");
  assert.deepEqual(ports(single, "editor"), { [element]: { ".": {}, "f:containerPort": {}, "f:name": {}, "f:protocol": {} } });
});
