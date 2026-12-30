import assert from "node:assert/strict";
import test from "node:test";
import type { KubernetesObject } from "../../src/api/types.js";
import { objectIdentityProjection, projectStoreObject } from "../../src/storage/object-store.js";

test("scalar projections preserve own fields and return independent records", () => {
  const metadata = JSON.parse('{"name":"pod","__proto__":"value","generation":0}') as KubernetesObject["metadata"];
  const source: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata,
    spec: { nodeName: "node", count: 42n, offset: -0, unset: undefined }, status: { phase: "Running" } };
  const projected = projectStoreObject(source, { metadataFields: ["name", "__proto__", "generation", "name", "missing"],
    specFields: ["nodeName", "count", "offset", "unset"], statusFields: ["phase"] });
  assert.equal(Object.getPrototypeOf(projected.metadata), Object.prototype);
  assert.equal(Object.hasOwn(projected.metadata, "__proto__"), true);
  assert.equal(projected.metadata["__proto__"], "value");
  assert.equal(Object.hasOwn(projected.metadata, "missing"), false);
  assert.deepEqual(projected.spec, { nodeName: "node", count: 42n, offset: -0, unset: undefined });
  projected.metadata.name = "changed";
  projected.spec!.nodeName = "other";
  projected.status!.phase = "Pending";
  assert.equal(source.metadata.name, "pod");
  assert.equal(source.spec?.nodeName, "node");
  assert.equal(source.status?.phase, "Running");
});

test("identity projections preserve missing and nested metadata fields", () => {
  const source: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: {
    name: "pod", namespace: "default", uid: "uid", resourceVersion: "12", labels: { app: "web" },
  } };
  const general = { metadataFields: ["name", "namespace", "uid", "resourceVersion"] };
  const projected = projectStoreObject(source, objectIdentityProjection);
  assert.deepEqual(projected, projectStoreObject(source, general));
  projected.metadata.name = "changed";
  assert.equal(source.metadata.name, "pod");
  delete source.metadata.uid;
  assert.deepEqual(projectStoreObject(source, objectIdentityProjection), projectStoreObject(source, general));
  const nested = { ...source, metadata: { ...source.metadata, uid: { value: "uid" } } } as unknown as KubernetesObject;
  const copy = projectStoreObject(nested, objectIdentityProjection);
  assert.deepEqual(copy, projectStoreObject(nested, general));
  assert.notEqual(copy.metadata.uid, nested.metadata.uid);
});
