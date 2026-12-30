import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { normalizeObject, ResourceRegistry } from "../../../src/api/resources.js";
import { normalizeClaimDataSources, validateClaimDataSources } from "../../../src/api/pvc-data-source.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";

const registry = new ResourceRegistry();
const resource = registry.getByPlural("persistentvolumeclaims", "", "v1")!;
const manifest = (spec: Record<string, unknown>) => ({
  apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: { name: "copy" },
  spec: { accessModes: ["ReadWriteOnce"], resources: { requests: { storage: "1Gi" } }, ...spec },
});

test("PVC data sources normalize local references and validate their identity", () => {
  const local = { kind: "PersistentVolumeClaim", name: "source" };
  const fromLocal = normalizeObject(manifest({ dataSource: local }), resource, "ns");
  assert.deepEqual(fromLocal.spec?.dataSourceRef, local);
  const fromRef = normalizeObject(manifest({ dataSourceRef: { ...local, namespace: "" } }), resource, "ns");
  assert.deepEqual(fromRef.spec?.dataSource, local);
  const remote = normalizeObject(manifest({ dataSourceRef: { ...local, namespace: "other" } }), resource, "ns");
  assert.equal(remote.spec?.dataSource, undefined);
  const legacy = normalizeObject(manifest({ dataSource: { kind: "Custom", name: "ignored", apiGroup: "example.com" } }), resource, "ns");
  assert.equal(legacy.spec?.dataSource, undefined);
  const invalid = (error: unknown) => error instanceof ApiError && error.reason === "Invalid";
  assert.throws(() => normalizeObject(manifest({ dataSourceRef: { kind: "VolumeSnapshot", name: "snap" } }), resource, "ns"), invalid);
  assert.throws(() => normalizeObject(manifest({ dataSource: local, dataSourceRef: { ...local, name: "different" } }), resource, "ns"), invalid);
  assert.throws(() => normalizeObject(manifest({ dataSource: local, dataSourceRef: { ...local, namespace: "other" } }), resource, "ns"), invalid);
  assert.throws(() => normalizeObject(manifest({ dataSourceRef: { ...local, namespace: "Bad" } }), resource, "ns"), invalid);
});

test("PVC data sources accept VolumeSnapshots and report malformed reference fields", () => {
  const snapshot = { kind: "VolumeSnapshot", name: "snap", apiGroup: "snapshot.storage.k8s.io" };
  const normalized = normalizeObject(manifest({ dataSource: snapshot }), resource, "ns");
  assert.deepEqual(normalized.spec?.dataSourceRef, snapshot);

  const invalid = (error: unknown) => error instanceof ApiError && error.reason === "Invalid";
  assert.throws(() => normalizeObject(manifest({ dataSourceRef: {
    kind: "", name: "", apiGroup: 42, namespace: 42,
  } }), resource, "ns"), invalid);
});

test("PVC data source helpers handle absent specs and invalid DNS fields", () => {
  const missingSpec: KubernetesObject = {
    apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: { name: "copy" },
  };
  normalizeClaimDataSources(missingSpec);
  validateClaimDataSources(missingSpec);
  assert.equal(missingSpec.spec, undefined);

  const malformed: KubernetesObject = {
    apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: { name: "copy" },
    spec: { dataSourceRef: { name: 12, kind: "", apiGroup: "invalid group", namespace: [] } },
  };
  assert.throws(() => validateClaimDataSources(malformed), (error: unknown) => error instanceof ApiError);
});

test("PVC data sources remain immutable through API updates", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "test" });
  await server.listen();
  const native = (server as unknown as { server: { address(): { port: number } } }).server;
  const base = "http://127.0.0.1:" + native.address().port;
  const request = (path: string, method: string, body: unknown) => fetch(base + path, {
    method, headers: { authorization: "Bearer test", "content-type": method === "PATCH"
      ? "application/merge-patch+json" : "application/json" }, body: JSON.stringify(body),
  });
  try {
    const path = "/api/v1/namespaces/ns/persistentvolumeclaims";
    assert.equal((await request("/api/v1/namespaces", "POST", { apiVersion: "v1", kind: "Namespace", metadata: { name: "ns" } })).status, 201);
    assert.equal((await request(path, "POST", manifest({ dataSource: { kind: "PersistentVolumeClaim", name: "source" } }))).status, 201);
    assert.equal((await request(path + "/copy", "PATCH", { spec: { dataSource: { name: "other" }, dataSourceRef: { name: "other" } } })).status, 422);
    assert.equal((await request(path + "/copy", "PATCH", { metadata: { labels: { app: "copy" } } })).status, 200);
  } finally {
    await server.close();
  }
});
