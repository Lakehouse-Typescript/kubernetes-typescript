import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject, ObjectMeta } from "../../../src/api/types.js";
import { prepareUpdate } from "../../../src/server/prepare-update.js";
import { parseResourceRoute } from "../../../src/server/request-route.js";

type PrepareOptions = Parameters<typeof prepareUpdate>[0];

function fixture(plural = "configmaps", group = "", name = "sample", subresource?: string) {
  const registry = new ResourceRegistry();
  const resource = registry.getByPlural(plural, group, "v1");
  assert.ok(resource);
  const segments = group === "" ? ["api", "v1"] : ["apis", group, "v1"];
  if (plural === "namespaces") segments.push("namespaces", name);
  else if (resource.namespaced) segments.push("namespaces", "default", plural, name);
  else segments.push(plural, name);
  if (subresource !== undefined) segments.push(subresource);
  const route = parseResourceRoute(segments, registry);
  const metadata: ObjectMeta = {
    name,
    ...(resource.namespaced ? { namespace: "default" } : {}),
    uid: "uid-1",
    resourceVersion: "3",
    creationTimestamp: "2026-01-01T00:00:00Z",
    generation: 1,
    managedFields: [{ manager: "existing", operation: "Update", apiVersion: resource.apiVersion, fieldsType: "FieldsV1", fieldsV1: {} }],
  };
  const current: KubernetesObject = { apiVersion: resource.apiVersion, kind: resource.kind, metadata };
  if (resource.kind === "ConfigMap") current.data = { key: "current" };
  if (resource.kind === "Namespace") current.spec = { finalizers: ["kubernetes"] };
  if (resource.kind === "Pod") {
    current.spec = {
      containers: [{ name: "main", image: "busybox", resources: { requests: { cpu: "100m", memory: "64Mi" } } }],
      ephemeralContainers: [{ name: "debug", image: "busybox" }],
      restartPolicy: "Never",
    };
  }
  current.status = { phase: "Current" };
  const currentForRequest = structuredClone(current);
  const options: PrepareOptions = {
    value: structuredClone(current),
    resource,
    route,
    current,
    currentForRequest,
    name,
    statusOnly: false,
    requireResourceVersion: false,
    fieldValidation: "Ignore",
    warnings: [],
    duplicateFields: [],
    namespaceFinalizeOnly: false,
    resizeOnly: false,
    apply: false,
    patch: false,
  };
  return { options, current, currentForRequest, resource, route };
}

test("prepareUpdate rejects malformed bodies, stale versions, and path-name changes", () => {
  const f = fixture();
  assert.throws(() => prepareUpdate({ ...f.options, value: null }), (error: unknown) => error instanceof ApiError && error.reason === "BadRequest");
  assert.throws(() => prepareUpdate({ ...f.options, value: { metadata: "invalid" } }),
    (error: unknown) => error instanceof ApiError);
  assert.throws(() => prepareUpdate({ ...f.options, requireResourceVersion: true, value: { metadata: { name: "sample" } } }),
    (error: unknown) => error instanceof ApiError && error.reason === "Invalid");
  assert.throws(() => prepareUpdate({ ...f.options, requireResourceVersion: true, value: { metadata: { resourceVersion: "0" } } }),
    (error: unknown) => error instanceof ApiError && error.reason === "Invalid");
  assert.throws(() => prepareUpdate({ ...f.options, value: { metadata: { resourceVersion: "2" } } }),
    (error: unknown) => error instanceof ApiError && error.reason === "Conflict");
  assert.throws(() => prepareUpdate({ ...f.options, value: { apiVersion: "v1", kind: "ConfigMap", metadata: { name: "other" } } }),
    (error: unknown) => error instanceof ApiError && error.reason === "BadRequest");

  const updated = prepareUpdate({ ...f.options, value: { ...structuredClone(f.current), data: { key: "updated" } } });
  assert.equal(updated.prepared.metadata.name, "sample");
  assert.equal(updated.prepared.metadata.uid, "uid-1");
  assert.equal(updated.prepared.metadata.resourceVersion, "3");
  assert.deepEqual(updated.prepared.metadata.managedFields, f.current.metadata.managedFields);

  const terminating = fixture();
  terminating.current.metadata.deletionTimestamp = "2026-01-02T00:00:00Z";
  terminating.current.metadata.deletionGracePeriodSeconds = 20;
  const terminatingUpdate = prepareUpdate({ ...terminating.options, current: terminating.current,
    currentForRequest: structuredClone(terminating.current), value: structuredClone(terminating.current) });
  assert.equal(terminatingUpdate.prepared.metadata.deletionTimestamp, "2026-01-02T00:00:00Z");
  assert.equal(terminatingUpdate.prepared.metadata.deletionGracePeriodSeconds, 20);
});

test("prepareUpdate applies status-only metadata and status while preserving current metadata", () => {
  const f = fixture("pods");
  f.current.metadata.deletionTimestamp = "2026-01-02T00:00:00Z";
  f.current.metadata.deletionGracePeriodSeconds = 30;
  f.current.metadata.generation = 4;
  const updated = prepareUpdate({ ...f.options, currentForRequest: structuredClone(f.current), current: f.current,
    statusOnly: true, value: { metadata: { name: "sample", managedFields: [{ manager: "status" }] }, status: { phase: "Ready" } } });
  assert.equal(updated.prepared.metadata.uid, "uid-1");
  assert.equal(updated.prepared.metadata.generation, 4);
  assert.equal(updated.prepared.metadata.deletionGracePeriodSeconds, 30);
  assert.equal(updated.prepared.metadata.resourceVersion, "3");
  assert.deepEqual(updated.prepared.status, { phase: "Ready" });
  assert.deepEqual(updated.prepared.metadata.managedFields, f.current.metadata.managedFields);

  const emptyStatus = prepareUpdate({ ...f.options, statusOnly: true, value: { metadata: { name: "sample" }, status: "invalid" } });
  assert.deepEqual(emptyStatus.prepared.status, {});
  assert.throws(() => prepareUpdate({ ...f.options, statusOnly: true, value: { metadata: { name: "other" } } }),
    (error: unknown) => error instanceof ApiError && error.reason === "BadRequest");

  const clean = fixture("pods");
  const withoutDeletionFields = prepareUpdate({ ...clean.options, statusOnly: true, value: {
    metadata: { name: "sample" }, status: { phase: "Ready" },
  } });
  assert.equal(Object.hasOwn(withoutDeletionFields.prepared.metadata, "deletionTimestamp"), false);
  assert.equal(Object.hasOwn(withoutDeletionFields.prepared.metadata, "deletionGracePeriodSeconds"), false);
});

test("status normalization leaves the current object and request independent", () => {
  const f = fixture("pods", "", "sample", "status");
  const value = { metadata: { name: "sample" }, status: { phase: "Running", conditions: [{ type: "Ready", status: "True" }] } };
  const current = structuredClone(f.currentForRequest), request = structuredClone(value);
  const { prepared } = prepareUpdate({ ...f.options, statusOnly: true, value });
  (prepared.spec!.containers as Array<{ image: string }>)[0]!.image = "changed";
  (prepared.status!.conditions as Array<{ type: string }>)[0]!.type = "Changed";
  assert.deepEqual(f.currentForRequest, current);
  assert.deepEqual(value, request);
});

test("status ownership follows the update mode", () => {
  const f = fixture("pods", "", "sample", "status");
  const managedFields = structuredClone(f.current.metadata.managedFields!);
  managedFields[0]!.manager = "requested";
  const value = { metadata: { name: "sample", managedFields }, status: { phase: "Running" } };
  const updated = prepareUpdate({ ...f.options, statusOnly: true, value });
  const applied = prepareUpdate({ ...f.options, statusOnly: true, apply: true, value });
  assert.deepEqual(updated.prepared.metadata.managedFields, f.current.metadata.managedFields);
  assert.deepEqual(applied.prepared.metadata.managedFields, managedFields);
  managedFields[0]!.manager = "changed";
  assert.equal(applied.prepared.metadata.managedFields?.[0]?.manager, "requested");
});

test("Namespace finalize updates deduplicate finalizers and preserve unrelated status", () => {
  const f = fixture("namespaces");
  const result = prepareUpdate({ ...f.options, namespaceFinalizeOnly: true, value: {
    apiVersion: "v1", kind: "Namespace", metadata: { name: "sample" }, spec: { finalizers: ["example", "example", "other"] },
  } });
  assert.deepEqual(result.namespaceFinalizersToStore, ["example", "other"]);
  assert.deepEqual(result.prepared.spec?.finalizers, ["example", "other"]);
  assert.deepEqual(result.prepared.status, { phase: "Current" });

  const cleared = prepareUpdate({ ...f.options, namespaceFinalizeOnly: true, value: {
    apiVersion: "v1", kind: "Namespace", metadata: { name: "sample" },
  } });
  assert.deepEqual(cleared.namespaceFinalizersToStore, []);
  assert.deepEqual(cleared.prepared.spec?.finalizers, []);

  assert.throws(() => prepareUpdate({ ...f.options, namespaceFinalizeOnly: true, value: {
    apiVersion: "v1", kind: "Namespace", metadata: { name: "sample" }, spec: { finalizers: ["", "valid"] },
  } }), (error: unknown) => error instanceof ApiError && error.reason === "Invalid");

  const configMap = fixture();
  assert.throws(() => prepareUpdate({ ...configMap.options, namespaceFinalizeOnly: true }),
    (error: unknown) => error instanceof ApiError && error.reason === "NotFound");

  const noFinalizers = fixture("namespaces");
  delete noFinalizers.currentForRequest.spec?.finalizers;
  delete noFinalizers.currentForRequest.status;
  const noFinalizersUpdate = prepareUpdate({ ...noFinalizers.options, currentForRequest: noFinalizers.currentForRequest,
    value: { apiVersion: "v1", kind: "Namespace", metadata: { name: "sample" }, spec: {} } });
  assert.equal(Object.hasOwn(noFinalizersUpdate.prepared.spec ?? {}, "finalizers"), false);
  assert.equal(Object.hasOwn(noFinalizersUpdate.prepared, "status"), false);
});

test("Pod updates preserve ephemeral containers and resize fields", () => {
  const f = fixture("pods");
  const normal = prepareUpdate({ ...f.options, value: {
    apiVersion: "v1", kind: "Pod", metadata: { name: "sample", namespace: "default" },
    spec: { containers: [{ name: "main", image: "busybox:latest" }], restartPolicy: "Never" },
  } });
  assert.equal(normal.ephemeralContainersOnly, false);
  assert.equal((normal.prepared.spec?.ephemeralContainers as Array<{ name: string; image: string }>)[0]?.name, "debug");
  assert.equal((normal.prepared.spec?.ephemeralContainers as Array<{ name: string; image: string }>)[0]?.image, "busybox");

  const ephemeralRoute = fixture("pods", "", "sample", "ephemeralcontainers");
  const ephemeralPod = structuredClone(ephemeralRoute.current);
  ephemeralPod.spec = { ...ephemeralPod.spec, ephemeralContainers: [{ name: "debug-next", image: "busybox" }] };
  const ephemeral = prepareUpdate({ ...ephemeralRoute.options, value: {
    ...ephemeralPod,
  } });
  assert.equal(ephemeral.ephemeralContainersOnly, true);
  assert.equal((ephemeral.prepared.spec?.ephemeralContainers as Array<{ name: string }>)[0]?.name, "debug-next");

  const resize = prepareUpdate({ ...f.options, resizeOnly: true, route: { ...f.route, subresource: "resize" }, value: {
    apiVersion: "v1", kind: "Pod", metadata: { name: "sample", namespace: "default" },
    spec: { containers: [{ name: "main", image: "busybox", resources: { requests: { cpu: "200m", memory: "128Mi" } } }] },
  } });
  assert.equal((resize.prepared.spec?.containers as Array<{ resources: { requests: Record<string, string> } }>)[0]?.resources.requests.cpu, "200m");

  const noEphemeral = fixture("pods");
  delete noEphemeral.currentForRequest.spec?.ephemeralContainers;
  const noEphemeralResult = prepareUpdate({ ...noEphemeral.options, currentForRequest: noEphemeral.currentForRequest, value: {
    apiVersion: "v1", kind: "Pod", metadata: { name: "sample", namespace: "default" },
    spec: { containers: [{ name: "main", image: "busybox" }], restartPolicy: "Never" },
  } });
  assert.equal(Object.hasOwn(noEphemeralResult.prepared.spec ?? {}, "ephemeralContainers"), false);

  const malformedSpec = fixture("pods");
  assert.throws(() => prepareUpdate({ ...malformedSpec.options, value: {
    apiVersion: "v1", kind: "Pod", metadata: { name: "sample", namespace: "default" }, spec: "invalid",
  } }), (error: unknown) => error instanceof ApiError);

  const noCurrentSpec = fixture("pods");
  delete noCurrentSpec.currentForRequest.spec;
  const noCurrentSpecUpdate = prepareUpdate({ ...noCurrentSpec.options, currentForRequest: noCurrentSpec.currentForRequest,
    value: { apiVersion: "v1", kind: "Pod", metadata: { name: "sample", namespace: "default" },
      spec: { containers: [{ name: "main", image: "busybox" }], restartPolicy: "Never" } } });
  assert.equal(noCurrentSpecUpdate.prepared.kind, "Pod");
});

test("prepareUpdate retains namespace policy and uses the current CSR specification", () => {
  const namespace = fixture("namespaces");
  delete namespace.current.status;
  const namespaceUpdate = prepareUpdate({ ...namespace.options, currentForRequest: namespace.current, current: namespace.current,
    value: { apiVersion: "v1", kind: "Namespace", metadata: { name: "sample" }, spec: {} } });
  assert.deepEqual(namespaceUpdate.prepared.spec?.finalizers, ["kubernetes"]);
  assert.equal(Object.hasOwn(namespaceUpdate.prepared, "status"), false);

  const csr = fixture("certificatesigningrequests", "certificates.k8s.io");
  const csrSpec = { request: "YQ==", signerName: "example.com/client", usages: ["digital signature", "client auth"] };
  csr.current.spec = csrSpec;
  csr.currentForRequest.spec = structuredClone(csrSpec);
  const csrUpdate = prepareUpdate({ ...csr.options, current: csr.current, currentForRequest: csr.currentForRequest,
    value: { apiVersion: "certificates.k8s.io/v1", kind: "CertificateSigningRequest", metadata: { name: "sample" },
      spec: { request: "invalid", signerName: "invalid", usages: [] } } });
  assert.deepEqual(csrUpdate.prepared.spec, csrSpec);

  const missingCsrSpec = fixture("certificatesigningrequests", "certificates.k8s.io");
  assert.throws(() => prepareUpdate({ ...missingCsrSpec.options, value: {
    apiVersion: "certificates.k8s.io/v1", kind: "CertificateSigningRequest", metadata: { name: "sample" }, spec: csrSpec,
  } }), (error: unknown) => error instanceof ApiError);

  const missingNamespaceSpec = fixture("namespaces");
  delete missingNamespaceSpec.currentForRequest.spec;
  const namespaceWithMissingCurrentSpec = prepareUpdate({ ...missingNamespaceSpec.options,
    currentForRequest: missingNamespaceSpec.currentForRequest,
    value: { apiVersion: "v1", kind: "Namespace", metadata: { name: "sample" }, spec: {} },
  });
  assert.equal(namespaceWithMissingCurrentSpec.prepared.kind, "Namespace");
});

test("prepareUpdate adds a newly selected CRD storage version and updates volume status time", () => {
  const crd = fixture("customresourcedefinitions", "apiextensions.k8s.io", "widgets.example.com");
  const schema = { openAPIV3Schema: { type: "object", properties: { spec: { type: "object" } } } };
  crd.current.spec = { group: "example.com", scope: "Namespaced", names: {
    plural: "widgets", singular: "widget", kind: "Widget",
  }, versions: [{ name: "v1", served: true, storage: true, schema }] };
  crd.currentForRequest.spec = structuredClone(crd.current.spec);
  crd.currentForRequest.status = { storedVersions: ["v1"] };
  const crdUpdate = prepareUpdate({ ...crd.options, current: crd.current, currentForRequest: crd.currentForRequest, value: {
    apiVersion: "apiextensions.k8s.io/v1", kind: "CustomResourceDefinition", metadata: { name: "widgets.example.com" },
    spec: { group: "example.com", scope: "Namespaced", names: { plural: "widgets", singular: "widget", kind: "Widget" },
      versions: [{ name: "v2", served: true, storage: true, schema }] },
  } });
  assert.deepEqual(crdUpdate.prepared.status?.storedVersions, ["v1", "v2"]);

  const volume = fixture("persistentvolumes");
  volume.current.spec = { capacity: { storage: "1Gi" }, accessModes: ["ReadWriteOnce"], hostPath: { path: "/tmp/disk" } };
  volume.currentForRequest.spec = structuredClone(volume.current.spec);
  volume.current.status = { phase: "Pending", lastPhaseTransitionTime: "2020-01-01T00:00:00Z" };
  volume.currentForRequest.status = structuredClone(volume.current.status);
  const volumeUpdate = prepareUpdate({ ...volume.options, current: volume.current, currentForRequest: volume.currentForRequest,
    statusOnly: true, value: { metadata: { name: "sample" }, status: { phase: "Bound" } } });
  assert.equal(volumeUpdate.prepared.status?.phase, "Bound");
  assert.notEqual(volumeUpdate.prepared.status?.lastPhaseTransitionTime, "2020-01-01T00:00:00Z");

  const noStoredVersions = fixture("customresourcedefinitions", "apiextensions.k8s.io", "widgets.example.com");
  noStoredVersions.current.spec = { group: "example.com", scope: "Namespaced", names: {
    plural: "widgets", singular: "widget", kind: "Widget",
  }, versions: [{ name: "v2", served: true, storage: true, schema }] };
  noStoredVersions.currentForRequest.spec = structuredClone(noStoredVersions.current.spec);
  delete noStoredVersions.currentForRequest.status;
  const noStoredVersionsUpdate = prepareUpdate({ ...noStoredVersions.options, current: noStoredVersions.current,
    currentForRequest: noStoredVersions.currentForRequest, value: {
      apiVersion: "apiextensions.k8s.io/v1", kind: "CustomResourceDefinition", metadata: { name: "widgets.example.com" },
      spec: structuredClone(noStoredVersions.current.spec),
    } });
  assert.deepEqual(noStoredVersionsUpdate.prepared.status?.storedVersions, ["v2"]);

  const noManagedFields = fixture("pods", "", "sample", "status");
  delete noManagedFields.currentForRequest.metadata.managedFields;
  const noManagedFieldsUpdate = prepareUpdate({ ...noManagedFields.options, currentForRequest: noManagedFields.currentForRequest,
    statusOnly: true, value: { metadata: { name: "sample" }, status: { phase: "Ready" } } });
  assert.equal(Object.hasOwn(noManagedFieldsUpdate.prepared.metadata, "managedFields"), false);
});
