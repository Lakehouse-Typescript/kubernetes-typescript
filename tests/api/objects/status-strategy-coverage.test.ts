import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { ObjectMeta } from "../../../src/api/types.js";
import { filterStatusApplyMetadata, isResetField, statusUpdateMetadata } from "../../../src/api/status-strategy.js";

const registry = new ResourceRegistry();
const pod = registry.getByPlural("pods")!;
const configMap = registry.getByPlural("configmaps")!;
const deployment = registry.getByPlural("deployments", "apps")!;
const csr = registry.getByPlural("certificatesigningrequests", "certificates.k8s.io")!;
const job = registry.getByPlural("jobs", "batch")!;
const hpa = registry.getByPlural("horizontalpodautoscalers", "autoscaling")!;
const pdb = registry.getByPlural("poddisruptionbudgets", "policy")!;
const ingress = registry.getByPlural("ingresses", "networking.k8s.io")!;

const metadata = (value: Record<string, unknown>): ObjectMeta => value as ObjectMeta;

test("status metadata keeps requested and restored fields independent", () => {
  const requested = metadata({ name: "worker", labels: { app: "requested" },
    managedFields: [{ manager: "writer", fieldsV1: { "f:status": {} } }] });
  const current = metadata({ name: "worker", ownerReferences: [{ name: "owner", uid: "one" }] });
  const result = statusUpdateMetadata(pod, requested, current);
  result.labels!.app = "changed";
  result.managedFields![0]!.fieldsV1!["f:status"] = { changed: {} };
  result.ownerReferences![0]!.name = "changed";
  assert.equal(requested.labels?.app, "requested");
  assert.deepEqual(requested.managedFields?.[0]?.fieldsV1, { "f:status": {} });
  assert.equal(current.ownerReferences?.[0]?.name, "owner");
});

test("status metadata preserves resource-specific fields and clones current values", () => {
  const currentConfigMap = metadata({ name: "settings", labels: { side: "current" } });
  const configMapResult = statusUpdateMetadata(configMap, metadata({ name: "settings", labels: { side: "requested" } }), currentConfigMap);
  assert.deepEqual(configMapResult, currentConfigMap);
  assert.notEqual(configMapResult, currentConfigMap);

  const podResult = statusUpdateMetadata(pod, metadata({ name: "worker", labels: { side: "requested" },
    ownerReferences: [{ name: "new-owner" }] }), metadata({ name: "worker", labels: { side: "current" },
    ownerReferences: [{ name: "current-owner" }] }));
  assert.deepEqual(podResult.labels, { side: "requested" });
  assert.deepEqual(podResult.ownerReferences, [{ name: "current-owner" }]);

  const podWithoutCurrentOwner = statusUpdateMetadata(pod, metadata({ name: "worker", ownerReferences: [{ name: "new" }] }),
    metadata({ name: "worker" }));
  assert.equal(Object.hasOwn(podWithoutCurrentOwner, "ownerReferences"), false);

  const deploymentResult = statusUpdateMetadata(deployment, metadata({ name: "web", labels: { side: "requested" },
    ownerReferences: [{ name: "new-owner" }] }), metadata({ name: "web", labels: { side: "current" } }));
  assert.deepEqual(deploymentResult.labels, { side: "current" });
  assert.deepEqual(deploymentResult.ownerReferences, [{ name: "new-owner" }]);

  const csrResult = statusUpdateMetadata(csr, metadata({ name: "request", labels: { side: "requested" } }),
    metadata({ name: "request", annotations: { kept: "yes" }, labels: { side: "current" } }));
  assert.deepEqual(csrResult, { name: "request", annotations: { kept: "yes" }, labels: { side: "requested" } });

  for (const resource of [job, hpa, pdb, ingress]) {
    const result = statusUpdateMetadata(resource, metadata({ name: "resource", labels: { side: "requested" } }),
      metadata({ name: "resource", labels: { side: "current" } }));
    assert.deepEqual(result.labels, { side: "requested" }, resource.kind);
  }
});

test("status apply filtering and reset-field checks follow subresource rules", () => {
  const podMetadata: Record<string, unknown> = { name: "worker", namespace: "default", labels: { app: "worker" },
    ownerReferences: [{ name: "owner" }], annotations: { note: "keep" } };
  filterStatusApplyMetadata(pod, podMetadata);
  assert.deepEqual(Object.keys(podMetadata).sort(), ["annotations", "labels", "name", "namespace"]);

  const unknownMetadata: Record<string, unknown> = { name: "settings", namespace: "default", labels: { app: "settings" } };
  filterStatusApplyMetadata(configMap, unknownMetadata);
  assert.deepEqual(unknownMetadata, { name: "settings", namespace: "default" });

  assert.equal(isResetField(pod, undefined, ["status"]), true);
  assert.equal(isResetField(configMap, undefined, ["status"]), false);
  assert.equal(isResetField(pod, "status", ["spec"]), true);
  assert.equal(isResetField(pod, "status", ["metadata", "ownerReferences"]), true);
  assert.equal(isResetField(pod, "status", ["metadata", "annotations"]), false);
  assert.equal(isResetField(csr, "status", ["status", "conditions"]), true);
  assert.equal(isResetField(csr, "status", ["status", "certificate"]), false);
  assert.equal(isResetField(csr, "approval", ["spec"]), true);
  assert.equal(isResetField(csr, "approval", ["status", "certificate"]), true);
  assert.equal(isResetField(csr, "approval", ["status", "conditions"]), false);
  assert.equal(isResetField(pod, "scale", ["spec", "replicas"]), false);
});
