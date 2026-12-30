import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { normalizeObject, ResourceRegistry } from "../../../src/api/resources.js";

const registry = new ResourceRegistry();

function expectField(action: () => unknown, field: string) {
  assert.throws(action, (error: unknown) => error instanceof ApiError &&
    error.details.causes?.some((cause) => cause.field === field) === true);
}

test("object normalization validates metadata maps and request scope", () => {
  const configMaps = registry.getByPlural("configmaps")!;
  const namespaces = registry.getByPlural("namespaces")!;
  const normalize = (metadata: unknown) => normalizeObject({ metadata, data: { key: "value" } }, configMaps, "team");
  const result = normalize({ name: "config", labels: { app: "web" }, annotations: { note: "ready" } });
  assert.equal(result.metadata.namespace, "team");
  for (const [metadata, field] of [
    [{ name: "" }, "metadata.name"], [{ name: 42 }, "metadata.name"],
    [{ name: "config", generateName: 42 }, "metadata.generateName"],
    [{ name: "config", labels: [] }, "metadata.labels"], [{ name: "config", labels: { app: 2 } }, "metadata.labels"],
    [{ name: "config", annotations: "note" }, "metadata.annotations"],
    [{ name: "config", annotations: { note: false } }, "metadata.annotations"],
  ] as const) expectField(() => normalize(metadata), field);
  assert.throws(() => normalize([]), /metadata must be an object/);
  assert.throws(() => normalize({ name: "config", namespace: "other" }), /must match the request namespace/);
  assert.throws(() => normalizeObject([], configMaps, "team"), /request body must be a JSON object/);
  assert.throws(() => normalizeObject({ apiVersion: "v2", metadata: { name: "config" } }, configMaps, "team"), /apiVersion must/);
  assert.throws(() => normalizeObject({ kind: "Secret", metadata: { name: "config" } }, configMaps, "team"), /kind must/);
  assert.throws(() => normalizeObject({ metadata: { name: "team" } }, namespaces, "team"), /cluster-scoped/);
  assert.throws(() => normalizeObject({ metadata: { name: "team", namespace: "other" } }, namespaces, undefined), /cluster-scoped/);
});

test("normalization applies defaults to networking and RBAC resources", () => {
  const policy = registry.getByPlural("networkpolicies", "networking.k8s.io", "v1")!;
  const normalized = normalizeObject({ metadata: { name: "policy" }, spec: {
    egress: [{ ports: [{ port: 443 }] }],
  } }, policy, "team");
  assert.deepEqual(normalized.spec?.podSelector, {});
  assert.deepEqual(normalized.spec?.policyTypes, ["Ingress", "Egress"]);
  assert.deepEqual(normalized.spec?.egress, [{ ports: [{ port: 443, protocol: "TCP" }] }]);

  const classes = registry.getByPlural("ingressclasses", "networking.k8s.io", "v1")!;
  const ingressClass = normalizeObject({ metadata: { name: "public" }, spec: {
    controller: "example.com/ingress", parameters: { apiGroup: "example.com", kind: "Config", name: "public" },
  } }, classes, undefined);
  assert.deepEqual(ingressClass.spec?.parameters, { apiGroup: "example.com", kind: "Config", name: "public", scope: "Cluster" });

  const bindings = registry.getByPlural("rolebindings", "rbac.authorization.k8s.io", "v1")!;
  const binding = normalizeObject({ metadata: { name: "reader" }, roleRef: { kind: "Role", name: "reader" },
    subjects: [{ kind: "User", name: "alex" }, { kind: "Group", name: "team" },
      { kind: "ServiceAccount", name: "app", namespace: "team" }] }, bindings, "team");
  const group = "rbac.authorization.k8s.io";
  assert.deepEqual(binding.roleRef, { kind: "Role", name: "reader", apiGroup: group });
  assert.deepEqual(binding.subjects, [{ kind: "User", name: "alex", apiGroup: group },
    { kind: "Group", name: "team", apiGroup: group }, { kind: "ServiceAccount", name: "app", namespace: "team" }]);
});

test("normalization covers optional metadata, binary data, and cluster-scoped defaults", () => {
  const registry = new ResourceRegistry();
  const configMaps = registry.getByPlural("configmaps", "", "v1")!;
  assert.throws(() => normalizeObject({ data: { key: "value" } }, configMaps, undefined, {
    validateSchema: false,
    deferMetadataValidation: true,
  }), /name or generateName is required/);
  const binary = normalizeObject({ metadata: { name: "binary" }, binaryData: { canonical: "Zm8=" } }, configMaps, undefined, {
    validateSchema: false,
  });
  assert.deepEqual(binary.binaryData, { canonical: "Zm8=" });

  const clusterRoleBindings = registry.getByPlural("clusterrolebindings", "rbac.authorization.k8s.io", "v1")!;
  const clusterBinding = normalizeObject({ metadata: { name: "readers" }, roleRef: { kind: "ClusterRole", name: "view" },
    subjects: [{ kind: "User", name: "alex" }] }, clusterRoleBindings, undefined, {
    validateSchema: false,
    deferRbacValidation: true,
  });
  assert.equal((clusterBinding.roleRef as Record<string, unknown>).apiGroup, "rbac.authorization.k8s.io");
});

test("normalization defaults HPA replicas and validates Pod deadlines", () => {
  const registry = new ResourceRegistry();
  const hpas = registry.getByPlural("horizontalpodautoscalers", "autoscaling", "v2")!;
  const hpa = normalizeObject({ metadata: { name: "web" }, spec: {
    maxReplicas: 10,
    scaleTargetRef: { apiVersion: "apps/v1", kind: "Deployment", name: "web" },
  } }, hpas, "default", { validateSchema: false });
  assert.equal(hpa.spec?.minReplicas, 1);

  const pods = registry.getByPlural("pods", "", "v1")!;
  expectField(() => normalizeObject({ metadata: { name: "web" }, spec: {
    activeDeadlineSeconds: 0,
    containers: [{ name: "web", image: "example/web" }],
  } }, pods, "default", { validateSchema: false }), "spec.activeDeadlineSeconds");
});
