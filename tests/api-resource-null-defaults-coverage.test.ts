import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../src/api/errors.js";
import { normalizeObject, ResourceRegistry } from "../src/api/resources.js";

const registry = new ResourceRegistry();

test("workload defaults normalize explicit null strategies and restart policies", () => {
  const template = () => ({ metadata: { labels: { app: "worker" } }, spec: {
    containers: [{ name: "worker", image: "example/worker" }],
    restartPolicy: null,
  } });
  const deployment = registry.getByPlural("deployments", "apps")!;
  const normalizedDeployment = normalizeObject({ apiVersion: "apps/v1", kind: "Deployment", metadata: { name: "deployment" }, spec: {
    selector: { matchLabels: { app: "worker" } },
    template: template(),
    strategy: { type: "RollingUpdate", rollingUpdate: { maxSurge: null, maxUnavailable: null } },
  } }, deployment, "ns", { validateSchema: false });
  assert.equal((normalizedDeployment.spec?.strategy as { rollingUpdate: { maxSurge: string; maxUnavailable: string } }).rollingUpdate.maxSurge, "25%");
  assert.equal(((normalizedDeployment.spec?.template as { spec: { restartPolicy: string } }).spec).restartPolicy, "Always");

  const daemonSet = registry.getByPlural("daemonsets", "apps")!;
  const normalizedDaemonSet = normalizeObject({ apiVersion: "apps/v1", kind: "DaemonSet", metadata: { name: "daemon" }, spec: {
    selector: { matchLabels: { app: "worker" } },
    template: template(),
    updateStrategy: { type: "RollingUpdate", rollingUpdate: { maxSurge: null, maxUnavailable: null } },
  } }, daemonSet, "ns", { validateSchema: false });
  assert.equal((normalizedDaemonSet.spec?.updateStrategy as { rollingUpdate: { maxUnavailable: number; maxSurge: number } }).rollingUpdate.maxUnavailable, 1);
  assert.equal(((normalizedDaemonSet.spec?.template as { spec: { restartPolicy: string } }).spec).restartPolicy, "Always");

  const statefulSet = registry.getByPlural("statefulsets", "apps")!;
  const normalizedStatefulSet = normalizeObject({ apiVersion: "apps/v1", kind: "StatefulSet", metadata: { name: "stateful" }, spec: {
    serviceName: "worker",
    selector: { matchLabels: { app: "worker" } },
    template: template(),
    ordinals: null,
    persistentVolumeClaimRetentionPolicy: null,
    updateStrategy: { type: "RollingUpdate", rollingUpdate: { partition: null, maxUnavailable: null } },
  } }, statefulSet, "ns", { validateSchema: false });
  assert.equal((normalizedStatefulSet.spec?.ordinals as { start: number }).start, 0);
  assert.deepEqual(normalizedStatefulSet.spec?.persistentVolumeClaimRetentionPolicy, { whenDeleted: "Retain", whenScaled: "Retain" });
  assert.equal(((normalizedStatefulSet.spec?.template as { spec: { restartPolicy: string } }).spec).restartPolicy, "Always");
});

test("generic custom resource validation reports missing and malformed names", () => {
  const customRegistry = new ResourceRegistry([]);
  const [resource] = customRegistry.registerCustomResourceDefinition({
    apiVersion: "apiextensions.k8s.io/v1",
    kind: "CustomResourceDefinition",
    metadata: { name: "widgets.example.test" },
    spec: {
      group: "example.test",
      scope: "Namespaced",
      names: { plural: "widgets", singular: "widget", kind: "Widget" },
      versions: [{ name: "v1", served: true, storage: true, schema: { openAPIV3Schema: { type: "object" } } }],
    },
  });
  assert.ok(resource?.validate);
  assert.doesNotThrow(() => resource.validate!({ apiVersion: "example.test/v1", kind: "Widget", metadata: { name: "valid" } }));
  assert.throws(() => resource.validate!({ apiVersion: "example.test/v1", kind: "Widget", metadata: { name: "bad name" } }),
    (error: unknown) => error instanceof ApiError && error.details.causes?.some((cause) => cause.field === "metadata.name") === true);
});
