import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { normalizeObject, ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";

const registry = new ResourceRegistry();

function normalize(plural: string, value: Record<string, unknown>, group = "", namespace = "ns"): KubernetesObject {
  const resource = registry.getByPlural(plural, group, "v1");
  assert.ok(resource, `${group}/${plural} is registered`);
  return normalizeObject(value as KubernetesObject, resource, resource.namespaced ? namespace : undefined, { validateSchema: false });
}

function causes(plural: string, value: Record<string, unknown>, group = ""): string[] {
  try {
    normalize(plural, value, group);
  } catch (error) {
    assert.ok(error instanceof ApiError);
    return (error.details.causes ?? []).map((cause) => cause.field ?? "");
  }
  assert.fail(`${group}/${plural} should reject the object`);
}

const podTemplate = {
  metadata: { labels: { app: "worker" } },
  spec: { containers: [{ name: "worker", image: "example/worker" }] },
};

test("volume validators handle missing names, claim specs, and direct PersistentVolume validation", () => {
  const fields = causes("pods", {
    metadata: { name: "volume-boundaries" },
    spec: {
      containers: [{ name: "worker", image: "example/worker" }],
      volumes: [
        { nfs: { server: "storage.example", path: "/data" } },
        { name: "claim", ephemeral: { volumeClaimTemplate: { metadata: { labels: { app: "worker" } } } } },
      ],
    },
  });
  assert.ok(fields.includes("spec.volumes[0].name"));
  assert.ok(fields.includes("spec.volumes[1].ephemeral.volumeClaimTemplate.spec.accessModes"));
  assert.ok(fields.includes("spec.volumes[1].ephemeral.volumeClaimTemplate.spec.resources[storage]"));

  const persistentVolume = registry.getByPlural("persistentvolumes");
  assert.ok(persistentVolume?.validate);
  assert.throws(() => persistentVolume.validate?.({ apiVersion: "v1", kind: "PersistentVolume", metadata: {} }), ApiError);
});

test("DRA validation handles missing maps, malformed specs, one-part names, and zero steps", () => {
  const resourceClaim = registry.getByPlural("resourceclaims", "resource.k8s.io");
  const claimTemplate = registry.getByPlural("resourceclaimtemplates", "resource.k8s.io");
  const resourceSlice = registry.getByPlural("resourceslices", "resource.k8s.io");
  assert.ok(resourceClaim);
  assert.ok(claimTemplate);
  assert.ok(resourceSlice);

  assert.doesNotThrow(() => normalizeObject({
    metadata: { name: "empty-capacity" },
    spec: { devices: { requests: [null, { capacity: {} }, { exactly: { capacity: { requests: { count: "1" } } } }] } },
  }, resourceClaim, "ns", { validateSchema: false }));
  assert.doesNotThrow(() => normalizeObject({ metadata: { name: "malformed-spec" }, spec: "invalid" },
    resourceClaim, "ns", { validateSchema: false }));
  assert.doesNotThrow(() => normalizeObject({ metadata: { name: "template-without-spec" }, spec: {} },
    claimTemplate, "ns", { validateSchema: false }));
  assert.doesNotThrow(() => normalizeObject({ metadata: { name: "template-with-scalar-spec" }, spec: "invalid" },
    claimTemplate, "ns", { validateSchema: false }));
  assert.doesNotThrow(() => normalizeObject({ metadata: { name: "slice-without-object-spec" }, spec: "invalid" },
    resourceSlice, undefined, { validateSchema: false }));
  assert.doesNotThrow(() => normalizeObject({
    metadata: { name: "valid-slice" },
    spec: { devices: [{ capacity: { "vendor.example/units": { value: "5" } } }] },
  }, resourceSlice, undefined, { validateSchema: false }));

  assert.throws(() => normalizeObject({
    metadata: { name: "invalid-qualified-name" },
    spec: { devices: { requests: [{ exactly: { capacity: { requests: { "bad prefix/count": "1" } } } }] } },
  }, resourceClaim, "ns", { validateSchema: false }), (error: unknown) => error instanceof ApiError &&
    error.details.causes?.some((cause) => cause.field?.includes("bad prefix/count")) === true);

  assert.throws(() => normalizeObject({
    metadata: { name: "zero-step" },
    spec: { devices: [{ allowMultipleAllocations: true, capacity: {
      "vendor.example/units": { value: "5", requestPolicy: {
        default: "1", validRange: { min: "1", step: 0 },
      } },
    } }] },
  }, resourceSlice, undefined, { validateSchema: false }), (error: unknown) => error instanceof ApiError &&
    error.details.causes?.some((cause) => cause.field?.endsWith("validRange.step")) === true);
});

test("ResourceQuota integer resources reject malformed quantities", () => {
  const fields = causes("resourcequotas", {
    metadata: { name: "invalid-integer-quantity" },
    spec: { hard: { pods: "not-a-quantity" } },
  });
  assert.ok(fields.includes("spec.hard[pods]"));
});

test("workload defaulting handles missing pod policies and malformed strategy records", () => {
  const deployments = registry.getByPlural("deployments", "apps");
  const daemonSets = registry.getByPlural("daemonsets", "apps");
  const statefulSets = registry.getByPlural("statefulsets", "apps");
  const jobs = registry.getByPlural("jobs", "batch");
  assert.ok(deployments);
  assert.ok(daemonSets);
  assert.ok(statefulSets);
  assert.ok(jobs);

  const deployment = normalizeObject({ metadata: { name: "web" }, spec: {
    selector: { matchLabels: { app: "worker" } }, template: structuredClone(podTemplate),
  } }, deployments, "ns");
  assert.equal((deployment.spec?.template as { spec: { restartPolicy: string } }).spec.restartPolicy, "Always");

  const daemonSet = normalizeObject({ metadata: { name: "worker" }, spec: {
    selector: { matchLabels: { app: "worker" } }, template: structuredClone(podTemplate), updateStrategy: "invalid",
  } }, daemonSets, "ns", { validateSchema: false });
  assert.equal((daemonSet.spec?.template as { spec: { restartPolicy: string } }).spec.restartPolicy, "Always");
  assert.equal((daemonSet.spec?.updateStrategy as { type: string }).type, "RollingUpdate");

  const stateful = normalizeObject({ metadata: { name: "db" }, spec: {
    selector: { matchLabels: { app: "worker" } }, template: structuredClone(podTemplate),
    ordinals: "invalid", persistentVolumeClaimRetentionPolicy: "invalid", updateStrategy: "invalid",
  } }, statefulSets, "ns", { validateSchema: false });
  assert.equal(stateful.spec?.ordinals, "invalid");
  assert.equal((stateful.spec?.persistentVolumeClaimRetentionPolicy as { whenDeleted: string }).whenDeleted, "Retain");
  assert.equal((stateful.spec?.updateStrategy as { type: string }).type, "RollingUpdate");

  const job = normalizeObject({ metadata: { name: "batch" }, spec: {
    managedBy: null, template: { ...structuredClone(podTemplate), spec: {
      containers: [{ name: "worker", image: "example/worker" }], restartPolicy: "Never",
    } },
  } }, jobs, "ns", { validateSchema: false });
  assert.equal(job.spec?.managedBy, undefined);

  assert.ok(causes("deployments", {
    metadata: { name: "bad-selector" },
    spec: { selector: { matchLabels: "invalid" }, template: structuredClone(podTemplate) },
  }, "apps").includes("spec.selector"));
});
