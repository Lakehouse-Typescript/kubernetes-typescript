import assert from "node:assert/strict";
import test from "node:test";
import { record } from "../../../src/api/json.js";
import { ApiError } from "../../../src/api/errors.js";
import {
  normalizeObject,
  ResourceRegistry,
  validateGenerateNameForCreate,
  validateResourceQuotaStatus,
} from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";

const registry = new ResourceRegistry();

function fixture(value: unknown): KubernetesObject {
  return value as KubernetesObject;
}

function invalidFields(plural: string, value: unknown, group = ""): string[] {
  const resource = registry.getByPlural(plural, group, "v1");
  assert.ok(resource, `resource ${group}/${plural} is registered`);
  try {
    normalizeObject(value, resource, resource.namespaced ? "ns" : undefined, { validateSchema: false });
  } catch (error) {
    assert.ok(error instanceof ApiError);
    return (error.details.causes ?? []).map((cause) => cause.field ?? "");
  }
  assert.fail(`${group}/${plural} should reject the object`);
}

test("core resource validators reject malformed maps, policies, and object specs", () => {
  const configMapFields = invalidFields("configmaps", {
    metadata: { name: "settings" }, data: 3, binaryData: ["invalid"],
  });
  assert.ok(configMapFields.includes("data"));
  assert.ok(configMapFields.includes("binaryData"));

  const nodeFields = invalidFields("nodes", {
    metadata: { name: "node" },
    spec: { podPreemptionPolicy: "invalid", taints: "invalid", podCIDRs: ["invalid"] },
  });
  assert.ok(nodeFields.includes("spec.podPreemptionPolicy"));
  assert.ok(nodeFields.includes("spec.taints"));
  assert.ok(nodeFields.includes("spec.podCIDRs[0]"));
});

test("Pod validation handles mixed image mounts and empty ephemeral metadata values", () => {
  const fields = invalidFields("pods", {
    metadata: { name: "image-volume" },
    spec: {
      containers: [null, { name: "app", image: "example/app", volumeMounts: "invalid" }],
      volumes: [
        { name: "image", image: { reference: "example/image" } },
        { name: "claim", ephemeral: { volumeClaimTemplate: {
          metadata: { labels: { app: "worker" }, annotations: {}, ownerReferences: [] },
          spec: { accessModes: ["ReadWriteOnce"], resources: { requests: { storage: "1Gi" } } },
        } } },
      ],
    },
  });
  assert.ok(fields.includes("spec.containers[0].name"));
});

test("Indexed Job validation covers oversized integer and success-policy rule shapes", () => {
  const rules = [null, ...Array.from({ length: 20 }, () => ({ succeededIndexes: 2 }))];
  const fields = invalidFields("jobs", {
    metadata: { name: "indexed" },
    spec: {
      completionMode: "Indexed",
      completions: 2_147_483_648,
      successPolicy: { rules },
      template: { metadata: { labels: { app: "worker" } }, spec: {
        restartPolicy: "Never", containers: [{ name: "worker", image: "example/worker" }],
      } },
    },
  }, "batch");
  assert.ok(fields.includes("spec.completions"));
  assert.ok(fields.includes("spec.successPolicy.rules"));
  assert.ok(fields.includes("spec.successPolicy.rules[0]"));
  assert.ok(fields.includes("spec.successPolicy.rules[1].succeededIndexes"));
});

test("ResourceQuota validation covers malformed limits, scope conflicts, and storage-class names", () => {
  const missingSpec = invalidFields("resourcequotas", { metadata: { name: "missing-spec" } });
  assert.ok(missingSpec.includes("spec"));

  const malformed = invalidFields("resourcequotas", {
    metadata: { name: "malformed" },
    spec: {
      hard: 3,
      scopes: "BestEffort",
      scopeSelector: { matchExpressions: "invalid" },
    },
  });
  assert.ok(malformed.includes("spec.hard"));
  assert.ok(malformed.includes("spec.scopes"));
  assert.ok(malformed.includes("spec.scopeSelector.matchExpressions"));

  const fields = invalidFields("resourcequotas", {
    metadata: { name: "scope-boundaries" },
    spec: {
      hard: {
        pods: "1.5",
        "bad resource": "2",
        "example.com/gpu": "invalid",
        "fast.storageclass.storage.k8s.io/requests.storage": "1Gi",
        "fast.storageclass.storage.k8s.io/persistentvolumeclaims": "1",
        "limits.ephemeral-storage": "1Gi",
        "limits.vendor-storage": "2",
      },
      scopes: ["BestEffort", "NotBestEffort", "Terminating", "NotTerminating", "Unknown"],
      scopeSelector: { matchExpressions: [
        null,
        { scopeName: "Unknown", operator: "In", values: "invalid" },
        { scopeName: "VolumeAttributesClass", operator: "In", values: ["gold"] },
      ] },
    },
  });
  assert.ok(fields.includes("spec.hard[pods]"));
  assert.ok(fields.includes("spec.hard[bad resource]"));
  assert.ok(fields.includes("spec.hard[example.com/gpu]"));
  assert.ok(fields.includes("spec.scopes"));
  assert.ok(fields.includes("spec.scopeSelector.matchExpressions[0].scopeName"));

  const terminatingConflict = invalidFields("resourcequotas", {
    metadata: { name: "terminating-conflict" },
    spec: { hard: { pods: "1" }, scopes: ["Terminating", "NotTerminating"] },
  });
  assert.ok(terminatingConflict.includes("spec.scopes"));
  assert.throws(() => validateResourceQuotaStatus(fixture({
    metadata: { name: "malformed-status" },
    status: { hard: "invalid", used: 3 },
  })), ApiError);
});

test("persistent volume, Pod volume, and DRA validators cover nested malformed shapes", () => {
  const missingPodSpec = invalidFields("pods", { metadata: { name: "missing-spec" } });
  assert.ok(missingPodSpec.includes("spec.containers"));

  const serviceResource = registry.getByPlural("services");
  assert.ok(serviceResource?.validate);
  assert.throws(() => serviceResource.validate?.(fixture({
    metadata: { name: "invalid-spec" }, spec: "invalid",
  })), (error: unknown) => error instanceof ApiError &&
    error.details.causes?.some((cause) => cause.field === "spec") === true);

  const limitRangeFields = invalidFields("limitranges", {
    metadata: { name: "malformed-limits" },
    spec: { limits: [
      null,
      { type: 3, min: "invalid", maxLimitRequestRatio: "invalid" },
      { type: "PersistentVolumeClaim" },
      { type: "Pod", default: { cpu: "1" }, defaultRequest: { cpu: "2" } },
      { type: "Container" },
      { type: "Container" },
    ] },
  });
  assert.ok(limitRangeFields.includes("spec.limits[0].type"));
  assert.ok(limitRangeFields.includes("spec.limits[1].type"));
  assert.ok(limitRangeFields.some((field) => field.includes("maxLimitRequestRatio")));

  const persistentVolumeFields = invalidFields("persistentvolumes", {
    metadata: { name: "malformed-volume" },
    spec: {
      nfs: { server: "", path: "" },
      flexVolume: { driver: "", fsType: 3, readOnly: "invalid", options: [] },
    },
  });
  assert.ok(persistentVolumeFields.includes("spec.nfs.server"));
  assert.ok(persistentVolumeFields.includes("spec.nfs.path"));
  assert.ok(invalidFields("persistentvolumes", {
    metadata: { name: "missing-source" }, spec: "invalid",
  }).includes("spec"));

  const podFields = invalidFields("pods", {
    metadata: { name: "malformed-volumes" },
    spec: {
      containers: [{ name: "app", image: "example/app" }],
      volumes: [
        null,
        { name: "nfs", nfs: { server: "", path: "relative" } },
        { name: "claim", ephemeral: { volumeClaimTemplate: { spec: {
          accessModes: "invalid",
          resources: { requests: "invalid" },
        } } } },
      ],
      tolerations: [null, {
        key: "", operator: "Equal", effect: "NoExecute", tolerationSeconds: 0.5,
      }],
    },
  });
  assert.ok(podFields.includes("spec.volumes[1].nfs.server"));
  assert.ok(podFields.includes("spec.tolerations[0].operator"));
  assert.ok(podFields.includes("spec.tolerations[1].tolerationSeconds"));

  const claimFields = invalidFields("resourceclaims", {
    metadata: { name: "malformed-claim" },
    spec: { devices: { requests: [
      null,
      { capacity: { requests: { "bad name": "invalid", "example.com/gpu": "not-a-quantity" } } },
      { exactly: { capacity: { requests: { "vendor.example/count": "2" } } } },
      { firstAvailable: [null, { capacity: { requests: { "vendor.example/count": "3" } } }] },
    ] } },
  }, "resource.k8s.io");
  assert.ok(claimFields.includes('spec.devices.requests[1].capacity.requests["bad name"]'));
  assert.ok(claimFields.includes('spec.devices.requests[1].capacity.requests["example.com/gpu"]'));
  const claimResource = registry.getByPlural("resourceclaims", "resource.k8s.io", "v1");
  assert.ok(claimResource);
  assert.doesNotThrow(() => normalizeObject({
    metadata: { name: "malformed-device-requests", namespace: "ns" },
    spec: { devices: { requests: "invalid" } },
  }, claimResource, "ns", { validateSchema: false }));
  invalidFields("resourceclaims", {
    metadata: { name: "malformed-capacity" },
    spec: { devices: { requests: [
      { capacity: "invalid" },
      { capacity: { requests: "invalid" } },
      { capacity: { requests: {
        ["x".repeat(318)]: "1", "vendor.example/": "1", "bad_prefix/name": "1",
      } } },
      { capacity: { requests: { "vendor.example/count": "1" } } },
    ] } },
  }, "resource.k8s.io");

  const sliceFields = invalidFields("resourceslices", {
    metadata: { name: "malformed-slice" },
    spec: { devices: [
      null,
      { capacity: "invalid" },
      { allowMultipleAllocations: false, capacity: {
        "vendor.example/count": { value: "10", requestPolicy: { validValues: ["2"] } },
        "bad name": { value: "invalid", requestPolicy: "invalid" },
        "vendor.example/raw": "invalid",
      } },
      { allowMultipleAllocations: true, capacity: {
        "vendor.example/steps": { value: "10", requestPolicy: {
          default: "3", validRange: { min: "2", max: "8", step: "2" },
        } },
        "vendor.example/missing_min": { value: "10", requestPolicy: { validRange: {} } },
        "vendor.example/zero_step": { value: "10", requestPolicy: {
          default: "2", validRange: { min: "1", step: "0" },
        } },
        "vendor.example/null_range": { value: "10", requestPolicy: {
          default: null, validRange: { min: null },
        } },
      } },
    ] },
  }, "resource.k8s.io");
  assert.ok(sliceFields.some((field) => field.includes("requestPolicy")));
});

test("OpenAPI v2 forwards newer resources and converts preserved array schemas", () => {
  const registry = new ResourceRegistry();
  const newerResource = registry.getByPlural("devicetaintrules", "resource.k8s.io", "v1");
  assert.ok(newerResource);
  const forwarded = record(registry.openApiV2("1.36", [newerResource]));
  assert.ok(record(forwarded?.paths)?.["/apis/resource.k8s.io/v1/devicetaintrules"]);

  const [widget] = registry.registerCustomResourceDefinition({
    apiVersion: "apiextensions.k8s.io/v1",
    kind: "CustomResourceDefinition",
    metadata: { name: "widgets.example.com" },
    spec: {
      group: "example.com",
      scope: "Namespaced",
      names: { plural: "widgets", kind: "Widget" },
      versions: [{ name: "v1", served: true, storage: true, schema: { openAPIV3Schema: {
        type: "object",
        properties: { spec: { type: "object", properties: {
          dynamicEntries: { type: "array", items: { type: "string" }, "x-kubernetes-preserve-unknown-fields": true,
          },
        } } },
      } } }],
    },
  });
  assert.ok(widget);
  const document = record(registry.openApiV2());
  const definitions = record(document?.definitions);
  const schema = record(definitions?.[widget.schemaName ?? ""]);
  const properties = record(record(schema?.properties)?.spec);
  assert.deepEqual(record(properties?.properties)?.dynamicEntries, {
    "x-kubernetes-preserve-unknown-fields": true,
  });
});

test("generated-name fallbacks and workload validators handle raw strategy values", () => {
  const pod = registry.getByPlural("pods");
  assert.ok(pod);
  assert.throws(() => validateGenerateNameForCreate(fixture({
    metadata: { generateName: "invalid name-" },
  }), { ...pod, generateNameValidation: undefined }), ApiError);

  const trustBundle = registry.list("certificates.k8s.io").find((resource) => resource.kind === "ClusterTrustBundle");
  assert.ok(trustBundle);
  assert.throws(() => validateGenerateNameForCreate(fixture({
    metadata: { generateName: "wrong-prefix-" },
    spec: { signerName: "example.com/signer" },
  }), trustBundle), /signer prefix/);

  const deployment = registry.getByPlural("deployments", "apps", "v1");
  const daemonSet = registry.getByPlural("daemonsets", "apps", "v1");
  const statefulSet = registry.getByPlural("statefulsets", "apps", "v1");
  assert.ok(deployment?.validate);
  assert.ok(daemonSet?.validate);
  assert.ok(statefulSet?.validate);
  const template = { metadata: { labels: { app: "worker" } }, spec: {
    restartPolicy: "Always", containers: [{ name: "worker", image: "example/worker" }],
  } };
  const selector = { matchLabels: { app: "worker" } };

  assert.throws(() => normalizeObject({
    metadata: { name: "invalid-strategy" },
    spec: { selector, template, strategy: { type: "invalid" } },
  }, deployment, "ns", { validateSchema: false }), ApiError);
  assert.throws(() => normalizeObject({
    metadata: { name: "zero-rollout" },
    spec: { selector, template, strategy: { type: "RollingUpdate", rollingUpdate: {
      maxSurge: "0%", maxUnavailable: "0%",
    } } },
  }, deployment, "ns", { validateSchema: false }), ApiError);
  assert.throws(() => normalizeObject({
    metadata: { name: "invalid-daemon-strategy" },
    spec: { selector, template, updateStrategy: { type: "invalid" } },
  }, daemonSet, "ns", { validateSchema: false }), ApiError);
  assert.throws(() => normalizeObject({
    metadata: { name: "invalid-stateful-options" },
    spec: {
      selector,
      template,
      ordinals: { start: -1 },
      persistentVolumeClaimRetentionPolicy: { whenDeleted: "invalid" },
      updateStrategy: { type: "invalid" },
    },
  }, statefulSet, "ns", { validateSchema: false }), ApiError);

  const recreateRegistry = new ResourceRegistry(undefined, { statefulSetRecreateStrategy: true });
  const recreateStatefulSet = recreateRegistry.getByPlural("statefulsets", "apps", "v1");
  assert.ok(recreateStatefulSet);
  assert.throws(() => normalizeObject({
    metadata: { name: "unsupported-stateful-strategy" },
    spec: { selector, template, updateStrategy: { type: "invalid" } },
  }, recreateStatefulSet, "ns", { validateSchema: false }), /must be RollingUpdate, OnDelete, or Recreate/);
});

test("Pod probe validation rejects unsupported HTTP protocol combinations", () => {
  const podTemplates = registry.getByPlural("podtemplates");
  assert.ok(podTemplates);
  for (const [protocol, scheme] of [["HTTP3", "HTTP"], ["HTTP2", "HTTPS"]]) {
    assert.throws(() => normalizeObject({
      apiVersion: "v1",
      kind: "PodTemplate",
      metadata: { name: "invalid-probe" },
      template: { spec: { containers: [{ name: "app", image: "example/app", livenessProbe: {
        httpGet: { port: 8080, protocol, scheme },
      } }] } },
    }, { ...podTemplates, h2cContainerProbe: true }, "ns", { validateSchema: false }), (error: unknown) => error instanceof ApiError &&
      error.details.causes?.some((cause) => cause.field?.endsWith("livenessProbe.httpGet.protocol")) === true);
  }
});

test("Node feature declarations require valid alphabetical feature names", () => {
  const nodes = registry.getByPlural("nodes");
  assert.ok(nodes);
  assert.throws(() => normalizeObject({
    apiVersion: "v1",
    kind: "Node",
    metadata: { name: "invalid-features" },
    status: { declaredFeatures: ["ZuluFeature", "AlphaFeature", "AlphaFeature", 42] },
  }, nodes, undefined, { validateSchema: false }), (error: unknown) => error instanceof ApiError &&
    error.details.causes?.length === 3 &&
    error.details.causes.some((cause) => cause.reason === "FieldValueDuplicate") === true);
});
