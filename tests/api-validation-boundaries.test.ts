import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../src/api/errors.js";
import { normalizeObject, ResourceRegistry } from "../src/api/resources.js";
import type { KubernetesObject } from "../src/api/types.js";

const registry = new ResourceRegistry();

function fieldsFor(plural: string, object: KubernetesObject, apiGroup?: string, selectedRegistry = registry): string[] {
  const resource = selectedRegistry.getByPlural(plural, apiGroup, "v1");
  assert.ok(resource, `resource ${plural} exists`);
  try {
    normalizeObject(object, resource, resource.namespaced ? "default" : undefined, { validateSchema: false });
  } catch (error) {
    assert.ok(error instanceof ApiError);
    return (error.details.causes ?? []).map((cause) => cause.field ?? "");
  }
  assert.fail(`expected ${plural} validation to fail`);
}

test("Secret validation covers invalid keys, data encodings and size limits", () => {
  const secrets = "secrets";
  const invalidKey = fieldsFor(secrets, {
    metadata: { name: "invalid" },
    data: { "bad key": Buffer.from("stored").toString("base64") },
  });
  assert.ok(invalidKey.includes("data[bad key]"));

  assert.ok(fieldsFor(secrets, { metadata: { name: "invalid-encoding" }, data: { token: "not base64" } })
    .includes("data[token]"));
  assert.ok(fieldsFor(secrets, { metadata: { name: "invalid-string-data" }, stringData: { token: 42 } })
    .includes("stringData[token]"));

  const oversized = fieldsFor(secrets, {
    metadata: { name: "oversized" },
    data: { content: Buffer.alloc(1_048_577, 1).toString("base64") },
  });
  assert.ok(oversized.includes(""));

  const oversizedStringData = fieldsFor("secrets", {
    metadata: { name: "oversized-string-data" },
    stringData: { content: "x".repeat(1_048_577) },
  });
  assert.ok(oversizedStringData.includes(""));
});

test("ConfigMap validation checks string maps, binary data, and combined key size", () => {
  assert.ok(fieldsFor("configmaps", {
    metadata: { name: "non-string-data" },
    data: { token: 42 },
  }).includes("data"));
  assert.ok(fieldsFor("configmaps", {
    metadata: { name: "invalid-binary-map" },
    binaryData: "not-an-object",
  }).includes("binaryData"));
  assert.ok(fieldsFor("configmaps", {
    metadata: { name: "invalid-binary-value" },
    binaryData: { token: "not base64" },
  }).includes("binaryData[token]"));
  assert.ok(fieldsFor("configmaps", {
    metadata: { name: "duplicate-key" },
    data: { token: "plain" },
    binaryData: { token: Buffer.from("encoded").toString("base64") },
  }).includes("binaryData[token]"));
  assert.ok(fieldsFor("configmaps", {
    metadata: { name: "oversized-binary-data" },
    binaryData: { content: Buffer.alloc(1_048_577, 1).toString("base64") },
  }).includes(""));
});

test("PriorityClass validation accepts reserved values and rejects invalid ranges and policies", () => {
  const classes = registry.getByPlural("priorityclasses", "scheduling.k8s.io", "v1");
  assert.ok(classes);
  assert.doesNotThrow(() => normalizeObject({
    metadata: { name: "system-cluster-critical" },
    value: 2_000_000_000,
    globalDefault: false,
    preemptionPolicy: "Never",
  }, classes, undefined, { validateSchema: false }));
  assert.doesNotThrow(() => normalizeObject({
    metadata: { name: "system-node-critical" },
    value: 2_000_001_000,
  }, classes, undefined, { validateSchema: false }));

  const fields = [
    ...fieldsFor("priorityclasses", {
      metadata: { name: "fractional" }, value: 1.5, globalDefault: "yes", preemptionPolicy: "Sometimes",
    }, "scheduling.k8s.io"),
    ...fieldsFor("priorityclasses", { metadata: {}, value: 1.5 }, "scheduling.k8s.io"),
    ...fieldsFor("priorityclasses", { metadata: { name: "system-custom" }, value: 1 }, "scheduling.k8s.io"),
    ...fieldsFor("priorityclasses", { metadata: { name: "system-cluster-critical" }, value: 1, globalDefault: true }, "scheduling.k8s.io"),
    ...fieldsFor("priorityclasses", { metadata: { name: "high" }, value: 1_000_000_001 }, "scheduling.k8s.io"),
  ];
  for (const field of ["value", "globalDefault", "preemptionPolicy", "metadata.name"]) {
    assert.ok(fields.includes(field), field);
  }
});

test("Pod volume validation checks legacy sources and ephemeral claim templates", () => {
  const fields = fieldsFor("pods", {
    metadata: { name: "volumes" },
    spec: {
      containers: [{ name: "app", image: "example/app" }],
      volumes: [
        null,
        { name: "nfs", nfs: { server: "", path: "relative" } },
        { name: "fibre", fc: {} },
        { name: "flex", flexVolume: {} },
        { name: "git", gitRepo: {} },
        { name: "ephemeral-required", ephemeral: {} },
        { name: "ephemeral-invalid", ephemeral: { volumeClaimTemplate: {
          metadata: { name: "forbidden", labels: { "bad label": "invalid value!" } },
          spec: { accessModes: ["Unknown", "ReadWriteOncePod"], resources: { requests: { storage: "0" } }, volumeMode: "Other" },
        } } },
      ],
    },
  });
  for (const field of [
    "spec.volumes[1].nfs.server",
    "spec.volumes[2].fc.targetWWNs",
    "spec.volumes[3].flexVolume.driver",
    "spec.volumes[4].gitRepo.repository",
    "spec.volumes[5].ephemeral.volumeClaimTemplate",
    "spec.volumes[6].ephemeral.volumeClaimTemplate.metadata.name",
    "spec.volumes[6].ephemeral.volumeClaimTemplate.metadata.labels",
    "spec.volumes[6].ephemeral.volumeClaimTemplate.spec.accessModes",
    "spec.volumes[6].ephemeral.volumeClaimTemplate.spec.resources.requests.storage",
    "spec.volumes[6].ephemeral.volumeClaimTemplate.spec.volumeMode",
  ]) assert.ok(fields.includes(field), `${field}; got ${fields.join(", ")}`);
});

test("Pod validation reports malformed scheduling, restart, and image-volume shapes", () => {
  const schedulingFields = fieldsFor("pods", {
    metadata: { name: "malformed-pod" },
    spec: {
      containers: [{ name: "app", image: "example/app" }],
      affinity: {
        podAffinity: {
          requiredDuringSchedulingIgnoredDuringExecution: [null, {
            topologyKey: "bad key",
            labelSelector: "invalid",
            namespaceSelector: 42,
            namespaces: "default",
            matchLabelKeys: "app",
            mismatchLabelKeys: ["app"],
          }],
          preferredDuringSchedulingIgnoredDuringExecution: [null, {
            weight: 0,
            podAffinityTerm: { topologyKey: "topology.kubernetes.io/zone" },
          }],
        },
      },
      topologySpreadConstraints: "invalid",
    },
  });
  for (const field of [
    "spec.affinity.podAffinity.requiredDuringSchedulingIgnoredDuringExecution[0]",
    "spec.affinity.podAffinity.requiredDuringSchedulingIgnoredDuringExecution[1].labelSelector",
    "spec.affinity.podAffinity.requiredDuringSchedulingIgnoredDuringExecution[1].namespaceSelector",
    "spec.affinity.podAffinity.requiredDuringSchedulingIgnoredDuringExecution[1].namespaces",
    "spec.affinity.podAffinity.requiredDuringSchedulingIgnoredDuringExecution[1].matchLabelKeys",
    "spec.affinity.podAffinity.preferredDuringSchedulingIgnoredDuringExecution[0]",
    "spec.affinity.podAffinity.preferredDuringSchedulingIgnoredDuringExecution[1].weight",
    "spec.topologySpreadConstraints",
  ]) assert.ok(schedulingFields.includes(field), `${field}; got ${schedulingFields.join(", ")}`);

  const restartPolicyFields = fieldsFor("pods", {
    metadata: { name: "invalid-restart-policy" },
    spec: { containers: [{ name: "app", image: "example/app", restartPolicy: "Sometimes" }] },
  });
  assert.ok(restartPolicyFields.includes("spec.containers[0].restartPolicy"));

  const containerFields = fieldsFor("pods", {
    metadata: { name: "malformed-containers" },
    spec: {
      containers: [null, {}, { name: "", image: "" }],
      ephemeralContainers: [null, {
        name: "app",
        image: "example/debug",
        targetContainerName: "missing",
        resources: { limits: { cpu: "1" } },
        volumeMounts: [{ name: "data", mountPath: "/data", subPath: "nested" }],
      }],
      volumes: [{ name: "data", emptyDir: {} }],
    },
  });
  for (const field of [
    "spec.containers[0]",
    "spec.containers[1].name",
    "spec.containers[2].image",
    "spec.ephemeralContainers[0]",
    "spec.ephemeralContainers[1].targetContainerName",
    "spec.ephemeralContainers[1].volumeMounts[0].subPath",
  ]) assert.ok(containerFields.includes(field), `${field}; got ${containerFields.join(", ")}`);

  const imageVolumeFields = fieldsFor("pods", {
    metadata: { name: "image-volume" },
    spec: {
      containers: [{ name: "app", image: "example/app", volumeMounts: [
        { name: "image-volume", mountPath: "/mnt", bindMountOptions: ["ro"] },
      ] }],
      volumes: [{
        name: "image-volume",
        image: { reference: "example/image", pullPolicy: "Always" },
      }],
    },
  }, undefined, new ResourceRegistry(undefined, { imageVolume: true, volumeBindMountOptions: true }));
  for (const field of [
    "spec.containers[0].volumeMounts[0].bindMountOptions",
  ]) assert.ok(imageVolumeFields.includes(field), `${field}; got ${imageVolumeFields.join(", ")}`);
});

test("Pod validation enforces unique container names and request limits", () => {
  const fields = fieldsFor("pods", {
    metadata: { name: "invalid-container-resources" },
    spec: {
      containers: [
        { name: "duplicate", image: "example/app", resources: { requests: { cpu: "1500m" }, limits: { cpu: "1" } } },
        { name: "duplicate", image: "example/sidecar" },
      ],
      initContainers: [{ name: "duplicate", image: "example/init" }],
      ephemeralContainers: [{ name: "duplicate", image: "example/debug" }],
    },
  });
  for (const field of [
    "spec.containers[1].name",
    "spec.initContainers[0].name",
    "spec.ephemeralContainers[0].name",
    "spec.containers[0].resources.requests.cpu",
  ]) assert.ok(fields.includes(field), `${field}; got ${fields.join(", ")}`);

  const podResource = registry.getByPlural("pods");
  assert.ok(podResource);
  assert.doesNotThrow(() => normalizeObject({
    metadata: { name: "valid-container-resources" },
    spec: { containers: [{ name: "app", image: "example/app", resources: { requests: { cpu: "1" }, limits: { cpu: "2" } } }] },
  }, podResource, "default", { validateSchema: false }));
  const malformedQuantityFields = fieldsFor("pods", {
    metadata: { name: "malformed-container-resources" },
    spec: { containers: [
      { name: "bad-request", image: "example/app", resources: { requests: { cpu: "invalid" }, limits: { cpu: "1" } } },
      { name: "bad-limit", image: "example/sidecar", resources: { requests: { cpu: "1" }, limits: { cpu: "invalid" } } },
      { name: "bad-request-without-limit", image: "example/worker", resources: { requests: { memory: "invalid" } } },
      { name: "bad-limit-without-request", image: "example/metrics", resources: { limits: { memory: "invalid" } } },
    ] },
  });
  assert.ok(malformedQuantityFields.includes("spec.containers[0].resources.requests.cpu"));
  assert.ok(malformedQuantityFields.includes("spec.containers[1].resources.limits.cpu"));
  assert.ok(malformedQuantityFields.includes("spec.containers[2].resources.requests.memory"));
  assert.ok(malformedQuantityFields.includes("spec.containers[3].resources.limits.memory"));
});

test("StatefulSet validation covers malformed strategy, ordinals and selector shapes", () => {
  const fields = fieldsFor("statefulsets", {
    metadata: { name: "database" },
    spec: {
      ordinals: { start: -1 },
      podManagementPolicy: "Unordered",
      updateStrategy: { type: "OnDelete", rollingUpdate: {} },
      selector: { matchLabels: { app: 42 }, matchExpressions: [
        { key: "tier", operator: "In", values: [1] },
        { key: "role", operator: "Other", values: [] },
      ] },
      template: { metadata: { labels: { app: "database" } }, spec: {
        containers: [{ name: "database", image: "example/database" }],
      } },
      volumeClaimTemplates: [null, { metadata: { name: "data" } }, { metadata: { name: "data" } }],
    },
  }, "apps");
  for (const field of [
    "spec.ordinals.start",
    "spec.podManagementPolicy",
    "spec.updateStrategy.rollingUpdate",
    "spec.selector.matchLabels.app",
    "spec.selector.matchExpressions[0].values",
    "spec.selector.matchExpressions[1].operator",
    "spec.volumeClaimTemplates[0].metadata.name",
    "spec.volumeClaimTemplates[2].metadata.name",
  ]) assert.ok(fields.includes(field), field);

  const statefulSets = registry.getByPlural("statefulsets", "apps", "v1");
  assert.ok(statefulSets);
  assert.doesNotThrow(() => normalizeObject({
    metadata: { name: "recreated" },
    spec: {
      selector: { matchLabels: { app: "database" } },
      template: { metadata: { labels: { app: "database" } }, spec: {
        containers: [{ name: "database", image: "example/database" }],
      } },
      updateStrategy: { type: "Recreate" },
    },
  }, statefulSets, undefined, { validateSchema: false, allowStatefulSetRecreateStrategy: true }));
});

test("VolumeAttributesClass validation covers required, malformed and oversized parameters", () => {
  assert.ok(fieldsFor("volumeattributesclasses", { metadata: { name: "missing" } }, "storage.k8s.io")
    .includes("driverName"));
  assert.ok(fieldsFor("volumeattributesclasses", {
    metadata: { name: "empty" }, driverName: "driver.example", parameters: {},
  }, "storage.k8s.io").includes("parameters"));
  const malformed = fieldsFor("volumeattributesclasses", {
    metadata: { name: "malformed" }, driverName: "not a driver", parameters: { "": 1 },
  }, "storage.k8s.io");
  assert.ok(malformed.includes("driverName"));
  assert.ok(malformed.includes("parameters"));

  const tooMany = Object.fromEntries(Array.from({ length: 513 }, (_, index) => [`entry-${index}`, "value"]));
  assert.ok(fieldsFor("volumeattributesclasses", {
    metadata: { name: "too-many" }, driverName: "driver.example", parameters: tooMany,
  }, "storage.k8s.io").includes("parameters"));
  assert.ok(fieldsFor("volumeattributesclasses", {
    metadata: { name: "too-large" }, driverName: "driver.example", parameters: { config: "x".repeat(256 * 1024) },
  }, "storage.k8s.io").includes("parameters"));
  assert.doesNotThrow(() => normalizeObject({
    metadata: { name: "valid" }, driverName: "driver.example", parameters: { mode: "fast" },
  }, registry.getByPlural("volumeattributesclasses", "storage.k8s.io", "v1")!, undefined, { validateSchema: false }));
});
