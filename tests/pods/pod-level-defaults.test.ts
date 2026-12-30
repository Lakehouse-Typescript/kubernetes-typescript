import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import {
  defaultPodLevelResources,
  fixedPodLevelDefaults,
  podLevelDefaultsEnabled,
  podLevelResourceCauses,
} from "../../src/api/pod-level-defaults.js";

function pod(spec: unknown): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { name: "sample" }, spec: spec as Record<string, unknown> | undefined };
}

function resourcesOf(object: KubernetesObject) {
  return object.spec?.resources as { requests?: Record<string, string>; limits?: Record<string, string> } | undefined;
}

test("Pod resource defaults handle feature settings and aggregate requests, limits, and hugepages", () => {
  const resource = new ResourceRegistry().getByPlural("pods");
  assert.ok(resource);
  assert.equal(podLevelDefaultsEnabled(resource), true);
  assert.equal(fixedPodLevelDefaults(resource), true);
  assert.equal(fixedPodLevelDefaults({ ...resource, schemaVersion: "1.36" }), false);
  assert.equal(fixedPodLevelDefaults({ ...resource, schemaVersion: "1.36", podLevelResourcesFixDefaulting: true }), true);
  assert.equal(podLevelDefaultsEnabled({ ...resource, podLevelResources: false }), false);

  const unchanged = pod({ resources: {}, containers: [] });
  defaultPodLevelResources(unchanged, true);
  assert.deepEqual(unchanged.spec?.resources, {});
  defaultPodLevelResources(pod(null), true);
  defaultPodLevelResources(pod({ resources: "invalid" }), true);

  const aggregate = pod({
    containers: [{ resources: {
      requests: { cpu: "500m", memory: "1Gi" },
      limits: { cpu: "1", memory: "2Gi", "hugepages-2Mi": "4Mi", "example.com/device": "1" },
    } }],
    initContainers: [
      { restartPolicy: "Always", resources: { limits: { cpu: "500m", "hugepages-2Mi": "2Mi" } } },
      { restartPolicy: "Never", resources: { limits: { cpu: "3" } } },
    ],
    resources: { requests: { cpu: "250m" }, limits: {} },
  });
  defaultPodLevelResources(aggregate, true);
  assert.equal(resourcesOf(aggregate)?.requests?.cpu, "250m");
  assert.equal(resourcesOf(aggregate)?.requests?.memory, "1Gi");
  assert.equal(resourcesOf(aggregate)?.requests?.["hugepages-2Mi"], "6Mi");
  assert.equal(resourcesOf(aggregate)?.limits?.cpu, "3500m");
  assert.equal(resourcesOf(aggregate)?.limits?.memory, undefined);
  assert.equal(resourcesOf(aggregate)?.limits?.["hugepages-2Mi"], "6Mi");

  const requestAboveLimit = pod({
    containers: [{ resources: { limits: { cpu: "1" } } }],
    resources: { requests: { cpu: "2" } },
  });
  defaultPodLevelResources(requestAboveLimit, true);
  assert.equal(resourcesOf(requestAboveLimit)?.limits?.cpu, "2");

  const compatibilityMode = pod({
    containers: [{ resources: { requests: { cpu: "1" } } }],
    resources: { requests: { cpu: "2" } },
  });
  defaultPodLevelResources(compatibilityMode, false);
  assert.deepEqual(resourcesOf(compatibilityMode)?.limits, undefined);

  const incompleteLimits = pod({
    containers: [{ resources: { limits: { cpu: "1" } } }, { name: "unlimited" }],
    resources: { requests: { cpu: "2" } },
  });
  defaultPodLevelResources(incompleteLimits, true);
  assert.equal(resourcesOf(incompleteLimits)?.limits, undefined);

  const noContainers = pod({ resources: { requests: { cpu: "1" } } });
  defaultPodLevelResources(noContainers, true);
  assert.equal(resourcesOf(noContainers)?.requests?.cpu, "1");
  assert.equal(resourcesOf(noContainers)?.limits, undefined);

  const subNanoQuantity = pod({
    containers: [{ resources: { requests: { memory: "1e-20" } } }],
    resources: { requests: { cpu: "1" } },
  });
  defaultPodLevelResources(subNanoQuantity, true);
  assert.equal(resourcesOf(subNanoQuantity)?.requests?.memory, "1n");

  const fractionalBinary = pod({
    containers: [{ resources: { requests: { memory: "0.1Gi" } } }],
    resources: { requests: { cpu: "1" } },
  });
  defaultPodLevelResources(fractionalBinary, true);
  assert.equal(typeof resourcesOf(fractionalBinary)?.requests?.memory, "string");

  const binaryValueWithoutUnit = pod({
    containers: [{ resources: { requests: { memory: "1.00000095367431640625Mi" } } }],
    resources: { requests: { cpu: "1" } },
  });
  defaultPodLevelResources(binaryValueWithoutUnit, true);
  assert.equal(resourcesOf(binaryValueWithoutUnit)?.requests?.memory, "1048577");

  const decimalSuffix = pod({
    containers: [{ resources: { requests: { cpu: "1000" } } }],
    resources: { requests: { memory: "1" } },
  });
  defaultPodLevelResources(decimalSuffix, true);
  assert.equal(resourcesOf(decimalSuffix)?.requests?.cpu, "1k");

  const invalidPodRequest = pod({
    containers: [{ resources: { limits: { cpu: "1" } } }],
    resources: { requests: { cpu: "invalid" } },
  });
  defaultPodLevelResources(invalidPodRequest, true);
  assert.equal(resourcesOf(invalidPodRequest)?.requests?.cpu, "invalid");
});

test("Pod-level resource validation reports claims, unsupported quantities, and aggregate violations", () => {
  const invalid = pod({
    resources: {
      claims: [{ name: "device" }],
      requests: {
        cpu: "invalid",
        memory: "2Gi",
        "vendor.example/device": "1",
        "hugepages-2Mi": "3Mi",
        "hugepages-3Mi": "1Mi",
        "hugepages-invalid": "1Mi",
      },
      limits: { cpu: "1", memory: "1Gi", "hugepages-2Mi": "2Mi" },
    },
    containers: [{ resources: {
      requests: { cpu: "1", memory: "1Gi" },
      limits: { cpu: "2", "hugepages-2Mi": "4Mi" },
    } }],
  });
  const causes = podLevelResourceCauses(invalid);
  const fields = causes.map((cause) => cause.field);
  assert.ok(fields.includes("spec.resources.claims"));
  assert.ok(fields.includes("spec.resources.requests[cpu]"));
  assert.ok(fields.includes("spec.resources.requests[vendor.example/device]"));
  assert.ok(fields.includes("spec.resources.requests[hugepages-2Mi]"));
  assert.ok(fields.includes("spec.resources.limits[hugepages-2Mi]"));
  assert.ok(fields.includes("spec.containers[0].resources.limits[cpu]"));

  const missingCompute = pod({ resources: { requests: { "hugepages-2Mi": "2Mi" } } });
  assert.ok(podLevelResourceCauses(missingCompute).some((cause) => cause.message === "hugepages require cpu or memory"));

  const windows = pod({ os: { name: "windows" }, resources: { requests: { cpu: "1" } } });
  assert.deepEqual(podLevelResourceCauses(windows).map((cause) => cause.field), ["spec.resources"]);
  assert.deepEqual(podLevelResourceCauses(pod(null)), []);
  assert.deepEqual(podLevelResourceCauses(pod({ resources: { requests: { cpu: "1" }, limits: { cpu: "2" } } })), []);
  const aggregateRequestTooSmall = pod({
    resources: { requests: { cpu: "500m" } },
    containers: [{ resources: { requests: { cpu: "1" } } }],
  });
  assert.ok(podLevelResourceCauses(aggregateRequestTooSmall)
    .some((cause) => cause.message === "must be greater than or equal to aggregate container requests"));
  assert.deepEqual(podLevelResourceCauses(pod({ resources: {} })), []);
  assert.deepEqual(podLevelResourceCauses(pod({})), []);
  const hugepageRequestBelowLimit = pod({
    resources: { requests: { cpu: "1", "hugepages-2Mi": "2Mi" }, limits: { "hugepages-2Mi": "4Mi" } },
  });
  assert.ok(podLevelResourceCauses(hugepageRequestBelowLimit)
    .some((cause) => cause.message === "must equal the limit"));
  const matchingHugepage = pod({
    resources: { requests: { cpu: "1", "hugepages-2Mi": "2Mi" }, limits: { "hugepages-2Mi": "2Mi" } },
  });
  assert.deepEqual(podLevelResourceCauses(matchingHugepage), []);
});
