import assert from "node:assert/strict";
import test from "node:test";
import type { KubernetesObject } from "../../src/api/types.js";
import { podRequests, podRequestsForScheduling } from "../../src/scheduler/default-scheduler.js";

function pod(spec: Record<string, unknown>, status: Record<string, unknown>): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { name: "pod" }, spec, status };
}

test("desired requests include init containers and overhead when resource reports are absent", () => {
  const item = pod({
    containers: [
      { name: "app", resources: { requests: { cpu: "100m", memory: "128Mi" } } },
      { name: "sidecar", resources: { requests: { cpu: "50m", memory: "32Mi" } } },
    ],
    initContainers: [{ name: "init", resources: { requests: { cpu: "200m", memory: "64Mi" } } }],
    overhead: { cpu: "10m", memory: "4Mi" },
  }, {
    phase: "Running", containerStatuses: [{ name: "app" }, { name: "sidecar" }],
    initContainerStatuses: [{ name: "init" }],
  });
  assert.deepEqual(podRequestsForScheduling(item), new Map([["cpu", 210n], ["memory", 164n << 20n]]));
  assert.deepEqual(podRequestsForScheduling(item, { podLevelResources: false }), podRequestsForScheduling(item));
});

test("reported resize requests and zero Pod-level requests retain their accounting", () => {
  const spec = { containers: [{ name: "app", resources: { requests: { cpu: "100m", memory: "128Mi" } } }],
    overhead: { cpu: "10m" } };
  const resized = pod(spec, { phase: "Running", containerStatuses: [{ name: "app",
    allocatedResources: { cpu: "300m", memory: "256Mi" }, resources: { requests: { cpu: "200m", memory: "192Mi" } },
  }] });
  assert.deepEqual(podRequestsForScheduling(resized), new Map([["cpu", 310n], ["memory", 256n << 20n]]));
  const zeroPodRequest = pod({ ...spec, resources: { requests: { cpu: "0" } } }, { phase: "Running" });
  assert.equal(podRequestsForScheduling(zeroPodRequest).get("cpu"), 110n);
  assert.equal(podRequestsForScheduling(zeroPodRequest, { podLevelResources: false }).get("cpu"), 110n);
});

test("infeasible and explicitly disabled desired requests use reported accounting", () => {
  const spec = { containers: [{ name: "app", resources: { requests: { cpu: "100m" } } }] };
  const status = { conditions: [{ type: "PodResizePending", reason: "Infeasible" }],
    containerStatuses: [{ name: "app", allocatedResources: { cpu: "250m" } }] };
  assert.equal(podRequestsForScheduling(pod(spec, status)).get("cpu"), 250n);
  assert.equal(podRequestsForScheduling(pod(spec, status), { useDesired: false }).get("cpu"), 250n);
  const zero = pod({ containers: [{ name: "app", resources: { requests: { cpu: "0" } } }] }, { phase: "Running" });
  assert.equal(podRequestsForScheduling(zero, { useDesired: false }).has("cpu"), false);
});

test("request accounting handles absent specs, unsupported resources and infeasible resize reports", () => {
  assert.deepEqual(podRequests({ apiVersion: "v1", kind: "Pod", metadata: { name: "empty" } }), new Map());
  assert.deepEqual(podRequestsForScheduling({ apiVersion: "v1", kind: "Pod", metadata: { name: "empty" } }), new Map());

  const parse = (quantity: unknown): bigint | undefined => {
    if (typeof quantity !== "string" || quantity.startsWith("invalid")) return undefined;
    return BigInt(quantity);
  };
  const resources = podRequests({ apiVersion: "v1", kind: "Pod", metadata: { name: "filtered" }, spec: {
    initContainers: [{ name: "logger", restartPolicy: "Always", resources: { requests: { cpu: "1" } } }],
    resources: { requests: { cpu: "3", memory: "4", "hugepages-2Mi": "5", "example.com/gpu": "6" } },
    overhead: { cpu: "invalid-cpu", memory: "7", "ephemeral-storage": "2" },
  } }, { parseQuantity: parse });
  assert.deepEqual(resources, new Map([["cpu", 3n], ["memory", 11n], ["hugepages-2Mi", 5n], ["ephemeral-storage", 2n]]));

  assert.equal(podRequestsForScheduling({ apiVersion: "v1", kind: "Pod", metadata: { name: "no-status" }, spec: {
    containers: [{ name: "app", resources: { requests: { cpu: "100m" } } }],
    resources: { requests: { cpu: "2" } },
  } }).get("cpu"), 2_000n);
  assert.equal(podRequestsForScheduling({ apiVersion: "v1", kind: "Pod", metadata: { name: "no-status" }, spec: {
    containers: [{ name: "app", resources: { requests: { cpu: "100m" } } }],
    resources: { requests: { cpu: "2" } },
  } }, { podLevelResources: false }).get("cpu"), 100n);

  const podWithoutPodLevelResources = pod({
    containers: [{ name: "app", resources: { requests: { cpu: "100m" } } }],
    resources: { requests: { cpu: "2" } },
  }, {});
  assert.equal(podRequestsForScheduling(podWithoutPodLevelResources, { podLevelResources: false }).get("cpu"), 100n);

  const infeasible = pod({ containers: [
    { name: "app", resources: { requests: { cpu: "500m" } } },
    { resources: { requests: { cpu: "100m" } } },
    { name: "no-resources" },
  ] }, {
    conditions: [{ type: "PodResizePending", reason: "Infeasible" }],
    containerStatuses: [{ name: "app" }, { name: 12, allocatedResources: { cpu: "1" } }],
    allocatedResources: {},
  });
  assert.deepEqual(podRequestsForScheduling(infeasible), new Map());

  const reportedInStatus = pod({ containers: [{ name: "app", resources: { requests: { cpu: "500m" } } }] }, {
    containerStatuses: [{ name: "app", resources: { requests: { cpu: "250m" } } }],
    allocatedResources: {},
  });
  assert.equal(podRequestsForScheduling(reportedInStatus).get("cpu"), 500n);
});

test("pod-level resize accounting excludes unsupported resources when resize reporting is disabled", () => {
  const item = pod({
    containers: [
      { name: "app", resources: { requests: { cpu: "100m" } } },
      { name: "pending", resources: { requests: { cpu: "50m" } } },
      { name: "unmeasured" },
    ],
    resources: { requests: { cpu: "2", memory: "3", "example.com/gpu": "4" } },
    overhead: { memory: "64Mi", "ephemeral-storage": "2" },
  }, {
    containerStatuses: [{ name: "app", allocatedResources: { cpu: "150m" } }],
    resources: { requests: { cpu: "250m" } },
    allocatedResources: { cpu: "200m" },
  });
  const result = podRequestsForScheduling(item, { podLevelResize: false });
  assert.equal(result.get("cpu"), 2_000n);
  assert.equal(result.get("memory"), 3n + 64n * 1024n * 1024n);
  assert.equal(result.get("ephemeral-storage"), 2n);
  assert.equal(result.has("example.com/gpu"), false);
});

test("Pod-level resize reports prefer allocated values and suppress desired values when disabled", () => {
  const item = pod({
    containers: [{ name: "app", resources: { requests: { cpu: "100m" } } }],
    resources: { requests: { cpu: "600m" } },
  }, {
    allocatedResources: { cpu: "400m" },
    resources: { requests: { cpu: "300m" } },
  });
  assert.equal(podRequestsForScheduling(item, { useDesired: false }).get("cpu"), 400n);
});
