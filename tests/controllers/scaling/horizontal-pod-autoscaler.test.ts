import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { HorizontalPodAutoscalerController } from "../../../src/cluster/horizontal-pod-autoscaler-controller.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

interface MetricCalculationAccess {
  calculateObjectMetric(
    source: Record<string, unknown>,
    pods: KubernetesObject[],
    currentReplicas: number,
    statusReplicas: number,
    namespace: string,
    tolerances: { up: { numerator: bigint; denominator: bigint }; down: { numerator: bigint; denominator: bigint } },
  ): Promise<{ desiredReplicas: number }>;
  calculateExternalMetric(
    source: Record<string, unknown>,
    pods: KubernetesObject[],
    currentReplicas: number,
    statusReplicas: number,
    namespace: string,
    tolerances: { up: { numerator: bigint; denominator: bigint }; down: { numerator: bigint; denominator: bigint } },
  ): Promise<{ desiredReplicas: number }>;
}

test("Value metrics scale from the number of ready Pods", async () => {
  const controller = new HorizontalPodAutoscalerController(new MemoryObjectStore(), new ResourceRegistry(), {
    tolerance: 0,
    onMetricApiRequest: async (group) => group === "custom.metrics.k8s.io"
      ? { value: "20" }
      : { items: [{ value: "20" }] },
  });
  const calculations = controller as unknown as MetricCalculationAccess;
  const pods: KubernetesObject[] = Array.from({ length: 10 }, (_, index) => ({
    apiVersion: "v1", kind: "Pod", metadata: { name: "pod-" + index },
    status: { phase: "Running", conditions: [{ type: "Ready", status: "True" }] },
  }));
  const tolerances = { up: { numerator: 0n, denominator: 1n }, down: { numerator: 0n, denominator: 1n } };
  const object = await calculations.calculateObjectMetric({
    object: {
      metric: { name: "requests" },
      describedObject: { apiVersion: "v1", kind: "Namespace", name: "default" },
      target: { type: "Value", value: "10" },
    },
  }, pods, 10, 10, "default", tolerances);
  const external = await calculations.calculateExternalMetric({
    external: {
      metric: { name: "requests" },
      target: { type: "Value", value: "10" },
    },
  }, pods, 10, 10, "default", tolerances);

  assert.equal(object.desiredReplicas, 20);
  assert.equal(external.desiredReplicas, 20);
});

test("Value metrics count only running Pods with a Ready condition", async () => {
  const controller = new HorizontalPodAutoscalerController(new MemoryObjectStore(), new ResourceRegistry(), {
    tolerance: 0,
    onMetricApiRequest: async () => ({ value: "20" }),
  });
  const calculations = controller as unknown as MetricCalculationAccess;
  const pods: KubernetesObject[] = [
    { apiVersion: "v1", kind: "Pod", metadata: { name: "ready" },
      status: { phase: "Running", conditions: [{ type: "Ready", status: "True" }] } },
    { apiVersion: "v1", kind: "Pod", metadata: { name: "not-ready" },
      status: { phase: "Running", conditions: [{ type: "Ready", status: "False" }] } },
    { apiVersion: "v1", kind: "Pod", metadata: { name: "pending" }, status: { phase: "Pending" } },
  ];
  const tolerances = { up: { numerator: 0n, denominator: 1n }, down: { numerator: 0n, denominator: 1n } };
  const result = await calculations.calculateObjectMetric({
    object: {
      metric: { name: "requests" },
      describedObject: { apiVersion: "v1", kind: "Namespace", name: "default" },
      target: { type: "Value", value: "10" },
    },
  }, pods, 4, 4, "default", tolerances);

  assert.equal(result.desiredReplicas, 2);
});
