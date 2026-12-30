import assert from "node:assert/strict";
import test from "node:test";
import { hpaToV1, hpaToV2 } from "../../../src/api/hpa-version-conversion.js";
import type { KubernetesObject } from "../../../src/api/types.js";

test("HPA v1 annotations convert metric variants, defaults, and unknown types", () => {
  const legacy: KubernetesObject = {
    apiVersion: "autoscaling/v1",
    kind: "HorizontalPodAutoscaler",
    metadata: { name: "scale", namespace: "default", annotations: {
      keep: "yes",
      "autoscaling.alpha.kubernetes.io/metrics": JSON.stringify([
        { type: "Resource", resource: { name: "memory", targetAverageUtilization: null, targetAverageValue: null } },
        { type: "ContainerResource", containerResource: { name: "cpu", container: "sidecar", targetAverageUtilization: 55 } },
        { type: "Pods", pods: { metricName: "queue", metricSelector: { matchLabels: { queue: "fast" } } } },
        { type: "Object", object: { metricName: "requests", targetValue: "0", averageValue: "5" } },
        { type: "Object", object: { metricName: "estimated", targetValue: "7", averageValue: "5" } },
        { type: "Object", object: { metricName: "zero" } },
        { type: "Object", object: { metricName: "errors", targetValue: "7" } },
        { type: "External", external: { metricName: "depth", targetValue: null, targetAverageValue: "3" } },
        { type: "External", external: { metricName: "throughput", targetValue: "9" } },
        { type: "FutureMetric", futureMetric: { value: "ignored" } },
        { type: 4 },
      ]),
      "autoscaling.alpha.kubernetes.io/current-metrics": JSON.stringify([
        { type: "Resource", resource: { name: "memory", currentAverageUtilization: null, currentAverageValue: null } },
        { type: "ContainerResource", containerResource: { name: "cpu", container: "sidecar", currentAverageValue: "25m" } },
        { type: "Pods", pods: { metricName: "queue" } },
        { type: "External", external: { metricName: "depth", currentValue: "8" } },
        { type: "Object", object: { metricName: "requests", averageValue: "4" } },
        { type: "External", external: { metricName: "depth", currentValue: null } },
        { type: "FutureMetric" },
      ]),
      "autoscaling.alpha.kubernetes.io/behavior": JSON.stringify({
        ScaleUp: [{ StabilizationWindowSeconds: 30, Nested: { SelectPolicy: "Max" } }],
      }),
      "autoscaling.alpha.kubernetes.io/conditions": JSON.stringify([{ type: "ScalingActive", status: "True" }]),
    } },
    spec: { targetCPUUtilizationPercentage: null },
    status: { currentCPUUtilizationPercentage: null },
  };

  const current = hpaToV2(legacy);
  assert.deepEqual(current.spec?.metrics, [
    { type: "Resource", resource: { name: "memory", target: { type: "AverageValue" } } },
    { type: "ContainerResource", containerResource: { name: "cpu", container: "sidecar", target: {
      type: "Utilization", averageUtilization: 55,
    } } },
    { type: "Pods", pods: { metric: { name: "queue", selector: { matchLabels: { queue: "fast" } } }, target: {
      type: "AverageValue", averageValue: "0",
    } } },
    { type: "Object", object: { metric: { name: "requests" }, describedObject: undefined,
      target: { type: "AverageValue", averageValue: "5" } } },
    { type: "Object", object: { metric: { name: "estimated" }, describedObject: undefined,
      target: { type: "AverageValue", value: "7", averageValue: "5" } } },
    { type: "Object", object: { metric: { name: "zero" }, describedObject: undefined, target: { type: "Value", value: "0" } } },
    { type: "Object", object: { metric: { name: "errors" }, describedObject: undefined, target: { type: "Value", value: "7" } } },
    { type: "External", external: { metric: { name: "depth" }, target: { type: "AverageValue", averageValue: "3" } } },
    { type: "External", external: { metric: { name: "throughput" }, target: { type: "Value", value: "9" } } },
    { type: "FutureMetric" },
    { type: 4 },
  ]);
  assert.deepEqual(current.status?.currentMetrics, [
    { type: "Resource", resource: { name: "memory", current: {} } },
    { type: "ContainerResource", containerResource: { name: "cpu", container: "sidecar", current: { averageValue: "25m" } } },
    { type: "Pods", pods: { metric: { name: "queue" }, current: { averageValue: "0" } } },
    { type: "External", external: { metric: { name: "depth" }, current: { value: "8" } } },
    { type: "Object", object: { metric: { name: "requests" }, describedObject: undefined, current: { averageValue: "4" } } },
    { type: "External", external: { metric: { name: "depth" }, current: {} } },
    { type: "FutureMetric" },
  ]);
  assert.deepEqual(current.spec?.behavior, { scaleUp: [{ stabilizationWindowSeconds: 30, nested: { selectPolicy: "Max" } }] });
  assert.deepEqual(current.status?.conditions, [{ type: "ScalingActive", status: "True" }]);
  assert.deepEqual(current.metadata.annotations, { keep: "yes" });
});

test("HPA conversion preserves sparse values and handles malformed annotations and metric arrays", () => {
  const sparse: KubernetesObject = {
    apiVersion: "autoscaling/v2",
    kind: "HorizontalPodAutoscaler",
    metadata: { name: "sparse", annotations: { keep: "yes" } },
    spec: { metrics: [
      { type: "Resource", resource: { name: "cpu", target: { averageUtilization: 0 } } },
    { type: "External", external: { metric: { name: "none", selector: { matchLabels: { metric: "external" } } },
      target: { type: "Value", value: "9" } } },
      { type: "Object", object: { metric: { name: "average" }, target: { type: "AverageValue", averageValue: "4" } } },
      { type: "FutureMetric" },
      { type: 4 },
    ], behavior: null },
    status: { currentMetrics: [
      { type: "Resource", resource: { name: "memory", current: { averageValue: "8" } } },
      { type: "Resource", resource: { name: "storage", current: {} } },
      { type: "Pods", pods: { metric: { name: "count" }, current: {} } },
      { type: "External", external: { metric: { name: "none" }, current: { averageValue: "2" } } },
      { type: "Object", object: { metric: { name: "average" }, describedObject: { kind: "Pod", name: "web" },
        current: { averageValue: "4" } } },
    ] },
  };
  const legacy = hpaToV1(sparse);
  assert.equal(legacy.spec?.targetCPUUtilizationPercentage, 0);
  const metrics = JSON.parse(legacy.metadata.annotations?.["autoscaling.alpha.kubernetes.io/metrics"] ?? "null") as unknown[];
  assert.deepEqual(metrics, [
    { type: "External", external: { metricName: "none", metricSelector: { matchLabels: { metric: "external" } }, targetValue: "9" } },
    { type: "Object", object: { metricName: "average", targetValue: "0", averageValue: "4" } },
    { type: "FutureMetric" },
    { type: 4 },
  ]);
  const currentMetrics = JSON.parse(legacy.metadata.annotations?.["autoscaling.alpha.kubernetes.io/current-metrics"] ?? "null") as unknown[];
  assert.deepEqual(currentMetrics, [
    { type: "Resource", resource: { name: "memory", currentAverageValue: "8" } },
    { type: "Resource", resource: { name: "storage", currentAverageValue: "0" } },
    { type: "Pods", pods: { metricName: "count", currentAverageValue: "0" } },
    { type: "External", external: { metricName: "none", currentValue: "0", currentAverageValue: "2" } },
    { type: "Object", object: { metricName: "average", target: { kind: "Pod", name: "web" }, currentValue: "0", averageValue: "4" } },
  ]);

  const malformed: KubernetesObject = { apiVersion: "autoscaling/v1", kind: "HorizontalPodAutoscaler",
    metadata: { name: "malformed", annotations: { "autoscaling.alpha.kubernetes.io/metrics": "invalid",
      "autoscaling.alpha.kubernetes.io/behavior": "[]", "autoscaling.alpha.kubernetes.io/current-metrics": "{}",
      "autoscaling.alpha.kubernetes.io/conditions": "null" } }, spec: { targetCPUUtilizationPercentage: null } };
  const defaulted = hpaToV2(malformed);
  assert.deepEqual(defaulted.spec?.metrics, [{ type: "Resource", resource: { name: "cpu", target: {
    type: "Utilization", averageUtilization: 80,
  } } }]);
  assert.equal(defaulted.metadata.annotations, undefined);

  const withoutMetrics: KubernetesObject = { apiVersion: "autoscaling/v2", kind: "HorizontalPodAutoscaler",
    metadata: { name: "without-metrics" }, spec: { metrics: "invalid" as unknown as [] }, status: { currentMetrics: "invalid" as unknown as [] } };
  const v1WithoutMetrics = hpaToV1(withoutMetrics);
  assert.equal(v1WithoutMetrics.metadata.annotations, undefined);
  assert.deepEqual(v1WithoutMetrics.spec, {});
  assert.deepEqual(v1WithoutMetrics.status, {});
  assert.equal(hpaToV1({ apiVersion: "autoscaling/v2", kind: "HorizontalPodAutoscaler", metadata: { name: "no-status" }, spec: {} }).status, undefined);
});
