import assert from "node:assert/strict";
import test from "node:test";
import { validateHpaSpec, validateHpaStatus } from "../../../src/api/hpa-validation.js";
import type { KubernetesObject } from "../../../src/api/types.js";

function hpa(spec: unknown, apiVersion = "autoscaling/v2", status?: unknown): KubernetesObject {
  return {
    apiVersion,
    kind: "HorizontalPodAutoscaler",
    metadata: { name: "web", namespace: "default" },
    spec: spec as Record<string, unknown> | undefined,
    ...(status === undefined ? {} : { status: status as Record<string, unknown> }),
  };
}

test("HPA accepts legacy versions and retains compatible references during updates", () => {
  const legacy = hpa({
    scaleTargetRef: { apiVersion: "apps/v1", kind: "Deployment", name: "web" },
    minReplicas: 1,
    maxReplicas: 4,
    targetCPUUtilizationPercentage: 75,
  }, "autoscaling/v1");
  assert.deepEqual(validateHpaSpec(legacy, undefined, false), []);
  assert.deepEqual(validateHpaStatus(hpa({}, "autoscaling/v1", { currentReplicas: 1, conditions: [] })), []);

  const current = hpa({
    scaleTargetRef: { apiVersion: "broken", kind: "Custom", name: "widget" },
    maxReplicas: 3,
    metrics: [{ type: "Object", object: {
      describedObject: { apiVersion: "broken", kind: "Custom", name: "widget" },
      metric: { name: "requests" },
      target: { type: "Value", value: "2" },
    } }],
  });
  const previous = hpa({
    scaleTargetRef: { apiVersion: "broken", kind: "Custom", name: "old-widget" },
    metrics: [{ type: "Object", object: { describedObject: { apiVersion: "broken", kind: "Custom", name: "widget" } } }],
  });
  assert.deepEqual(validateHpaSpec(current, previous, false), []);
  const badPrevious = hpa({ metrics: [] });
  assert.ok(validateHpaSpec(current, badPrevious, false).some((cause) => cause.field === "spec.scaleTargetRef.apiVersion"));
});

test("HPA validates malformed metric shapes, group versions and scaling policies", () => {
  const value = hpa({
    minReplicas: "many",
    maxReplicas: 1,
    scaleTargetRef: { apiVersion: 3, kind: 4, name: 5 },
    metrics: [
      {},
      { type: "Resource", resource: "not-an-object" },
      { type: "Resource", resource: { name: null, target: { type: "Unknown", value: "0", averageValue: "bad" } } },
      { type: "Resource" },
      { type: "Resource", resource: { name: 5, target: { type: "Value" } } },
      { type: "ContainerResource", containerResource: {
        name: "requests.cpu", container: "Bad Name", target: { type: "AverageValue", averageValue: "1" },
      } },
      { type: "ContainerResource", containerResource: {
        name: "a/b/c", container: "", target: { type: "AverageValue", averageValue: "1" },
      } },
      { type: "ContainerResource", containerResource: {
        name: "example.com/cpu", container: "app", target: { type: "Value" },
      } },
      { type: "ContainerResource", containerResource: {
        name: "kubernetes.io/cpu", container: "app", target: { type: "AverageValue", averageValue: "1" },
      } },
      { type: "Object", object: {
        metric: { name: "" }, describedObject: { apiVersion: "v1/", kind: "", name: "../bad" }, target: { type: "Value" },
      } },
      { type: "External", external: { metric: {}, target: { type: "AverageValue", averageValue: "0" } } },
      { type: "Pods", pods: { metric: { name: "pods" }, target: { type: "Utilization" } } },
    ],
    behavior: {
      scaleUp: null,
      scaleDown: { stabilizationWindowSeconds: -1, selectPolicy: "bad", policies: [
        null,
        { type: "Percent", value: 1, periodSeconds: 1 },
        { type: "Pods", value: 1, periodSeconds: 1801 },
      ] },
    },
  });
  const causes = validateHpaSpec(value, undefined, true);
  const fields = causes.map((cause) => cause.field);
  for (const field of [
    "spec.minReplicas", "spec.scaleTargetRef.kind", "spec.scaleTargetRef.name",
    "spec.scaleTargetRef.apiVersion", "spec.metrics[0].type", "spec.metrics[1].resource",
    "spec.metrics[2].resource.name", "spec.metrics[2].resource.target.type", "spec.metrics[2].resource.target.value",
    "spec.metrics[3].resource", "spec.metrics[4].resource.name", "spec.metrics[4].resource.target.averageUtilization",
    "spec.metrics[5].containerResource.name", "spec.metrics[5].containerResource.container",
    "spec.metrics[6].containerResource.name", "spec.metrics[6].containerResource.container",
    "spec.metrics[7].containerResource.target.averageUtilization",
    "spec.metrics[9].object.metric.name", "spec.metrics[9].object.describedObject.apiVersion",
    "spec.metrics[9].object.describedObject.kind", "spec.metrics[9].object.describedObject.name",
    "spec.metrics[9].object.target.averageValue", "spec.metrics[10].external.metric.name",
    "spec.metrics[10].external.target.averageValue", "spec.metrics[11].pods.target.averageValue",
    "spec.behavior.scaleDown.stabilizationWindowSeconds", "spec.behavior.scaleDown.selectPolicy",
    "spec.behavior.scaleDown.policies[0].type", "spec.behavior.scaleDown.policies[0].value",
    "spec.behavior.scaleDown.policies[0].periodSeconds",
  ]) assert.ok(fields.includes(field), field);
  assert.ok(validateHpaSpec(hpa({
    maxReplicas: 5,
    scaleTargetRef: { apiVersion: "apps/v1", kind: "Deployment", name: "web" },
    behavior: { scaleUp: "malformed" },
  }), undefined, false).some((cause) => cause.field === "spec.behavior.scaleUp"));
  assert.ok(validateHpaSpec(hpa({
    minReplicas: 5,
    maxReplicas: 3,
    scaleTargetRef: { apiVersion: "apps/v1", kind: "Deployment", name: "web" },
  }), undefined, false).some((cause) => cause.field === "spec.maxReplicas"));
});

test("HPA status handles malformed counters, conditions and status records", () => {
  const value = hpa({}, "autoscaling/v2", {
    currentReplicas: "1",
    desiredReplicas: -1,
    conditions: [null, { observedGeneration: 1.5 }, { observedGeneration: -1 }, { observedGeneration: 0 }],
  });
  assert.deepEqual(validateHpaStatus(value).map((cause) => cause.field), [
    "status.currentReplicas", "status.desiredReplicas", "status.conditions[1].observedGeneration", "status.conditions[2].observedGeneration",
  ]);
  assert.deepEqual(validateHpaStatus(hpa({}, "autoscaling/v2", { conditions: "malformed" })), []);
  assert.deepEqual(validateHpaSpec(hpa(undefined), undefined, false).map((cause) => cause.field), [
    "spec.maxReplicas", "spec.scaleTargetRef.kind", "spec.scaleTargetRef.name", "spec.scaleTargetRef.apiVersion",
  ]);
});
