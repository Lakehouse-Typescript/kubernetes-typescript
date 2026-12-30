import assert from "node:assert/strict";
import test from "node:test";
import { validateHpaSpec, validateHpaStatus } from "../../../src/api/hpa-validation.js";
import type { KubernetesObject } from "../../../src/api/types.js";

function hpa(spec: Record<string, unknown>, status?: Record<string, unknown>): KubernetesObject {
  return { apiVersion: "autoscaling/v2", kind: "HorizontalPodAutoscaler", metadata: { name: "web", namespace: "default" },
    spec: { scaleTargetRef: { apiVersion: "apps/v1", kind: "Deployment", name: "web" }, minReplicas: 1, maxReplicas: 10, ...spec },
    ...(status === undefined ? {} : { status }) };
}

test("HPA accepts each metric source and valid scaling policies", () => {
  const object = hpa({ minReplicas: 0, metrics: [
    { type: "Resource", resource: { name: "cpu", target: { type: "Utilization", averageUtilization: 80 } } },
    { type: "ContainerResource", containerResource: { name: "memory", container: "app", target: { type: "AverageValue", averageValue: "128Mi" } } },
    { type: "Pods", pods: { metric: { name: "requests" }, target: { type: "AverageValue", averageValue: "10" } } },
    { type: "Object", object: { metric: { name: "requests" }, describedObject: { apiVersion: "v1", kind: "Service", name: "web" },
      target: { type: "Value", value: "10" } } },
    { type: "External", external: { metric: { name: "queue" }, target: { type: "AverageValue", averageValue: "10" } } },
  ], behavior: { scaleUp: { stabilizationWindowSeconds: 0, selectPolicy: "Max", policies: [{ type: "Pods", value: 2, periodSeconds: 60 }] },
    scaleDown: { stabilizationWindowSeconds: 300, selectPolicy: "Min", policies: [{ type: "Percent", value: 20, periodSeconds: 60 }] } } });
  assert.deepEqual(validateHpaSpec(object, undefined, true), []);
  assert.ok(validateHpaSpec(object, undefined, false).some((cause) => cause.field === "spec.minReplicas"));
});

test("HPA reports invalid sources, replica bounds and scaling rules", () => {
  const object = hpa({ minReplicas: 0, maxReplicas: -1, scaleTargetRef: { kind: "", name: "../web" }, metrics: [
    { type: "Unknown", resource: {} },
    { type: "ContainerResource", containerResource: { name: "invalid", container: "Bad Name", target: {
      type: "Utilization", averageUtilization: 0, averageValue: "-1",
    } } },
    { type: "External", external: { metric: {}, target: { type: "Value", value: "1", averageValue: "2" } } },
    { type: "Pods", pods: { metric: {}, target: {} } },
  ], behavior: { scaleUp: { stabilizationWindowSeconds: 3601, selectPolicy: "Other", policies: [
    { type: "Other", value: 0, periodSeconds: 1801 },
  ] }, scaleDown: { policies: [] } } });
  const fields = validateHpaSpec(object, undefined, true).map((cause) => cause.field);
  for (const field of ["spec.maxReplicas", "spec.scaleTargetRef.kind", "spec.scaleTargetRef.name", "spec.scaleTargetRef.apiVersion",
    "spec.metrics[0].type", "spec.metrics[0].resource", "spec.metrics[1].containerResource.name",
    "spec.metrics[1].containerResource.container", "spec.metrics[1].containerResource.target.averageUtilization",
    "spec.metrics[1].containerResource.target.averageValue", "spec.metrics[2].external.metric.name",
    "spec.metrics[2].external.target.value", "spec.metrics[3].pods.target.averageValue",
    "spec.behavior.scaleUp.stabilizationWindowSeconds", "spec.behavior.scaleUp.selectPolicy",
    "spec.behavior.scaleUp.policies[0].type", "spec.behavior.scaleUp.policies[0].value",
    "spec.behavior.scaleUp.policies[0].periodSeconds", "spec.behavior.scaleDown.policies"]) assert.ok(fields.includes(field), field);
  assert.ok(validateHpaSpec(hpa({ minReplicas: 0, metrics: [] }), undefined, true)
    .some((cause) => cause.field === "spec.metrics"));
});

test("HPA status rejects negative replica counts and observed generations", () => {
  const object = hpa({}, { currentReplicas: -1, desiredReplicas: 0, conditions: [{ observedGeneration: -1 }, { observedGeneration: 3 }] });
  assert.deepEqual(validateHpaStatus(object).map((cause) => cause.field), ["status.currentReplicas", "status.conditions[0].observedGeneration"]);
});
