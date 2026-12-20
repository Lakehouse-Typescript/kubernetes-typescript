import assert from "node:assert/strict";
import test from "node:test";
import { defaultFlowControlObject } from "../src/api/flowcontrol-defaults.js";
import { defaultHorizontalPodAutoscaler } from "../src/api/hpa-defaults.js";
import type { KubernetesObject } from "../src/api/types.js";

function object(apiVersion: string, kind: string, spec?: Record<string, unknown>): KubernetesObject {
  return { apiVersion, kind, metadata: { name: "example" }, ...(spec === undefined ? {} : { spec }) };
}

test("flow control defaults distinguish zero-valued integers from pointer fields", () => {
  const schema = object("flowcontrol.apiserver.k8s.io/v1", "FlowSchema", { matchingPrecedence: 0 });
  defaultFlowControlObject(schema, "flowcontrol.apiserver.k8s.io", schema.kind);
  assert.equal(schema.spec?.matchingPrecedence, 1000);
  const level = object(schema.apiVersion, "PriorityLevelConfiguration", {
    exempt: { nominalConcurrencyShares: 0 }, limited: { nominalConcurrencyShares: 0,
      limitResponse: { type: "Queue", queuing: { handSize: 0, queues: 0, queueLengthLimit: 0 } } },
  });
  defaultFlowControlObject(level, "flowcontrol.apiserver.k8s.io", level.kind);
  assert.deepEqual(level.spec?.exempt, { nominalConcurrencyShares: 0, lendablePercent: 0 });
  assert.deepEqual(level.spec?.limited, { nominalConcurrencyShares: 0, lendablePercent: 0,
    limitResponse: { type: "Queue", queuing: { handSize: 8, queues: 64, queueLengthLimit: 50 } } });
  const other = object("example.com/v1", "FlowSchema", {});
  defaultFlowControlObject(other, "example.com", other.kind);
  assert.deepEqual(other.spec, {});
});

test("autoscaler defaults preserve explicit scaling policies and version behavior", () => {
  const current = object("autoscaling/v2", "HorizontalPodAutoscaler", { minReplicas: 0, metrics: [], behavior: {
    scaleUp: { selectPolicy: "Min" }, scaleDown: { stabilizationWindowSeconds: 60 },
  } });
  defaultHorizontalPodAutoscaler(current);
  assert.equal(current.spec?.minReplicas, 0);
  assert.deepEqual(current.spec?.metrics, [{ type: "Resource", resource: { name: "cpu", target: { type: "Utilization", averageUtilization: 80 } } }]);
  assert.deepEqual(current.spec?.behavior, {
    scaleUp: { selectPolicy: "Min", stabilizationWindowSeconds: 0, policies: [
      { type: "Pods", value: 4, periodSeconds: 15 }, { type: "Percent", value: 100, periodSeconds: 15 },
    ] },
    scaleDown: { selectPolicy: "Max", stabilizationWindowSeconds: 60, policies: [{ type: "Percent", value: 100, periodSeconds: 15 }] },
  });
  const older = object("autoscaling/v1", "HorizontalPodAutoscaler", {});
  defaultHorizontalPodAutoscaler(older);
  assert.deepEqual(older.spec, { minReplicas: 1 });
  const explicit = object("autoscaling/v2", "HorizontalPodAutoscaler", { metrics: [{ type: "External" }], behavior: { scaleUp: "invalid" } });
  defaultHorizontalPodAutoscaler(explicit);
  assert.deepEqual(explicit.spec?.metrics, [{ type: "External" }]);
  assert.equal((explicit.spec?.behavior as { scaleUp: unknown }).scaleUp, "invalid");
  const missingSpec = object("autoscaling/v2", "HorizontalPodAutoscaler");
  defaultHorizontalPodAutoscaler(missingSpec);
  assert.equal(missingSpec.spec, undefined);
});
