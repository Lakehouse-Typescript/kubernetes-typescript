import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../src/api/resources.js";
import type { KubernetesObject } from "../src/api/types.js";
import { HorizontalPodAutoscalerController } from "../src/cluster/horizontal-pod-autoscaler-controller.js";
import { MemoryObjectStore } from "../src/storage/memory-object-store.js";

type MetricResult = { desiredReplicas: number; currentMetric: Record<string, unknown> };
type ControllerInternals = {
  calculateMetric(
    metric: Record<string, unknown>,
    pods: KubernetesObject[],
    podMetrics: Map<string, KubernetesObject>,
    currentReplicas: number,
    statusReplicas: number,
    namespace: string,
    selectorText: string,
    tolerances: { up: { numerator: bigint; denominator: bigint }; down: { numerator: bigint; denominator: bigint } },
  ): Promise<MetricResult | undefined>;
};

function fixture(options: ConstructorParameters<typeof HorizontalPodAutoscalerController>[2] = {}) {
  const store = new MemoryObjectStore();
  const controller = new HorizontalPodAutoscalerController(store, new ResourceRegistry(), options) as
    HorizontalPodAutoscalerController & ControllerInternals;
  const tolerances = { up: { numerator: 0n, denominator: 1n }, down: { numerator: 0n, denominator: 1n } };
  return { store, controller, tolerances };
}

test("HPA utilization accounts for pod requests, both init-container modes and overhead", async () => {
  const f = fixture();
  try {
    const pod: KubernetesObject = {
      apiVersion: "v1",
      kind: "Pod",
      metadata: { namespace: "test", name: "worker" },
      spec: {
        resources: { requests: { cpu: "250m" } },
        containers: [null, { name: "app", resources: { requests: { "example.com/gpu": "1" } } }],
        initContainers: [
          { name: "sidecar", restartPolicy: "Always", resources: { requests: { "example.com/gpu": "200m" } } },
          { name: "setup", resources: { requests: { "example.com/gpu": "500m" } } },
        ],
        overhead: { "example.com/gpu": "100m" },
      },
      status: { phase: "Running" },
    };
    const metrics: KubernetesObject = {
      apiVersion: "metrics.k8s.io/v1beta1",
      kind: "PodMetrics",
      metadata: { namespace: "test", name: "worker" },
      containers: [null, { name: "app", usage: { "example.com/gpu": "600m" } }],
    };
    const result = await f.controller.calculateMetric({ type: "Resource", resource: {
      name: "example.com/gpu", target: { type: "Utilization", averageUtilization: 80 },
    } }, [pod], new Map([["test/worker", metrics]]), 2, 2, "test", "app=worker", f.tolerances);

    assert.equal(result?.desiredReplicas, 1);
    assert.deepEqual(result?.currentMetric, { type: "Resource", resource: {
      name: "example.com/gpu", current: { averageValue: "600m", averageUtilization: 46 },
    } });
  } finally {
    await f.store.close();
  }
});

test("HPA metric calculations cap zero-replica recommendations and reject unusable CPU samples", async () => {
  const f = fixture({ onMetricApiRequest: async () => ({ items: [{ value: "999999999999999999999999" }] }) });
  try {
    const recommendation = await f.controller.calculateMetric({ type: "External", external: {
      metric: { name: "queue" }, target: { type: "Value", value: "1" },
    } }, [], new Map(), 0, 0, "test", "", f.tolerances);
    assert.equal(recommendation?.desiredReplicas, Number.MAX_SAFE_INTEGER);

    const pod: KubernetesObject = {
      apiVersion: "v1", kind: "Pod", metadata: { namespace: "test", name: "worker" },
      spec: { containers: [{ name: "app", resources: { requests: { cpu: "100m" } } }] },
      status: { phase: "Running", startTime: "invalid", conditions: [{ type: "Ready", status: "True" }] },
    };
    const samples = new Map<string, KubernetesObject>([["test/worker", {
      apiVersion: "metrics.k8s.io/v1beta1", kind: "PodMetrics", metadata: pod.metadata,
      timestamp: "invalid", window: "invalid", containers: [{ name: "app", usage: { cpu: "10m" } }],
    }]]);
    await assert.rejects(f.controller.calculateMetric({ type: "Resource", resource: {
      name: "cpu", target: { type: "AverageValue", averageValue: "10m" },
    } }, [pod], samples, 1, 1, "test", "app=worker", f.tolerances), /resource metrics are unavailable/);
  } finally {
    await f.store.close();
  }
});

test("HPA Pod metrics preserve scale-up pressure with pending Pods and reject malformed provider responses", async () => {
  let response: unknown = { items: [{ describedObject: { name: "worker" }, value: "30" }] };
  const f = fixture({ onMetricApiRequest: async () => response });
  const running: KubernetesObject = {
    apiVersion: "v1", kind: "Pod", metadata: { namespace: "test", name: "worker" }, status: { phase: "Running" },
  };
  const pending: KubernetesObject = {
    apiVersion: "v1", kind: "Pod", metadata: { namespace: "test", name: "waiting" }, status: { phase: "Pending" },
  };
  const podsMetric = { type: "Pods", pods: { metric: { name: "requests" }, target: { averageValue: "10" } } };

  try {
    const recommendation = await f.controller.calculateMetric(
      podsMetric, [running, pending], new Map(), 2, 2, "test", "app=worker", f.tolerances,
    );
    assert.equal(recommendation?.desiredReplicas, 3);
    assert.deepEqual(recommendation?.currentMetric, {
      type: "Pods", pods: { metric: { name: "requests" }, current: { averageValue: "30" } },
    });

    response = undefined;
    await assert.rejects(f.controller.calculateMetric(
      podsMetric, [running], new Map(), 2, 2, "test", "app=worker", f.tolerances,
    ), /returned no values/);

    response = { items: "not-an-array" };
    await assert.rejects(f.controller.calculateMetric({ type: "External", external: {
      metric: { name: "queue" }, target: { type: "Value", value: "10" },
    } }, [], new Map(), 2, 2, "test", "", f.tolerances), /returned no values/);

    response = null;
    await assert.rejects(f.controller.calculateMetric({ type: "Object", object: {
      metric: { name: "requests" }, describedObject: { apiVersion: "v1", kind: "Namespace", name: "test" },
      target: { type: "Value", value: "10" },
    } }, [], new Map(), 2, 2, "test", "", f.tolerances), /exactly one Object metric/);
  } finally {
    await f.store.close();
  }
});
