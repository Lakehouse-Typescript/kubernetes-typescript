import assert from "node:assert/strict";
import test from "node:test";
import { milliQuantityString } from "../../../src/api/quantity-string.js";
import { ResourceRegistry, type ResourceDefinition } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { HorizontalPodAutoscalerController } from "../../../src/cluster/horizontal-pod-autoscaler-controller.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

async function reconciledStatus(options: {
  metrics: Array<Record<string, unknown>>;
  replicas?: number;
  usage?: Record<string, string>;
  external?: string;
}): Promise<{ currentMetrics: unknown; conditions: Array<{ type: string; reason: string }> }> {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const autoscalers = registry.getByPlural("horizontalpodautoscalers", "autoscaling", "v2")!;
  const deployments = registry.getByPlural("deployments", "apps", "v1")!, pods = registry.getByPlural("pods")!;
  const replicas = options.replicas ?? 1;
  const metadata = { name: "web", namespace: "test" };
  try {
    await store.create(deployments, { apiVersion: "apps/v1", kind: "Deployment", metadata,
      spec: { replicas, selector: { matchLabels: { app: "web" } } }, status: { replicas } });
    for (let index = 0; index < replicas; index++) {
      await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "web-" + index, namespace: "test", labels: { app: "web" } },
        spec: { containers: [{ name: "app", resources: { requests: { cpu: "100m", memory: "128Mi" } } }] },
        status: { phase: "Running", startTime: "2020-01-01T00:00:00Z",
          conditions: [{ type: "Ready", status: "True", lastTransitionTime: "2020-01-01T00:00:01Z" }] } });
    }
    const autoscaler = await store.create(autoscalers, { apiVersion: "autoscaling/v2", kind: "HorizontalPodAutoscaler", metadata,
      spec: { minReplicas: 1, maxReplicas: 10, scaleTargetRef: { apiVersion: "apps/v1", kind: "Deployment", name: "web" },
        metrics: options.metrics } });
    const controller = new HorizontalPodAutoscalerController(store, registry, {
      onPodMetrics: async (selected) => new Map(selected.map((pod) => ["test/" + pod.metadata.name, {
        apiVersion: "metrics.k8s.io/v1", kind: "PodMetrics", metadata: pod.metadata,
        containers: [{ name: "app", usage: options.usage ?? {} }],
      }])),
      onMetricApiRequest: async () => ({ items: options.external === undefined ? [] : [{ value: options.external }] }),
      onError: () => {},
    }) as unknown as {
      reconcileOne(resource: ResourceDefinition, object: KubernetesObject): Promise<void>;
      recordFailure(resource: ResourceDefinition, object: KubernetesObject, error: unknown): Promise<void>;
    };
    await controller.reconcileOne(autoscalers, autoscaler)
      .catch((error: unknown) => controller.recordFailure(autoscalers, autoscaler, error));
    return (await store.get(autoscalers, "test", "web"))!.status as Awaited<ReturnType<typeof reconciledStatus>>;
  } finally { await store.close(); }
}

const resourceMetric = (name: string, target: Record<string, unknown>) => ({ type: "Resource", resource: { name, target } });
const externalMetric = (value: string) => ({ type: "External", external: { metric: { name: "queue" }, target: { type: "Value", value } } });
const halfOfRequest = { type: "Utilization", averageUtilization: 50 };

test("autoscaler status reports memory in binary units and other metrics in decimal units", async () => {
  const status = await reconciledStatus({
    metrics: [resourceMetric("memory", halfOfRequest), resourceMetric("cpu", halfOfRequest), externalMetric("5k")],
    usage: { memory: "64Mi", cpu: "50m" }, external: "5000",
  });
  assert.deepEqual(status.currentMetrics, [
    { type: "Resource", resource: { name: "memory", current: { averageValue: "64Mi", averageUtilization: 50 } } },
    { type: "Resource", resource: { name: "cpu", current: { averageValue: "50m", averageUtilization: 50 } } },
    { type: "External", external: { metric: { name: "queue" }, current: { value: "5k" } } },
  ]);
});

test("autoscaler status keeps an empty slot for each failed metric", async () => {
  const memory = { type: "Resource", resource: { name: "memory", current: { averageValue: "64Mi", averageUtilization: 50 } } };
  const partial = await reconciledStatus({
    metrics: [resourceMetric("cpu", halfOfRequest), resourceMetric("memory", halfOfRequest)], usage: { memory: "64Mi" },
  });
  assert.deepEqual(partial.currentMetrics, [{ type: "" }, memory]);
  assert.equal(partial.conditions.find((entry) => entry.type === "ScalingActive")?.reason, "ValidMetricFound");
  const failed = await reconciledStatus({ metrics: [externalMetric("5"), resourceMetric("cpu", halfOfRequest)] });
  assert.deepEqual(failed.currentMetrics, [{ type: "" }, { type: "" }]);
  assert.equal(failed.conditions.find((entry) => entry.type === "ScalingActive")?.reason, "FailedGetExternalMetric");
});

test("autoscaler with a target scaled to zero reports only that scaling is disabled", async () => {
  const status = await reconciledStatus({ metrics: [resourceMetric("cpu", halfOfRequest)], replicas: 0 });
  assert.deepEqual(status.conditions.map((entry) => entry.type + "=" + entry.reason),
    ["AbleToScale=SucceededGetScale", "ScalingActive=ScalingDisabled"]);
});

test("milli quantities use the canonical form of the requested format", () => {
  assert.deepEqual([0n, 1_500n, 5_000_000n, -2_000n].map((value) => milliQuantityString(value)), ["0", "1500m", "5k", "-2"]);
  // Below 1Ki, and for fractional bytes, Go falls back to decimal units.
  assert.deepEqual([1_023_000n, 1_024_000n, 1_024_500n].map((value) => milliQuantityString(value, "BinarySI")),
    ["1023", "1Ki", "1024500m"]);
});
