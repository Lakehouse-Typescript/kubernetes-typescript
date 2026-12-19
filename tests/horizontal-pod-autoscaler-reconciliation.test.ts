import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry, type ResourceDefinition } from "../src/api/resources.js";
import type { KubernetesObject } from "../src/api/types.js";
import { HorizontalPodAutoscalerController } from "../src/cluster/horizontal-pod-autoscaler-controller.js";
import { MemoryObjectStore } from "../src/storage/memory-object-store.js";

async function fixture(options: ConstructorParameters<typeof HorizontalPodAutoscalerController>[2] = {}) {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const autoscalers = registry.getByPlural("horizontalpodautoscalers", "autoscaling", "v2")!;
  const deployments = registry.getByPlural("deployments", "apps", "v1")!;
  const pods = registry.getByPlural("pods")!;
  const usage = new Map([["web-0", "200m"], ["web-1", "200m"]]);
  const controller = new HorizontalPodAutoscalerController(store, registry, {
    tolerance: 0, cpuInitializationPeriodMs: 0, downscaleStabilizationWindowMs: 0,
    onPodMetrics: async (selected) => new Map(selected.flatMap((pod) => {
      const value = usage.get(pod.metadata.name!);
      return value === undefined ? [] : [["test/" + pod.metadata.name, {
        apiVersion: "metrics.k8s.io/v1beta1", kind: "PodMetrics", metadata: pod.metadata,
        containers: [{ name: "app", usage: { cpu: value } }],
      } satisfies KubernetesObject] as const];
    })), ...options,
  });
  const internal = controller as unknown as {
    reconcileOne(resource: ResourceDefinition, object: KubernetesObject): Promise<void>;
    recordFailure(resource: ResourceDefinition, object: KubernetesObject, error: unknown): Promise<void>;
  };
  await store.create(deployments, { apiVersion: "apps/v1", kind: "Deployment", metadata: { name: "web", namespace: "test" },
    spec: { replicas: 2, selector: { matchLabels: { app: "web" } } }, status: { replicas: 2 } });
  for (const name of ["web-0", "web-1"]) {
    await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "test", labels: { app: "web" } },
      spec: { containers: [{ name: "app", resources: { requests: { cpu: "100m" } } }] },
      status: { phase: "Running", startTime: "2020-01-01T00:00:00Z",
        conditions: [{ type: "Ready", status: "True", lastTransitionTime: "2020-01-01T00:00:01Z" }] } });
  }
  const createAutoscaler = (spec: Record<string, unknown> = {}) => store.create(autoscalers, {
    apiVersion: "autoscaling/v2", kind: "HorizontalPodAutoscaler", metadata: { name: "web", namespace: "test" },
    spec: { scaleTargetRef: { apiVersion: "apps/v1", kind: "Deployment", name: "web" }, minReplicas: 1, maxReplicas: 10, ...spec },
  });
  const getAutoscaler = async () => (await store.get(autoscalers, "test", "web"))!;
  const getDeployment = async () => (await store.get(deployments, "test", "web"))!;
  const reconcile = async () => internal.reconcileOne(autoscalers, await getAutoscaler());
  return { store, autoscalers, deployments, pods, usage, controller, internal, createAutoscaler, getAutoscaler, getDeployment, reconcile };
}

function condition(object: KubernetesObject, type: string) {
  return (object.status?.conditions as Array<{ type: string; status: string; reason: string }>).find((entry) => entry.type === type);
}

test("autoscaling updates the target and observes scale-up policy periods", async (context) => {
  let now = Date.now();
  context.mock.method(Date, "now", () => now);
  const f = await fixture();
  try {
    await f.createAutoscaler({ behavior: { scaleUp: { selectPolicy: "Min", policies: [
      { type: "Pods", value: 1, periodSeconds: 60 }, { type: "Percent", value: 100, periodSeconds: 60 },
    ] } } });
    await f.reconcile();
    assert.equal((await f.getDeployment()).spec?.replicas, 3);
    let status = await f.getAutoscaler();
    assert.equal(status.status?.currentReplicas, 2);
    assert.equal(status.status?.desiredReplicas, 3);
    assert.equal(condition(status, "ScalingLimited")?.reason, "ScaleUpLimit");
    assert.equal(condition(status, "ScalingActive")?.status, "True");
    await f.reconcile();
    assert.equal((await f.getDeployment()).spec?.replicas, 3);
    now += 60_001;
    await f.reconcile();
    assert.equal((await f.getDeployment()).spec?.replicas, 4);
    status = await f.getAutoscaler();
    assert.equal(status.status?.desiredReplicas, 4);
  } finally { await f.store.close(); }
});

test("autoscaling uses available metrics for increases and records failures for decreases", async () => {
  const f = await fixture({ onMetricApiRequest: async () => { throw new Error("metrics unavailable"); } });
  const metrics = [
    { type: "Resource", resource: { name: "cpu", target: { type: "Utilization", averageUtilization: 80 } } },
    { type: "External", external: { metric: { name: "queue" }, target: { type: "Value", value: "10" } } },
  ];
  try {
    await f.createAutoscaler({ metrics });
    await f.reconcile();
    assert.equal((await f.getDeployment()).spec?.replicas, 4);
    assert.match(String(condition(await f.getAutoscaler(), "ScalingActive")?.status), /True/);
    f.usage.set("web-0", "10m");
    f.usage.set("web-1", "10m");
    const autoscaler = await f.getAutoscaler();
    await assert.rejects(f.reconcile(), asyncError => asyncError instanceof Error && /invalid metrics/.test(asyncError.message));
    await f.internal.recordFailure(f.autoscalers, autoscaler, await f.reconcile().catch((error: unknown) => error));
    assert.equal((await f.getDeployment()).spec?.replicas, 4);
    assert.equal(condition(await f.getAutoscaler(), "ScalingActive")?.status, "False");
  } finally { await f.store.close(); }
});

test("autoscaling respects manual scale-to-zero and replica bounds", async () => {
  const f = await fixture();
  try {
    await f.createAutoscaler({ minReplicas: 3, maxReplicas: 5 });
    await f.reconcile();
    assert.equal((await f.getDeployment()).spec?.replicas, 3);
    assert.equal(condition(await f.getAutoscaler(), "AbleToScale")?.reason, "SucceededRescale");
    let deployment = await f.getDeployment();
    await f.store.update(f.deployments, { ...deployment, spec: { ...deployment.spec, replicas: 9 } });
    await f.reconcile();
    assert.equal((await f.getDeployment()).spec?.replicas, 5);
    deployment = await f.getDeployment();
    await f.store.update(f.deployments, { ...deployment, spec: { ...deployment.spec, replicas: 0 } });
    await f.reconcile();
    assert.equal((await f.getDeployment()).spec?.replicas, 0);
    assert.equal(condition(await f.getAutoscaler(), "ScalingActive")?.status, "False");
  } finally { await f.store.close(); }
});

test("autoscaling consumes Pod, Object and external average metrics", async () => {
  const requests: Array<[string, string]> = [];
  const f = await fixture({ onMetricApiRequest: async (group, path) => {
    requests.push([group, path]);
    if (path.includes("pods/*")) return { items: [
      { describedObject: { name: "web-0" }, value: "20" }, { describedObject: { name: "web-1" }, value: "20" },
    ] };
    if (group === "custom.metrics.k8s.io") return { value: "60" };
    return { items: [{ value: "20" }, { value: "40" }] };
  } });
  const metrics = [
    { type: "Pods", pods: { metric: { name: "requests", selector: { matchLabels: { zone: "a" } } }, target: { averageValue: "10" } } },
    { type: "Object", object: { metric: { name: "requests" }, describedObject: { apiVersion: "v1", kind: "Namespace", name: "test" },
      target: { type: "AverageValue", averageValue: "10" } } },
    { type: "External", external: { metric: { name: "queue" }, target: { type: "AverageValue", averageValue: "10" } } },
  ];
  try {
    await f.createAutoscaler({ metrics, behavior: { scaleUp: { policies: [{ type: "Pods", value: 10, periodSeconds: 60 }] } } });
    await f.reconcile();
    assert.equal((await f.getDeployment()).spec?.replicas, 6);
    assert.equal((await f.getAutoscaler()).status?.desiredReplicas, 6);
    assert.deepEqual(((await f.getAutoscaler()).status?.currentMetrics as Array<{ type: string }>).map((entry) => entry.type),
      ["Pods", "Object", "External"]);
    assert.ok(requests.some(([group, path]) => group === "custom.metrics.k8s.io" && path.includes("metricLabelSelector=zone%3Da")));
    assert.ok(requests.some(([, path]) => path.includes("/metrics/requests")));
    assert.ok(requests.some(([group, path]) => group === "external.metrics.k8s.io" && path.endsWith("/queue")));
  } finally { await f.store.close(); }
});

test("external metrics can scale to zero and back when enabled", async () => {
  let value = "0";
  const f = await fixture({ scaleToZero: true, onMetricApiRequest: async () => ({ items: [{ value }] }) });
  try {
    await f.createAutoscaler({ minReplicas: 0, metrics: [
      { type: "External", external: { metric: { name: "queue" }, target: { type: "Value", value: "10" } } },
    ], behavior: { scaleDown: { stabilizationWindowSeconds: 0 } } });
    await f.reconcile();
    assert.equal((await f.getDeployment()).spec?.replicas, 0);
    assert.equal(condition(await f.getAutoscaler(), "ScaledToZero")?.status, "True");
    value = "20";
    await f.reconcile();
    assert.equal((await f.getDeployment()).spec?.replicas, 2);
    assert.equal(condition(await f.getAutoscaler(), "ScaledToZero")?.status, "False");
  } finally { await f.store.close(); }
});

test("missing Pod metrics dampen scaling and missing requests are reported", async () => {
  const f = await fixture();
  try {
    await f.createAutoscaler();
    f.usage.delete("web-1");
    await f.reconcile();
    assert.equal((await f.getDeployment()).spec?.replicas, 3);
    f.usage.set("web-0", "10m");
    await f.reconcile();
    assert.equal((await f.getDeployment()).spec?.replicas, 2);
    const pod = (await f.store.get(f.pods, "test", "web-1"))!;
    await f.store.update(f.pods, { ...pod, spec: { containers: [{ name: "app" }] } });
    await assert.rejects(f.reconcile(), /missing cpu request/);
  } finally { await f.store.close(); }
});
