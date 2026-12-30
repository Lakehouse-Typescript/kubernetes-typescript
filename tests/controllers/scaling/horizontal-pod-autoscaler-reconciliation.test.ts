import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { ResourceRegistry, type ResourceDefinition } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { HorizontalPodAutoscalerController } from "../../../src/cluster/horizontal-pod-autoscaler-controller.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";
import type { ObjectStore } from "../../../src/storage/object-store.js";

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
    refreshSelectors(objects: KubernetesObject[]): Promise<void>;
    calculateMetric(
      metric: Record<string, unknown>,
      pods: KubernetesObject[],
      podMetrics: Map<string, KubernetesObject>,
      currentReplicas: number,
      statusReplicas: number,
      namespace: string,
      selectorText: string,
      tolerances: {
        up: { numerator: bigint; denominator: bigint };
        down: { numerator: bigint; denominator: bigint };
      },
    ): Promise<unknown>;
    tolerancesForBehavior(value: unknown): {
      up: { numerator: bigint; denominator: bigint };
      down: { numerator: bigint; denominator: bigint };
    };
    applyDefaultBehavior(
      autoscaler: KubernetesObject,
      currentReplicas: number,
      recommendation: number,
      behaviorValue: unknown,
      minReplicas: number,
      maxReplicas: number,
    ): { replicas: number; stabilized: number; limitReason: string };
    recommendations: Map<string, Array<{ desiredReplicas: number; time: number }>>;
    scalingPolicies(rules: Record<string, unknown>, direction: "up" | "down"): Array<{
      type: "Pods" | "Percent";
      value: number;
      periodSeconds: number;
    }>;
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
  return (object.status?.conditions as Array<{ type: string; status: string; reason: string; message?: string }>).find((entry) => entry.type === type);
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
    { type: "External", external: { metric: { name: "queue", selector: { matchExpressions: [
      null,
      { key: 7, operator: "In", values: ["ignored"] },
      { key: "rack", operator: "In", values: ["b", 7, "a"] },
      { key: "tier", operator: "NotIn", values: ["sandbox"] },
      { key: "region", operator: "Exists" },
      { key: "drain", operator: "DoesNotExist" },
      { key: "ignored", operator: "Other" },
    ] } }, target: { type: "AverageValue", averageValue: "10" } } },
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
    assert.ok(requests.some(([group, path]) => group === "external.metrics.k8s.io" && decodeURIComponent(path).includes("/queue")));
    const externalPath = decodeURIComponent(requests.find(([group]) => group === "external.metrics.k8s.io")?.[1] ?? "")
      .replaceAll("+", " ");
    assert.ok(externalPath.includes("rack in (a,b)"));
    assert.ok(externalPath.includes("tier notin (sandbox)"));
    assert.ok(externalPath.includes("region"));
    assert.ok(externalPath.includes("!drain"));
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

test("missing Pod metrics dampen scaling and missing requests are reported", async (context) => {
  let now = Date.now();
  context.mock.method(Date, "now", () => now);
  const f = await fixture();
  try {
    await f.createAutoscaler();
    f.usage.delete("web-1");
    await f.reconcile();
    assert.equal((await f.getDeployment()).spec?.replicas, 3);
    f.usage.set("web-0", "10m");
    now += 1;
    await f.reconcile();
    assert.equal((await f.getDeployment()).spec?.replicas, 2);
    const pod = (await f.store.get(f.pods, "test", "web-1"))!;
    await f.store.update(f.pods, { ...pod, spec: { containers: [{ name: "app" }] } });
    await assert.rejects(f.reconcile(), /missing cpu request/);
  } finally { await f.store.close(); }
});

test("resource metrics skip terminal Pods and account for pending or missing samples", async () => {
  const f = await fixture();
  const tolerances = { up: { numerator: 0n, denominator: 1n }, down: { numerator: 0n, denominator: 1n } };
  const pod = (name: string, phase: string, deletionTimestamp?: string): KubernetesObject => ({
    apiVersion: "v1",
    kind: "Pod",
    metadata: { name, namespace: "test", ...(deletionTimestamp === undefined ? {} : { deletionTimestamp }) },
    status: { phase },
  });
  const running = pod("running", "Running");
  const metrics = new Map<string, KubernetesObject>([["test/running", {
    apiVersion: "metrics.k8s.io/v1beta1",
    kind: "PodMetrics",
    metadata: { name: "running", namespace: "test" },
    containers: [{ name: "app", usage: { memory: "200Mi" } }],
  }]]);
  try {
    const pending = await f.internal.calculateMetric({ type: "Resource", resource: {
      name: "memory", target: { averageValue: "100Mi" },
    } }, [running, pod("failed", "Failed"), pod("deleting", "Running", "2025-01-01T00:00:00Z"), pod("pending", "Pending")],
    metrics, 2, 2, "test", "", tolerances) as { desiredReplicas: number };
    assert.equal(pending.desiredReplicas, 2);

    const missing = await f.internal.calculateMetric({ type: "Resource", resource: {
      name: "memory", target: { averageValue: "300Mi" },
    } }, [running, pod("no-sample", "Running")], metrics, 2, 2, "test", "", tolerances) as { desiredReplicas: number };
    assert.equal(missing.desiredReplicas, 2);

    const cpuReady: KubernetesObject = {
      apiVersion: "v1", kind: "Pod", metadata: { name: "cpu-ready", namespace: "test" },
      status: { phase: "Running", startTime: "2020-01-01T00:00:00Z",
        conditions: [{ type: "Ready", status: "True", lastTransitionTime: "2020-01-01T00:00:01Z" }] },
    };
    const cpuMissingStart: KubernetesObject = {
      apiVersion: "v1", kind: "Pod", metadata: { name: "cpu-missing-start", namespace: "test" },
      status: { phase: "Running", conditions: [{ type: "Ready", status: "True" }] },
    };
    const cpuMetrics = new Map<string, KubernetesObject>([
      ["test/cpu-ready", {
        apiVersion: "metrics.k8s.io/v1beta1", kind: "PodMetrics", metadata: { name: "cpu-ready", namespace: "test" },
        containers: [{ name: "app", usage: { cpu: "200m" } }], timestamp: "2025-01-01T00:00:00Z", window: "1m",
      }],
      ["test/cpu-missing-start", {
        apiVersion: "metrics.k8s.io/v1beta1", kind: "PodMetrics", metadata: { name: "cpu-missing-start", namespace: "test" },
        containers: [{ name: "app", usage: { cpu: "200m" } }], timestamp: "2025-01-01T00:00:00Z", window: "1m",
      }],
    ]);
    const cpu = await f.internal.calculateMetric({ type: "Resource", resource: {
      name: "cpu", target: { averageValue: "100m" },
    } }, [cpuReady, cpuMissingStart], cpuMetrics, 2, 2, "test", "", tolerances) as { desiredReplicas: number };
    assert.equal(cpu.desiredReplicas, 2);

    const withRestartableInit: KubernetesObject = {
      apiVersion: "v1", kind: "Pod", metadata: { name: "restartable-init", namespace: "test" },
      spec: {
        containers: [{ name: "app", resources: { requests: { cpu: "500m" } } }],
        initContainers: [{ name: "sidecar", restartPolicy: "Always", resources: { requests: { cpu: "100m" } } }],
      },
      status: { phase: "Running", startTime: "2020-01-01T00:00:00Z",
        conditions: [{ type: "Ready", status: "True", lastTransitionTime: "2020-01-01T00:00:01Z" }] },
    };
    const initMetrics = new Map<string, KubernetesObject>([["test/restartable-init", {
      apiVersion: "metrics.k8s.io/v1beta1", kind: "PodMetrics", metadata: { name: "restartable-init", namespace: "test" },
      containers: [{ name: "app", usage: { cpu: "300m" } }],
    }]]);
    const utilization = await f.internal.calculateMetric({ type: "Resource", resource: {
      name: "cpu", target: { averageUtilization: 60 },
    } }, [withRestartableInit], initMetrics, 1, 1, "test", "", tolerances) as { desiredReplicas: number };
    assert.equal(utilization.desiredReplicas, 1);
  } finally { await f.store.close(); }
});

test("scale target references resolve default API versions for built-in workloads", async () => {
  const f = await fixture();
  const resolve = (reference: Record<string, unknown>) =>
    (f.internal as unknown as { scaleTarget(value: Record<string, unknown>): Promise<{ kind: string } | undefined> })
      .scaleTarget(reference);
  try {
    assert.equal((await resolve({ kind: "ReplicationController" }))?.kind, "ReplicationController");
    assert.equal((await resolve({ kind: "Deployment" }))?.kind, "Deployment");
    assert.equal(await resolve({ kind: "Deployment", apiVersion: "apps/v1/extra" }), undefined);
    assert.equal(await resolve({ kind: "" }), undefined);
  } finally { await f.store.close(); }
});

test("utilization targets above 100 percent account for missing Pod samples", async () => {
  const f = await fixture();
  try {
    f.usage.set("web-0", "20m");
    f.usage.delete("web-1");
    await f.createAutoscaler({ metrics: [{ type: "Resource", resource: {
      name: "cpu", target: { type: "Utilization", averageUtilization: 200 },
    } }] });
    await f.reconcile();
    assert.equal((await f.getDeployment()).spec?.replicas, 2);
    assert.deepEqual((await f.getAutoscaler()).status?.currentMetrics, [{ type: "Resource", resource: {
      name: "cpu", current: { averageValue: "20m", averageUtilization: 20 },
    } }]);
    f.usage.set("web-1", "20m");
    await f.reconcile();
    assert.equal((await f.getDeployment()).spec?.replicas, 1);
  } finally { await f.store.close(); }
});

test("pod-level requests and overhead are included in utilization", async () => {
  const f = await fixture();
  try {
    await f.createAutoscaler({ metrics: [{ type: "Resource", resource: { name: "cpu",
      target: { type: "Utilization", averageUtilization: 50 } } }] });
    for (const name of ["web-0", "web-1"]) {
      const pod = (await f.store.get(f.pods, "test", name))!;
      await f.store.update(f.pods, { ...pod, spec: { ...pod.spec, resources: { requests: { cpu: "400m" } },
        overhead: { cpu: "50m" }, initContainers: [{ name: "sidecar", restartPolicy: "Always", resources: { requests: { cpu: "50m" } } },
          { name: "init", resources: { requests: { cpu: "500m" } } }] } });
      f.usage.set(name, "300m");
    }
    await f.reconcile();
    assert.equal((await f.getDeployment()).spec?.replicas, 3);
    const metrics = (await f.getAutoscaler()).status?.currentMetrics as Array<{ resource: { current: { averageUtilization: number } } }>;
    assert.equal(metrics[0]?.resource.current.averageUtilization, 66);
  } finally { await f.store.close(); }
});

test("CPU initialization excludes samples from recently ready Pods", async (context) => {
  const now = Date.parse("2025-06-01T12:00:00Z");
  context.mock.method(Date, "now", () => now);
  const f = await fixture({ cpuInitializationPeriodMs: 300_000, onPodMetrics: async (pods) => new Map(pods.map((pod) => [
    "test/" + pod.metadata.name, { apiVersion: "metrics.k8s.io/v1beta1", kind: "PodMetrics", metadata: pod.metadata,
      timestamp: new Date(now - 5_000).toISOString(), window: "30s", containers: [{ name: "app", usage: { cpu: "200m" } }] },
  ])) });
  try {
    for (const [name, readyAgo] of [["web-0", 60_000], ["web-1", 10_000]] as const) {
      const pod = (await f.store.get(f.pods, "test", name))!;
      await f.store.update(f.pods, { ...pod, status: { phase: "Running", startTime: new Date(now - 120_000).toISOString(),
        conditions: [{ type: "Ready", status: "True", lastTransitionTime: new Date(now - readyAgo).toISOString() }] } });
    }
    await f.createAutoscaler({ metrics: [{ type: "Resource", resource: { name: "cpu",
      target: { type: "Utilization", averageUtilization: 80 } } }] });
    await f.reconcile();
    assert.equal((await f.getDeployment()).spec?.replicas, 3);
  } finally { await f.store.close(); }
});

test("downscale policies account for earlier changes within each period", async (context) => {
  let now = Date.now();
  context.mock.method(Date, "now", () => now);
  const f = await fixture();
  try {
    const target = await f.getDeployment();
    await f.store.update(f.deployments, { ...target, spec: { ...target.spec, replicas: 8 }, status: { replicas: 8 } });
    for (let index = 0; index < 8; index++) {
      const name = "web-" + index;
      if (index >= 2) await f.store.create(f.pods, { apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "test", labels: { app: "web" } },
        spec: { containers: [{ name: "app", resources: { requests: { cpu: "100m" } } }] },
        status: { phase: "Running", startTime: "2020-01-01T00:00:00Z", conditions: [{ type: "Ready", status: "True" }] } });
      f.usage.set(name, "10m");
    }
    await f.createAutoscaler({ behavior: { scaleDown: { stabilizationWindowSeconds: 0, selectPolicy: "Min", policies: [
      { type: "Pods", value: 1, periodSeconds: 60 }, { type: "Percent", value: 50, periodSeconds: 60 },
    ] } } });
    await f.reconcile();
    assert.equal((await f.getDeployment()).spec?.replicas, 7);
    await f.reconcile();
    assert.equal((await f.getDeployment()).spec?.replicas, 7);
    now += 60_001;
    await f.reconcile();
    assert.equal((await f.getDeployment()).spec?.replicas, 6);
  } finally { await f.store.close(); }
});

test("container resource metrics use the named container and report missing requests", async () => {
  const f = await fixture();
  try {
    for (const name of ["web-0", "web-1"]) {
      const pod = (await f.store.get(f.pods, "test", name))!;
      await f.store.update(f.pods, { ...pod, spec: { ...pod.spec, containers: [
        { name: "app", resources: { requests: { cpu: "100m" } } },
        { name: "sidecar", resources: { requests: { cpu: "900m" } } },
      ] } });
    }
    await f.createAutoscaler({ metrics: [{ type: "ContainerResource", containerResource: {
      name: "cpu", container: "app", target: { type: "Utilization", averageUtilization: 80 },
    } }] });
    await f.reconcile();
    assert.equal((await f.getDeployment()).spec?.replicas, 4);
    assert.deepEqual((await f.getAutoscaler()).status?.currentMetrics, [{ type: "ContainerResource", containerResource: {
      name: "cpu", container: "app", current: { averageValue: "200m", averageUtilization: 200 },
    } }]);
    const pod = (await f.store.get(f.pods, "test", "web-1"))!;
    await f.store.update(f.pods, { ...pod, spec: { ...pod.spec, containers: [{ name: "sidecar" }] } });
    await assert.rejects(f.reconcile(), /missing cpu request in Pod web-1/);
  } finally { await f.store.close(); }
});

test("resource average values scale without requests and account for pending Pods", async () => {
  const f = await fixture();
  try {
    for (const name of ["web-0", "web-1"]) {
      const pod = (await f.store.get(f.pods, "test", name))!;
      await f.store.update(f.pods, { ...pod, spec: { containers: [{ name: "app" }] } });
    }
    const pending = (await f.store.get(f.pods, "test", "web-1"))!;
    await f.store.update(f.pods, { ...pending, status: { phase: "Pending" } });
    f.usage.set("web-0", "300m");
    await f.createAutoscaler({ metrics: [{ type: "Resource", resource: { name: "cpu", target: { type: "AverageValue", averageValue: "100m" } } }] });
    await f.reconcile();
    assert.equal((await f.getDeployment()).spec?.replicas, 3);
    assert.deepEqual((await f.getAutoscaler()).status?.currentMetrics, [{ type: "Resource", resource: {
      name: "cpu", current: { averageValue: "300m" },
    } }]);
    const autoscaler = await f.getAutoscaler();
    await f.store.update(f.autoscalers, { ...autoscaler, spec: { ...autoscaler.spec, metrics: [
      { type: "Resource", resource: { name: "cpu", target: { type: "AverageValue", averageValue: "0" } } },
    ] } });
    await assert.rejects(f.reconcile(), /invalid metrics/);
  } finally { await f.store.close(); }
});

test("custom Pod metrics handle missing and pending samples conservatively", async (context) => {
  const now = Date.now();
  context.mock.method(Date, "now", () => now);
  let samples: unknown[] = [{ describedObject: { name: "web-0" }, value: "30" }];
  const f = await fixture({ onMetricApiRequest: async () => ({ items: samples }) });
  try {
    await f.createAutoscaler({ metrics: [{ type: "Pods", pods: { metric: { name: "requests" },
      target: { type: "AverageValue", averageValue: "10" } } }] });
    await f.reconcile();
    assert.equal((await f.getDeployment()).spec?.replicas, 3);
    const pending = (await f.store.get(f.pods, "test", "web-1"))!;
    await f.store.update(f.pods, { ...pending, status: { phase: "Pending" } });
    samples = [{ describedObject: { name: "web-0" }, value: "5" }];
    await f.reconcile();
    assert.equal((await f.getDeployment()).spec?.replicas, 1);
    samples = [{ describedObject: { name: "web-0" }, value: "invalid" }];
    await assert.rejects(f.reconcile(), /invalid metrics/);
  } finally { await f.store.close(); }
});

test("overlapping and invalid target selectors update autoscaler conditions", async () => {
  const f = await fixture();
  try {
    const first = await f.createAutoscaler();
    const second = await f.store.create(f.autoscalers, {
      apiVersion: "autoscaling/v2", kind: "HorizontalPodAutoscaler",
      metadata: { name: "other", namespace: "test" }, spec: first.spec,
    });
    await f.internal.refreshSelectors([first, second]);
    const error = await f.reconcile().catch((caught: unknown) => caught);
    assert.match(String(error), /controlled by more than one HPA/);
    await f.internal.recordFailure(f.autoscalers, first, error);
    assert.equal(condition(await f.getAutoscaler(), "ScalingActive")?.reason, "AmbiguousSelector");

    const deployment = await f.getDeployment();
    await f.store.update(f.deployments, { ...deployment, spec: { ...deployment.spec, selector: { matchLabels: { "bad key": "web" } } } });
    const invalid = await f.reconcile().catch((caught: unknown) => caught);
    assert.match(String(invalid), /invalid label selector/);
    await f.internal.recordFailure(f.autoscalers, await f.getAutoscaler(), invalid);
    assert.equal(condition(await f.getAutoscaler(), "ScalingActive")?.reason, "InvalidSelector");

    const latest = await f.getDeployment();
    await f.store.update(f.deployments, { ...latest, spec: { ...latest.spec, selector: {} } });
    const missing = await f.reconcile().catch((caught: unknown) => caught);
    assert.match(String(missing), /missing a selector/);
    await f.internal.recordFailure(f.autoscalers, await f.getAutoscaler(), missing);
    assert.equal(condition(await f.getAutoscaler(), "ScalingActive")?.reason, "InvalidSelector");
  } finally { await f.store.close(); }
});

test("scale update failures preserve the previous replica recommendation", async (context) => {
  const f = await fixture();
  try {
    const autoscaler = await f.createAutoscaler({ minReplicas: 3 });
    const update = f.store.update.bind(f.store);
    context.mock.method(f.store, "update", async (...args: Parameters<ObjectStore["update"]>) => {
      if (args[0] === f.deployments && args[3]?.subresource === "scale") throw new Error("scale update unavailable");
      return update(args[0], args[1], args[2]);
    });
    const error = await f.reconcile().catch((caught: unknown) => caught);
    assert.match(String(error), /scale update unavailable/);
    await f.internal.recordFailure(f.autoscalers, autoscaler, error);
    assert.equal((await f.getDeployment()).spec?.replicas, 2);
    assert.equal(condition(await f.getAutoscaler(), "AbleToScale")?.reason, "FailedUpdateScale");
    assert.equal((await f.getAutoscaler()).status?.currentReplicas, 2);
  } finally { await f.store.close(); }
});

test("scale updates retry conflicts against the latest target", async (context) => {
  const f = await fixture();
  try {
    await f.createAutoscaler({ minReplicas: 3 });
    const update = f.store.update.bind(f.store);
    let attempts = 0;
    context.mock.method(f.store, "update", async (...args: Parameters<ObjectStore["update"]>) => {
      if (args[0] === f.deployments && args[3]?.subresource === "scale" && ++attempts === 1) {
        const latest = await f.getDeployment();
        await update(f.deployments, { ...latest, metadata: { ...latest.metadata, labels: { revision: "new" } } });
        throw new ApiError("Conflict", "target changed");
      }
      return update(args[0], args[1], args[2]);
    });
    await f.reconcile();
    const target = await f.getDeployment();
    assert.equal(attempts, 2);
    assert.equal(target.spec?.replicas, 3);
    assert.deepEqual(target.metadata.labels, { revision: "new" });
    assert.equal(condition(await f.getAutoscaler(), "AbleToScale")?.reason, "SucceededRescale");
  } finally { await f.store.close(); }
});

test("invalid metric sources and missing scale targets produce useful conditions", async () => {
  const f = await fixture();
  try {
    const autoscaler = await f.createAutoscaler({ metrics: [{ type: "Unknown" }] });
    let failure: unknown = await f.reconcile().catch((error: unknown) => error);
    assert.match(String(failure), /invalid metrics/);
    await f.internal.recordFailure(f.autoscalers, autoscaler, failure);
    assert.equal(condition(await f.getAutoscaler(), "ScalingActive")?.status, "False");
    const latest = await f.getAutoscaler();
    await f.store.update(f.autoscalers, { ...latest, spec: { ...latest.spec,
      scaleTargetRef: { apiVersion: "apps/v1", kind: "Deployment", name: "missing" } } });
    failure = await f.reconcile().catch((error: unknown) => error);
    assert.match(String(failure), /was not found/);
    await f.internal.recordFailure(f.autoscalers, await f.getAutoscaler(), failure);
    assert.equal(condition(await f.getAutoscaler(), "AbleToScale")?.reason, "FailedGetScale");
  } finally { await f.store.close(); }
});

test("object and external metric errors retain useful failure reasons", async () => {
  let response: unknown = { items: [{ value: "not-a-quantity" }] };
  const f = await fixture({ onMetricApiRequest: async () => response });
  try {
    await f.createAutoscaler({ metrics: [{ type: "External", external: {
      metric: { name: "queue", selector: { matchExpressions: [{ key: "zone", operator: "In", values: ["a", "b"] }] } },
      target: { type: "Value", value: "10" },
    } }] });
    let error = await f.reconcile().catch((caught: unknown) => caught);
    assert.match(String(error), /invalid quantity/);
    await f.internal.recordFailure(f.autoscalers, await f.getAutoscaler(), error);
    assert.equal(condition(await f.getAutoscaler(), "ScalingActive")?.reason, "FailedGetExternalMetric");
    response = { items: [] };
    await assert.rejects(f.reconcile(), /returned no values/);

    const autoscaler = await f.getAutoscaler();
    await f.store.update(f.autoscalers, { ...autoscaler, spec: { ...autoscaler.spec,
      behavior: { scaleUp: { policies: [{ type: "Pods", value: 10, periodSeconds: 60 }] } }, metrics: [{ type: "Object", object: {
      metric: { name: "requests" }, describedObject: { apiVersion: "apps/v1", kind: "Deployment", name: "web" },
      target: { type: "Value", value: "10" },
    } }] } });
    response = { items: [{ value: "20" }, { value: "30" }] };
    error = await f.reconcile().catch((caught: unknown) => caught);
    assert.match(String(error), /exactly one Object metric/);
    await f.internal.recordFailure(f.autoscalers, await f.getAutoscaler(), error);
    assert.equal(condition(await f.getAutoscaler(), "ScalingActive")?.reason, "FailedGetObjectMetric");
    response = { value: "30" };
    await f.reconcile();
    assert.equal((await f.getDeployment()).spec?.replicas, 6);
  } finally { await f.store.close(); }
});

test("default metrics providers report missing APIs through reconciliation", async () => {
  const f = await fixture({ onPodMetrics: undefined, onMetricApiRequest: undefined });
  try {
    const autoscaler = await f.createAutoscaler({ metrics: [
      { type: "Resource", resource: { name: "cpu", target: { type: "Utilization", averageUtilization: 80 } } },
      { type: "External", external: { metric: { name: "queue" }, target: { type: "Value", value: "10" } } },
    ] });
    await f.store.update(f.autoscalers, { ...autoscaler, metadata: { ...autoscaler.metadata, uid: "hpa-uid" } });
    const error = await f.reconcile().catch((caught: unknown) => caught);
    assert.match(String(error), /invalid metrics/);
    await f.internal.recordFailure(f.autoscalers, await f.getAutoscaler(), error);

    const latestAutoscaler = await f.getAutoscaler();
    assert.equal(condition(latestAutoscaler, "ScalingActive")?.reason, "FailedGetResourceMetric");
    const events = new ResourceRegistry().getByPlural("events", "", "v1")!;
    const eventMessages = (await f.store.list(events, "test")).items.map((event) => String(event.message));
    assert.ok(eventMessages.some((message) => message.includes("APIService external.metrics.k8s.io is not configured for this metric source")));
  } finally { await f.store.close(); }
});

test("disabled scaling and stabilization hold recommendations until policy changes", async (context) => {
  let now = Date.now();
  context.mock.method(Date, "now", () => now);
  const f = await fixture();
  try {
    await f.createAutoscaler({ behavior: { scaleUp: { selectPolicy: "Disabled", stabilizationWindowSeconds: 30 },
      scaleDown: { selectPolicy: "Disabled", stabilizationWindowSeconds: 0 } } });
    await f.reconcile();
    assert.equal((await f.getDeployment()).spec?.replicas, 2);
    assert.equal(condition(await f.getAutoscaler(), "AbleToScale")?.reason, "ScaleUpStabilized");
    now += 30_001;
    await f.reconcile();
    assert.equal(condition(await f.getAutoscaler(), "ScalingLimited")?.reason, "ScaleUpLimit");
    const autoscaler = await f.getAutoscaler();
    await f.store.update(f.autoscalers, { ...autoscaler, spec: { ...autoscaler.spec,
      behavior: { scaleUp: { stabilizationWindowSeconds: 0 }, scaleDown: { selectPolicy: "Disabled", stabilizationWindowSeconds: 0 } } } });
    await f.reconcile();
    assert.equal((await f.getDeployment()).spec?.replicas, 5);
    f.usage.set("web-0", "10m");
    f.usage.set("web-1", "10m");
    await f.reconcile();
    assert.equal((await f.getDeployment()).spec?.replicas, 5);
    assert.equal(condition(await f.getAutoscaler(), "ScalingLimited")?.reason, "ScaleDownLimit");
  } finally { await f.store.close(); }
});

test("default HPA behavior clamps recommendations and applies both policy selections", async () => {
  const f = await fixture();
  try {
    const autoscaler = await f.createAutoscaler();
    const apply = (current: number, recommendation: number, behavior: unknown, min = 1, max = 10) => {
      f.internal.recommendations.clear();
      return f.internal.applyDefaultBehavior(autoscaler, current, recommendation, behavior, min, max);
    };

    assert.deepEqual(apply(2, 0, undefined), { replicas: 1, stabilized: 0, limitReason: "TooFewReplicas" });
    assert.deepEqual(apply(2, 10, undefined), { replicas: 4, stabilized: 10, limitReason: "ScaleUpLimit" });
    assert.deepEqual(apply(2, 10, undefined, 1, 4), { replicas: 4, stabilized: 10, limitReason: "TooManyReplicas" });
    assert.deepEqual(apply(2, 10, { scaleUp: { selectPolicy: "Max", policies: [
      { type: "Pods", value: 1, periodSeconds: 15 }, { type: "Pods", value: 4, periodSeconds: 15 },
    ] } }), { replicas: 6, stabilized: 10, limitReason: "ScaleUpLimit" });
    assert.deepEqual(apply(5, 0, { scaleDown: { selectPolicy: "Max", policies: [
      { type: "Pods", value: 1, periodSeconds: 15 }, { type: "Pods", value: 3, periodSeconds: 15 },
    ] } }), { replicas: 2, stabilized: 0, limitReason: "ScaleDownLimit" });
    assert.deepEqual(apply(5, 0, { scaleDown: { selectPolicy: "Max", policies: [
      { type: "Pods", value: 1, periodSeconds: 15 }, { type: "Pods", value: 3, periodSeconds: 15 },
    ] } }, 2), { replicas: 2, stabilized: 0, limitReason: "TooFewReplicas" });
  } finally { await f.store.close(); }
});

test("rescale events identify the metric that drove the increase", async () => {
  const cases: Array<{ metric: Record<string, unknown>; description: string; objectValue?: string }> = [
    { metric: { type: "Resource", resource: { name: "cpu", target: { type: "Utilization", averageUtilization: 80 } } },
      description: "cpu resource utilization (percentage of request)" },
    { metric: { type: "ContainerResource", containerResource: { name: "cpu", container: "app",
      target: { type: "Utilization", averageUtilization: 80 } } },
      description: "cpu container resource utilization (percentage of request)" },
    { metric: { type: "Resource", resource: { name: "cpu", target: { type: "AverageValue", averageValue: "100m" } } },
      description: "cpu resource" },
    { metric: { type: "ContainerResource", containerResource: { name: "cpu", container: "app",
      target: { type: "AverageValue", averageValue: "100m" } } }, description: "cpu resource" },
    { metric: { type: "Pods", pods: { metric: { name: "requests" }, target: { type: "AverageValue", averageValue: "10" } } },
      description: "pods metric requests" },
    { metric: { type: "Object", object: { metric: { name: "requests" },
      describedObject: { apiVersion: "apps/v1", kind: "Deployment", name: "web" }, target: { type: "Value", value: "10" } } },
      description: "Deployment metric requests" },
    { metric: { type: "Object", object: { metric: { name: "requests" },
      describedObject: { apiVersion: "apps/v1", kind: "Deployment", name: "web" },
      target: { type: "AverageValue", averageValue: "10" } } }, description: "Deployment metric requests", objectValue: "40" },
    { metric: { type: "External", external: { metric: { name: "queue", selector: { matchLabels: { zone: "east" },
      matchExpressions: [{ key: "tier", operator: "In", values: ["gold"] }] } }, target: { type: "Value", value: "10" } } },
      description: "external metric queue(&{MatchLabels:map[zone:east] MatchExpressions:[{Key:tier Operator:In Values:[gold]}]})" },
    { metric: { type: "External", external: { metric: { name: "queue" }, target: { type: "Value", value: "10" } } },
      description: "external metric queue(<nil>)" },
  ];
  for (const { metric, description, objectValue = "20" } of cases) {
    const f = await fixture({ onMetricApiRequest: async (group, path) => {
      if (group === "external.metrics.k8s.io") return { items: [{ value: "30" }] };
      const items = [{ describedObject: { name: "web-0" }, value: objectValue }];
      if (path.includes("pods/*")) items.push({ describedObject: { name: "web-1" }, value: objectValue });
      return { items };
    } });
    try {
      const autoscaler = await f.createAutoscaler({ metrics: [metric] });
      await f.store.update(f.autoscalers, { ...autoscaler, metadata: { ...autoscaler.metadata, uid: "hpa-uid" } });
      await f.reconcile();
      const events = new ResourceRegistry().getByPlural("events", "", "v1")!;
      const eventList = await f.store.list(events, "test");
      const event = eventList.items.find((item) => item.reason === "SuccessfulRescale");
      assert.ok(event, `${JSON.stringify(metric)}: ${JSON.stringify(eventList.items)}`);
      assert.ok(String(event?.message).endsWith("reason: " + description + " above target"), String(event?.message));
    } finally { await f.store.close(); }
  }
});

test("the HPA controller reports reconciliation failures and stops cleanly after abort", async () => {
  const stop = new AbortController();
  const errors: unknown[] = [];
  const f = await fixture({
    resyncIntervalMs: 1,
    onPodMetrics: async () => { throw new Error("Pod metrics are unavailable"); },
    onError: (error) => { errors.push(error); stop.abort(); },
  });
  try {
    await f.createAutoscaler();
    await f.controller.run(stop.signal);
    assert.equal(errors.length, 1);
    assert.equal(condition(await f.getAutoscaler(), "ScalingActive")?.status, "False");
    assert.equal(condition(await f.getAutoscaler(), "AbleToScale")?.status, "True");
  } finally {
    stop.abort();
    await f.store.close();
  }
});

test("autoscaling supports aggregated scale and object-metric resources", async () => {
  const paths: string[] = [];
  const updates: KubernetesObject[] = [];
  const resource = { group: "example.com", version: "v1", plural: "widgets", kind: "Widget" };
  const f = await fixture({
    scaleResourceClient: {
      async resolveScaleResource(reference) { return reference.kind === "Widget" ? resource : undefined; },
      async resolveMetricResource(reference) { return reference.kind === "Widget" ? resource : undefined; },
      async getScale(_resource, namespace, name) {
        return { apiVersion: "autoscaling/v1", kind: "Scale", metadata: { namespace, name },
          spec: { replicas: 2 }, status: { replicas: 2, selector: "app=web" } };
      },
      async updateScale(_resource, _namespace, _name, scale) { updates.push(scale); },
    },
    onMetricApiRequest: async (_group, path) => { paths.push(path); return { items: [{ value: "10" }] }; },
  });
  try {
    await f.createAutoscaler({
      scaleTargetRef: { apiVersion: "example.com/v1", kind: "Widget", name: "sample" },
      metrics: [{ type: "Object", object: {
        metric: { name: "requests", selector: { matchExpressions: [{ key: "zone", operator: "In", values: ["west", "east"] }] } },
        describedObject: { apiVersion: "example.com/v1", kind: "Widget", name: "observed" },
        target: { type: "Value", value: "5" },
      } }],
    });
    await f.reconcile();
    assert.equal(updates.length, 1);
    assert.equal(updates[0]?.spec?.replicas, 4);
    assert.ok(paths[0]?.includes("widgets.example.com/observed/requests"));
    assert.ok(paths[0]?.includes("metricLabelSelector=zone+in+%28east%2Cwest%29"));
  } finally { await f.store.close(); }
});

test("HPA behavior validation covers tolerance and policy defaults", async () => {
  const invalidStore = new MemoryObjectStore();
  try {
    assert.throws(() => new HorizontalPodAutoscalerController(invalidStore, new ResourceRegistry(), {
      tolerance: "not-a-quantity" as unknown as number,
    }), /autoscaler tolerance must be a nonnegative quantity/);
  } finally { await invalidStore.close(); }

  const f = await fixture();
  try {
    assert.deepEqual(f.internal.scalingPolicies({}, "up"), [
      { type: "Percent", value: 100, periodSeconds: 15 },
      { type: "Pods", value: 4, periodSeconds: 15 },
    ]);
    assert.deepEqual(f.internal.scalingPolicies({}, "down"), [
      { type: "Percent", value: 100, periodSeconds: 15 },
    ]);
    assert.throws(() => f.internal.scalingPolicies({ policies: [{ type: "Nodes", value: 1, periodSeconds: 15 }] }, "up"),
      /behavior policies require/);
    assert.throws(() => f.internal.scalingPolicies({ policies: [{ type: "Pods", value: -1, periodSeconds: 15 }] }, "up"),
      /behavior policies require/);
    assert.throws(() => f.internal.scalingPolicies({ policies: [{ type: "Pods", value: 1, periodSeconds: 0 }] }, "down"),
      /behavior policies require/);
    assert.throws(() => f.internal.scalingPolicies({ selectPolicy: "First" }, "up"), /selectPolicy must be Max, Min, or Disabled/);
    assert.throws(() => f.internal.tolerancesForBehavior({ scaleUp: { tolerance: "invalid" } }),
      /scaleUp tolerance must be nonnegative/);
  } finally { await f.store.close(); }

  const fixedTolerance = await fixture({ configurableTolerance: false, tolerance: 0.1 });
  try {
    assert.deepEqual(fixedTolerance.internal.tolerancesForBehavior({ scaleUp: { tolerance: "invalid" } }), {
      up: { numerator: 1n, denominator: 10n },
      down: { numerator: 1n, denominator: 10n },
    });
  } finally { await fixedTolerance.store.close(); }
});

type PodMetrics = KubernetesObject & { containers: Array<{ name: string; usage: Record<string, string> }> };

test("HPA metric calculators reject malformed sources, samples and targets", async () => {
  let response: unknown = { items: [{ describedObject: { name: "web-0" }, value: "20" }] };
  const f = await fixture({ onMetricApiRequest: async () => response });
  try {
    const pods = (await f.store.list(f.pods, "test")).items;
    const podMetrics = new Map<string, PodMetrics>(pods.map((pod) => ["test/" + pod.metadata.name, {
      apiVersion: "metrics.k8s.io/v1beta1", kind: "PodMetrics", metadata: pod.metadata,
      containers: [{ name: "app", usage: { cpu: "200m" } }],
    }]));
    const memoryMetrics = new Map<string, PodMetrics>([...podMetrics].map(([key, metrics]) => [key, {
      ...metrics, containers: [{ name: "app", usage: { memory: "200Mi" } }],
    }]));
    const tolerances = {
      up: { numerator: 0n, denominator: 1n },
      down: { numerator: 0n, denominator: 1n },
    };
    const calculate = (metric: Record<string, unknown>, selectedPods = pods, samples = podMetrics) =>
      f.internal.calculateMetric(metric, selectedPods, samples, 2, 2, "test", "app=web", tolerances);

    const resourceAverage = { type: "Resource", resource: {
      name: "cpu", target: { type: "AverageValue", averageValue: "10m" },
    } };
    const excludedPods: KubernetesObject[] = [
      ...pods,
      { apiVersion: "v1", kind: "Pod", metadata: { name: "failed", namespace: "test" }, status: { phase: "Failed" } },
      { apiVersion: "v1", kind: "Pod", metadata: { name: "terminating", namespace: "test", deletionTimestamp: "2026-01-01T00:00:00Z" } },
      { apiVersion: "v1", kind: "Pod", metadata: {} },
    ];
    assert.ok(await calculate(resourceAverage, excludedPods));

    assert.equal(await calculate({ type: "Unknown", unknown: {} }), undefined);
    assert.equal(await calculate({ type: "Resource" }), undefined);
    await assert.rejects(calculate({ type: "Resource", resource: { name: "cpu" } }), /requires name and target/);
    await assert.rejects(calculate({ type: "ContainerResource", containerResource: {
      name: "cpu", target: { type: "Utilization", averageUtilization: 80 },
    } }), /requires a container name/);
    await assert.rejects(calculate({ type: "Resource", resource: {
      name: "cpu", target: { type: "Utilization", averageUtilization: 0 },
    } }), /requires a positive averageUtilization/);
    await assert.rejects(calculate({ type: "Resource", resource: {
      name: "cpu", target: { type: "AverageValue", averageValue: "0" },
    } }), /averageValue target must be a positive quantity/);
    await assert.rejects(calculate({ type: "Resource", resource: {
      name: "memory", target: { type: "Utilization", averageUtilization: 80 },
    } }, pods, memoryMetrics), /missing memory request/);
    await assert.rejects(calculate({ type: "Resource", resource: {
      name: "cpu", target: { type: "AverageValue", averageValue: "10m" },
    } }, pods, new Map()), /metrics are unavailable/);
    await assert.rejects(calculate({ type: "Resource", resource: {
      name: "cpu", target: { type: "AverageValue", averageValue: "10m" },
    } }, []), /no Pods match/);

    await assert.rejects(calculate({ type: "Pods", pods: { metric: {}, target: {} } }), /requires a metric name/);
    await assert.rejects(calculate({ type: "Pods", pods: {
      metric: { name: "requests" }, target: { averageValue: "10" },
    } }, []), /no Pods match/);
    response = { items: [{ describedObject: {}, value: "20" }] };
    await assert.rejects(calculate({ type: "Pods", pods: {
      metric: { name: "requests" }, target: { averageValue: "10" },
    } }), /without a valid name or quantity/);
    response = { items: [] };
    await assert.rejects(calculate({ type: "Pods", pods: {
      metric: { name: "requests" }, target: { averageValue: "10" },
    } }), /returned no values/);
    response = { items: [null, { describedObject: { name: "web-0" }, value: "20" }] };
    assert.ok(await calculate({ type: "Pods", pods: {
      metric: { name: "requests" }, target: { averageValue: "10" },
    } }));
    response = { items: [{ describedObject: { name: "web-0" }, value: "20" }] };
    await assert.rejects(calculate({ type: "Pods", pods: {
      metric: { name: "requests" }, target: { averageValue: "0" },
    } }), /averageValue target must be a positive quantity/);

    await assert.rejects(calculate({ type: "Object", object: {
      metric: { name: "requests" }, describedObject: { apiVersion: "v1", kind: "Unregistered", name: "web-0" },
      target: { type: "Value", value: "10" },
    } }), /does not identify a registered API resource/);
    await assert.rejects(calculate({ type: "Object", object: {
      metric: {}, describedObject: { apiVersion: "v1", kind: "Namespace", name: "test" },
      target: { type: "Value", value: "10" },
    } }), /requires a metric name and described object/);
    await assert.rejects(calculate({ type: "Object", object: {
      metric: { name: "requests" }, describedObject: { apiVersion: "v1", kind: "Namespace", name: "test" },
      target: { type: "Unknown", value: "10" },
    } }), /support Value and AverageValue targets/);
    response = { items: [] };
    await assert.rejects(calculate({ type: "Object", object: {
      metric: { name: "requests" }, describedObject: { apiVersion: "v1", kind: "Namespace", name: "test" },
      target: { type: "AverageValue", averageValue: "10" },
    } }), /must return exactly one Object metric/);
    response = { value: "20" };
    const namespaceMetric = await calculate({ type: "Object", object: {
      metric: { name: "requests" }, describedObject: { apiVersion: "v1", kind: "Namespace", name: "test" },
      target: { type: "AverageValue", averageValue: "10" },
    } });
    assert.ok(namespaceMetric);
    await assert.rejects(calculate({ type: "Object", object: {
      metric: { name: "requests" }, describedObject: { apiVersion: "v1", kind: "Namespace", name: "test" },
      target: { type: "AverageValue", averageValue: "0" },
    } }), /Object metric target must be a positive quantity/);
    response = { items: [{ value: "20" }] };
    assert.ok(await calculate({ type: "Object", object: {
      metric: { name: "requests" }, describedObject: { apiVersion: "v1", kind: "Namespace", name: "test" },
      target: { type: "Value", value: "10" },
    } }));
    response = { value: "invalid" };
    await assert.rejects(calculate({ type: "Object", object: {
      metric: { name: "requests" }, describedObject: { apiVersion: "v1", kind: "Namespace", name: "test" },
      target: { type: "Value", value: "10" },
    } }), /without a valid quantity/);

    await assert.rejects(calculate({ type: "External", external: {
      metric: { name: "queue" }, target: {},
    } }), /requires a metric name and Value or AverageValue target/);
    response = { items: [] };
    await assert.rejects(calculate({ type: "External", external: {
      metric: { name: "queue" }, target: { type: "Value", value: "10" },
    } }), /returned no values/);
    response = { items: [null] };
    await assert.rejects(calculate({ type: "External", external: {
      metric: { name: "queue" }, target: { type: "Value", value: "10" },
    } }), /returned no values/);
    response = { items: [{ value: "bad" }] };
    await assert.rejects(calculate({ type: "External", external: {
      metric: { name: "queue" }, target: { type: "Value", value: "10" },
    } }), /invalid quantity/);
    response = { items: [{ value: "20" }] };
    await assert.rejects(calculate({ type: "External", external: {
      metric: { name: "queue" }, target: { type: "Value", value: "0" },
    } }), /External metric target must be a positive quantity/);
  } finally { await f.store.close(); }
});

test("HPA event recording failures are reported without failing a scale update", async () => {
  const errors: unknown[] = [];
  const f = await fixture({ onError: (error) => errors.push(error) });
  try {
    (f.controller as unknown as { eventRecorder: { record: () => Promise<void> } }).eventRecorder = {
      record: async () => { throw new Error("event storage unavailable"); },
    };
    await f.createAutoscaler({ minReplicas: 3 });
    await f.reconcile();
    assert.equal((await f.getDeployment()).spec?.replicas, 3);
    assert.deepEqual(errors.map((error) => error instanceof Error ? error.message : String(error)), ["event storage unavailable"]);
  } finally { await f.store.close(); }
});

test("HPA run reports list failures and stops after cancellation", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const stop = new AbortController(), errors: unknown[] = [];
  (store as unknown as { list: (resource: ResourceDefinition) => Promise<never> }).list = async () => {
    throw new Error("autoscaler list unavailable");
  };
  const controller = new HorizontalPodAutoscalerController(store, registry, {
    onError: (error) => { errors.push(error); stop.abort(); },
  });
  try {
    await controller.run(stop.signal);
    assert.deepEqual(errors.map((error) => error instanceof Error ? error.message : String(error)), ["autoscaler list unavailable"]);
  } finally { await store.close(); }
});

test("HPA reconciliation validates the scale target identity and replica bounds", async () => {
  const f = await fixture();
  try {
    const autoscaler = await f.createAutoscaler();
    await assert.rejects(f.internal.reconcileOne(f.autoscalers, {
      ...autoscaler, metadata: { ...autoscaler.metadata, namespace: undefined },
    }), /requires metadata.namespace/);
    await assert.rejects(f.internal.reconcileOne(f.autoscalers, {
      ...autoscaler, spec: { ...autoscaler.spec, scaleTargetRef: { apiVersion: "v1", kind: "Pod", name: "web" } },
    }), /does not identify a registered scale resource/);
    await assert.rejects(f.internal.reconcileOne(f.autoscalers, {
      ...autoscaler, spec: { ...autoscaler.spec, maxReplicas: 0 },
    }), /requires 0 <= minReplicas <= maxReplicas/);
    await assert.rejects(f.internal.reconcileOne(f.autoscalers, {
      ...autoscaler, spec: { ...autoscaler.spec, minReplicas: 11, maxReplicas: 10 },
    }), /requires 0 <= minReplicas <= maxReplicas/);
    await assert.rejects(f.internal.reconcileOne(f.autoscalers, {
      ...autoscaler, spec: { ...autoscaler.spec, minReplicas: 0, metrics: [{ type: "Resource" }] },
    }), /minReplicas: 0 requires an Object or External metric source/);
  } finally { await f.store.close(); }
});

test("HPA reconciliation defaults absent scale counters and minimum replicas", async () => {
  const f = await fixture();
  try {
    const deployment = await f.getDeployment();
    await f.store.update(f.deployments, {
      ...deployment,
      spec: { ...deployment.spec, replicas: "unknown" },
      status: undefined,
    });
    await f.createAutoscaler({ minReplicas: undefined });

    await f.reconcile();

    const target = await f.getDeployment();
    const status = (await f.getAutoscaler()).status!;
    assert.equal(status.currentReplicas, 1);
    assert.ok(Number(target.spec?.replicas) > 1);
    assert.equal(status.desiredReplicas, target.spec?.replicas);
  } finally { await f.store.close(); }
});

test("HPA bound reconciliation removes stale scale-to-zero status when disabled", async () => {
  const f = await fixture({ scaleToZero: false });
  try {
    await f.createAutoscaler();
    const deployment = await f.getDeployment();
    await f.store.update(f.deployments, { ...deployment, spec: { ...deployment.spec, replicas: 12 } });
    const autoscaler = await f.getAutoscaler();
    await f.store.update(f.autoscalers, {
      ...autoscaler,
      status: { conditions: [{ type: "ScaledToZero", status: "True", reason: "ScaledToZero" }] },
    });

    await f.reconcile();

    assert.equal((await f.getDeployment()).spec?.replicas, 10);
    const conditions = (await f.getAutoscaler()).status?.conditions as Array<Record<string, unknown>> | undefined ?? [];
    assert.equal(conditions.some((entry) => entry.type === "ScaledToZero"), false);
  } finally { await f.store.close(); }
});

test("HPA reports a non-Error Pod metrics failure", async () => {
  const failure: unknown = "metrics service unavailable";
  const f = await fixture({ onPodMetrics: async () => { throw failure; }, onError: () => {} });
  try {
    await f.createAutoscaler();
    await assert.rejects(f.reconcile(), /metrics service unavailable/);
  } finally { await f.store.close(); }
});

test("HPA reports an unsupported metric without a source type", async () => {
  const f = await fixture();
  try {
    await f.createAutoscaler({ metrics: [{}] });

    await assert.rejects(f.reconcile(), /configured metrics provider does not support this metric source/);
  } finally { await f.store.close(); }
});

test("HPA downscale reports the metric reason and stabilization state", async () => {
  const f = await fixture();
  try {
    f.usage.set("web-0", "10m");
    f.usage.set("web-1", "10m");
    await f.createAutoscaler();

    await f.reconcile();

    assert.equal((await f.getDeployment()).spec?.replicas, 1);
    assert.equal(condition(await f.getAutoscaler(), "AbleToScale")?.reason, "SucceededRescale");
  } finally { await f.store.close(); }

  const stabilized = await fixture({ downscaleStabilizationWindowMs: 300_000 });
  try {
    stabilized.usage.set("web-0", "10m");
    stabilized.usage.set("web-1", "10m");
    await stabilized.createAutoscaler();

    await stabilized.reconcile();

    assert.equal((await stabilized.getDeployment()).spec?.replicas, 2);
    assert.equal(condition(await stabilized.getAutoscaler(), "AbleToScale")?.reason, "ScaleDownStabilized");
    assert.equal(condition(await stabilized.getAutoscaler(), "AbleToScale")?.message,
      "recent recommendations are holding the scale decrease");
  } finally { await stabilized.store.close(); }
});
