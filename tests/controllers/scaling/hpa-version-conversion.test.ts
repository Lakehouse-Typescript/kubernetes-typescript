import assert from "node:assert/strict";
import test from "node:test";
import { hpaToV1, hpaToV2 } from "../../../src/api/hpa-version-conversion.js";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

test("HPA v1 round-trip annotations preserve all metric types and behavior", () => {
  const hpa: KubernetesObject = {
    apiVersion: "autoscaling/v2", kind: "HorizontalPodAutoscaler",
    metadata: { name: "scale", namespace: "default", annotations: { example: "kept" } },
    spec: {
      scaleTargetRef: { apiVersion: "apps/v1", kind: "Deployment", name: "web" }, minReplicas: 1, maxReplicas: 10,
      metrics: [
        { type: "Resource", resource: { name: "cpu", target: { type: "Utilization", averageUtilization: 65 } } },
        { type: "Resource", resource: { name: "memory", target: { type: "AverageValue", averageValue: "100Mi" } } },
        { type: "ContainerResource", containerResource: { name: "cpu", container: "web", target: { type: "Utilization", averageUtilization: 50 } } },
        { type: "Pods", pods: { metric: { name: "requests", selector: { matchLabels: { app: "web" } } }, target: { type: "AverageValue", averageValue: "10" } } },
        { type: "Object", object: { describedObject: { apiVersion: "v1", kind: "Service", name: "web" }, metric: { name: "rate" }, target: { type: "Value", value: "20" } } },
        { type: "External", external: { metric: { name: "queue" }, target: { type: "AverageValue", averageValue: "5" } } },
      ],
      behavior: { scaleDown: { stabilizationWindowSeconds: 120, selectPolicy: "Max", policies: [{ type: "Pods", value: 2, periodSeconds: 60 }] } },
    },
    status: {
      currentReplicas: 2, desiredReplicas: 3,
      currentMetrics: [
        { type: "Resource", resource: { name: "cpu", current: { averageUtilization: 42, averageValue: "420m" } } },
        { type: "Pods", pods: { metric: { name: "requests" }, current: { averageValue: "8" } } },
      ],
      conditions: [{ type: "ScalingActive", status: "True", reason: "ValidMetricFound" }],
    },
  };
  const legacy = hpaToV1(hpa);
  assert.equal(legacy.spec?.targetCPUUtilizationPercentage, 65);
  assert.equal(legacy.status?.currentCPUUtilizationPercentage, 42);
  assert.ok(legacy.metadata.annotations?.["autoscaling.alpha.kubernetes.io/metrics"]);
  const restored = hpaToV2(legacy);
  const expected = structuredClone(hpa);
  const metrics = expected.spec!.metrics as unknown[];
  metrics.push(metrics.shift());
  assert.deepEqual(restored, expected);
  const cpuOnly: KubernetesObject = { apiVersion: "autoscaling/v1", kind: "HorizontalPodAutoscaler",
    metadata: { name: "legacy", namespace: "default" },
    spec: { scaleTargetRef: { apiVersion: "apps/v1", kind: "Deployment", name: "web" }, maxReplicas: 5 },
    status: { currentCPUUtilizationPercentage: 42 } };
  const restoredCpuOnly = hpaToV2(cpuOnly);
  assert.deepEqual(restoredCpuOnly.status?.currentMetrics, [{ type: "Resource", resource: {
    name: "cpu", current: { averageUtilization: 42 },
  } }]);
});

test("v1 autoscalers are visible to the v2 controller and legacy objects relocate", async () => {
  const store = new MemoryObjectStore(), registry = new ResourceRegistry();
  const v1 = registry.getByPlural("horizontalpodautoscalers", "autoscaling", "v1")!;
  const legacy = { ...v1, storageVersion: "v1" };
  const manifest: KubernetesObject = {
    apiVersion: "autoscaling/v1", kind: "HorizontalPodAutoscaler",
    metadata: { name: "legacy", namespace: "default", uid: "legacy-uid" },
    spec: { scaleTargetRef: { apiVersion: "apps/v1", kind: "Deployment", name: "web" }, minReplicas: 1, maxReplicas: 5, targetCPUUtilizationPercentage: 60 },
  };
  await store.create(legacy, manifest);
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, store, bearerToken: "admin-token" });
  await server.listen();
  const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
  const base = "http://127.0.0.1:" + port + "/apis/autoscaling/";
  const path = "/namespaces/default/horizontalpodautoscalers";
  const headers = { authorization: "Bearer admin-token", "content-type": "application/json" };
  try {
    const response = await fetch(base + "v2" + path + "/legacy", { headers });
    const converted = await response.json() as KubernetesObject;
    assert.equal(response.status, 200);
    assert.equal(converted.apiVersion, "autoscaling/v2");
    assert.deepEqual(converted.spec?.metrics, [{ type: "Resource", resource: {
      name: "cpu", target: { type: "Utilization", averageUtilization: 60 },
    } }]);
    assert.equal(await store.get(legacy, "default", "legacy"), undefined);
    const created = await fetch(base + "v1" + path, {
      method: "POST", headers, body: JSON.stringify({ ...manifest, metadata: { name: "new", namespace: "default" } }),
    });
    assert.equal(created.status, 201, await created.text());
    const v2 = registry.getByPlural("horizontalpodautoscalers", "autoscaling", "v2")!;
    assert.equal((await store.get(v2, "default", "new"))?.apiVersion, "autoscaling/v2");
    const read = await fetch(base + "v1" + path + "/new", { headers });
    assert.equal((await read.json() as KubernetesObject).spec?.targetCPUUtilizationPercentage, 60);
  } finally {
    await server.close();
    await server.store.close?.();
  }
});
