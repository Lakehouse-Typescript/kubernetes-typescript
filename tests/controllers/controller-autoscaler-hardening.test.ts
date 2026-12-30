import assert from "node:assert/strict";
import test from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { ResourceRegistry } from "../../src/api/resources.js";
import { HorizontalPodAutoscalerController } from "../../src/cluster/horizontal-pod-autoscaler-controller.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

test("an external metric that does not answer delays only its own autoscalers", { timeout: 5_000 }, async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore(), stop = new AbortController();
  const autoscalers = registry.getByPlural("horizontalpodautoscalers", "autoscaling", "v2")!;
  const deployments = registry.getByPlural("deployments", "apps", "v1")!;
  let release: (() => void) | undefined;
  const silent = new Promise<void>((resolve) => { release = resolve; });
  try {
    for (const name of ["a-silent", "b", "c"]) {
      const labels = { app: name };
      await store.create(deployments, { apiVersion: "apps/v1", kind: "Deployment", metadata: { name, namespace: "default" },
        spec: { replicas: 1, selector: { matchLabels: labels }, template: { metadata: { labels }, spec: { containers: [] } } }, status: { replicas: 1 } });
      await store.create(autoscalers, { apiVersion: "autoscaling/v2", kind: "HorizontalPodAutoscaler", metadata: { name, namespace: "default", uid: name },
        spec: { minReplicas: 1, maxReplicas: 5, scaleTargetRef: { apiVersion: "apps/v1", kind: "Deployment", name },
          metrics: [{ type: "External", external: { metric: { name }, target: { type: "AverageValue", averageValue: "10" } } }] } });
    }
    const controller = new HorizontalPodAutoscalerController(store, registry, { onError: () => undefined, onMetricApiRequest: async (_group, path) => {
      if (path.includes("a-silent")) await silent;
      return { items: [{ metricName: "queue", value: "30" }] };
    } });
    const running = controller.run(stop.signal);
    const deadline = performance.now() + 2_000;
    for (const name of ["b", "c"]) {
      while ((await store.get(deployments, "default", name))?.spec?.replicas !== 3) {
        assert.ok(performance.now() < deadline, `${name} was not scaled`);
        await delay(5);
      }
    }
    assert.equal((await store.get(deployments, "default", "a-silent"))?.spec?.replicas, 1);
    release?.();
    stop.abort();
    await running;
  } finally { release?.(); stop.abort(); await store.close(); }
});
