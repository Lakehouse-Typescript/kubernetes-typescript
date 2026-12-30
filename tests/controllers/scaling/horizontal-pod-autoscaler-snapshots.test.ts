import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry, type ResourceDefinition } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { HorizontalPodAutoscalerController } from "../../../src/cluster/horizontal-pod-autoscaler-controller.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";
import type { StoreListOptions, StoreListProjection } from "../../../src/storage/object-store.js";

class CountingStore extends MemoryObjectStore {
  readonly podLists: Array<string | undefined> = [];
  failNextPodList = false;
  transformPod?: (pod: KubernetesObject) => KubernetesObject;

  override async list(resource: ResourceDefinition, namespace?: string, projection?: StoreListProjection, options?: StoreListOptions) {
    if (resource.plural === "pods") {
      this.podLists.push(namespace);
      if (this.failNextPodList) {
        this.failNextPodList = false;
        throw new Error("Pod list unavailable");
      }
    }
    const result = await super.list(resource, namespace, projection, options);
    return resource.plural === "pods" && this.transformPod
      ? { ...result, items: result.items.map(this.transformPod) } : result;
  }
}

async function fixture() {
  const registry = new ResourceRegistry(), store = new CountingStore(0);
  const autoscalers = registry.getByPlural("horizontalpodautoscalers", "autoscaling", "v2")!;
  const deployments = registry.getByPlural("deployments", "apps", "v1")!;
  const pods = registry.getByPlural("pods")!;
  async function add(namespace: string, name: string, selector: Record<string, unknown> = { matchLabels: { app: name } }) {
    await store.create(deployments, { apiVersion: "apps/v1", kind: "Deployment", metadata: { namespace, name },
      spec: { replicas: 1, selector }, status: { replicas: 1 } });
    await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { namespace, name: `pod-${name}`,
      labels: { app: name }, annotations: { revision: "old" } },
      spec: { containers: [{ name: "app", resources: { requests: { cpu: "100m" } } }] },
      status: { phase: "Running", startTime: "2020-01-01T00:00:00Z",
        conditions: [{ type: "Ready", status: "True", lastTransitionTime: "2020-01-01T00:00:01Z" }] } });
    await store.create(autoscalers, { apiVersion: "autoscaling/v2", kind: "HorizontalPodAutoscaler", metadata: { namespace, name },
      spec: { scaleTargetRef: { apiVersion: "apps/v1", kind: "Deployment", name }, minReplicas: 1, maxReplicas: 2,
        metrics: [{ type: "Resource", resource: { name: "cpu", target: { type: "Utilization", averageUtilization: 100 } } }] } });
  }
  return { registry, store, pods, add };
}

function metrics(pods: KubernetesObject[]) {
  return new Map(pods.map((pod) => [`${pod.metadata.namespace}/${pod.metadata.name}`, {
    apiVersion: "metrics.k8s.io/v1beta1", kind: "PodMetrics", metadata: pod.metadata,
    containers: [{ name: "app", usage: { cpu: "100m" } }],
  } satisfies KubernetesObject]));
}

test("HPA shares Pod snapshots per namespace and refreshes them each cycle", { timeout: 5000 }, async () => {
  const f = await fixture(), stop = new AbortController();
  const seen: Array<[string | undefined, string | undefined]> = [], errors: unknown[] = [];
  const timeout = setTimeout(() => stop.abort(), 4000);
  let changed = false;
  const controller = new HorizontalPodAutoscalerController(f.store, f.registry, {
    resyncIntervalMs: 1, tolerance: 0, cpuInitializationPeriodMs: 0,
    onError: (error) => { errors.push(error); stop.abort(); },
    onPodMetrics: async (selected) => {
      const pod = selected[0];
      seen.push([pod?.metadata.name, pod?.metadata.annotations?.revision]);
      if (!changed && pod?.metadata.name === "pod-a") {
        changed = true;
        const other = (await f.store.get(f.pods, "one", "pod-b"))!;
        await f.store.update(f.pods, { ...other, metadata: { ...other.metadata, annotations: { revision: "new" } } }, other.metadata.resourceVersion);
        // The callback owns its Pods and can change them without affecting another HPA.
        pod.metadata.labels = { app: "b" };
      }
      if (seen.length === 6) stop.abort();
      return metrics(selected);
    },
  });
  try {
    await f.add("one", "a");
    await f.add("one", "b");
    await f.add("two", "c");
    await controller.run(stop.signal);
    assert.deepEqual(errors, []);
    assert.deepEqual(f.store.podLists, ["one", "two", "one", "two"]);
    assert.deepEqual(seen, [["pod-a", "old"], ["pod-b", "old"], ["pod-c", "old"],
      ["pod-a", "old"], ["pod-b", "new"], ["pod-c", "old"]]);
  } finally {
    clearTimeout(timeout);
    stop.abort();
    await f.store.close();
  }
});

test("HPA indexed Pod selection preserves complete label requirements", { timeout: 5000 }, async () => {
  const f = await fixture(), stop = new AbortController(), seen: Array<string | undefined> = [], errors: unknown[] = [];
  const timeout = setTimeout(() => stop.abort(), 4000);
  const controller = new HorizontalPodAutoscalerController(f.store, f.registry, {
    resyncIntervalMs: 1, cpuInitializationPeriodMs: 0,
    onError: (error) => { errors.push(error); stop.abort(); },
    onPodMetrics: async (selected) => {
      seen.push(...selected.map((pod) => pod.metadata.name));
      if (seen.length === 5) stop.abort();
      return metrics(selected);
    },
  });
  try {
    for (const name of ["a", "b", "c"]) await f.add("one", name);
    await f.add("one", "d", { matchExpressions: [
      { key: "app", operator: "In", values: ["d"] }, { key: "tier", operator: "DoesNotExist" },
    ] });
    await f.add("one", "e", { matchExpressions: [
      { key: "app", operator: "In", values: ["e", "unused"] }, { key: "tier", operator: "NotIn", values: ["edge"] },
    ] });
    for (let i = 0; i < 40; i++) {
      await f.store.create(f.pods, { apiVersion: "v1", kind: "Pod", metadata: {
        namespace: "one", name: `other-${i}`, labels: { app: "other" },
      } });
    }
    await controller.run(stop.signal);
    assert.deepEqual(errors, []);
    assert.deepEqual(seen, ["pod-a", "pod-b", "pod-c", "pod-d", "pod-e"]);
    assert.deepEqual(f.store.podLists, ["one"]);
  } finally {
    clearTimeout(timeout);
    stop.abort();
    await f.store.close();
  }
});

test("HPA falls back to full matching for inherited Pod labels", { timeout: 5000 }, async () => {
  const f = await fixture(), stop = new AbortController(), seen: string[] = [], errors: unknown[] = [];
  const timeout = setTimeout(() => stop.abort(), 4000);
  const controller = new HorizontalPodAutoscalerController(f.store, f.registry, {
    resyncIntervalMs: 1, cpuInitializationPeriodMs: 0,
    onError: (error) => { errors.push(error); stop.abort(); },
    onPodMetrics: async (selected) => {
      seen.push(...selected.map((pod) => pod.metadata.name!));
      if (seen.length === 4) stop.abort();
      return metrics(selected);
    },
  });
  try {
    for (const name of ["a", "b", "c", "d"]) await f.add("one", name);
    for (let i = 0; i < 32; i++) {
      await f.store.create(f.pods, { apiVersion: "v1", kind: "Pod", metadata: { namespace: "one", name: `other-${i}` } });
    }
    f.store.transformPod = (pod) => {
      if (pod.metadata.name === "pod-d") pod.metadata.labels = Object.create({ app: "d" }) as Record<string, string>;
      return pod;
    };
    await controller.run(stop.signal);
    assert.deepEqual(errors, []);
    assert.deepEqual(seen, ["pod-a", "pod-b", "pod-c", "pod-d"]);
  } finally {
    clearTimeout(timeout);
    stop.abort();
    await f.store.close();
  }
});

test("HPA retries a failed Pod snapshot for the next autoscaler", { timeout: 5000 }, async () => {
  const f = await fixture(), stop = new AbortController(), errors: string[] = [];
  const timeout = setTimeout(() => stop.abort(), 4000);
  const controller = new HorizontalPodAutoscalerController(f.store, f.registry, {
    resyncIntervalMs: 1, cpuInitializationPeriodMs: 0,
    onError: (error) => errors.push(error instanceof Error ? error.message : String(error)),
    onPodMetrics: async (selected) => { stop.abort(); return metrics(selected); },
  });
  try {
    await f.add("one", "a");
    await f.add("one", "b");
    f.store.failNextPodList = true;
    await controller.run(stop.signal);
    assert.deepEqual(f.store.podLists, ["one", "one"]);
    assert.deepEqual(errors, ["Pod list unavailable"]);
  } finally {
    clearTimeout(timeout);
    stop.abort();
    await f.store.close();
  }
});
