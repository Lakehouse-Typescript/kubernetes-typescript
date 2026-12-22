import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry, type ResourceDefinition } from "../src/api/resources.js";
import type { KubernetesObject } from "../src/api/types.js";
import { HorizontalPodAutoscalerController } from "../src/cluster/horizontal-pod-autoscaler-controller.js";
import { MemoryObjectStore } from "../src/storage/memory-object-store.js";

function widgetDefinition(labelSelectorPath?: string): KubernetesObject {
  const scale = {
    specReplicasPath: ".spec.scaling.replicas",
    statusReplicasPath: ".status.scaling.replicas",
    ...(labelSelectorPath === undefined ? {} : { labelSelectorPath }),
  };
  return {
    apiVersion: "apiextensions.k8s.io/v1",
    kind: "CustomResourceDefinition",
    metadata: { name: "widgets.example.com" },
    spec: {
      group: "example.com",
      scope: "Namespaced",
      names: { plural: "widgets", kind: "Widget" },
      versions: [{
        name: "v1",
        served: true,
        storage: true,
        subresources: { scale },
        schema: { openAPIV3Schema: { type: "object", properties: {
          spec: { type: "object", properties: {
            scaling: { type: "object", properties: { replicas: { type: "integer" } } },
          } },
          status: { type: "object", properties: {
            scaling: { type: "object", properties: { replicas: { type: "integer" } } },
            podSelector: { type: "string" },
          } },
        } } },
      }],
    },
  };
}

function hpaController(
  store: MemoryObjectStore,
  registry: ResourceRegistry,
): HorizontalPodAutoscalerController & {
  reconcileOne(resource: ResourceDefinition, object: KubernetesObject): Promise<void>;
} {
  return new HorizontalPodAutoscalerController(store, registry, {
    tolerance: 0,
    cpuInitializationPeriodMs: 0,
    onPodMetrics: async (pods) => new Map(pods.map((pod) => [
      `test/${String(pod.metadata.name)}`,
      { apiVersion: "metrics.k8s.io/v1beta1", kind: "PodMetrics", metadata: pod.metadata,
        containers: [{ name: "app", usage: { cpu: "200m" } }] } satisfies KubernetesObject,
    ])),
  }) as HorizontalPodAutoscalerController & {
    reconcileOne(resource: ResourceDefinition, object: KubernetesObject): Promise<void>;
  };
}

async function createWidgetTarget(store: MemoryObjectStore, registry: ResourceRegistry, labelSelectorPath?: string) {
  registry.registerCustomResourceDefinition(widgetDefinition(labelSelectorPath));
  const widgets = registry.getByPlural("widgets", "example.com", "v1")!;
  const pods = registry.getByPlural("pods")!;
  const autoscalers = registry.getByPlural("horizontalpodautoscalers", "autoscaling", "v2")!;
  const widget = await store.create(widgets, {
    apiVersion: "example.com/v1", kind: "Widget", metadata: { namespace: "test", name: "sample" },
    spec: { scaling: { replicas: 2 } }, status: { scaling: { replicas: 2 }, podSelector: "app=widget" },
  });
  for (const name of ["widget-0", "widget-1"]) {
    await store.create(pods, {
      apiVersion: "v1", kind: "Pod", metadata: { namespace: "test", name, labels: { app: "widget" } },
      spec: { containers: [{ name: "app", resources: { requests: { cpu: "100m" } } }] },
      status: { phase: "Running", startTime: "2020-01-01T00:00:00Z",
        conditions: [{ type: "Ready", status: "True", lastTransitionTime: "2020-01-01T00:00:01Z" }] },
    });
  }
  const autoscaler = await store.create(autoscalers, {
    apiVersion: "autoscaling/v2", kind: "HorizontalPodAutoscaler",
    metadata: { namespace: "test", name: "widget" },
    spec: {
      scaleTargetRef: { apiVersion: "example.com/v1", kind: "Widget", name: "sample" },
      minReplicas: 1,
      maxReplicas: 10,
      metrics: [{ type: "Resource", resource: { name: "cpu", target: { type: "Utilization", averageUtilization: 80 } } }],
    },
  });
  return { widgets, autoscalers, widget, autoscaler };
}

test("HPA updates a custom scale through nested replica and selector paths", async () => {
  const store = new MemoryObjectStore();
  const registry = new ResourceRegistry();
  try {
    const resources = await createWidgetTarget(store, registry, ".status.podSelector");
    const controller = hpaController(store, registry);
    await controller.reconcileOne(resources.autoscalers, resources.autoscaler);

    const updated = await store.get(resources.widgets, "test", "sample");
    assert.equal(updated?.spec?.scaling && (updated.spec.scaling as Record<string, unknown>).replicas, 4);
    assert.equal((updated?.status?.scaling as Record<string, unknown> | undefined)?.replicas, 2);
  } finally {
    await store.close();
  }
});

test("HPA rejects a custom scale that omits its pod selector path", async () => {
  const store = new MemoryObjectStore();
  const registry = new ResourceRegistry();
  try {
    const resources = await createWidgetTarget(store, registry);
    const controller = hpaController(store, registry);
    await assert.rejects(controller.reconcileOne(resources.autoscalers, resources.autoscaler), /missing a selector/);
  } finally {
    await store.close();
  }
});
