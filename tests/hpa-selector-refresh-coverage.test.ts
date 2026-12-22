import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../src/api/resources.js";
import { parseLabelSelector } from "../src/api/selectors.js";
import type { KubernetesObject } from "../src/api/types.js";
import { HorizontalPodAutoscalerController } from "../src/cluster/horizontal-pod-autoscaler-controller.js";
import { MemoryObjectStore } from "../src/storage/memory-object-store.js";

type SelectorEntry = { namespace: string; name: string; selector: unknown };

function autoscaler(name: string, targetName: string, spec: Record<string, unknown>, options: {
  namespace?: string | null;
  conditions?: unknown[];
  uid?: string;
} = {}): KubernetesObject {
  return {
    apiVersion: "autoscaling/v2",
    kind: "HorizontalPodAutoscaler",
    metadata: { name, namespace: options.namespace === null ? undefined : options.namespace ?? "test",
      ...(options.uid === undefined ? {} : { uid: options.uid }) },
    spec: { scaleTargetRef: { apiVersion: "apps/v1", kind: "Deployment", name: targetName }, maxReplicas: 10, ...spec },
    ...(options.conditions === undefined ? {} : { status: { conditions: options.conditions } }),
  };
}

test("HPA selector refresh skips invalid targets and retains prior selectors after parse errors", async () => {
  const store = new MemoryObjectStore();
  const registry = new ResourceRegistry();
  const deployments = registry.getByPlural("deployments", "apps", "v1")!;
  const controller = new HorizontalPodAutoscalerController(store, registry) as HorizontalPodAutoscalerController & {
    refreshSelectors(objects: KubernetesObject[]): Promise<void>;
    selectors: Map<string, SelectorEntry>;
  };
  try {
    const createDeployment = async (name: string, replicas: number, selector?: Record<string, unknown>) => store.create(deployments, {
      apiVersion: "apps/v1", kind: "Deployment", metadata: { namespace: "test", name },
      spec: { replicas, ...(selector === undefined ? {} : { selector }) },
    });
    await createDeployment("valid", 2, { matchLabels: { app: "valid" } });
    await createDeployment("too-large", 8, { matchLabels: { app: "high" } });
    await createDeployment("zero", 0, { matchLabels: { app: "zero" } });
    await createDeployment("empty-selector", 2);
    await createDeployment("invalid-selector", 2, { matchLabels: { "bad key": "value" } });

    const missingNamespace = autoscaler("missing-namespace", "valid", {}, { namespace: null });
    const unknownResource = autoscaler("unknown-resource", "valid", {
      scaleTargetRef: { apiVersion: "example.com/v1", kind: "Missing", name: "valid" },
    });
    const missingKind = autoscaler("missing-kind", "valid", {
      scaleTargetRef: { apiVersion: "apps/v1", name: "valid" },
    });
    const missingVersionCustomKind = autoscaler("missing-version-custom-kind", "valid", {
      scaleTargetRef: { kind: "Widget", name: "valid" },
    });
    const malformedVersion = autoscaler("malformed-version", "valid", {
      scaleTargetRef: { apiVersion: "apps/v1/extra", kind: "Deployment", name: "valid" },
    });
    const emptyVersion = autoscaler("empty-version", "valid", {
      scaleTargetRef: { apiVersion: "apps/", kind: "Deployment", name: "valid" },
    });
    const fallbackVersion = autoscaler("fallback-version", "valid", {
      scaleTargetRef: { apiVersion: "apps/v99", kind: "Deployment", name: "valid" },
    });
    const defaultVersion = autoscaler("default-version", "valid", {
      scaleTargetRef: { kind: "Deployment", name: "valid" },
    });
    const missingTarget = autoscaler("missing-target", "does-not-exist", {});
    const invalidMinimum = autoscaler("invalid-minimum", "valid", { minReplicas: -1 });
    const zeroWithoutMetric = autoscaler("zero-without-metric", "valid", { minReplicas: 0 });
    const zeroWithoutCondition = autoscaler("zero-without-condition", "zero", { minReplicas: 0, metrics: [
      { type: "External", external: { metric: { name: "queue" }, target: { type: "Value", value: "1" } } },
    ] });
    const tooLarge = autoscaler("too-large", "too-large", { maxReplicas: 5 });
    const noSelector = autoscaler("no-selector", "empty-selector", {});
    const invalidSelector = autoscaler("invalid-selector", "invalid-selector", {});
    const valid = autoscaler("valid-hpa", "valid", {});
    const autoscalers = [
      missingNamespace,
      unknownResource,
      missingKind,
      missingVersionCustomKind,
      malformedVersion,
      emptyVersion,
      fallbackVersion,
      defaultVersion,
      missingTarget,
      invalidMinimum,
      zeroWithoutMetric,
      zeroWithoutCondition,
      tooLarge,
      noSelector,
      invalidSelector,
      valid,
    ];

    const priorSelector = { namespace: "test", name: "invalid-selector", selector: parseLabelSelector("app=retained") };
    controller.selectors.set("test/invalid-selector/", priorSelector);
    await controller.refreshSelectors(autoscalers);

    assert.equal(controller.selectors.has("test/missing-namespace/"), false);
    assert.equal(controller.selectors.has("test/unknown-resource/"), false);
    assert.equal(controller.selectors.has("test/missing-kind/"), false);
    assert.equal(controller.selectors.has("test/missing-version-custom-kind/"), false);
    assert.equal(controller.selectors.has("test/malformed-version/"), false);
    assert.equal(controller.selectors.has("test/empty-version/"), false);
    assert.equal(controller.selectors.has("test/fallback-version/"), true);
    assert.equal(controller.selectors.has("test/default-version/"), true);
    assert.equal(controller.selectors.has("test/missing-target/"), false);
    assert.equal(controller.selectors.has("test/invalid-minimum/"), false);
    assert.equal(controller.selectors.has("test/zero-without-metric/"), false);
    assert.equal(controller.selectors.has("test/zero-without-condition/"), false);
    assert.equal(controller.selectors.has("test/too-large/"), false);
    assert.equal(controller.selectors.has("test/no-selector/"), false);
    assert.equal(controller.selectors.get("test/invalid-selector/"), priorSelector);
    assert.deepEqual(controller.selectors.get("test/valid-hpa/")?.name, "valid-hpa");
  } finally {
    await store.close();
  }
});

test("HPA selector refresh accepts a previously scaled zero target when its metric supports zero", async () => {
  const store = new MemoryObjectStore();
  const registry = new ResourceRegistry();
  const deployments = registry.getByPlural("deployments", "apps", "v1")!;
  const controller = new HorizontalPodAutoscalerController(store, registry, { scaleToZero: true }) as HorizontalPodAutoscalerController & {
    refreshSelectors(objects: KubernetesObject[]): Promise<void>;
    selectors: Map<string, SelectorEntry>;
  };
  try {
    await store.create(deployments, {
      apiVersion: "apps/v1", kind: "Deployment", metadata: { namespace: "test", name: "zero" },
      spec: { replicas: 0, selector: { matchLabels: { app: "zero" } } },
    });
    await controller.refreshSelectors([autoscaler("zero-hpa", "zero", {
      minReplicas: 0,
      metrics: [{ type: "External", external: { metric: { name: "queue" }, target: { type: "Value", value: "1" } } }],
    }, { conditions: [{ type: "ScaledToZero", status: "True" }] })]);

    assert.equal(controller.selectors.has("test/zero-hpa/"), true);
  } finally {
    await store.close();
  }
});
