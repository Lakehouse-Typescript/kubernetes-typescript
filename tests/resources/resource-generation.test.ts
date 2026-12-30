import assert from "node:assert/strict";
import test from "node:test";
import { initializeResourceGeneration, updateResourceGeneration } from "../../src/api/resource-generation.js";
import { openApiSchemaAtPath, openApiSemanticEqual, ResourceRegistry } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";

test("resource generations compare quantities and empty collections by their API schema", () => {
  const registry = new ResourceRegistry(), pods = registry.getByPlural("pods")!;
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "ns" },
    spec: { containers: [{ name: "app", image: "app", resources: { requests: { cpu: "1", memory: "1Gi" } } }] } };
  initializeResourceGeneration(pods, pod);
  const equivalent = structuredClone(pod);
  equivalent.spec = { ...equivalent.spec, nodeSelector: {}, imagePullSecrets: [], containers: [
    { name: "app", image: "app", resources: { requests: { cpu: "1000m", memory: "1073741824" } } },
  ] };
  assert.ok(openApiSchemaAtPath(pods, ["spec", "containers", "@item", "resources", "requests", "cpu"]));
  assert.equal(openApiSemanticEqual(pods, ["spec"], pod.spec, equivalent.spec), true);
  updateResourceGeneration(pods, equivalent, pod);
  assert.equal(equivalent.metadata.generation, 1);
  const changed = structuredClone(equivalent);
  (changed.spec!.containers as Array<{ resources: { requests: { cpu: string } } }>)[0]!.resources.requests.cpu = "1001m";
  updateResourceGeneration(pods, changed, equivalent);
  assert.equal(changed.metadata.generation, 2);
  assert.equal(openApiSemanticEqual(pods, ["spec", "nodeSelector"], undefined, { zone: "a" }), false);
  assert.equal(openApiSemanticEqual(pods, ["spec", "containers", "@item", "resources", "requests", "cpu"], "invalid", "1"), false);
});

test("generation changes follow resource-specific update strategies", () => {
  const registry = new ResourceRegistry();
  const deployments = registry.getByPlural("deployments", "apps", "v1")!;
  const daemonSets = registry.getByPlural("daemonsets", "apps", "v1")!;
  const priorities = registry.getByPlural("priorityclasses", "scheduling.k8s.io", "v1")!;
  const deployment: KubernetesObject = { apiVersion: deployments.apiVersion, kind: deployments.kind,
    metadata: { name: "web", namespace: "ns", annotations: { note: "one" } }, spec: { replicas: 1 } };
  initializeResourceGeneration(deployments, deployment);
  const annotated = structuredClone(deployment);
  annotated.metadata.annotations = { note: "two" };
  updateResourceGeneration(deployments, annotated, deployment);
  assert.equal(annotated.metadata.generation, 2);
  const status = structuredClone(annotated);
  status.status = { readyReplicas: 1 };
  updateResourceGeneration(deployments, status, annotated, true);
  assert.equal(status.metadata.generation, 2);
  const daemon: KubernetesObject = { apiVersion: daemonSets.apiVersion, kind: daemonSets.kind,
    metadata: { name: "daemon", namespace: "ns" }, spec: { template: { spec: { containers: [{ name: "app", image: "v1" }] } } } };
  initializeResourceGeneration(daemonSets, daemon);
  const updated = structuredClone(daemon);
  updated.spec = { template: { spec: { containers: [{ name: "app", image: "v2" }] } } };
  updateResourceGeneration(daemonSets, updated, daemon);
  assert.equal(updated.metadata.generation, 2);
  assert.equal(updated.metadata.annotations?.["deprecated.daemonset.template.generation"], "2");
  const deleting = structuredClone(updated);
  deleting.metadata.deletionTimestamp = "2026-01-01T00:00:00Z";
  updateResourceGeneration(daemonSets, deleting, updated);
  assert.equal(deleting.metadata.generation, 3);
  assert.equal(deleting.metadata.annotations?.["deprecated.daemonset.template.generation"], "2");
  const priority: KubernetesObject = { apiVersion: priorities.apiVersion, kind: priorities.kind, metadata: { name: "high" }, value: 1 };
  initializeResourceGeneration(priorities, priority);
  const next = structuredClone(priority);
  next.value = 2;
  updateResourceGeneration(priorities, next, priority);
  assert.equal(next.metadata.generation, 1);
});

test("schema-aware equality handles list selectors, maps, quantities and absent values", () => {
  const pods = new ResourceRegistry().getByPlural("pods")!;
  const quantityPath = ["spec", "containers", "@item", "resources", "requests", "cpu"];
  const schema = openApiSchemaAtPath(pods, quantityPath);
  assert.ok(schema);
  for (const item of ["k:{\"name\":\"app\"}", "v:app", "i:0"]) {
    assert.deepEqual(openApiSchemaAtPath(pods, ["spec", "containers", item, "resources", "requests", "cpu"]), schema);
  }
  assert.equal(openApiSchemaAtPath(pods, ["spec", "unknownField"]), undefined);
  assert.equal(openApiSemanticEqual(pods, quantityPath, "-1", "-1000m"), true);
  assert.equal(openApiSemanticEqual(pods, quantityPath, -1, "-1000m"), true);
  assert.equal(openApiSemanticEqual(pods, quantityPath, "1", "1001m"), false);
  assert.equal(openApiSemanticEqual(pods, ["spec", "nodeSelector"], undefined, {}), true);
  assert.equal(openApiSemanticEqual(pods, ["spec", "nodeSelector"], null, { zone: "east" }), false);
  assert.equal(openApiSemanticEqual(pods, ["spec", "containers"], null, []), true);
  assert.equal(openApiSemanticEqual(pods, ["spec", "containers"], [{ name: "a" }], [{ name: "b" }, { name: "c" }]), false);
  assert.equal(openApiSemanticEqual(pods, ["spec", "nodeSelector"], { zone: "east" }, { zone: "west" }), false);
  assert.equal(openApiSemanticEqual(pods, ["spec", "unknownField"], null, {}), false);
});

test("generation strategies cover templates, webhooks, endpoint labels, and annotation boundaries", () => {
  const registry = new ResourceRegistry();
  const templates = registry.getByPlural("podtemplates")!;
  const template: KubernetesObject = {
    apiVersion: templates.apiVersion, kind: templates.kind, metadata: { name: "template" },
    template: { metadata: { labels: { app: "one" } }, spec: { containers: [{ name: "app", image: "one" }] } },
  };
  initializeResourceGeneration(templates, template);
  const changedTemplate = structuredClone(template);
  changedTemplate.template = { metadata: { labels: { app: "two" } }, spec: { containers: [{ name: "app", image: "one" }] } };
  updateResourceGeneration(templates, changedTemplate, template);
  assert.equal(changedTemplate.metadata.generation, 2);

  const webhooks = registry.getByPlural("mutatingwebhookconfigurations", "admissionregistration.k8s.io", "v1")!;
  const configuration: KubernetesObject = {
    apiVersion: webhooks.apiVersion, kind: webhooks.kind, metadata: { name: "webhooks" }, webhooks: [],
  };
  initializeResourceGeneration(webhooks, configuration);
  const changedConfiguration = structuredClone(configuration);
  changedConfiguration.webhooks = [{ name: "validate" }];
  updateResourceGeneration(webhooks, changedConfiguration, configuration);
  assert.equal(changedConfiguration.metadata.generation, 2);

  const slices = registry.getByPlural("endpointslices", "discovery.k8s.io", "v1")!;
  const slice: KubernetesObject = {
    apiVersion: slices.apiVersion, kind: slices.kind, metadata: { name: "slice", labels: { zone: "a" } },
    addressType: "IPv4", endpoints: [], ports: [],
  };
  initializeResourceGeneration(slices, slice);
  const changedSlice = structuredClone(slice);
  changedSlice.metadata.labels = { zone: "b" };
  updateResourceGeneration(slices, changedSlice, slice);
  assert.equal(changedSlice.metadata.generation, 2);

  const daemonSets = registry.getByPlural("daemonsets", "apps", "v1")!;
  const invalid = (annotation: string): KubernetesObject => ({
    apiVersion: daemonSets.apiVersion, kind: daemonSets.kind,
    metadata: { name: "daemon", annotations: { "deprecated.daemonset.template.generation": annotation } },
    spec: { template: {} },
  });
  assert.throws(() => initializeResourceGeneration(daemonSets, invalid("invalid")), /invalid DaemonSet template generation/);
  assert.throws(() => initializeResourceGeneration(daemonSets, invalid("9223372036854775808")), /invalid DaemonSet template generation/);
  const withoutAnnotation = invalid("1");
  delete withoutAnnotation.metadata.annotations;
  const next = structuredClone(withoutAnnotation);
  updateResourceGeneration(daemonSets, next, withoutAnnotation);
  assert.equal(next.metadata.annotations?.["deprecated.daemonset.template.generation"], "0");
});

test("resource generations handle feature-gated APIs and absent metadata maps", () => {
  const registry = new ResourceRegistry();
  const csiDriver = registry.getByPlural("csidrivers", "storage.k8s.io")!;
  const driver: KubernetesObject = { apiVersion: csiDriver.apiVersion, kind: csiDriver.kind, metadata: { name: "driver" }, spec: {} };
  initializeResourceGeneration(csiDriver, driver);
  assert.equal(driver.metadata.generation, undefined);

  const disabledHpa = new ResourceRegistry(undefined, { hpaGeneration: false }).getByPlural("horizontalpodautoscalers", "autoscaling")!;
  const hpa: KubernetesObject = { apiVersion: disabledHpa.apiVersion, kind: disabledHpa.kind,
    metadata: { name: "scale", namespace: "default" }, spec: { minReplicas: 1 } };
  initializeResourceGeneration(disabledHpa, hpa);
  assert.equal(hpa.metadata.generation, undefined);

  const deployments = registry.getByPlural("deployments", "apps")!;
  const deployment: KubernetesObject = { apiVersion: deployments.apiVersion, kind: deployments.kind,
    metadata: { name: "web", namespace: "default" }, spec: { replicas: 1 } };
  initializeResourceGeneration(deployments, deployment);
  const sameDeployment = structuredClone(deployment);
  updateResourceGeneration(deployments, sameDeployment, deployment);
  assert.equal(sameDeployment.metadata.generation, 1);

  const endpointSlices = registry.getByPlural("endpointslices", "discovery.k8s.io")!;
  const slice: KubernetesObject = { apiVersion: endpointSlices.apiVersion, kind: endpointSlices.kind,
    metadata: { name: "slice", namespace: "default" }, addressType: "IPv4", endpoints: [], ports: [] };
  initializeResourceGeneration(endpointSlices, slice);
  const sameSlice = structuredClone(slice);
  updateResourceGeneration(endpointSlices, sameSlice, slice);
  assert.equal(sameSlice.metadata.generation, 1);
});
