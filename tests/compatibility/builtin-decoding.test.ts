import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../src/api/errors.js";
import { normalizeObject, ResourceRegistry } from "../../src/api/resources.js";

const registry = new ResourceRegistry();

function normalize(plural: string, group: string, object: Record<string, unknown>, version = "v1") {
  const resource = registry.getByPlural(plural, group, version);
  assert.ok(resource, `${group}/${version} ${plural}`);
  return normalizeObject({ metadata: { name: "example" }, ...object }, resource, resource.namespaced ? "default" : undefined);
}

const container = { name: "app", image: "example/app" };

test("numeric quantities are accepted and stored in canonical form", () => {
  const pod = normalize("pods", "", { spec: {
    containers: [{ ...container, resources: { requests: { cpu: 0.5, memory: 1073741824 }, limits: { cpu: 1, memory: "2048Mi" } },
      env: [{ name: "CPU", valueFrom: { resourceFieldRef: { resource: "limits.cpu", divisor: 1 } } }] }],
    volumes: [{ name: "scratch", emptyDir: { sizeLimit: 1000000 } }],
  } });
  const [app] = pod.spec!.containers as Array<Record<string, unknown>>;
  assert.deepEqual(app!.resources, { requests: { cpu: "500m", memory: "1073741824" }, limits: { cpu: "1", memory: "2Gi" } });
  assert.deepEqual((app!.env as Array<Record<string, unknown>>)[0]!.valueFrom, { resourceFieldRef: { resource: "limits.cpu", divisor: "1" } });
  assert.deepEqual((pod.spec!.volumes as unknown[])[0], { name: "scratch", emptyDir: { sizeLimit: "1M" } });

  const claim = normalize("persistentvolumeclaims", "", { spec: {
    accessModes: ["ReadWriteOnce"], resources: { requests: { storage: 1073741824 } },
  } });
  assert.deepEqual(claim.spec!.resources, { requests: { storage: "1073741824" } });
  const autoscaler = normalize("horizontalpodautoscalers", "autoscaling", { spec: {
    maxReplicas: 3, scaleTargetRef: { apiVersion: "apps/v1", kind: "Deployment", name: "web" },
    metrics: [{ type: "Pods", pods: { metric: { name: "requests" }, target: { type: "AverageValue", averageValue: 100 } } }],
  } }, "v2");
  assert.deepEqual((autoscaler.spec!.metrics as Array<{ pods: { target: unknown } }>)[0]!.pods.target, { type: "AverageValue", averageValue: "100" });
});

test("resource lists round up to thousandths like upstream", () => {
  const pod = normalize("pods", "", { spec: { containers: [{ ...container, resources: { requests: { cpu: "0.0001", memory: "100.5" } } }] } });
  assert.deepEqual((pod.spec!.containers as Array<Record<string, unknown>>)[0]!.resources, { requests: { cpu: "1m", memory: "100500m" } });
});

test("null fields count as unset and null map values as empty", () => {
  const configMap = normalize("configmaps", "", { metadata: { name: "example", labels: null, annotations: { note: null } }, data: { key: null } });
  assert.equal(Object.hasOwn(configMap.metadata, "labels"), false);
  assert.deepEqual(configMap.metadata.annotations, { note: "" });
  assert.deepEqual(configMap.data, { key: "" });

  const pod = normalize("pods", "", { spec: { containers: [container], affinity: null, topologySpreadConstraints: null } });
  assert.equal(Object.hasOwn(pod.spec!, "affinity"), false);
  assert.equal(Object.hasOwn(pod.spec!, "topologySpreadConstraints"), false);

  const template = { metadata: { labels: { app: "web" } }, spec: { containers: [container] } };
  const deployment = normalize("deployments", "apps", { spec: {
    selector: { matchLabels: { app: "web" } }, template, strategy: { type: "Recreate", rollingUpdate: null },
  } });
  assert.deepEqual(deployment.spec!.strategy, { type: "Recreate" });
  const budget = normalize("poddisruptionbudgets", "policy", { spec: { minAvailable: 1, maxUnavailable: null, selector: { matchLabels: { app: "web" } } } });
  assert.equal(Object.hasOwn(budget.spec!, "maxUnavailable"), false);
  const job = normalize("jobs", "batch", { spec: {
    template: { spec: { restartPolicy: "Never", containers: [container] } },
    successPolicy: null, backoffLimitPerIndex: null, maxFailedIndexes: null,
  } });
  for (const field of ["successPolicy", "backoffLimitPerIndex", "maxFailedIndexes"]) assert.equal(Object.hasOwn(job.spec!, field), false, field);
});

test("custom resources keep their nulls and int-or-string values", () => {
  const custom = new ResourceRegistry([]);
  const [widgets] = custom.registerCustomResourceDefinition({
    apiVersion: "apiextensions.k8s.io/v1", kind: "CustomResourceDefinition", metadata: { name: "widgets.example.test" },
    spec: { group: "example.test", scope: "Namespaced", names: { plural: "widgets", singular: "widget", kind: "Widget" },
      versions: [{ name: "v1", served: true, storage: true, schema: { openAPIV3Schema: { type: "object", properties: {
        spec: { type: "object", properties: {
          size: { "x-kubernetes-int-or-string": true }, note: { type: "string", nullable: true },
        } },
      } } } }] },
  });
  const widget = normalizeObject({ apiVersion: "example.test/v1", kind: "Widget", metadata: { name: "example" },
    spec: { size: "1024Mi", note: null } }, widgets!, "default");
  assert.deepEqual(widget.spec, { size: "1024Mi", note: null });
});

test("fields that upstream reads as zero values are not required", () => {
  const template = { metadata: { labels: { app: "web" } }, spec: { containers: [{ ...container,
    readinessProbe: { httpGet: { port: 8080, httpHeaders: [{ name: "X-Probe" }] } } }] } };
  const deployment = normalize("deployments", "apps", { spec: { selector: { matchLabels: { app: "web" } }, template }, status: {} });
  const [app] = (deployment.spec!.template as { spec: { containers: Array<{ readinessProbe: { httpGet: { httpHeaders: unknown } } }> } }).spec.containers;
  assert.deepEqual(app!.readinessProbe.httpGet.httpHeaders, [{ name: "X-Probe", value: "" }]);
  assert.doesNotThrow(() => normalize("replicasets", "apps", { spec: { selector: { matchLabels: { app: "web" } }, template }, status: {} }));
  assert.throws(() => normalize("configmaps", "", { data: { key: 1 } }), (error: unknown) => error instanceof ApiError);
});
