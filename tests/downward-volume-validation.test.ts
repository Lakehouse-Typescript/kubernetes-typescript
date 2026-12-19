import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../src/api/errors.js";
import { normalizeObject, ResourceRegistry } from "../src/api/resources.js";

const pods = new ResourceRegistry().getByPlural("pods")!;

function pod(items: unknown[], projected: boolean) {
  const source = { items };
  const volume = projected ? { name: "info", projected: { sources: [{ downwardAPI: source }] } }
    : { name: "info", downwardAPI: source };
  return { metadata: { name: "app" }, spec: { containers: [{ name: "app", image: "app" }], volumes: [volume] } };
}

function invalid(field: string) {
  return (error: unknown) => error instanceof ApiError && error.details.causes?.some((cause) => cause.field === field) === true;
}

test("Downward API volume selectors validate fields in standalone and projected volumes", () => {
  for (const projected of [false, true]) {
    const prefix = projected ? "spec.volumes[0].projected.sources[0].downwardAPI.items[0]" : "spec.volumes[0].downwardAPI.items[0]";
    const normalize = (item: object) => normalizeObject(pod([item], projected), pods, "ns");
    assert.doesNotThrow(() => normalize({ path: "labels", fieldRef: { fieldPath: "metadata.labels['example.com/team']" } }));
    assert.doesNotThrow(() => normalize({ path: "annotations", fieldRef: { fieldPath: "metadata.annotations['Example.com/Key']" } }));
    assert.throws(() => normalize({ path: "info" }), invalid(prefix));
    assert.throws(() => normalize({ path: "info", fieldRef: { fieldPath: "spec.nodeName" } }), invalid(prefix + ".fieldRef.fieldPath"));
    assert.throws(() => normalize({ path: "info", fieldRef: { apiVersion: "v2", fieldPath: "metadata.name" } }), invalid(prefix + ".fieldRef.apiVersion"));
    assert.throws(() => normalize({ path: "info", fieldRef: { fieldPath: "metadata.labels['bad key']" } }), invalid(prefix + ".fieldRef.fieldPath"));
    assert.throws(() => normalize({ path: "info", fieldRef: { fieldPath: "metadata.name" },
      resourceFieldRef: { containerName: "app", resource: "limits.cpu" } }), invalid(prefix));
    assert.throws(() => normalize({ path: "info", resourceFieldRef: { resource: "limits.cpu" } }), invalid(prefix + ".resourceFieldRef.containerName"));
    assert.throws(() => normalize({ path: "info", resourceFieldRef: { containerName: "app", resource: "limits.example.com/gpu" } }),
      invalid(prefix + ".resourceFieldRef.resource"));
  }
});

test("Downward API resource divisors follow Kubernetes quantity formats", () => {
  const normalize = (resource: string, divisor: unknown) => normalizeObject(pod([{ path: "resource",
    resourceFieldRef: { containerName: "app", resource, divisor } }], false), pods, "ns");
  for (const divisor of ["0", "1", "1m", "1000m", "1.0", "1000u"]) {
    assert.doesNotThrow(() => normalize("requests.cpu", divisor), String(divisor));
  }
  for (const divisor of ["1", "1k", "1Mi", "1024Mi", "1.0e0"]) {
    assert.doesNotThrow(() => normalize("limits.memory", divisor), String(divisor));
  }
  for (const [resource, divisor] of [["requests.cpu", "500m"], ["limits.cpu", "1Gi"], ["limits.memory", "1024"],
    ["limits.memory", "1e3"], ["limits.memory", "01"], ["limits.memory", "-1"], ["requests.hugepages-2Mi", "2Mi"]]) {
    assert.throws(() => normalize(resource!, divisor!), invalid("spec.volumes[0].downwardAPI.items[0].resourceFieldRef.divisor"));
  }
});
