import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { validateDownwardSelector, validateDownwardVolume } from "../../../src/api/downward-volume.js";
import { normalizeObject, ResourceRegistry } from "../../../src/api/resources.js";
import type { StatusCause } from "../../../src/api/types.js";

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
  for (const divisor of ["1", "1k", "1Mi", "1024Mi", "1.0e0", "."]) {
    assert.doesNotThrow(() => normalize("limits.memory", divisor), String(divisor));
  }
  for (const [resource, divisor] of [["requests.cpu", "500m"], ["limits.cpu", "1Gi"], ["limits.memory", "1024"],
    ["limits.memory", "1e3"], ["limits.memory", "01"], ["limits.memory", "-1"], ["limits.memory", ".5"],
    ["requests.hugepages-2Mi", "2Mi"]]) {
    assert.throws(() => normalize(resource!, divisor!), invalid("spec.volumes[0].downwardAPI.items[0].resourceFieldRef.divisor"));
  }
  const unsupported: StatusCause[] = [];
  validateDownwardSelector({ resourceFieldRef: { containerName: "app", resource: "memory" } }, "item", unsupported);
  assert.ok(unsupported.some((cause) => cause.field === "item.resourceFieldRef.resource"));
});

test("downward selectors validate malformed references and environment fields", () => {
  const causes: StatusCause[] = [];
  validateDownwardSelector({}, "item", causes);
  validateDownwardSelector({ fieldRef: "invalid" }, "item", causes);
  validateDownwardSelector({ fieldRef: { apiVersion: "v2", fieldPath: "" } }, "item", causes);
  validateDownwardSelector({ resourceFieldRef: false }, "item", causes);
  validateDownwardSelector({ resourceFieldRef: { containerName: "", resource: 4 } }, "item", causes);
  validateDownwardSelector({
    fieldRef: { apiVersion: "v1", fieldPath: "spec.nodeName" },
    resourceFieldRef: { containerName: "app", resource: "limits.cpu" },
  }, "environment", causes, false);
  validateDownwardSelector({ resourceFieldRef: { containerName: "app", resource: "limits.cpu", divisor: {} } }, "item", causes);
  validateDownwardSelector({ resourceFieldRef: { containerName: "app", resource: "limits.memory", divisor: "invalid" } }, "item", causes);
  validateDownwardSelector({ resourceFieldRef: { containerName: "app", resource: "limits.memory", divisor: "1Gi" } }, "item", causes);
  validateDownwardSelector({ resourceFieldRef: { containerName: "app", resource: "requests.cpu", divisor: 1 } }, "item", causes);

  for (const field of [
    "item",
    "item.fieldRef",
    "item.fieldRef.apiVersion",
    "item.fieldRef.fieldPath",
    "item.resourceFieldRef",
    "item.resourceFieldRef.containerName",
    "item.resourceFieldRef.resource",
    "environment",
    "item.resourceFieldRef.divisor",
  ]) assert.ok(causes.some((cause) => cause.field === field), field);
  assert.doesNotThrow(() => validateDownwardSelector({
    fieldRef: { apiVersion: "v1", fieldPath: "status.podIP" },
  }, "environment", [], false));
});

test("downward volume items validate path, mode, and reference shapes", () => {
  const causes: StatusCause[] = [];
  validateDownwardVolume({ defaultMode: 0o1000, items: "invalid" }, "volume", causes);
  validateDownwardVolume({ defaultMode: 0o644, items: [
    null,
    { path: "" },
    { path: "../escape", mode: 1.5, fieldRef: { apiVersion: "v1", fieldPath: "metadata.name" } },
    { path: "valid/path", mode: 0, resourceFieldRef: { containerName: "app", resource: "limits.memory", divisor: "1.5" } },
  ] }, "volume", causes);

  for (const field of [
    "volume.defaultMode",
    "volume.items[1].path",
    "volume.items[1]",
    "volume.items[2].path",
    "volume.items[2].mode",
    "volume.items[3].resourceFieldRef.divisor",
  ]) assert.ok(causes.some((cause) => cause.field === field), field);
  assert.doesNotThrow(() => validateDownwardVolume({ defaultMode: 0o600, items: [] }, "volume", []));
});
