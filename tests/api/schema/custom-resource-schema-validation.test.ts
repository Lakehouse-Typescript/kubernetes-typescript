import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { normalizeObject, ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";

const definition: KubernetesObject = {
  apiVersion: "apiextensions.k8s.io/v1", kind: "CustomResourceDefinition", metadata: { name: "widgets.example.com" },
  spec: { group: "example.com", scope: "Namespaced", names: { plural: "widgets", kind: "Widget" },
    versions: [{ name: "v1", served: true, storage: true, schema: { openAPIV3Schema: {
      type: "object", properties: { spec: { type: "object", required: ["count", "code"], properties: {
        count: { type: "integer", minimum: 2, maximum: 10, format: "int32" },
        code: { type: "string", minLength: 2, maxLength: 4, pattern: "^[A-Z]+$" },
        time: { type: "string", format: "date-time" },
        tags: { type: "array", minItems: 2, maxItems: 3, uniqueItems: true, items: { type: "string", enum: ["fast", "safe"] } },
        limits: { type: "object", minProperties: 1, maxProperties: 2, additionalProperties: { type: "number", minimum: 0, maximum: 1 } },
        target: { "x-kubernetes-int-or-string": true },
        embedded: { type: "object", "x-kubernetes-embedded-resource": true, "x-kubernetes-preserve-unknown-fields": true },
      } } },
    } } }],
  },
};

const registry = new ResourceRegistry();
const [widgets] = registry.registerCustomResourceDefinition(definition);
assert.ok(widgets);
const widget = (spec: Record<string, unknown>) => normalizeObject({ metadata: { name: "sample" }, spec }, widgets, "ns", { fieldValidation: "Strict" });

function fields(action: () => unknown): string[] {
  try { action(); } catch (error) {
    assert.ok(error instanceof ApiError);
    return (error.details.causes ?? []).map((cause) => cause.field ?? "");
  }
  assert.fail("expected validation to fail");
}

test("custom resource schemas validate constraints and retain embedded fields", () => {
  const valid = widget({ count: 4, code: "AB", time: "2026-01-01T00:00:00Z", tags: ["fast", "safe"],
    limits: { cpu: 0.5 }, target: 80, embedded: { apiVersion: "v1", kind: "ConfigMap", data: { key: "value" } } });
  assert.deepEqual((valid.spec?.embedded as { data: unknown }).data, { key: "value" });
  const invalid = fields(() => widget({ count: 2_147_483_648, code: "x", time: "yesterday", tags: ["bad", "bad", "fast", "safe"],
    limits: { a: -1, b: 2, c: 0 }, target: 1.5, embedded: { apiVersion: "bad/version/extra", kind: "Bad Kind" } }));
  for (const field of ["spec.count", "spec.code", "spec.time", "spec.tags", "spec.tags[0]", "spec.tags[1]", "spec.limits",
    "spec.limits.a", "spec.limits.b", "spec.target", "spec.embedded.apiVersion", "spec.embedded.kind"]) {
    assert.ok(invalid.includes(field), field);
  }
  assert.deepEqual(fields(() => widget({ count: 1, code: "ABCDE", tags: [], limits: {} })).sort(),
    ["spec.code", "spec.count", "spec.limits", "spec.tags"].sort());
  assert.deepEqual(fields(() => widget({})).sort(), ["spec.code", "spec.count"].sort());
});
