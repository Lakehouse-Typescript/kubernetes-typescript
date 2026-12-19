import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../src/api/errors.js";
import { normalizeObject, ResourceRegistry } from "../src/api/resources.js";

const pods = new ResourceRegistry().getByPlural("pods")!;

function normalize(container: object, group = "containers") {
  return normalizeObject({ metadata: { name: "app" }, spec: { [group]: [{ name: "app", image: "app", ...container }],
    ...(group === "containers" ? {} : { containers: [{ name: "main", image: "app" }] }) } }, pods, "ns");
}

function invalid(field: string) {
  return (error: unknown) => error instanceof ApiError && error.details.causes?.some((cause) => cause.field === field) === true;
}

test("Environment sources validate names and selectors across container types", () => {
  for (const group of ["containers", "initContainers", "ephemeralContainers"]) {
    const prefix = `spec.${group}[0]`;
    assert.doesNotThrow(() => normalize({ env: [
      { name: "1 relaxed.name", value: "value" },
      { name: "NODE", valueFrom: { fieldRef: { fieldPath: "spec.nodeName" } } },
      { name: "LABEL", valueFrom: { fieldRef: { fieldPath: "metadata.labels['example.com/key']" } } },
      { name: "CPU", valueFrom: { resourceFieldRef: { resource: "limits.cpu", divisor: "1m" } } },
      { name: "KEY", valueFrom: { secretKeyRef: { name: "secret", key: "key.name" } } },
    ], envFrom: [{ prefix: "1 prefix", configMapRef: { name: "config" } }] }, group));
    assert.throws(() => normalize({ env: [{ name: "bad=name" }] }, group), invalid(prefix + ".env[0].name"));
    assert.throws(() => normalize({ env: [{ name: "A", valueFrom: { fieldRef: { fieldPath: "metadata.labels" } } }] }, group),
      invalid(prefix + ".env[0].valueFrom.fieldRef.fieldPath"));
    assert.throws(() => normalize({ env: [{ name: "A", value: "x", valueFrom: { secretKeyRef: { name: "s", key: "k" } } }] }, group),
      invalid(prefix + ".env[0].valueFrom"));
  }
});

test("Environment references validate keys and source unions", () => {
  const prefix = "spec.containers[0]";
  assert.throws(() => normalize({ env: [{ name: "A", valueFrom: {} }] }), invalid(prefix + ".env[0].valueFrom"));
  assert.throws(() => normalize({ env: [{ name: "A", valueFrom: { configMapKeyRef: { name: "Bad", key: "../key" } } }] }),
    invalid(prefix + ".env[0].valueFrom.configMapKeyRef.key"));
  assert.throws(() => normalize({ envFrom: [{ configMapRef: { name: "config" }, secretRef: { name: "secret" } }] }),
    invalid(prefix + ".envFrom[0]"));
  assert.throws(() => normalize({ envFrom: [{ prefix: "bad=", secretRef: { name: "secret" } }] }),
    invalid(prefix + ".envFrom[0].prefix"));
  assert.throws(() => normalize({ env: [{ name: "A", valueFrom: { resourceFieldRef: { resource: "requests.cpu", divisor: "2" } } }] }),
    invalid(prefix + ".env[0].valueFrom.resourceFieldRef.divisor"));
});
