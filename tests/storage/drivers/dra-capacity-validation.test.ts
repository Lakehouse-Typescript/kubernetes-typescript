import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { normalizeObject, ResourceRegistry } from "../../../src/api/resources.js";

const registry = new ResourceRegistry();
const slices = registry.getByPlural("resourceslices", "resource.k8s.io", "v1")!;
const claims = registry.getByPlural("resourceclaims", "resource.k8s.io", "v1")!;
const prefix = 'spec.devices[0].capacity["memory"].requestPolicy';

function slice(policy: unknown, multiple = true) {
  return normalizeObject({ metadata: { name: "slice" }, spec: { driver: "example.com", allNodes: true,
    pool: { name: "pool", generation: 1, resourceSliceCount: 1 },
    devices: [{ name: "device", allowMultipleAllocations: multiple, capacity: { memory: { value: "8Gi", requestPolicy: policy } } }],
  } }, slices, undefined);
}

function fields(action: () => unknown): string[] {
  try { action(); } catch (error) {
    assert.ok(error instanceof ApiError);
    return (error.details.causes ?? []).map((cause) => cause.field ?? "");
  }
  assert.fail("Expected invalid capacity policy");
}

test("DRA capacity policies validate defaults, ranges and step boundaries", () => {
  for (const policy of [{}, { default: "2Gi", validValues: ["2Gi", "4Gi"] },
    { default: "4Gi", validRange: { min: "2Gi", max: "8Gi", step: "2Gi" } },
    { default: "2Gi", validRange: { min: "1Gi" } }]) assert.doesNotThrow(() => slice(policy));
  const cases: Array<[unknown, string[]]> = [
    [{ validValues: ["1Gi"] }, [".default"]],
    [{ default: "1Gi", validValues: Array.from({ length: 11 }, (_, i) => `${i + 1}Gi`) }, [".validValues", ".validValues[8]"]],
    [{ default: "2Gi", validValues: ["2Gi"], validRange: { min: "1Gi" } }, [""]],
    [{ default: "bad", validValues: ["bad", "2Gi"] }, [".default", ".validValues[0]"]],
    [{ default: "1Gi", validRange: { min: "9Gi", max: "10Gi", step: "1Gi" } },
      [".default", ".validRange.min", ".validRange.max", ".validRange.step"]],
    [{ default: "8Gi", validRange: { min: "4Gi", max: "2Gi", step: "0" } }, [".default", ".validRange.max", ".validRange.step"]],
    [{ default: "3Gi", validRange: { min: "2Gi", max: "7Gi", step: "2Gi" } }, [".default", ".validRange.max"]],
  ];
  for (const [policy, expected] of cases) {
    const actual = fields(() => slice(policy));
    for (const suffix of expected) assert.ok(actual.includes(prefix + suffix), `${JSON.stringify(policy)} ${suffix}: ${actual.join(", ")}`);
  }
  const schemaPrefix = "spec.devices[0].capacity.memory.requestPolicy";
  for (const [policy, field] of [["invalid", ""], [{ validValues: "bad" }, ".validValues"],
    [{ validRange: {} }, ".validRange.min"], [{ default: "2Gi", validRange: "bad" }, ".validRange"]] as const) {
    assert.ok(fields(() => slice(policy)).includes(schemaPrefix + field));
  }
  assert.ok(fields(() => slice({ default: "1Gi", validValues: ["1Gi"] }, false)).includes(prefix));
});

test("DRA requests report malformed capacity maps and quantities at their source", () => {
  const requests = [
    { name: "exact", exactly: { deviceClassName: "gpu", capacity: { requests: { "bad/name/again": "-2" } } } },
    { name: "alternative", firstAvailable: [{ name: "alt", deviceClassName: "gpu", capacity: { requests: { "bad/name/again": "-2" } } }] },
  ];
  const actual = fields(() => normalizeObject({ metadata: { name: "claim" }, spec: { devices: { requests } } }, claims, "ns"));
  for (const field of ['spec.devices.requests[0].exactly.capacity.requests["bad/name/again"]',
    'spec.devices.requests[1].firstAvailable[0].capacity.requests["bad/name/again"]']) assert.ok(actual.includes(field), field);
  const beta = registry.getByPlural("resourceclaims", "resource.k8s.io", "v1beta1")!;
  assert.ok(fields(() => normalizeObject({ metadata: { name: "claim" }, spec: { devices: { requests: [
    { name: "direct", deviceClassName: "gpu", capacity: { requests: { memory: "-2" } } },
  ] } } }, beta, "ns")).includes('spec.devices.requests[0].capacity.requests["memory"]'));
});
