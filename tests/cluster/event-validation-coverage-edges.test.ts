import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../src/api/errors.js";
import { validateEventWrite } from "../../src/api/event-validation.js";
import { ResourceRegistry } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";

const registry = new ResourceRegistry();
const core = registry.getByPlural("events", "", "v1")!;
const events = registry.getByPlural("events", "events.k8s.io", "v1")!;

function eventV1(overrides: Partial<KubernetesObject> = {}): KubernetesObject {
  return {
    apiVersion: "events.k8s.io/v1",
    kind: "Event",
    metadata: { name: "example", namespace: "ns" },
    regarding: { kind: "Pod", name: "web", namespace: "ns" },
    eventTime: "2026-01-01T00:00:00.123456789123Z",
    reportingController: "example.com/controller",
    reportingInstance: "worker",
    action: "Started",
    reason: "Started",
    type: "Normal",
    note: "started",
    ...overrides,
  };
}

function fields(error: unknown): string[] {
  assert.ok(error instanceof ApiError);
  return error.details.causes?.map((cause) => cause.field ?? "") ?? [];
}

test("Event validation distinguishes malformed timestamps and namespace defaults", () => {
  assert.throws(() => validateEventWrite(core, { apiVersion: "v1", kind: "Event",
    metadata: { name: "legacy", namespace: "team" }, involvedObject: {} }),
  (error: unknown) => fields(error).includes("involvedObject.namespace"));
  assert.doesNotThrow(() => validateEventWrite(core, { apiVersion: "v1", kind: "Event",
    metadata: { name: "defaulted", namespace: "default" }, involvedObject: {} }));
  assert.throws(() => validateEventWrite(events, eventV1({
    eventTime: "not-a-timestamp", regarding: { kind: "Pod", name: "web", namespace: "other" },
  })), (error: unknown) => fields(error).includes("eventTime") && fields(error).includes("involvedObject.namespace"));
  assert.throws(() => validateEventWrite(events, eventV1({ metadata: { name: "no-namespace" }, regarding: { kind: "Pod", name: "web" } })),
    (error: unknown) => fields(error).includes("involvedObject.namespace"));
  assert.throws(() => validateEventWrite(events, eventV1({ reportingController: "" })),
    (error: unknown) => fields(error).includes("reportingController"));
  assert.doesNotThrow(() => validateEventWrite(registry.getByPlural("nodes")!, eventV1()));
});

test("Event validation reports qualified-name, text-length, series and legacy-field violations", () => {
  const malformed = eventV1({
    regarding: { kind: "Pod", name: "web" },
    reportingController: "invalid..domain/controller",
    reportingInstance: "i".repeat(129),
    action: "a".repeat(129),
    reason: "",
    note: "m".repeat(1025),
    type: "Unexpected",
    series: { count: 1, lastObservedTime: "bad-time" },
    deprecatedFirstTimestamp: "2026-01-01T00:00:00Z",
    deprecatedLastTimestamp: "2026-01-01T00:00:00Z",
    deprecatedCount: 1,
    deprecatedSource: { component: "old", host: "worker" },
  });
  assert.throws(() => validateEventWrite(events, malformed), (error: unknown) => {
    const actual = fields(error);
    return ["reportingController", "reportingInstance", "action", "reason", "message", "series.count", "series.lastObservedTime",
      "firstTimestamp", "lastTimestamp", "count", "source"].every((field) => actual.includes(field));
  });
  assert.throws(() => validateEventWrite(events, eventV1({ reportingController: "x".repeat(64) })),
    (error: unknown) => fields(error).includes("reportingController"));
  assert.throws(() => validateEventWrite(events, eventV1({ reportingController: "UpperCase.example/controller" })),
    (error: unknown) => fields(error).includes("reportingController"));
  assert.throws(() => validateEventWrite(events, eventV1({ reportingController: "example.com/a/b" })),
    (error: unknown) => fields(error).includes("reportingController"));
});

test("Event updates compare related references and normalize missing series values", () => {
  const previous = eventV1({ related: null, series: { count: 2, lastObservedTime: "2026-01-01T00:00:01Z" } });
  const updated = eventV1({ related: { kind: "Node", name: "worker" }, series: { lastObservedTime: "invalid" } });
  assert.throws(() => validateEventWrite(events, updated, previous), (error: unknown) => {
    const actual = fields(error);
    return actual.includes("related") && actual.includes("series.count") && actual.includes("series.lastObservedTime");
  });
  assert.doesNotThrow(() => validateEventWrite(core, { apiVersion: "v1", kind: "Event",
    metadata: { name: "core", namespace: "default" }, involvedObject: { namespace: "" },
    eventTime: "2026-01-01T00:00:00.123456789123Z", reportingComponent: "kubelet",
    reportingInstance: "worker", action: "Started", reason: "Started" }));
});
