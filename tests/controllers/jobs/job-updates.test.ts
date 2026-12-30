import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { generateJobSelector } from "../../../src/api/job-selector.js";
import { normalizeObject, ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { validateImmutableResourceFields } from "../../../src/server/immutable-resource-fields.js";

const jobs = new ResourceRegistry().getByPlural("jobs", "batch", "v1")!;
const nodeAffinity = (zone: string) => ({ requiredDuringSchedulingIgnoredDuringExecution: { nodeSelectorTerms: [
  { matchExpressions: [{ key: "zone", operator: "In", values: [zone] }] }] } });

type PodTemplate = { metadata: Record<string, unknown>; spec: Record<string, unknown> & { containers: Array<Record<string, unknown>> } };

function job(spec: Record<string, unknown> = {}, status?: Record<string, unknown>): KubernetesObject {
  const object = normalizeObject({ metadata: { name: "work" }, spec: {
    template: { metadata: { labels: { app: "work" } }, spec: { restartPolicy: "Never", containers: [{ name: "app", image: "example/app" }] } },
    ...spec,
  } }, jobs, "default");
  return status === undefined ? object : { ...object, status };
}

function update(before: KubernetesObject, change: (spec: Record<string, unknown>, template: PodTemplate) => void): Array<[string, string]> {
  const after = structuredClone(before);
  change(after.spec!, after.spec!.template as PodTemplate);
  try { validateImmutableResourceFields(jobs, after, before, before, "work"); } catch (error) {
    assert.ok(error instanceof ApiError);
    return (error.details.causes ?? []).map((cause) => [cause.reason ?? "", cause.field ?? ""]);
  }
  return [];
}

const invalid = (field: string): Array<[string, string]> => [["FieldValueInvalid", field]];

test("a suspended Job that has not started may change where and with what its pods run", () => {
  const change = (_spec: Record<string, unknown>, template: PodTemplate): void => {
    template.metadata = { labels: { app: "work", queue: "fast" }, annotations: { note: "queued" } };
    template.spec.nodeSelector = { zone: "east" };
    template.spec.tolerations = [{ key: "dedicated", operator: "Exists" }];
    template.spec.schedulingGates = [{ name: "example.com/hold" }];
    template.spec.affinity = { nodeAffinity: nodeAffinity("east") };
    template.spec.containers[0]!.resources = { requests: { cpu: "2" } };
  };
  assert.deepEqual(update(job({ suspend: true }), change), []);
  const stopped = { startTime: "2026-01-01T00:00:00Z", conditions: [{ type: "Suspended", status: "True" }] };
  assert.deepEqual(update(job({ suspend: true }, stopped), change), []);
  assert.deepEqual(update(job({ suspend: true }, { ...stopped, active: 1 }), change), invalid("spec.template"));
  assert.deepEqual(update(job({ suspend: true }, { startTime: stopped.startTime }), change), invalid("spec.template"));
  assert.deepEqual(update(job(), change), invalid("spec.template"));
});

test("a suspended Job may drop its node affinity but keeps the rest of its pod template", () => {
  const suspended = job({ suspend: true });
  const template = suspended.spec!.template as PodTemplate;
  template.spec.affinity = { nodeAffinity: nodeAffinity("east") };
  assert.deepEqual(update(suspended, (_spec, next) => { delete next.spec.affinity; }), []);
  assert.deepEqual(update(suspended, (_spec, next) => { next.spec.affinity = { nodeAffinity: nodeAffinity("west") }; }), []);
  assert.deepEqual(update(suspended, (_spec, next) => { next.spec.affinity = { podAffinity: {} }; }), invalid("spec.template.spec"));
  assert.deepEqual(update(suspended, (_spec, next) => { next.spec.containers[0]!.image = "example/other"; }), invalid("spec.template.spec"));
  assert.deepEqual(update(suspended, (_spec, next) => { next.spec.containers[0]!.name = "other"; }), invalid("spec.template.spec"));
});

test("completions only change together with the parallelism of an Indexed Job", () => {
  assert.deepEqual(update(job({ completions: 3 }), (spec) => { spec.completions = 4; }), invalid("spec.completions"));
  const indexed = job({ completionMode: "Indexed", completions: 3, parallelism: 3 });
  assert.deepEqual(update(indexed, (spec) => { spec.completions = 5; spec.parallelism = 5; }), []);
  assert.deepEqual(update(indexed, (spec) => { spec.completions = 5; }), invalid("spec.completions"));
  assert.deepEqual(update(indexed, (spec) => { spec.parallelism = 1; }), []);
});

test("several immutable Job fields are reported together", () => {
  assert.deepEqual(update(job(), (spec) => { spec.completionMode = "Indexed"; spec.managedBy = "example.com/controller"; }),
    [...invalid("spec.completionMode"), ...invalid("spec.managedBy")]);
});

test("new Jobs select their pods by UID", () => {
  const created = job();
  created.metadata.uid = "uid-1";
  assert.deepEqual(generateJobSelector(created), []);
  assert.deepEqual(created.spec!.selector, { matchLabels: { "batch.kubernetes.io/controller-uid": "uid-1" } });
  assert.deepEqual((created.spec!.template as PodTemplate).metadata.labels, { app: "work",
    "batch.kubernetes.io/controller-uid": "uid-1", "batch.kubernetes.io/job-name": "work", "controller-uid": "uid-1", "job-name": "work" });

  // A Job exported from a cluster carries the labels of the original.
  const copied = structuredClone(created);
  copied.metadata.uid = "uid-2";
  assert.deepEqual(generateJobSelector(copied).map((cause) => cause.field), [
    "spec.template.metadata.labels[batch.kubernetes.io/controller-uid]", "spec.template.metadata.labels[controller-uid]", "spec.selector"]);

  const manual = job({ manualSelector: true, selector: { matchLabels: { app: "work" } } });
  const before = structuredClone(manual);
  assert.deepEqual(generateJobSelector(manual), []);
  assert.deepEqual(manual, before);
});
