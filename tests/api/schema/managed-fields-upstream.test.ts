import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import { gunzipSync } from "node:zlib";
import { applyServerSideApply, trackUpdateManagedFields } from "../../../src/api/patch.js";
import { ResourceRegistry, type ResourceDefinition } from "../../../src/api/resources.js";
import type { KubernetesObject, ManagedFieldsEntry } from "../../../src/api/types.js";

interface Step { op: "apply" | "update"; manager: string; force: boolean; object: KubernetesObject; error?: string; result?: KubernetesObject }
interface Fixture { widgetSchema: Record<string, unknown>; sequences: Array<{ kind: string; steps: Step[] }> }

// Recorded by scripts/generate-managed-fields-fixture.go from the field manager of Kubernetes itself.
const { widgetSchema, sequences } = JSON.parse(gunzipSync(readFileSync(
  new URL("../../fixtures/managed-fields-v1.37.json.gz", import.meta.url))).toString("utf8")) as Fixture;
const registry = new ResourceRegistry();
const resources: Record<string, ResourceDefinition> = {
  Pod: registry.getByPlural("pods")!, Service: registry.getByPlural("services")!, ConfigMap: registry.getByPlural("configmaps")!,
  Deployment: registry.getByPlural("deployments", "apps", "v1")!,
  Widget: { apiVersion: "example.com/v1", group: "example.com", version: "v1", plural: "widgets", singularName: "widget", kind: "Widget",
    namespaced: true, verbs: ["get"], openApiSchema: widgetSchema },
};

/** Drops null fields, which the typed conversion of Kubernetes removes, the uid, and the value of times. */
function comparable(object: KubernetesObject): unknown {
  const copy = JSON.parse(JSON.stringify(object, (_key, value: unknown) => value === null ? undefined : value)) as KubernetesObject;
  delete copy.metadata.uid;
  const managers = Object.fromEntries((copy.metadata.managedFields ?? []).map(({ time, ...entry }) =>
    [[entry.manager, entry.operation, entry.apiVersion, entry.subresource].join("/"), { ...entry, timed: time !== undefined }]));
  return { ...copy, metadata: { ...copy.metadata, managedFields: managers } };
}

/** Kubernetes lists the problems of one manifest, and the managers in conflict, in random order. */
function sortedLines(message: string): string[] {
  return message.split("\n").flatMap((line) => line.split(/(?<=conflicts: )/)).map((line) => line.trim()).sort();
}

function run(step: Step, live: KubernetesObject | undefined, resource: ResourceDefinition): KubernetesObject | string {
  const object = structuredClone(step.object);
  try {
    if (step.op === "apply") return applyServerSideApply(live, object, resource, step.manager, step.force);
    trackUpdateManagedFields(live, object, resource, step.manager);
    return object;
  } catch (error) {
    return (error as Error).message;
  }
}

for (const kind of Object.keys(resources)) {
  test(`applies and updates of a ${kind} leave the values and owners that Kubernetes leaves`, () => {
    let steps = 0;
    for (const [index, sequence] of sequences.entries()) {
      if (sequence.kind !== kind) continue;
      let live: KubernetesObject | undefined;
      for (const [position, step] of sequence.steps.entries()) {
        const before = structuredClone(live), outcome = run(step, live, resources[kind]!), place = `sequence ${index}, step ${position}`;
        assert.deepEqual(live, before, place + " changed its input");
        if (step.error !== undefined) assert.deepEqual(typeof outcome === "string" ? sortedLines(outcome) : outcome, sortedLines(step.error), place);
        else assert.deepEqual(typeof outcome === "string" ? outcome : comparable(outcome), comparable(step.result!), place);
        live = step.result ?? live;
        steps++;
      }
    }
    assert.ok(steps >= 60, `only ${steps} steps were compared`);
  });
}

// The cases of TestCapUpdateManagers, which limits an object to 3 updates. Seven more from other versions make that 10.
const recent = Array.from({ length: 7 }, (_, index) => entry("recent-" + index, "other/v" + index, 10 + index, "z" + index));

function entry(manager: string, apiVersion: string, hour: number, ...fields: string[]): ManagedFieldsEntry {
  return { manager, operation: "Update", apiVersion, time: `2026-01-01T${String(hour).padStart(2, "0")}:00:00Z`, fieldsType: "FieldsV1",
    fieldsV1: Object.fromEntries(fields.map((field) => ["f:" + field, {}])) };
}

const capCases: Array<{ name: string; input: ManagedFieldsEntry[]; expected: ManagedFieldsEntry[] }> = [
  { name: "one version", input: [entry("a", "v1", 1, "a"), entry("b", "v1", 2, "b"), entry("c", "v1", 3, "c"), entry("d", "v1", 4, "d")],
    expected: [entry("ancient-changes", "v1", 2, "a", "b"), entry("c", "v1", 3, "c"), entry("d", "v1", 4, "d")] },
  { name: "one version with ancient changes",
    input: [entry("ancient-changes", "v1", 2, "a", "b"), entry("c", "v1", 3, "c"), entry("d", "v1", 4, "d"), entry("e", "v1", 5, "e")],
    expected: [entry("ancient-changes", "v1", 3, "a", "b", "c"), entry("d", "v1", 4, "d"), entry("e", "v1", 5, "e")] },
  { name: "two versions",
    input: [entry("a", "v1", 1, "a"), entry("b", "v2", 2, "b"), entry("c", "v1", 3, "c"), entry("d", "v1", 4, "d"), entry("e", "v1", 5, "e")],
    expected: [entry("b", "v2", 2, "b"), entry("ancient-changes", "v1", 4, "a", "c", "d"), entry("e", "v1", 5, "e")] },
  { name: "three versions with ancient changes",
    input: [entry("b", "v2", 2, "b"), entry("ancient-changes", "v1", 4, "a", "c", "d"), entry("e", "v1", 5, "e"), entry("f", "v3", 6, "f"),
      entry("g", "v2", 7, "g")],
    expected: [entry("ancient-changes", "v1", 5, "a", "c", "d", "e"), entry("f", "v3", 6, "f"), entry("ancient-changes", "v2", 7, "b", "g")] },
  { name: "four versions, where nothing can be joined",
    input: [entry("ancient-changes", "v1", 5, "a"), entry("f", "v3", 6, "f"), entry("ancient-changes", "v2", 7, "b"), entry("h", "v4", 8, "h")],
    expected: [entry("ancient-changes", "v1", 5, "a"), entry("f", "v3", 6, "f"), entry("ancient-changes", "v2", 7, "b"), entry("h", "v4", 8, "h")] },
];

test("the oldest updates are joined once an object has more than ten of them", () => {
  for (const { name, input, expected } of capCases) {
    const live: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "web", managedFields: [...input, ...recent] } };
    for (let round = 0; round < 2; round++) {
      const updated = structuredClone(live);
      trackUpdateManagedFields(live, updated, resources.Pod!, "no-op-update");
      assert.deepEqual(updated.metadata.managedFields, [...expected, ...recent], name);
      live.metadata.managedFields = updated.metadata.managedFields!;
    }
  }
});

test("clients with changing names do not grow an object forever", () => {
  let live: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "web", labels: {} } };
  trackUpdateManagedFields(undefined, live, resources.Pod!, "creator");
  for (let round = 0; round < 40; round++) {
    const updated = structuredClone(live);
    updated.metadata.labels!["label-" + round] = "set";
    trackUpdateManagedFields(live, updated, resources.Pod!, "client-" + round);
    live = updated;
  }
  assert.equal(live.metadata.managedFields?.length, 10);
  const owned = live.metadata.managedFields?.flatMap(({ fieldsV1 }) =>
    Object.keys((fieldsV1 as Record<string, Record<string, object>>)["f:metadata"]?.["f:labels"] ?? {})).filter((name) => name !== ".");
  assert.deepEqual(owned?.sort(), Array.from({ length: 40 }, (_, round) => "f:label-" + round).sort());
});
