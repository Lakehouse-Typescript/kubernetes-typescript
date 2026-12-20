import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../src/api/errors.js";
import { ResourceRegistry } from "../src/api/resources.js";
import type { KubernetesObject } from "../src/api/types.js";
import { PriorityAdmission } from "../src/cluster/priority-admission.js";
import { MemoryObjectStore } from "../src/storage/memory-object-store.js";

test("priority admission resolves defaults, validates policies and preserves immutable fields", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const pods = registry.getByPlural("pods")!, classes = registry.getByPlural("priorityclasses", "scheduling.k8s.io", "v1")!;
  const admission = new PriorityAdmission(store, registry);
  const priorityClass: KubernetesObject = { apiVersion: classes.apiVersion, kind: classes.kind, metadata: { name: "default" },
    value: 100, globalDefault: true, preemptionPolicy: "Never" };
  const pod = (spec: Record<string, unknown> = {}): KubernetesObject => ({ apiVersion: "v1", kind: "Pod", metadata: { name: "web" }, spec });
  const forbidden = (error: unknown) => error instanceof ApiError && error.reason === "Forbidden";
  const invalid = (error: unknown) => error instanceof ApiError && error.reason === "Invalid";
  try {
    await admission.validateWrite(classes, priorityClass, undefined, "create");
    const saved = await store.create(classes, priorityClass);
    await assert.rejects(admission.validateWrite(classes, { ...priorityClass, metadata: { name: "other" } }, undefined, "create"), forbidden);
    await assert.rejects(admission.validateWrite(classes, { ...saved, value: 101 }, saved, "update"), invalid);
    await assert.rejects(admission.validateWrite(classes, { ...saved, preemptionPolicy: "PreemptLowerPriority" }, saved, "update"), invalid);
    const resolved = pod();
    await admission.mutateForCreate(pods, resolved);
    assert.deepEqual(resolved.spec, { priorityClassName: "default", priority: 100, preemptionPolicy: "Never" });
    await admission.validateWrite(pods, resolved, undefined, "create");
    for (const spec of [{ priorityClassName: "missing" }, { priority: 1 }, { preemptionPolicy: "PreemptLowerPriority" }]) {
      await assert.rejects(admission.mutateForCreate(pods, pod(spec)), forbidden);
    }
    await assert.rejects(admission.validateWrite(pods, pod({ priority: 100, preemptionPolicy: "Never" }), undefined, "create"), forbidden);
    const update = pod({ priorityClassName: "default" });
    admission.mutateForUpdate(pods, update, resolved);
    await admission.validateWrite(pods, update, resolved, "update");
    update.spec!.priority = 101;
    await assert.rejects(admission.validateWrite(pods, update, resolved, "update"), invalid);
  } finally { await store.close(); }
});

test("PodGroup priority policy follows the feature setting", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const groups = registry.getByPlural("podgroups", "scheduling.k8s.io", "v1beta1")!;
  const group = (): KubernetesObject => ({ apiVersion: groups.apiVersion, kind: groups.kind, metadata: { name: "group" }, spec: {} });
  try {
    const basic = new PriorityAdmission(store, registry), enabled = new PriorityAdmission(store, registry, true);
    const first = group(), second = group();
    await basic.mutateForCreate(groups, first);
    await enabled.mutateForCreate(groups, second);
    assert.deepEqual(first.spec, { priority: 0 });
    assert.deepEqual(second.spec, { priority: 0, preemptionPolicy: "PreemptLowerPriority" });
    await basic.validateWrite(groups, first, undefined, "create");
    await enabled.validateWrite(groups, second, undefined, "create");
    second.spec!.preemptionPolicy = "Never";
    await assert.rejects(enabled.validateWrite(groups, second, undefined, "create"), /does not|must be/);
  } finally { await store.close(); }
});
