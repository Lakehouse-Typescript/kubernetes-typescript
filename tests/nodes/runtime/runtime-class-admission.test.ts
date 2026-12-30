import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { RuntimeClassAdmission } from "../../../src/cluster/runtime-class-admission.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

async function fixture(comparisonOperators = false) {
  const registry = new ResourceRegistry(undefined, { taintTolerationComparisonOperators: comparisonOperators });
  const store = new MemoryObjectStore();
  const pods = registry.getByPlural("pods")!;
  const classes = registry.getByPlural("runtimeclasses", "node.k8s.io", "v1")!;
  const admission = new RuntimeClassAdmission(store, registry);
  const runtimeClass: KubernetesObject = { apiVersion: "node.k8s.io/v1", kind: "RuntimeClass",
    metadata: { name: "sandbox" }, handler: "sandbox", overhead: { podFixed: { cpu: "250m", memory: "1Gi" } },
    scheduling: { nodeSelector: { runtime: "sandbox" }, tolerations: [
      { operator: "Exists", effect: "NoSchedule" },
      { key: "drain", operator: "Exists", effect: "NoExecute", tolerationSeconds: 30 },
    ] } };
  await admission.validateWrite(classes, runtimeClass, undefined, "create");
  await store.create(classes, runtimeClass);
  const pod = (spec: Record<string, unknown>): KubernetesObject => ({ apiVersion: "v1", kind: "Pod",
    metadata: { name: "pod", namespace: "ns" }, spec });
  return { admission, pods, classes, runtimeClass, pod, store };
}

function hasField(field: string) {
  return (error: unknown) => error instanceof ApiError && error.details.causes?.some((cause) => cause.field === field) === true;
}

test("RuntimeClass admission merges scheduling constraints and compares quantities by value", async () => {
  const { admission, pods, pod } = await fixture();
  const value = pod({ runtimeClassName: "sandbox", overhead: { cpu: "0.25", memory: "1024Mi" },
    nodeSelector: { zone: "east" }, tolerations: [
      { key: "batch", operator: "Equal", value: "true", effect: "NoSchedule" },
      { key: "drain", operator: "Exists", effect: "NoExecute", tolerationSeconds: 10 },
    ] });
  await admission.mutateForCreate(pods, value);
  assert.deepEqual(value.spec?.overhead, { cpu: "250m", memory: "1Gi" });
  assert.deepEqual(value.spec?.nodeSelector, { zone: "east", runtime: "sandbox" });
  assert.deepEqual(value.spec?.tolerations, [
    { operator: "Exists", effect: "NoSchedule" },
    { key: "drain", operator: "Exists", effect: "NoExecute", tolerationSeconds: 30 },
  ]);
  await admission.validateWrite(pods, value, undefined, "create");
  const mismatch = pod({ runtimeClassName: "sandbox", overhead: { cpu: "251m", memory: "1Gi" } });
  await assert.rejects(admission.validateWrite(pods, mismatch, undefined, "create"), (error: unknown) => {
    assert.ok(error instanceof ApiError);
    assert.match(error.details.causes?.[0]?.message ?? "", /must match the overhead specified by the RuntimeClass/);
    return true;
  });
  const equivalent = structuredClone(value);
  equivalent.spec!.overhead = { cpu: "0.250", memory: "1073741824" };
  await admission.validateWrite(pods, equivalent, value, "update");
  equivalent.spec!.runtimeClassName = "other";
  await assert.rejects(admission.validateWrite(pods, equivalent, value, "update"), hasField("spec.runtimeClassName"));
  equivalent.spec!.runtimeClassName = "sandbox";
  equivalent.spec!.overhead = { cpu: "251m", memory: "1Gi" };
  await assert.rejects(admission.validateWrite(pods, equivalent, value, "update"), hasField("spec.overhead"));
  const noPodTolerations = pod({ runtimeClassName: "sandbox" });
  await admission.mutateForCreate(pods, noPodTolerations);
  assert.deepEqual(noPodTolerations.spec?.tolerations, [
    { operator: "Exists", effect: "NoSchedule" },
    { key: "drain", operator: "Exists", effect: "NoExecute", tolerationSeconds: 30 },
  ]);
});

test("RuntimeClass admission reports missing classes and conflicting Pod constraints", async () => {
  const { admission, pods, pod } = await fixture();
  await assert.rejects(admission.mutateForCreate(pods, pod({ runtimeClassName: "missing" })), hasField("spec.runtimeClassName"));
  await assert.rejects(admission.mutateForCreate(pods, pod({ runtimeClassName: 5 })), hasField("spec.runtimeClassName"));
  await assert.rejects(admission.mutateForCreate(pods, pod({ runtimeClassName: "sandbox", overhead: [] })), hasField("spec.overhead"));
  await assert.rejects(admission.mutateForCreate(pods, pod({ runtimeClassName: "sandbox", overhead: { cpu: "1" } })), hasField("spec.overhead"));
  await assert.rejects(admission.mutateForCreate(pods, pod({ runtimeClassName: "sandbox", nodeSelector: { runtime: "other" } })),
    hasField("spec.nodeSelector.runtime"));
  await assert.rejects(admission.mutateForCreate(pods, pod({ runtimeClassName: "sandbox", nodeSelector: [] })), /nodeSelector/);
  await assert.rejects(admission.mutateForCreate(pods, pod({ runtimeClassName: "sandbox", tolerations: {} })), /tolerations/);
  await assert.rejects(admission.validateWrite(pods, pod({ overhead: { cpu: "1" } }), undefined, "create"), hasField("spec.overhead"));
  await assert.rejects(admission.validateWrite(pods, pod({ runtimeClassName: "sandbox", overhead: { cpu: "250m", memory: "1Gi" } }),
    undefined, "create"), hasField("spec.nodeSelector.runtime"));
  await assert.rejects(admission.validateWrite(pods, pod({ runtimeClassName: "sandbox", overhead: { cpu: "250m", memory: "1Gi" },
    nodeSelector: { runtime: "sandbox" } }), undefined, "create"), hasField("spec.tolerations"));
  const plain = pod({});
  await admission.mutateForCreate(pods, plain);
  await admission.validateWrite(pods, plain, undefined, "create");
});

test("RuntimeClass validates resource quantities, handlers and scheduling fields", async () => {
  const { admission, classes, runtimeClass } = await fixture(true);
  const invalid = { ...runtimeClass, handler: "Invalid", overhead: { podFixed: { "": "1", cpu: "-1", memory: "1e101" } },
    scheduling: { nodeSelector: { zone: 7 }, tolerations: [null, { key: "", operator: "Equal" },
      { key: "x", operator: "Exists", value: "x", effect: "wrong", tolerationSeconds: 3 },
      { key: "x", operator: "Lt", value: "01" }] } };
  await assert.rejects(admission.validateWrite(classes, invalid, undefined, "create"), (error: unknown) => {
    assert.ok(error instanceof ApiError);
    const fields = error.details.causes?.map((cause) => cause.field) ?? [];
    for (const field of ["handler", "overhead.podFixed", "overhead.podFixed.cpu", "overhead.podFixed.memory",
      "scheduling.nodeSelector.zone", "scheduling.tolerations[0]", "scheduling.tolerations[1].key",
      "scheduling.tolerations[2].value", "scheduling.tolerations[2].effect", "scheduling.tolerations[2].tolerationSeconds",
      "scheduling.tolerations[3].value"]) assert.ok(fields.includes(field), field);
    return true;
  });
  await admission.validateWrite(classes, { ...runtimeClass, scheduling: { tolerations: [
    { key: "capacity", operator: "Gt", value: "10", effect: "NoSchedule" },
  ] } }, undefined, "create");
  await assert.rejects(admission.validateWrite(classes, { ...runtimeClass, handler: "other" }, runtimeClass, "update"), hasField("handler"));
});

test("RuntimeClass reports malformed overhead, selectors, tolerations and operators", async () => {
  const { admission, classes, runtimeClass } = await fixture(true);
  const malformed: KubernetesObject[] = [
    { ...runtimeClass, overhead: [] },
    { ...runtimeClass, scheduling: [] },
    { ...runtimeClass, scheduling: { nodeSelector: [], tolerations: {} } },
    { ...runtimeClass, scheduling: { tolerations: [
      { operator: 5, key: 5, value: 5, effect: "Unsupported", tolerationSeconds: 1.5 },
      { operator: "Unsupported", key: "taint", value: "true", effect: "NoSchedule" },
    ] } },
  ];
  for (const current of malformed) {
    await assert.rejects(admission.validateWrite(classes, current, undefined, "create"), (error: unknown) => {
      assert.ok(error instanceof ApiError);
      assert.ok((error.details.causes?.length ?? 0) > 0);
      return true;
    });
  }
});

test("Pod overhead requires a RuntimeClass that declares overhead", async () => {
  const { admission, classes, pods, pod, store } = await fixture();
  const current = await store.get(classes, undefined, "sandbox");
  assert.ok(current);
  await store.update(classes, { ...current, overhead: undefined }, current.metadata.resourceVersion);

  await assert.rejects(admission.validateWrite(pods, pod({ runtimeClassName: "sandbox", overhead: { cpu: "1" },
    nodeSelector: { runtime: "sandbox" }, tolerations: [
      { operator: "Exists", effect: "NoSchedule" },
      { key: "drain", operator: "Exists", effect: "NoExecute", tolerationSeconds: 30 },
    ] }), undefined, "create"), (error: unknown) => {
    assert.ok(error instanceof ApiError);
    assert.match(error.details.causes?.[0]?.message ?? "", /requires a RuntimeClass that defines overhead/);
    return true;
  });
});
