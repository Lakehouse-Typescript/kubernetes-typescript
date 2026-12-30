import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../src/api/errors.js";
import { ResourceRegistry } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { PriorityAdmission } from "../../src/cluster/priority-admission.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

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

test("priority admission validates submitted priority and preemption policy fields", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const pods = registry.getByPlural("pods")!, classes = registry.getByPlural("priorityclasses", "scheduling.k8s.io", "v1")!;
  const admission = new PriorityAdmission(store, registry);
  const pod = (spec: Record<string, unknown>): KubernetesObject => ({ apiVersion: "v1", kind: "Pod",
    metadata: { name: "web" }, spec });
  try {
    await assert.rejects(admission.mutateForCreate(pods, pod({ preemptionPolicy: "Never" })), /does not match the default/);
    await assert.rejects(admission.validateWrite(pods, pod({ priorityClassName: "missing" }), undefined, "create"),
      /no PriorityClass/);

    await store.create(classes, { apiVersion: classes.apiVersion, kind: classes.kind, metadata: { name: "fixed" },
      value: 10, preemptionPolicy: "Never" });
    await assert.rejects(admission.validateWrite(pods,
      pod({ priorityClassName: "fixed", priority: 11, preemptionPolicy: "Never" }), undefined, "create"), /priority must match/);
    await assert.rejects(admission.validateWrite(pods,
      pod({ priorityClassName: "fixed", priority: 10, preemptionPolicy: "PreemptLowerPriority" }), undefined, "create"),
    /preemptionPolicy must match/);

    await store.create(classes, { apiVersion: classes.apiVersion, kind: classes.kind, metadata: { name: "unrestricted" }, value: 20 });
    await assert.rejects(admission.validateWrite(pods,
      pod({ priorityClassName: "unrestricted", priority: 20, preemptionPolicy: "Other" }), undefined, "create"),
    /preemptionPolicy must be Never or PreemptLowerPriority/);

    await store.create(classes, { apiVersion: classes.apiVersion, kind: classes.kind, metadata: { name: "z-default" },
      value: 5, globalDefault: true });
    await store.create(classes, { apiVersion: classes.apiVersion, kind: classes.kind, metadata: { name: "a-default" },
      value: 5, globalDefault: true });
    const selectedDefault = pod({});
    await admission.mutateForCreate(pods, selectedDefault);
    assert.equal(selectedDefault.spec?.priorityClassName, "a-default");
  } finally { await store.close(); }
});

test("priority admission covers malformed shapes and unregistered PriorityClasses", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const pods = registry.getByPlural("pods")!, namespaces = registry.getByPlural("namespaces")!;
  const classes = registry.getByPlural("priorityclasses", "scheduling.k8s.io", "v1")!;
  const admission = new PriorityAdmission(store, registry);
  const pod = (spec: unknown): KubernetesObject => ({ apiVersion: "v1", kind: "Pod", metadata: { name: "web" }, spec } as KubernetesObject);
  const groupResource = registry.getByPlural("compositepodgroups", "scheduling.k8s.io", "v1alpha3");
  assert.ok(groupResource);
  try {
    await admission.mutateForCreate(namespaces, { apiVersion: "v1", kind: "Namespace", metadata: { name: "app" } });
    await admission.mutateForCreate(pods, pod(null));
    admission.mutateForUpdate(namespaces, { apiVersion: "v1", kind: "Namespace", metadata: { name: "app" } },
      { apiVersion: "v1", kind: "Namespace", metadata: { name: "app" } });
    admission.mutateForUpdate(pods, pod(null), pod({ priority: 5 }));
    admission.mutateForUpdate(pods, pod({}), pod(null));
    admission.mutateForUpdate(pods, pod({ priority: 5, preemptionPolicy: "Never" }),
      pod({ priority: 5, preemptionPolicy: "Never" }));
    await admission.validateWrite(namespaces, { apiVersion: "v1", kind: "Namespace", metadata: { name: "app" } }, undefined, "create");
    await admission.validateWrite(pods, pod(null), undefined, "create");
    await admission.validateWrite(pods, pod({}), pod(null), "update");

    const defaultClass: KubernetesObject = { apiVersion: classes.apiVersion, kind: classes.kind,
      metadata: { name: "default-priority" }, globalDefault: true, value: 80 };
    await store.create(classes, defaultClass);
    await admission.validateWrite(classes, { apiVersion: classes.apiVersion, kind: classes.kind,
      metadata: { name: "ordinary-priority" }, value: 20, globalDefault: false }, undefined, "create");
    const composite = { apiVersion: groupResource.apiVersion, kind: groupResource.kind,
      metadata: { name: "work" }, spec: {} } as KubernetesObject;
    await admission.mutateForCreate(groupResource, composite);
    assert.deepEqual(composite.spec, { priorityClassName: "default-priority", priority: 80 });

    const registryWithoutClasses = new Proxy(registry, {
      get(target, property, receiver) {
        if (property === "getByPlural") {
          return (plural: string, group?: string, version?: string) => plural === "priorityclasses"
            ? undefined : target.getByPlural(plural, group, version);
        }
        return Reflect.get(target, property, receiver) as unknown;
      },
    });
    const withoutClasses = pod({});
    await new PriorityAdmission(store, registryWithoutClasses).mutateForCreate(pods, withoutClasses);
    assert.deepEqual(withoutClasses.spec, { priority: 0, preemptionPolicy: "PreemptLowerPriority" });

    const internal = admission as unknown as {
      defaultPriorityClass(items: KubernetesObject[]): KubernetesObject | undefined;
    };
    const malformedNames = [
      { apiVersion: classes.apiVersion, kind: classes.kind, metadata: { name: 7 }, globalDefault: true, value: 10 },
      { apiVersion: classes.apiVersion, kind: classes.kind, metadata: {}, globalDefault: true, value: 10 },
    ] as unknown as KubernetesObject[];
    assert.equal(internal.defaultPriorityClass(malformedNames), malformedNames[0]);
  } finally { await store.close(); }
});

test("a malformed competing default PriorityClass still prevents another default", async () => {
  const registry = new ResourceRegistry();
  const classes = registry.getByPlural("priorityclasses", "scheduling.k8s.io", "v1")!;
  const anonymousDefault = { apiVersion: classes.apiVersion, kind: classes.kind, metadata: {}, globalDefault: true } as KubernetesObject;
  const store = { async list() { return { items: [anonymousDefault] }; } } as unknown as ConstructorParameters<typeof PriorityAdmission>[0];
  const admission = new PriorityAdmission(store, registry);
  const candidate: KubernetesObject = { apiVersion: classes.apiVersion, kind: classes.kind,
    metadata: { name: "another-default" }, globalDefault: true };
  await assert.rejects(admission.validateWrite(classes, candidate, undefined, "create"), /already marked as default/);
});
