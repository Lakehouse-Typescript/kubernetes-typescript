import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../src/api/errors.js";
import { ResourceRegistry } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { AdmissionEnforcingObjectStore } from "../../src/cluster/admission-enforcing-object-store.js";
import { LimitRangeAdmission } from "../../src/cluster/limit-range-admission.js";
import { PriorityAdmission } from "../../src/cluster/priority-admission.js";
import { ResourceQuotaController } from "../../src/cluster/resource-quota-controller.js";
import { RuntimeClassAdmission } from "../../src/cluster/runtime-class-admission.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

const registry = new ResourceRegistry();
const pods = registry.getByPlural("pods")!;

function cpu(name: string, value: string, extra: Record<string, unknown> = {}): Record<string, unknown> {
  return { name, image: "app", resources: { requests: { cpu: value }, limits: { cpu: value } }, ...extra };
}

function pod(spec: Record<string, unknown>): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { name: "work", namespace: "default" }, spec };
}

async function fixture(limits: unknown[]) {
  const store = new MemoryObjectStore();
  await store.create(registry.getByPlural("limitranges")!, { apiVersion: "v1", kind: "LimitRange",
    metadata: { name: "limits", namespace: "default" }, spec: { limits } });
  return { store, admission: new LimitRangeAdmission(store, registry) };
}

const forbidden = (pattern: RegExp) => (error: unknown): boolean => {
  assert.ok(error instanceof ApiError);
  assert.equal(error.reason, "Forbidden");
  assert.match(error.message, pattern);
  return true;
};

test("LimitRange applies to Pod resizes but not to other Pod updates", async () => {
  const { store, admission } = await fixture([{ type: "Container", max: { cpu: "1" } }]);
  try {
    const current = pod({ containers: [cpu("app", "500m")] });
    const larger = pod({ containers: [cpu("app", "2")] });
    await assert.rejects(admission.validateWrite(pods, larger, current, "update", "resize"),
      forbidden(/maximum cpu usage per Container is 1, but limit is 2/));
    await admission.validateWrite(pods, pod({ containers: [cpu("app", "1")] }), current, "update", "resize");
    for (const subresource of [undefined, "status", "ephemeralcontainers"]) {
      await admission.validateWrite(pods, larger, current, "update", subresource);
    }
    const deleting = { ...current, metadata: { ...current.metadata, deletionTimestamp: "2026-01-01T00:00:00Z" } };
    await admission.validateWrite(pods, larger, deleting, "update", "resize");
  } finally { await store.close(); }
});

test("LimitRange defaults apply to Pod resizes without changing metadata", async () => {
  const { store, admission } = await fixture([{ type: "Container", default: { cpu: "200m" }, defaultRequest: { cpu: "100m" } }]);
  try {
    const current = pod({ containers: [cpu("app", "500m")] });
    const resized = pod({ containers: [{ name: "app", image: "app" }] });
    await admission.mutateForUpdate(pods, resized, current);
    assert.deepEqual(resized, pod({ containers: [{ name: "app", image: "app" }] }));
    await admission.mutateForUpdate(pods, resized, current, "resize");
    assert.deepEqual(resized, pod({ containers: [{ name: "app", image: "app",
      resources: { requests: { cpu: "100m" }, limits: { cpu: "200m" } } }] }));
  } finally { await store.close(); }
});

test("stored Pod resizes are checked against the LimitRange", async () => {
  const { store, admission } = await fixture([{ type: "Container", max: { cpu: "1" } }]);
  const enforcing = new AdmissionEnforcingObjectStore(store, new ResourceQuotaController(store, registry), admission,
    new PriorityAdmission(store, registry), new RuntimeClassAdmission(store, registry));
  try {
    const created = await store.create(pods, pod({ containers: [cpu("app", "500m")] }));
    const larger = { ...created, spec: { containers: [cpu("app", "2")] } };
    await assert.rejects(enforcing.update(pods, larger, created.metadata.resourceVersion, { subresource: "resize" }),
      forbidden(/maximum cpu usage per Container is 1/));
  } finally { await store.close(); }
});

test("LimitRange Pod totals count sidecars and ignore overhead", async () => {
  const { store, admission } = await fixture([{ type: "Pod", min: { cpu: "500m" }, max: { cpu: "1" } }]);
  const create = (spec: Record<string, unknown>) => admission.validateWrite(pods, pod(spec), undefined, "create");
  const sidecar = (value: string) => cpu("sidecar", value, { restartPolicy: "Always" });
  try {
    await assert.rejects(create({ containers: [cpu("app", "600m")], initContainers: [sidecar("600m")] }),
      forbidden(/maximum cpu usage per Pod is 1, but limit is 1200m/));
    await create({ containers: [cpu("app", "300m")], initContainers: [sidecar("300m")] });
    // An ordinary init container does not run beside the app.
    await create({ containers: [cpu("app", "600m")], initContainers: [cpu("setup", "600m")] });
    await create({ containers: [cpu("app", "900m")], overhead: { cpu: "250m" } });
    await assert.rejects(create({ containers: [cpu("app", "300m")], overhead: { cpu: "250m" } }),
      forbidden(/minimum cpu usage per Pod is 500m, but request is 300m/));
  } finally { await store.close(); }
});
