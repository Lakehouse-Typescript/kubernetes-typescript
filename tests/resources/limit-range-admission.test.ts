import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../src/api/errors.js";
import { ResourceRegistry } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { LimitRangeAdmission } from "../../src/cluster/limit-range-admission.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

function fixture() {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const ranges = registry.getByPlural("limitranges")!, pods = registry.getByPlural("pods")!;
  const claims = registry.getByPlural("persistentvolumeclaims")!;
  const admission = new LimitRangeAdmission(store, registry);
  const range = (namespace: string, limits: unknown[]) => store.create(ranges, { apiVersion: "v1", kind: "LimitRange",
    metadata: { name: "limits", namespace }, spec: { limits } });
  const pod = (namespace: string, spec: Record<string, unknown>): KubernetesObject => ({ apiVersion: "v1", kind: "Pod",
    metadata: { name: "work", namespace }, spec });
  return { store, pods, claims, admission, range, pod };
}

test("LimitRange defaults containers and reports minimum, maximum and ratio violations", async () => {
  const f = fixture();
  try {
    await f.range("default", [{ type: "Container", min: { cpu: "100m" }, max: { cpu: "1" },
      default: { cpu: "200m" }, defaultRequest: { cpu: "100m" }, maxLimitRequestRatio: { cpu: "2" } }]);
    const pod = f.pod("default", { containers: [{ name: "app" }], initContainers: [{ name: "setup" }] });
    await f.admission.mutateForCreate(f.pods, pod);
    assert.deepEqual((pod.spec?.containers as Array<{ resources: unknown }>)[0]?.resources,
      { requests: { cpu: "100m" }, limits: { cpu: "200m" } });
    assert.match(pod.metadata.annotations?.["kubernetes.io/limit-ranger"] ?? "", /init container setup/);
    await f.admission.validateWrite(f.pods, pod, undefined, "create");
    const annotation = pod.metadata.annotations?.["kubernetes.io/limit-ranger"];
    await f.admission.mutateForCreate(f.pods, pod);
    assert.equal(pod.metadata.annotations?.["kubernetes.io/limit-ranger"], annotation);
    const invalid = f.pod("default", { containers: [{ name: "app", resources: { requests: { cpu: "100m" }, limits: { cpu: "800m" } } }],
      initContainers: [{ name: "setup", resources: { requests: { cpu: "20m" }, limits: { cpu: "2" } } }] });
    await assert.rejects(f.admission.validateWrite(f.pods, invalid, undefined, "create"), (error: unknown) => {
      assert.ok(error instanceof ApiError);
      const fields = error.details.causes?.map((cause) => cause.field) ?? [];
      assert.ok(fields.includes("spec.containers[0].resources.limits.cpu"));
      assert.ok(fields.includes("spec.initContainers[0].resources.requests.cpu"));
      assert.ok(fields.includes("spec.initContainers[0].resources.limits.cpu"));
      return true;
    });
    await f.admission.validateWrite(f.pods, invalid, pod, "update");
  } finally { await f.store.close(); }
});

test("LimitRange checks Pod totals with restartable init containers and PVC storage", async () => {
  const f = fixture();
  try {
    await f.range("default", [{ type: "Pod", max: { cpu: "1" } },
      { type: "PersistentVolumeClaim", min: { storage: "1Gi" }, max: { storage: "10Gi" } }]);
    const pod = f.pod("default", { containers: [{ name: "app", resources: { requests: { cpu: "400m" }, limits: { cpu: "400m" } } }],
      initContainers: [
        { name: "sidecar", restartPolicy: "Always", resources: { requests: { cpu: "200m" }, limits: { cpu: "200m" } } },
        { name: "setup", resources: { requests: { cpu: "900m" }, limits: { cpu: "900m" } } },
      ], overhead: { cpu: "100m" } });
    await assert.rejects(f.admission.validateWrite(f.pods, pod, undefined, "create"), (error: unknown) => {
      assert.ok(error instanceof ApiError);
      assert.match(error.message, /maximum cpu usage per Pod is 1, but request is 1100m/);
      assert.match(error.message, /maximum cpu usage per Pod is 1, but limit is 1100m/);
      return true;
    });
    pod.spec!.resources = { requests: { cpu: "800m" }, limits: { cpu: "800m" } };
    await f.admission.validateWrite(f.pods, pod, undefined, "create");
    const claim: KubernetesObject = { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: { name: "data", namespace: "default" },
      spec: { resources: { requests: { storage: "12Gi" } } } };
    await assert.rejects(f.admission.validateWrite(f.claims, claim, undefined, "create"), /maximum storage usage per PersistentVolumeClaim/);
    claim.spec = { resources: { requests: { storage: "2Gi" } } };
    await f.admission.validateWrite(f.claims, claim, undefined, "create");
  } finally { await f.store.close(); }
});
