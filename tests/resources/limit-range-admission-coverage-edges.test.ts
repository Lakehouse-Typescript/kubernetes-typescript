import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../src/api/errors.js";
import { ResourceRegistry } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { LimitRangeAdmission } from "../../src/cluster/limit-range-admission.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";
import type { ObjectStore } from "../../src/storage/object-store.js";

function fixture() {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const admission = new LimitRangeAdmission(store, registry);
  return {
    registry,
    store,
    admission,
    pods: registry.getByPlural("pods")!,
    claims: registry.getByPlural("persistentvolumeclaims")!,
    services: registry.getByPlural("services")!,
    ranges: registry.getByPlural("limitranges")!,
  };
}

function pod(namespace: string | undefined, spec: unknown, name = "work"): KubernetesObject {
  return {
    apiVersion: "v1",
    kind: "Pod",
    metadata: { name, ...(namespace === undefined ? {} : { namespace }) },
    spec: spec as Record<string, unknown> | undefined,
  };
}

test("LimitRange admission skips irrelevant writes and preserves existing defaults", async () => {
  const f = fixture();
  try {
    const noNamespace = pod(undefined, { containers: [{ name: "app" }] });
    await f.admission.mutateForCreate(f.pods, noNamespace);
    await f.admission.mutateForCreate(f.pods, pod("", { containers: [] }));
    const malformedNamespace = pod("default", {});
    malformedNamespace.metadata.namespace = 42 as unknown as string;
    await f.admission.mutateForCreate(f.pods, malformedNamespace);
    await f.admission.mutateForCreate(f.pods, pod("default", undefined));
    await f.admission.mutateForCreate(f.pods, pod("default", { containers: {}, initContainers: null }));
    await f.admission.mutateForCreate(f.services, {
      apiVersion: "v1", kind: "Service", metadata: { name: "svc", namespace: "default" }, spec: {},
    });
    await f.admission.validateWrite(f.services, {
      apiVersion: "v1", kind: "Service", metadata: { name: "svc", namespace: "default" }, spec: {},
    }, undefined, "create");
    await f.admission.validateWrite(f.pods, pod("default", {}), undefined, "update");
    await f.admission.validateWrite(f.claims, {
      apiVersion: "v1", kind: "PersistentVolumeClaim",
      metadata: { name: "data", namespace: "default", deletionTimestamp: "2026-01-01T00:00:00Z" }, spec: {},
    }, undefined, "create");
    await f.admission.validateWrite(f.claims, {
      apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: { name: "data", namespace: "default" }, spec: {},
    }, { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: { name: "old", namespace: "default" } }, "update");
    await f.admission.validateWrite(f.claims, {
      apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: { name: "deleting", namespace: "default" }, spec: {},
    }, { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: {
      name: "deleting", namespace: "default", deletionTimestamp: "2026-01-01T00:00:00Z",
    } }, "update");

    const missingRangeRegistry = { getByPlural: () => undefined } as unknown as ResourceRegistry;
    const missingRangeAdmission = new LimitRangeAdmission(f.store, missingRangeRegistry);
    await missingRangeAdmission.mutateForCreate(f.pods, pod("default", {}));
    await missingRangeAdmission.validateWrite(f.pods, pod("default", {}), undefined, "create");

    await f.store.create(f.ranges, {
      apiVersion: "v1", kind: "LimitRange", metadata: { name: "defaults", namespace: "default" },
      spec: { limits: [null, {}, { type: "Pod" }, {
        type: "Container",
        defaultRequest: { cpu: "100m", memory: "1Gi" },
        default: { cpu: "500m", memory: "2Gi" },
      }] },
    });
    const existing = pod("default", {
      containers: [
        null,
        { name: "app", resources: { requests: { cpu: "50m" }, limits: { memory: "3Gi" }, marker: "kept" } },
      ],
      initContainers: "malformed",
    });
    existing.metadata.annotations = { existing: "preserved" };
    await f.admission.mutateForCreate(f.pods, existing);
    const container = (existing.spec as { containers: unknown[] }).containers[1] as {
      resources: Record<string, unknown>;
    };
    assert.deepEqual(container.resources, {
      requests: { cpu: "50m", memory: "1Gi" },
      limits: { memory: "3Gi", cpu: "500m" },
      marker: "kept",
    });
    assert.equal(existing.metadata.annotations?.existing, "preserved");
    assert.match(existing.metadata.annotations?.["kubernetes.io/limit-ranger"] ?? "", /memory request for container app/);
    assert.match(existing.metadata.annotations?.["kubernetes.io/limit-ranger"] ?? "", /cpu limit for container app/);

    const unnamed = pod("default", { containers: [{}] });
    await f.admission.mutateForCreate(f.pods, unnamed);
    assert.match(unnamed.metadata.annotations?.["kubernetes.io/limit-ranger"] ?? "", /container $/);
    await f.admission.validateWrite(f.pods, pod("default", { containers: [] }), undefined, "create");
    await f.admission.validateWrite(f.pods, pod("default", { containers: {}, initContainers: 5 }), undefined, "create");
    await f.admission.validateWrite(f.pods, pod("default", undefined), undefined, "create");
    await f.admission.validateWrite(f.pods, pod("default", { containers: [null, {}], initContainers: [null] }), undefined, "create");

    const empty = pod("default", { containers: [] });
    await f.admission.mutateForCreate(f.pods, empty);
    assert.equal(empty.metadata.annotations?.["kubernetes.io/limit-ranger"], undefined);

    await f.store.create(f.ranges, {
      apiVersion: "v1", kind: "LimitRange", metadata: { name: "malformed", namespace: "malformed" }, spec: null as unknown as Record<string, unknown>,
    });
    await f.store.create(f.ranges, {
      apiVersion: "v1", kind: "LimitRange", metadata: { name: "malformed-items", namespace: "malformed" },
      spec: { limits: "not-an-array" },
    });
    await f.admission.mutateForCreate(f.pods, pod("malformed", { containers: [{}] }));
    await f.admission.validateWrite(f.pods, pod("malformed", {}), undefined, "create");
  } finally {
    await f.store.close();
  }
});

test("LimitRange checks missing, malformed, boundary, and ratio resource values", async () => {
  const f = fixture();
  try {
    await f.store.create(f.ranges, {
      apiVersion: "v1", kind: "LimitRange", metadata: { name: "constraints", namespace: "default" },
      spec: { limits: [{
        type: "Container",
        min: { cpu: "2", missing: "1", belowLimit: "2", malformed: "not-a-quantity" },
        max: { cpu: "5", missing: "3", malformed: "not-a-quantity", "ephemeral-storage": "10" },
        maxLimitRequestRatio: { cpu: "1", missing: "2", storage: "2", pods: "2", malformed: "not-a-ratio" },
      }] },
    });
    const value = pod("default", { containers: [{ name: "app", resources: {
      requests: { cpu: "1", storage: "1", pods: "0", malformed: "1", "ephemeral-storage": "20" },
      limits: { cpu: "6", storage: "0", pods: "0", malformed: "1", belowLimit: "1", "ephemeral-storage": "20" },
    } }, null, {}] });
    await assert.rejects(f.admission.validateWrite(f.pods, value, undefined, "create"), (error: unknown) => {
      assert.ok(error instanceof ApiError);
      const messages = error.details.causes?.map((cause) => cause.message ?? "") ?? [];
      assert.ok(messages.some((message) => message.includes("request is 1")));
      assert.ok(messages.some((message) => message.includes("limit is 6")));
      assert.ok(messages.some((message) => message.includes("request is 20")));
      assert.ok(messages.some((message) => message.includes("no request is specified or request is 0")));
      assert.ok(messages.some((message) => message.includes("no limit is specified or limit is 0")));
      return true;
    });

    await f.store.create(f.ranges, {
      apiVersion: "v1", kind: "LimitRange", metadata: { name: "pod-limits", namespace: "pod-space" },
      spec: { limits: [{ type: "Pod", min: { cpu: "1" }, max: { cpu: "2" }, maxLimitRequestRatio: { cpu: "1" } }] },
    });
    const podLevel = pod("pod-space", {
      resources: { requests: { cpu: "1", memory: "512Mi", "ephemeral-storage": "1Gi" }, limits: { cpu: "3" } },
      overhead: { cpu: "1", memory: "128Mi", "ephemeral-storage": "1Gi" },
    });
    await assert.rejects(f.admission.validateWrite(f.pods, podLevel, undefined, "create"), (error: unknown) => {
      assert.ok(error instanceof ApiError);
      assert.match(error.message, /maximum cpu usage per Pod is 2, but limit is 3/);
      return true;
    });

    await f.store.create(f.ranges, {
      apiVersion: "v1", kind: "LimitRange", metadata: { name: "claim-limits", namespace: "claim-space" },
      spec: { limits: [{ type: "PersistentVolumeClaim", min: { storage: "2Gi" }, max: { storage: "10Gi" } }] },
    });
    const missingClaim: KubernetesObject = {
      apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: { name: "missing", namespace: "claim-space" }, spec: {},
    };
    await assert.rejects(f.admission.validateWrite(f.claims, missingClaim, undefined, "create"), /No request is specified/);
    const smallClaim: KubernetesObject = {
      apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: { name: "small", namespace: "claim-space" },
      spec: { resources: { requests: { storage: "1Gi" } } },
    };
    await assert.rejects(f.admission.validateWrite(f.claims, smallClaim, undefined, "create"), /request is 1Gi/);
    const largeClaim: KubernetesObject = {
      apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: { namespace: "claim-space" },
      spec: { resources: { requests: { storage: "12Gi" } } },
    };
    await assert.rejects(f.admission.validateWrite(f.claims, largeClaim, undefined, "create"), (error: unknown) => {
      assert.ok(error instanceof ApiError);
      assert.match(error.message, /request is 12Gi/);
      assert.equal(error.details.name, undefined);
      return true;
    });
  } finally {
    await f.store.close();
  }
});

test("LimitRange quantity messages handle numeric and malformed bounds", async () => {
  const f = fixture();
  try {
    const store = {
      async list() {
        return { items: [{ spec: { limits: [{ type: "Container", min: {
          number: 1,
          cpu: "2",
          memory: "2",
          malformed: null,
        } }] } }] };
      },
    } as unknown as ObjectStore;
    const admission = new LimitRangeAdmission(store, f.registry);
    await assert.rejects(admission.validateWrite(f.pods, pod("default", { containers: [{
      resources: { requests: { cpu: 1n, memory: 1n } },
    }] }), undefined, "create"), (error: unknown) => {
      assert.ok(error instanceof ApiError);
      assert.match(error.message, /minimum number usage per Container is 1/);
      assert.match(error.message, /minimum cpu usage per Container is 2, but request is 1m/);
      assert.match(error.message, /minimum memory usage per Container is 2, but request is 1/);
      assert.match(error.message, /minimum malformed usage per Container is <invalid>/);
      return true;
    });
  } finally {
    await f.store.close();
  }
});
