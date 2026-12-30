import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry, type ResourceDefinition } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

test("admission finalization rejects invalid webhook objects and identity changes", async () => {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store }) as unknown as {
    finalizeAdmissionObject(...args: unknown[]): KubernetesObject;
  };
  const resource = registry.getByPlural("configmaps")!;
  const route = { namespace: "default" };
  const baseline: KubernetesObject = {
    apiVersion: "v1", kind: "ConfigMap", metadata: { name: "settings", namespace: "default" }, data: { mode: "safe" },
  };
  const finalize = (value: unknown) => server.finalizeAdmissionObject(
    value, resource, route, baseline, undefined, false, "CREATE", [],
  );

  try {
    assert.throws(() => finalize(null), /invalid object/);
    assert.throws(() => finalize({ ...baseline, metadata: null }), /invalid object/);
    for (const changed of [
      { ...baseline, apiVersion: "v2" },
      { ...baseline, kind: "Secret" },
      { ...baseline, metadata: { ...baseline.metadata, name: "other" } },
      { ...baseline, metadata: { ...baseline.metadata, namespace: "other" } },
    ]) {
      assert.throws(() => finalize(changed), /changed object identity/);
    }
    assert.equal(finalize(baseline).kind, "ConfigMap");
  } finally {
    await store.close();
  }
});

test("status admission finalization handles missing current objects and copies explicit status", async () => {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store }) as unknown as {
    finalizeAdmissionObject(...args: unknown[]): KubernetesObject;
  };
  const resource = registry.getByPlural("pods")!;
  const route = { namespace: "default" };
  const baseline: KubernetesObject = {
    apiVersion: "v1", kind: "Pod", metadata: { name: "worker", namespace: "default" },
    spec: { containers: [{ name: "app", image: "example" }] },
  };
  const finalize = (value: KubernetesObject, oldObject: KubernetesObject | undefined) => server.finalizeAdmissionObject(
    value, resource, route, baseline, oldObject, true, "UPDATE", [],
  );

  try {
    assert.throws(() => finalize(baseline, undefined), /missing the current object/);
    const current = { ...structuredClone(baseline), status: { phase: "Pending" } };
    const submitted = { ...structuredClone(baseline), status: { phase: "Running" } };
    const normalized = finalize(submitted, current);
    assert.deepEqual(normalized.status, { phase: "Running" });
    const cleared = finalize(structuredClone(baseline), current);
    assert.equal(Object.hasOwn(cleared, "status"), false);
  } finally {
    await store.close();
  }
});

test("Pod status admission revalidates the prepared object", async () => {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store }) as unknown as {
    finalizeAdmissionObject(...args: unknown[]): KubernetesObject;
  };
  const resource = registry.getByPlural("pods")!;
  const pod: KubernetesObject = {
    apiVersion: "v1", kind: "Pod", metadata: { name: "worker", namespace: "default" },
    spec: { containers: [{ name: "app", image: "example" }] }, status: { phase: "Running" },
  };
  const oldPod: KubernetesObject = {
    ...structuredClone(pod), status: { phase: "Pending", conditions: [] },
  };

  try {
    const normalized = server.finalizeAdmissionObject(pod, resource, { namespace: "default" }, pod, oldPod,
      true, "UPDATE", []) as KubernetesObject;
    assert.equal(normalized.kind, "Pod");
    assert.deepEqual(normalized.status, pod.status);
  } finally {
    await store.close();
  }
});

test("StatefulSet admission preserves strategy fields from the old object", async () => {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store }) as unknown as {
    finalizeAdmissionObject(...args: unknown[]): KubernetesObject;
  };
  const resource = registry.getByPlural("statefulsets", "apps", "v1") as ResourceDefinition;
  const statefulSet: KubernetesObject = {
    apiVersion: "apps/v1", kind: "StatefulSet", metadata: { name: "db", namespace: "default" },
    spec: {
      serviceName: "db", selector: { matchLabels: { app: "db" } },
      template: { metadata: { labels: { app: "db" } }, spec: { containers: [{ name: "db", image: "db" }] } },
      updateStrategy: { type: "Recreate" },
    },
  };
  const previous: KubernetesObject = {
    ...structuredClone(statefulSet),
    spec: { ...statefulSet.spec, updateStrategy: { type: "Recreate", rollingUpdate: { maxUnavailable: 1 } } },
  };

  try {
    const normalized = server.finalizeAdmissionObject(statefulSet, resource, { namespace: "default" },
      statefulSet, previous, false, "UPDATE", []) as KubernetesObject;
    assert.equal((normalized.spec?.updateStrategy as Record<string, unknown>).type, "Recreate");
  } finally {
    await store.close();
  }
});
