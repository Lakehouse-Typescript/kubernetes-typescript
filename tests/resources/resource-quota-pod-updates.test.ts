import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../src/api/errors.js";
import { ResourceRegistry } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { ResourceQuotaController } from "../../src/cluster/resource-quota-controller.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

const registry = new ResourceRegistry();
const pods = registry.getByPlural("pods")!, quotas = registry.getByPlural("resourcequotas")!;

function pod(cpu: string, extra: Record<string, unknown> = {}, name = "work"): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "default" },
    spec: { nodeName: "worker", containers: [{ name: "app", image: "app", resources: { requests: { cpu } } }], ...extra } };
}

test("quota never rejects a kubelet Pod status report but still limits creates and resizes", async () => {
  const store = new MemoryObjectStore();
  const controller = new ResourceQuotaController(store, registry);
  try {
    await store.create(quotas, { apiVersion: "v1", kind: "ResourceQuota", metadata: { name: "cpu", namespace: "default" },
      spec: { hard: { "requests.cpu": "500m" } } });
    const current = await store.create(pods, pod("500m"));
    const reported = { ...current, status: { phase: "Running", containerStatuses: [{ name: "app",
      allocatedResources: { cpu: "800m" }, resources: { requests: { cpu: "800m" } } }] } };
    await controller.admitWrite(pods, reported, current, "status");
    await controller.admitWrite(pods, { ...current, metadata: { ...current.metadata, labels: { changed: "yes" } } }, current);

    const exceeded = (error: unknown): boolean => error instanceof ApiError && error.reason === "Forbidden" && /exceeded quota: cpu/.test(error.message);
    await assert.rejects(controller.admitWrite(pods, { ...current, spec: pod("800m").spec }, current, "resize"), exceeded);
    await assert.rejects(controller.admitWrite(pods, pod("100m", {}, "second"), undefined), exceeded);
  } finally { await store.close(); }
});

test("a Pod that moves into a quota scope is still limited", async () => {
  const store = new MemoryObjectStore();
  const controller = new ResourceQuotaController(store, registry);
  try {
    await store.create(quotas, { apiVersion: "v1", kind: "ResourceQuota", metadata: { name: "terminating", namespace: "default" },
      spec: { hard: { pods: "0" }, scopes: ["Terminating"] } });
    const current = await store.create(pods, pod("100m"));
    await assert.rejects(controller.admitWrite(pods, { ...current, spec: { ...current.spec, activeDeadlineSeconds: 60 } }, current),
      (error: unknown) => error instanceof ApiError && /exceeded quota: terminating/.test(error.message));
  } finally { await store.close(); }
});
