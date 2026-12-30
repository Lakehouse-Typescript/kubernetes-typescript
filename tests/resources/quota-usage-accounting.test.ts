import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../src/api/errors.js";
import { record } from "../../src/api/json.js";
import { ResourceRegistry, type ResourceDefinition } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { ResourceQuotaController } from "../../src/cluster/resource-quota-controller.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

type Value = Record<string, unknown>;
function object(resource: ResourceDefinition, name: string, spec: Value, extra: Partial<KubernetesObject> = {}): KubernetesObject {
  return { apiVersion: resource.apiVersion, kind: resource.kind, metadata: {
    name, ...(resource.namespaced ? { namespace: "ns" } : {}),
  }, spec, ...extra };
}

test("quota counts Service ports and storage using effective class and allocated capacity", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const quotas = registry.getByPlural("resourcequotas")!, services = registry.getByPlural("services")!;
  const claims = registry.getByPlural("persistentvolumeclaims")!, classes = registry.getByPlural("storageclasses", "storage.k8s.io")!;
  const storageKey = "fast.storageclass.storage.k8s.io/requests.storage";
  const countKey = "fast.storageclass.storage.k8s.io/persistentvolumeclaims";
  try {
    await store.create(classes, object(classes, "fast", {}, { metadata: { name: "fast", annotations: {
      "storageclass.kubernetes.io/is-default-class": "true",
    } } }));
    await store.create(quotas, object(quotas, "limits", { hard: {
      "services.nodeports": "10", "services.loadbalancers": "5", "requests.storage": "10Gi", [storageKey]: "10Gi", [countKey]: "10",
    } }));
    await store.create(services, object(services, "node", { type: "NodePort", ports: [{ nodePort: 30001 }, { nodePort: 30002 }] }));
    await store.create(services, object(services, "local", { type: "LoadBalancer", allocateLoadBalancerNodePorts: false,
      ports: [{ nodePort: 30003 }, { port: 80 }] }));
    await store.create(services, object(services, "public", { type: "LoadBalancer", ports: [{ port: 80 }, { port: 443 }] }));
    await store.create(claims, object(claims, "default", { resources: { requests: { storage: "1.2" } } }, {
      status: { allocatedResources: { storage: "2.5" } },
    }));
    await store.create(claims, object(claims, "fast", { storageClassName: "fast", resources: { requests: { storage: "1Gi" } } }));
    await store.create(claims, object(claims, "none", { storageClassName: "", resources: { requests: { storage: "4" } } }));
    const controller = new ResourceQuotaController(store, registry);
    await controller.initialize();
    const used = record((await store.get(quotas, "ns", "limits"))?.status?.used);
    assert.deepEqual(used, { "services.nodeports": "5", "services.loadbalancers": "2", "requests.storage": "1073741831",
      [storageKey]: "1073741827", [countKey]: "2" });
  } finally { await store.close(); }
});

test("quota accounts for resize status, overhead and completed Pods", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const quotas = registry.getByPlural("resourcequotas")!, pods = registry.getByPlural("pods")!;
  try {
    await store.create(quotas, object(quotas, "limits", { hard: {
      pods: "10", "count/pods": "10", "requests.cpu": "20", "limits.cpu": "20", "requests.memory": "1000",
    } }));
    const spec = { containers: [{ name: "app", resources: { requests: { cpu: "4", memory: "100" }, limits: { cpu: "6" } } }],
      overhead: { cpu: "100m", memory: "10" } };
    await store.create(pods, object(pods, "infeasible", spec, { status: { phase: "Running",
      conditions: [{ type: "PodResizePending", reason: "Infeasible" }], containerStatuses: [{ name: "app",
        allocatedResources: { cpu: "1", memory: "30" }, resources: { requests: { cpu: "2", memory: "40" }, limits: { cpu: "3" } },
      }] } }));
    await store.create(pods, object(pods, "finished", spec, { status: { phase: "Succeeded" } }));
    await store.create(pods, object(pods, "expired", spec, { metadata: { name: "expired", namespace: "ns",
      deletionTimestamp: "2020-01-01T00:00:00Z", deletionGracePeriodSeconds: 1 }, status: { phase: "Running" } }));
    await new ResourceQuotaController(store, registry, { useStatusResources: true }).initialize();
    const used = record((await store.get(quotas, "ns", "limits"))?.status?.used);
    assert.deepEqual(used, { pods: "1", "count/pods": "3", "requests.cpu": "2100m", "limits.cpu": "3100m", "requests.memory": "50" });
  } finally { await store.close(); }
});

test("quota requires container resources unless supported Pod-level resources are enabled", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const quotas = registry.getByPlural("resourcequotas")!, pods = registry.getByPlural("pods")!;
  try {
    await store.create(quotas, object(quotas, "limits", { hard: { "requests.cpu": "10", "limits.memory": "1Gi" } }));
    const candidate = object(pods, "work", { containers: [{ name: "app" }], initContainers: [{ name: "init" }],
      resources: { requests: { cpu: "1" }, limits: { memory: "100Mi" } } });
    const disabled = new ResourceQuotaController(store, registry, { podLevelResources: false });
    await assert.rejects(disabled.admitWrite(pods, candidate, undefined), (error: unknown) =>
      error instanceof ApiError && error.reason === "Forbidden" && /limits.memory for: app,init/.test(error.message));
    const enabled = new ResourceQuotaController(store, registry, { podLevelResources: true });
    await enabled.admitWrite(pods, candidate, undefined);
  } finally { await store.close(); }
});
