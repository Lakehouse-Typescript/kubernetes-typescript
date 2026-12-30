import assert from "node:assert/strict";
import test from "node:test";
import { record } from "../../src/api/json.js";
import { ResourceRegistry, type ResourceDefinition } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { ResourceQuotaController } from "../../src/cluster/resource-quota-controller.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

function object(resource: ResourceDefinition, name: string, spec: Record<string, unknown>,
  extra: Partial<KubernetesObject> = {}): KubernetesObject {
  return {
    apiVersion: resource.apiVersion, kind: resource.kind,
    metadata: { name, ...(resource.namespaced ? { namespace: "default" } : {}) }, spec, ...extra,
  };
}

function fixture() {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const quota = registry.getByPlural("resourcequotas")!;
  const pods = registry.getByPlural("pods")!;
  const claims = registry.getByPlural("resourceclaims", "resource.k8s.io", "v1")!;
  const classes = registry.getByPlural("deviceclasses", "resource.k8s.io", "v1")!;
  const volumes = registry.getByPlural("persistentvolumeclaims")!;
  const createQuota = (name: string, hard: Record<string, string>, scope: Record<string, unknown> = {}) =>
    store.create(quota, object(quota, name, { hard, ...scope }));
  const used = async (name: string) => record(record((await store.get(quota, "default", name))?.status)?.used);
  return { registry, store, pods, claims, classes, volumes, createQuota, used };
}

test("DRA quotas account for alternative requests and avoid double-counting a Pod-owned claim", async () => {
  const { registry, store, pods, claims, classes, createQuota, used } = fixture();
  await store.create(classes, object(classes, "gpu", { extendedResourceName: "example.com/gpu" }));
  await store.create(classes, object(classes, "fpga", {}));
  await store.create(pods, object(pods, "work", {
    containers: [{ name: "app", resources: { requests: { "example.com/gpu": "2" } } }],
  }, { metadata: { name: "work", namespace: "default", uid: "pod-uid" }, status: {
    phase: "Running", extendedResourceClaimStatus: { resourceClaimName: "owned" },
  } }));
  await store.create(claims, object(claims, "owned", { devices: { requests: [
    { name: "gpu", exactly: { deviceClassName: "gpu", count: 3 } },
  ] } }, { metadata: {
    name: "owned", namespace: "default", annotations: { "resource.kubernetes.io/extended-resource-claim": "true" },
    ownerReferences: [{ apiVersion: "v1", kind: "Pod", name: "work", uid: "pod-uid", controller: true }],
  } }));
  await store.create(claims, object(claims, "alternatives", { devices: { requests: [
    { name: "choice", firstAvailable: [
      { deviceClassName: "gpu", count: 1 }, { deviceClassName: "gpu", count: 2 },
      { deviceClassName: "fpga", allocationMode: "All" },
    ] },
  ] } }));
  const hard = {
    "gpu.deviceclass.resource.k8s.io/devices": "100", "fpga.deviceclass.resource.k8s.io/devices": "100",
    "requests.example.com/gpu": "100", "requests.deviceclass.resource.kubernetes.io/gpu": "100",
    "requests.deviceclass.resource.kubernetes.io/fpga": "100",
  };
  await createQuota("devices", hard);
  await new ResourceQuotaController(store, registry).initialize();
  assert.deepEqual(await used("devices"), {
    "gpu.deviceclass.resource.k8s.io/devices": "5", "fpga.deviceclass.resource.k8s.io/devices": "32",
    "requests.example.com/gpu": "5", "requests.deviceclass.resource.kubernetes.io/gpu": "5",
    "requests.deviceclass.resource.kubernetes.io/fpga": "32",
  });
  await store.close();
});

test("extended resource claims choose the earliest owner by creation time and name", async () => {
  const { registry, store, pods, claims, classes, createQuota, used } = fixture();
  await store.create(classes, object(classes, "gpu", { extendedResourceName: "example.com/gpu" }));
  await store.create(classes, object(classes, "fpga", { extendedResourceName: "example.com/fpga" }));
  await store.create(pods, object(pods, "work", {
    containers: [{ name: "app", resources: { requests: { "example.com/gpu": "1" } } }],
  }, { metadata: { name: "work", namespace: "default", uid: "pod-uid" }, status: { phase: "Running" } }));
  const ownerReferences = [{ apiVersion: "v1", kind: "Pod", name: "work", uid: "pod-uid", controller: true }];
  const resourceClaim = (name: string, className: string, count: number, creationTimestamp?: string) => object(claims, name, {
    devices: { requests: [{ name: className, exactly: { deviceClassName: className, count } }] },
  }, { metadata: {
    name, namespace: "default", annotations: { "resource.kubernetes.io/extended-resource-claim": "true" }, ownerReferences,
    ...(creationTimestamp === undefined ? {} : { creationTimestamp }),
  } });
  await store.create(claims, resourceClaim("z-fpga", "fpga", 3, "invalid-time"));
  await store.create(claims, resourceClaim("m-fpga", "fpga", 2));
  await store.create(claims, resourceClaim("a-gpu", "gpu", 2, "invalid-time"));
  await store.create(claims, resourceClaim("later-gpu", "gpu", 4, "2024-01-01T00:00:00Z"));
  await createQuota("extended", {
    "requests.example.com/gpu": "100", "requests.example.com/fpga": "100",
    "gpu.deviceclass.resource.k8s.io/devices": "100", "fpga.deviceclass.resource.k8s.io/devices": "100",
  });

  try {
    await new ResourceQuotaController(store, registry).initialize();
    assert.equal((await used("extended"))?.["requests.example.com/gpu"], "6");
  } finally { await store.close(); }
});

test("quota scopes select priority, cross-namespace affinity and changing volume classes", async () => {
  const { registry, store, pods, volumes, createQuota, used } = fixture();
  const container = [{ name: "app", resources: { requests: { cpu: "100m" } } }];
  await store.create(pods, object(pods, "high", { containers: container, priorityClassName: "high",
    activeDeadlineSeconds: 60, affinity: { podAntiAffinity: {
      preferredDuringSchedulingIgnoredDuringExecution: [{ podAffinityTerm: { namespaceSelector: {} } }],
    } },
  }));
  await store.create(pods, object(pods, "low", { containers: container, priorityClassName: "low" }));
  await store.create(pods, object(pods, "default", { containers: container }));
  const priorityScope = (operator: string, values: string[] = []) => ({
    scopeSelector: { matchExpressions: [{ scopeName: "PriorityClass", operator, values }] },
  });
  await createQuota("high", { pods: "10" }, priorityScope("In", ["high"]));
  await createQuota("not-high", { pods: "10" }, priorityScope("NotIn", ["high"]));
  await createQuota("no-priority", { pods: "10" }, priorityScope("DoesNotExist"));
  await createQuota("cross-terminating", { pods: "10" }, { scopes: ["CrossNamespacePodAffinity", "Terminating", "NotBestEffort"] });
  await store.create(volumes, object(volumes, "changing", { volumeAttributesClassName: "new" }, {
    status: { currentVolumeAttributesClassName: "old", modifyVolumeStatus: { targetVolumeAttributesClassName: "next" } },
  }));
  await store.create(volumes, object(volumes, "plain", {}));
  await createQuota("volume-class", { persistentvolumeclaims: "10" }, {
    scopeSelector: { matchExpressions: [{ scopeName: "VolumeAttributesClass", operator: "In", values: ["old"] }] },
  });
  await new ResourceQuotaController(store, registry).initialize();
  for (const [name, count] of [["high", "1"], ["not-high", "2"], ["no-priority", "1"], ["cross-terminating", "1"]]) {
    assert.equal((await used(name!))?.pods, count);
  }
  assert.equal((await used("volume-class"))?.persistentvolumeclaims, "1");
  await store.close();
});
