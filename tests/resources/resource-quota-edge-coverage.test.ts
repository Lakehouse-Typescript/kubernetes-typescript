import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../src/api/errors.js";
import { record } from "../../src/api/json.js";
import { ResourceRegistry, type ResourceDefinition } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { ResourceQuotaController, type ResourceQuotaMutation } from "../../src/cluster/resource-quota-controller.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";
import type { ObjectStore } from "../../src/storage/object-store.js";

type Value = Record<string, unknown>;

function object(resource: ResourceDefinition, name: string, spec: Value, extra: Partial<KubernetesObject> = {}): KubernetesObject {
  return {
    apiVersion: resource.apiVersion,
    kind: resource.kind,
    metadata: { name, ...(resource.namespaced ? { namespace: "default" } : {}) },
    spec,
    ...extra,
  };
}

async function used(store: MemoryObjectStore, quotaResource: ResourceDefinition, name: string): Promise<Value | undefined> {
  return record(record((await store.get(quotaResource, "default", name))?.status)?.used);
}

test("quota reservations are empty when the ResourceQuota API is unavailable", async () => {
  const store = new MemoryObjectStore();
  try {
    const controller = new ResourceQuotaController(store, new ResourceRegistry([]));
    assert.deepEqual(await controller.reserveWrites([]), []);
  } finally {
    await store.close();
  }
});

test("quota status-only updates bypass write reservations", async () => {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const quotas = registry.getByPlural("resourcequotas")!;
  const previous = object(quotas, "compute", { hard: { "requests.cpu": "2" } });
  try {
    const controller = new ResourceQuotaController(store, registry);
    const reservations = await controller.reserveWrites([{
      operation: "update",
      resource: quotas,
      previous,
      object: { ...previous, status: { used: { "requests.cpu": "1" } } },
    }]);
    assert.deepEqual(reservations, []);
  } finally {
    await store.close();
  }
});

test("quota storage-class usage handles default, legacy, explicit and malformed selectors", async () => {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const quotas = registry.getByPlural("resourcequotas")!;
  const classes = registry.getByPlural("storageclasses", "storage.k8s.io")!;
  const claims = registry.getByPlural("persistentvolumeclaims")!;
  const fastStorage = "fast.storageclass.storage.k8s.io/requests.storage";
  const fastCount = "fast.storageclass.storage.k8s.io/persistentvolumeclaims";

  try {
    await store.create(classes, object(classes, "fast", {}, { metadata: {
      name: "fast", annotations: { "storageclass.kubernetes.io/is-default-class": "true" },
    } }));
    await store.create(quotas, object(quotas, "fast", { hard: {
      [fastStorage]: "10Gi",
      [fastCount]: "10",
      "fast.storageclass.storage.k8s.io/unknown": "10",
      ".storageclass.storage.k8s.io/requests.storage": "10Gi",
    } }));
    await store.create(claims, object(claims, "default-class", { resources: { requests: { storage: "1Gi" } } }));
    await store.create(claims, object(claims, "legacy-class", { resources: { requests: { storage: "2Gi" } } }, {
      metadata: { name: "legacy-class", namespace: "default", annotations: {
        "volume.beta.kubernetes.io/storage-class": "fast",
      } },
    }));
    await store.create(claims, object(claims, "empty-class", {
      storageClassName: "", resources: { requests: { storage: "4Gi" } },
    }));
    await store.create(claims, object(claims, "other-class", {
      storageClassName: "slow", resources: { requests: { storage: "3Gi" } },
    }));

    await new ResourceQuotaController(store, registry).initialize();
    assert.equal((await used(store, quotas, "fast"))?.[fastStorage], "3221225472");
    assert.equal((await used(store, quotas, "fast"))?.[fastCount], "2");
  } finally {
    await store.close();
  }
});

test("PVCs without a default class do not use a named storage-class quota", async () => {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const quotas = registry.getByPlural("resourcequotas")!;
  const claims = registry.getByPlural("persistentvolumeclaims")!;
  const fastCount = "fast.storageclass.storage.k8s.io/persistentvolumeclaims";
  try {
    await store.create(quotas, object(quotas, "named-class", { hard: { [fastCount]: "10" } }));
    await store.create(quotas, object(quotas, "empty-spec", {}, { spec: null as unknown as Value }));
    await store.create(claims, object(claims, "unassigned", { resources: { requests: { storage: "1Gi" } } }));
    await store.create(claims, object(claims, "malformed", {}, { spec: null as unknown as Value }));

    await new ResourceQuotaController(store, registry).initialize();

    assert.equal((await used(store, quotas, "named-class"))?.[fastCount] ?? "0", "0");
    assert.deepEqual(await used(store, quotas, "empty-spec"), {});
  } finally {
    await store.close();
  }
});

test("quota admission rejects invalid hard limits with the failing field", async () => {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const quotas = registry.getByPlural("resourcequotas")!;
  const pods = registry.getByPlural("pods")!;
  try {
    await store.create(quotas, object(quotas, "invalid", { hard: { "requests.cpu": "not-a-quantity" } }));
    const controller = new ResourceQuotaController(store, registry);
    await assert.rejects(controller.reserveWrites([{
      operation: "create",
      resource: pods,
      object: object(pods, "work", { containers: [{ name: "app", resources: { requests: { cpu: "100m" } } }] }),
    }]), (error: unknown) => error instanceof ApiError && error.reason === "Invalid" &&
      error.message.includes("invalid hard limit for requests.cpu"));
  } finally {
    await store.close();
  }
});

test("DRA quota usage skips malformed requests and subtracts matching Pod requests", async () => {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const quotas = registry.getByPlural("resourcequotas")!;
  const pods = registry.getByPlural("pods")!;
  const claims = registry.getByPlural("resourceclaims", "resource.k8s.io", "v1")!;
  const classes = registry.getByPlural("deviceclasses", "resource.k8s.io", "v1")!;
  const ownerReferences = [{ apiVersion: "v1", kind: "Pod", name: "work", uid: "pod-uid", controller: true }];
  const claim = (name: string, requests: unknown[], owned = false): KubernetesObject => object(claims, name, {
    devices: { requests },
  }, {
    metadata: {
      name,
      namespace: "default",
      ...(owned ? {
        annotations: { "resource.kubernetes.io/extended-resource-claim": "true" },
        ownerReferences,
      } : {}),
    },
  });

  try {
    await store.create(classes, object(classes, "gpu", { extendedResourceName: "example.com/gpu" }));
    await store.create(classes, object(classes, "unmapped", {}));
    await store.create(pods, object(pods, "work", {
      containers: [{ name: "app", resources: { requests: { "example.com/gpu": "2" } } }],
    }, {
      metadata: { name: "work", namespace: "default", uid: "pod-uid" },
      status: { phase: "Running", extendedResourceClaimStatus: { resourceClaimName: "owned" } },
    }));
    await store.create(claims, claim("owned", [
      { exactly: { deviceClassName: "gpu", count: 2 } },
    ], true));
    await store.create(claims, claim("alternatives", [
      { firstAvailable: [
        { deviceClassName: "gpu", count: 1 },
        { deviceClassName: "gpu", count: 3 },
        { deviceClassName: "gpu", allocationMode: "Unsupported", count: 9 },
        {},
        null,
      ] },
      { exactly: { deviceClassName: "gpu" } },
      { exactly: { deviceClassName: "gpu", allocationMode: "All" } },
      { exactly: { deviceClassName: "gpu", allocationMode: "Unsupported", count: 4 } },
      { exactly: { deviceClassName: "gpu", count: "bad" } },
      { exactly: { deviceClassName: "gpu", count: -1 } },
      { exactly: { deviceClassName: "gpu", count: 1.5 } },
      { exactly: { deviceClassName: "unmapped", count: "2" } },
      { exactly: { count: 2 } },
      { exactly: { deviceClassName: "", count: 2 } },
      5,
    ]));
    await store.create(claims, object(claims, "malformed-requests", { devices: { requests: "invalid" } }));
    await store.create(claims, object(claims, "malformed-spec", {}, { spec: null as unknown as Value }));
    const extendedClaimAnnotation = { "resource.kubernetes.io/extended-resource-claim": "true" };
    await store.create(claims, object(claims, "malformed-owner", { devices: { requests: [] } }, { metadata: {
      name: "malformed-owner", namespace: "default", annotations: extendedClaimAnnotation,
      ownerReferences: "invalid" as unknown as KubernetesObject["metadata"]["ownerReferences"],
    } }));
    await store.create(claims, object(claims, "missing-pod-owner", { devices: { requests: [] } }, { metadata: {
      name: "missing-pod-owner", namespace: "default", annotations: extendedClaimAnnotation,
      ownerReferences: [{ apiVersion: "v1", kind: "Pod", name: "missing", uid: "missing", controller: true }],
    } }));
    await store.create(claims, claim("unverified-owner", [
      { exactly: { deviceClassName: "gpu", count: 2 } },
    ], true));
    await store.create(quotas, object(quotas, "devices", { hard: {
      "gpu.deviceclass.resource.k8s.io/devices": "100",
      "unmapped.deviceclass.resource.k8s.io/devices": "100",
      "requests.example.com/gpu": "100",
      "requests.deviceclass.resource.kubernetes.io/gpu": "100",
    } }));

    await new ResourceQuotaController(store, registry).initialize();
    const actual = await used(store, quotas, "devices");
    assert.deepEqual(actual, {
      "gpu.deviceclass.resource.k8s.io/devices": "40",
      "unmapped.deviceclass.resource.k8s.io/devices": "2",
      "requests.example.com/gpu": "40",
      "requests.deviceclass.resource.kubernetes.io/gpu": "40",
    });
  } finally {
    await store.close();
  }
});

test("quota resolves extended claims by name when Pod claim status is absent", async () => {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const quotas = registry.getByPlural("resourcequotas")!;
  const pods = registry.getByPlural("pods")!;
  const claims = registry.getByPlural("resourceclaims", "resource.k8s.io", "v1")!;
  const classes = registry.getByPlural("deviceclasses", "resource.k8s.io", "v1")!;
  const ownerReferences = [{ apiVersion: "v1", kind: "Pod", name: "work", uid: "pod-sort-uid", controller: true }];

  try {
    await store.create(classes, object(classes, "gpu", { extendedResourceName: "example.com/gpu" }));
    await store.create(pods, object(pods, "work", {
      containers: [{ name: "app", resources: { requests: { "example.com/gpu": "2" } } }],
    }, {
      metadata: { name: "work", namespace: "default", uid: "pod-sort-uid" },
      status: { phase: "Running" },
    }));
    const createClaim = (name: string) => store.create(claims, object(claims, name, {
      devices: { requests: [{ exactly: { deviceClassName: "gpu", count: 2 } }] },
    }, {
      metadata: {
        name,
        namespace: "default",
        creationTimestamp: "2026-01-01T00:00:00.000Z",
        annotations: { "resource.kubernetes.io/extended-resource-claim": "true" },
        ownerReferences,
      },
    }));
    await createClaim("claim-z");
    await createClaim("claim-a");
    await store.create(quotas, object(quotas, "devices", { hard: {
      "requests.example.com/gpu": "10",
      "gpu.deviceclass.resource.k8s.io/devices": "10",
    } }));

    await new ResourceQuotaController(store, registry).initialize();
    const actual = await used(store, quotas, "devices");
    assert.deepEqual(actual, {
      "requests.example.com/gpu": "4",
      "gpu.deviceclass.resource.k8s.io/devices": "4",
    });
  } finally {
    await store.close();
  }
});

test("DeviceClass quota mappings skip malformed names and resolve implicit names", async () => {
  const deviceClass = (name: unknown, spec?: unknown): KubernetesObject => ({
    apiVersion: "resource.k8s.io/v1",
    kind: "DeviceClass",
    metadata: { name: name as string },
    ...(spec === undefined ? {} : { spec: spec as Value }),
  });
  const items = [
    deviceClass(undefined),
    deviceClass(""),
    deviceClass("implicit"),
    deviceClass("configured", { extendedResourceName: "example.com/device" }),
    deviceClass("empty-config", { extendedResourceName: "" }),
    deviceClass("malformed-config", { extendedResourceName: 12 }),
  ];
  const registry = new ResourceRegistry();
  const classes = registry.getByPlural("deviceclasses", "resource.k8s.io", "v1")!;
  const store = { async list(resource: ResourceDefinition) {
    assert.equal(resource, classes);
    return { items };
  } } as unknown as ObjectStore;
  type DeviceClassMappings = { deviceClassExtendedResourceNames(): Promise<Map<string, string>> };

  const unavailable = new ResourceQuotaController(store, new ResourceRegistry([])) as unknown as DeviceClassMappings;
  assert.deepEqual(await unavailable.deviceClassExtendedResourceNames(), new Map());

  const controller = new ResourceQuotaController(store, registry) as unknown as DeviceClassMappings;
  assert.deepEqual(await controller.deviceClassExtendedResourceNames(), new Map([
    ["implicit", "deviceclass.resource.kubernetes.io/implicit"],
    ["configured", "example.com/device"],
    ["empty-config", "deviceclass.resource.kubernetes.io/empty-config"],
    ["malformed-config", "deviceclass.resource.kubernetes.io/malformed-config"],
  ]));
});

test("Pod quota scopes cover priority, terminating and volume-attribute selectors", async () => {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const quotas = registry.getByPlural("resourcequotas")!;
  const pods = registry.getByPlural("pods")!;
  const claims = registry.getByPlural("persistentvolumeclaims")!;
  const scopedQuota = (name: string, scopeSelector: Value, scopes: string[] = []) =>
    store.create(quotas, object(quotas, name, { hard: { pods: "10" }, scopes, scopeSelector }));

  try {
    await store.create(pods, object(pods, "high", { priorityClassName: "high", containers: [{ name: "app" }] }));
    await store.create(pods, object(pods, "plain", { containers: [{ name: "app" }] }));
    await store.create(pods, object(pods, "terminating", { activeDeadlineSeconds: 0, containers: [{ name: "app" }] }));
    const priority = (operator: string, values?: unknown[]) => ({
      matchExpressions: [{ scopeName: "PriorityClass", operator, ...(values === undefined ? {} : { values }) }],
    });
    await scopedQuota("priority-exists", priority("Exists"));
    await scopedQuota("priority-absent", priority("DoesNotExist"));
    await scopedQuota("priority-unknown", priority("GreaterThan"));
    await scopedQuota("priority-not-high", priority("NotIn", ["high"]));
    await scopedQuota("not-terminating", { matchExpressions: [{ scopeName: "Terminating", operator: "DoesNotExist" }] });
    await scopedQuota("terminating", {}, ["Terminating"]);

    await store.create(claims, object(claims, "with-class", { volumeAttributesClassName: "gold" }));
    await store.create(claims, object(claims, "without-class", {}));
    await store.create(quotas, object(quotas, "volume-not-in", { hard: { persistentvolumeclaims: "10" },
      scopeSelector: { matchExpressions: [{ scopeName: "VolumeAttributesClass", operator: "NotIn", values: ["gold"] }] },
    }));
    await store.create(quotas, object(quotas, "volume-exists", { hard: { persistentvolumeclaims: "10" },
      scopeSelector: { matchExpressions: [{ scopeName: "VolumeAttributesClass", operator: "Exists" }] },
    }));
    await store.create(quotas, object(quotas, "volume-absent", { hard: { persistentvolumeclaims: "10" },
      scopeSelector: { matchExpressions: [{ scopeName: "VolumeAttributesClass", operator: "DoesNotExist" }] },
    }));
    await store.create(quotas, object(quotas, "volume-unknown", { hard: { persistentvolumeclaims: "10" },
      scopeSelector: { matchExpressions: [{ scopeName: "VolumeAttributesClass", operator: "GreaterThan" }] },
    }));

    await new ResourceQuotaController(store, registry).initialize();
    assert.equal((await used(store, quotas, "priority-exists"))?.pods, "1");
    assert.equal((await used(store, quotas, "priority-absent"))?.pods, "2");
    assert.equal((await used(store, quotas, "priority-unknown"))?.pods, "0");
    assert.equal((await used(store, quotas, "priority-not-high"))?.pods, "2");
    assert.equal((await used(store, quotas, "not-terminating"))?.pods, "2");
    assert.equal((await used(store, quotas, "terminating"))?.pods, "1");
    assert.equal((await used(store, quotas, "volume-not-in"))?.persistentvolumeclaims, "1");
    assert.equal((await used(store, quotas, "volume-exists"))?.persistentvolumeclaims, "1");
    assert.equal((await used(store, quotas, "volume-absent"))?.persistentvolumeclaims, "1");
    assert.equal((await used(store, quotas, "volume-unknown"))?.persistentvolumeclaims, "0");
  } finally {
    await store.close();
  }
});

test("Pod quota scopes distinguish QoS and cross-namespace affinity forms", async () => {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const quotas = registry.getByPlural("resourcequotas")!;
  const pods = registry.getByPlural("pods")!;
  const scope = (name: string, scopes: string[] = [], scopeSelector?: Value) =>
    object(quotas, name, { hard: { pods: "10" }, scopes, ...(scopeSelector === undefined ? {} : { scopeSelector }) });

  try {
    await store.create(pods, object(pods, "best-effort", { containers: [{ name: "app" }] }));
    await store.create(pods, object(pods, "namespace-affinity", {
      containers: [{ name: "app" }],
      affinity: { podAffinity: { requiredDuringSchedulingIgnoredDuringExecution: [{
        labelSelector: { matchLabels: { app: "api" } }, namespaces: ["remote"], topologyKey: "zone",
      }] } },
    }));
    await store.create(pods, object(pods, "namespace-selector-affinity", {
      containers: [{ name: "app", resources: { requests: { cpu: "1" } } }],
      affinity: { podAntiAffinity: { preferredDuringSchedulingIgnoredDuringExecution: [{ weight: 1, podAffinityTerm: {
        labelSelector: { matchLabels: { app: "worker" } }, namespaceSelector: { matchLabels: { team: "remote" } },
        topologyKey: "zone",
      } }] } },
    }));
    await store.create(pods, object(pods, "terminating", {
      activeDeadlineSeconds: 0, containers: [{ name: "app", resources: { requests: { cpu: "1" } } }],
    }));

    await store.create(quotas, scope("not-terminating-scope", ["NotTerminating"]));
    await store.create(quotas, scope("best-effort-scope", ["BestEffort"]));
    await store.create(quotas, scope("not-best-effort-scope", ["NotBestEffort"]));
    await store.create(quotas, scope("cross-namespace-affinity-scope", [], { matchExpressions: [{
      scopeName: "CrossNamespacePodAffinity", operator: "Exists",
    }] }));

    await new ResourceQuotaController(store, registry).initialize();
    assert.equal((await used(store, quotas, "not-terminating-scope"))?.pods, "3");
    assert.equal((await used(store, quotas, "best-effort-scope"))?.pods, "2");
    assert.equal((await used(store, quotas, "not-best-effort-scope"))?.pods, "2");
    assert.equal((await used(store, quotas, "cross-namespace-affinity-scope"))?.pods, "2");
  } finally {
    await store.close();
  }
});

test("quota resource accounting honors overhead, device requests and ignored core resources", async () => {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const quotas = registry.getByPlural("resourcequotas")!;
  const pods = registry.getByPlural("pods")!;
  const claims = registry.getByPlural("persistentvolumeclaims")!;
  const events = registry.getByPlural("events")!;

  try {
    await store.create(quotas, object(quotas, "compute", { hard: {
      pods: "10",
      "count/pods": "10",
      "requests.cpu": "10",
      "limits.cpu": "10",
      "requests.memory": "10Gi",
      "limits.memory": "10Gi",
      "requests.ephemeral-storage": "10Gi",
      "limits.ephemeral-storage": "10Gi",
      "requests.hugepages-2Mi": "10Mi",
      "hugepages-2Mi": "10Mi",
      "requests.vendor.example/device": "10",
    } }));
    await store.create(pods, object(pods, "work", {
      containers: [{ name: "app", resources: {
        requests: { cpu: "1", memory: "100", "ephemeral-storage": "100", "hugepages-2Mi": "2Mi",
          "vendor.example/device": "3" },
        limits: { cpu: "2", memory: "200", "ephemeral-storage": "200", "hugepages-2Mi": "4Mi" },
      } }],
      overhead: { cpu: "50m", memory: "10", "ephemeral-storage": "10", invalid: "bad" },
    }, { status: { phase: "Running" } }));
    await store.create(pods, object(pods, "empty-resources", {
      containers: [{ name: "app" }],
    }, { status: { phase: "Running" } }));
    await store.create(quotas, object(quotas, "storage", { hard: { "requests.storage": "10Gi" } }));
    await store.create(claims, object(claims, "invalid-storage", { resources: { requests: { storage: "bad" } } }));
    await store.create(quotas, object(quotas, "events", { hard: { "count/events": "10" } }));
    await store.create(events, object(events, "ignored", { type: "Normal" }));

    await new ResourceQuotaController(store, registry, { podLevelResources: false, useStatusResources: false }).initialize();
    assert.deepEqual(await used(store, quotas, "compute"), {
      pods: "2",
      "count/pods": "2",
      "requests.cpu": "1050m",
      "limits.cpu": "2050m",
      "requests.memory": "110",
      "limits.memory": "210",
      "requests.ephemeral-storage": "110",
      "limits.ephemeral-storage": "210",
      "requests.hugepages-2Mi": "2097152",
      "hugepages-2Mi": "2097152",
      "requests.vendor.example/device": "3",
    });
    assert.equal((await used(store, quotas, "storage"))?.["requests.storage"], "0");
    assert.equal((await used(store, quotas, "events"))?.["count/events"], "0");
  } finally {
    await store.close();
  }
});

test("quota initialization contains store and error-reporter failures", async (context) => {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const loggedErrors: unknown[][] = [];
  context.mock.method(console, "error", (...args: unknown[]) => { loggedErrors.push(args); });
  Object.assign(store, { list: async () => { throw new Error("quota list failed"); } });
  const controller = new ResourceQuotaController(store, registry, {
    onError: () => { throw new Error("quota error reporter failed"); },
  });
  try {
    await controller.initialize();
    assert.equal(loggedErrors.length, 1);
    assert.match(String(loggedErrors[0]?.[0]), /ResourceQuota error handler failed/);
    assert.match(String(loggedErrors[0]?.[1]), /quota error reporter failed/);
  } finally {
    await store.close();
  }
});

test("quota reservations reject status updates without a resource version", async () => {
  const registry = new ResourceRegistry();
  const quotas = registry.getByPlural("resourcequotas")!;
  const pods = registry.getByPlural("pods")!;
  const quota = object(quotas, "pods", { hard: { pods: "10" } }, {
    status: { hard: { pods: "10" }, used: { pods: "0" } },
  });
  const store = {
    async list(resource: ResourceDefinition) {
      assert.equal(resource.kind, "ResourceQuota");
      return { revision: "1", items: [structuredClone(quota)] };
    },
  } as unknown as ObjectStore;
  const controller = new ResourceQuotaController(store, registry) as unknown as {
    usageReady: boolean;
    reserveWrites(mutations: ResourceQuotaMutation[]): Promise<unknown[]>;
  };
  controller.usageReady = true;
  const pod = object(pods, "new", { containers: [{ name: "app", image: "example" }] });

  await assert.rejects(controller.reserveWrites([{ operation: "create", resource: pods, object: pod }]),
    (error: unknown) => error instanceof ApiError && error.reason === "Conflict" && /no resourceVersion/.test(error.message));
});
