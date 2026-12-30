import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { ResourceRegistry, type ResourceDefinition } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { ApiServiceAvailabilityController, type ApiServiceProbeResult } from "../../../src/cluster/api-service-controller.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";
import type { ObjectStore } from "../../../src/storage/object-store.js";

const registry = new ResourceRegistry();
const apiServices = registry.getByPlural("apiservices", "apiregistration.k8s.io", "v1")!;

function apiService(overrides: Partial<KubernetesObject> = {}): KubernetesObject {
  return { apiVersion: "apiregistration.k8s.io/v1", kind: "APIService",
    metadata: { name: "v1.example.test", resourceVersion: "1" }, spec: { service: { name: "backend" } }, ...overrides };
}

function internal(controller: ApiServiceAvailabilityController) {
  return controller as unknown as {
    reconcileStatus(resource: ResourceDefinition, object: KubernetesObject, result: ApiServiceProbeResult): Promise<void>;
  };
}

test("APIService status preserves stable transitions and skips unchanged or replaced objects", async () => {
  let current = apiService({ status: { conditions: [{ type: "Available", status: "True",
    lastTransitionTime: "2025-01-01T00:00:00Z", reason: "Available", message: "ready" }] } });
  let updates = 0;
  const store = {
    async update(_resource: ResourceDefinition, value: KubernetesObject, expectedResourceVersion?: string) {
      if (expectedResourceVersion !== current.metadata.resourceVersion) throw new ApiError("Conflict", "stale APIService");
      updates++;
      current = value;
      return current;
    },
    async get() { return current; },
  } as unknown as ObjectStore;
  const controller = new ApiServiceAvailabilityController(store, registry, async () => ({ available: true, reason: "Available", message: "ready" }));
  const reconcile = internal(controller).reconcileStatus.bind(controller as never);

  await reconcile(apiServices, apiService({ metadata: { name: "" } }), { available: false, reason: "Missing", message: "missing" });
  await reconcile(apiServices, current, { available: true, reason: "Available", message: "ready" });
  assert.equal(updates, 0);

  await reconcile(apiServices, current, { available: true, reason: "Ready", message: "new message" });
  assert.equal(updates, 1);
  assert.equal(((current.status?.conditions as Array<Record<string, unknown>>)[0])?.lastTransitionTime, "2025-01-01T00:00:00Z");
  assert.equal(((current.status?.conditions as Array<Record<string, unknown>>)[0])?.reason, "Ready");

  current = { ...current, metadata: { ...current.metadata, resourceVersion: "2" }, spec: { service: { name: "replacement" } } };
  const before = updates;
  await reconcile(apiServices, apiService(), { available: false, reason: "Failed", message: "failed" });
  assert.equal(updates, before);
});

test("APIService status retries conflicts and reports exhausted or unrelated write errors", async () => {
  let current = apiService({ status: { conditions: [null, { type: "Other", status: "True" }] } });
  let attempts = 0;
  let mode: "conflict-once" | "conflict-always" | "other" = "conflict-once";
  const store = {
    async get() { return current; },
    async update(_resource: ResourceDefinition, value: KubernetesObject) {
      attempts++;
      if (mode === "other") throw new Error("write failed");
      if (mode === "conflict-always" || attempts === 1) throw new ApiError("Conflict", "concurrent status update");
      current = value;
      return current;
    },
  } as unknown as ObjectStore;
  const controller = new ApiServiceAvailabilityController(store, registry, async () => ({ available: false, reason: "ProbeFailed", message: "unavailable" }));
  const reconcile = internal(controller).reconcileStatus.bind(controller as never);

  await reconcile(apiServices, current, { available: false, reason: "ProbeFailed", message: "unavailable" });
  assert.equal(attempts, 2);
  assert.equal((current.status?.conditions as unknown[]).length, 3);

  attempts = 0;
  mode = "conflict-always";
  await reconcile(apiServices, current, { available: true, reason: "Ready", message: "ready" });
  assert.equal(attempts, 3);

  attempts = 0;
  mode = "other";
  await assert.rejects(reconcile(apiServices, current, { available: true, reason: "Ready", message: "ready" }), /write failed/);
  assert.equal(attempts, 1);
});

test("APIService controller handles missing APIs, probe failures and cancellation", async () => {
  const noApis = new ApiServiceAvailabilityController(new MemoryObjectStore(), new ResourceRegistry([]), async () => ({
    available: true, reason: "Available", message: "ready",
  }));
  await noApis.run(new AbortController().signal);

  const store = new MemoryObjectStore();
  const stop = new AbortController();
  const object = apiService({ metadata: { name: "v1.failure.test" } });
  try {
    await store.create(apiServices, object);
    const controller = new ApiServiceAvailabilityController(store, registry, async () => { throw "discovery unavailable"; }, {
      resyncIntervalMs: 60_000,
      onError: () => setImmediate(() => stop.abort()),
    });
    await controller.run(stop.signal);
    const updated = await store.get(apiServices, undefined, "v1.failure.test");
    const condition = (updated?.status?.conditions as Array<Record<string, unknown>>)?.find((item) => item.type === "Available");
    assert.equal(condition?.reason, "FailedDiscoveryCheck");
    assert.equal(condition?.message, "APIService discovery check failed");
  } finally {
    stop.abort();
    await store.close();
  }
});

test("APIService controller reports status and list errors, then stops cleanly on cancellation", async () => {
  const object = apiService({ metadata: { name: "v1.errors.test" } });
  const statusStop = new AbortController();
  const statusErrors: unknown[] = [];
  const statusStore = {
    async list() { return { items: [object], resourceVersion: "1" }; },
    async update() { throw new Error("status write failed"); },
  } as unknown as ObjectStore;
  const statusController = new ApiServiceAvailabilityController(statusStore, registry,
    async () => ({ available: true, reason: "Available", message: "ready" }), {
      onError: (error) => { statusErrors.push(error); statusStop.abort(); },
    });
  await statusController.run(statusStop.signal);
  assert.equal(statusErrors.length, 1);
  assert.match(String(statusErrors[0]), /status write failed/);

  const listStop = new AbortController();
  const listErrors: unknown[] = [];
  const listStore = {
    async list() { throw new Error("list failed"); },
  } as unknown as ObjectStore;
  const listController = new ApiServiceAvailabilityController(listStore, registry,
    async () => ({ available: true, reason: "Available", message: "ready" }), {
      onError: (error) => { listErrors.push(error); listStop.abort(); },
    });
  await listController.run(listStop.signal);
  assert.equal(listErrors.length, 1);
  assert.match(String(listErrors[0]), /list failed/);

  const cancelledStop = new AbortController();
  const cancelledErrors: unknown[] = [];
  const cancelledStore = {
    async list() { cancelledStop.abort(); throw new Error("cancelled list"); },
  } as unknown as ObjectStore;
  const cancelledController = new ApiServiceAvailabilityController(cancelledStore, registry,
    async () => ({ available: true, reason: "Available", message: "ready" }), {
      onError: (error) => cancelledErrors.push(error),
    });
  await cancelledController.run(cancelledStop.signal);
  assert.deepEqual(cancelledErrors, []);
});

test("APIService controller skips later batches and suppresses probe errors after cancellation", async () => {
  const stopAfterProbe = new AbortController();
  const objects = Array.from({ length: 9 }, (_, index) => apiService({
    metadata: { name: `v1.batch-${index}.test` },
  }));
  let probes = 0;
  const store = { async list() { return { items: objects, resourceVersion: "1" }; } } as unknown as ObjectStore;
  const controller = new ApiServiceAvailabilityController(store, registry, async () => {
    probes++;
    stopAfterProbe.abort();
    return { available: true, reason: "Available", message: "ready" };
  });
  await controller.run(stopAfterProbe.signal);
  assert.equal(probes, 8);

  const stopBeforeProbeError = new AbortController();
  const probeErrors: unknown[] = [];
  const errorStore = { async list() { return { items: [apiService()], resourceVersion: "1" }; } } as unknown as ObjectStore;
  const errorController = new ApiServiceAvailabilityController(errorStore, registry, async () => {
    stopBeforeProbeError.abort();
    throw new Error("probe stopped");
  }, { onError: (error) => probeErrors.push(error) });
  await errorController.run(stopBeforeProbeError.signal);
  assert.deepEqual(probeErrors, []);

  const stopAfterError = new AbortController();
  const reportedProbeErrors: unknown[] = [];
  const reportedController = new ApiServiceAvailabilityController(errorStore, registry, async () => {
    throw new Error("discovery failed");
  }, { onError: (error) => { reportedProbeErrors.push(error); stopAfterError.abort(); } });
  await reportedController.run(stopAfterError.signal);
  assert.equal(reportedProbeErrors.length, 1);
  assert.match(String(reportedProbeErrors[0]), /discovery failed/);
});

test("APIService controller uses the default error handler when listing fails", async () => {
  const stop = new AbortController();
  const originalError = console.error;
  const logged: unknown[][] = [];
  let lists = 0;
  console.error = (...values: unknown[]) => { logged.push(values); };
  try {
    const store = {
      async list() {
        lists++;
        if (lists === 1) {
          setImmediate(() => stop.abort());
          throw new Error("default list failure");
        }
        return { items: [], resourceVersion: "1" };
      },
    } as unknown as ObjectStore;
    const controller = new ApiServiceAvailabilityController(store, registry, async () => ({
      available: true, reason: "Available", message: "ready",
    }));
    await controller.run(stop.signal);
  } finally {
    console.error = originalError;
  }
  assert.equal(logged.length, 1);
  assert.match(String(logged[0]?.[0]), /APIService availability reconciliation failed/);
  assert.match(String(logged[0]?.[1]), /default list failure/);
});
