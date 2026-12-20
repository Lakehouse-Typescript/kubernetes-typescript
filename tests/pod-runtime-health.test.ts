import assert from "node:assert/strict";
import test from "node:test";
import { KubernetesApiError } from "../src/node/kubernetes-api-client.js";
import type { KubernetesObject } from "../src/api/types.js";
import { PodRuntimeReconciler } from "../src/node/pod-runtime-reconciler.js";
import type { CsiVolumeReports } from "../src/node/pod-volume-manager.js";

function pod(): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "ns", uid: "uid", resourceVersion: "1", generation: 2 },
    spec: { nodeName: "node", containers: [{ name: "app" }] },
    status: { phase: "Running", containerStatuses: [{ name: "app", ready: true }] } };
}

function reports(health: string | undefined, supported: boolean): CsiVolumeReports {
  return { stats: health === undefined ? [] : [{ name: "data", time: "2026-01-01T00:00:00Z", usedBytes: 42n }],
    health: new Map(health === undefined ? [] : [["data", [{ status: health, reason: "VolumeHealth" }]]]),
    mountedNames: new Set(["data"]), statsSupportedNames: new Set(supported ? ["data"] : []),
    statsUpdatedNames: new Set(health === undefined ? [] : ["data"]), driverKnownNames: new Set(["data"]),
    healthSupportedNames: new Set(supported ? ["data"] : []), healthUpdatedNames: new Set(health === undefined ? [] : ["data"]) };
}

test("CSI volume health preserves recent observations and clears unsupported reports", async (context) => {
  let now = Date.now(), calls = 0, fresh = reports("True", true);
  context.mock.method(Date, "now", () => now);
  const current = pod(), writes: Array<Record<string, unknown>> = [];
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    nodeName: "node", hostIp: "10.0.0.1", hostIps: ["10.0.0.1"], podQosOptions: {},
    activePods: new Map([["uid", current]]), csiVolumeReportsByPod: new Map(), reconciliations: new Map(),
    csiVolumeHealthEnabled: true, resourceHealth: { enabled: false, message: false },
    volumeManager: { async csiVolumeReports() { calls++; return fresh; } },
    api: { async patchStatus(_path: string, _version: string, status: Record<string, unknown>) {
      writes.push(status);
      return { ...current, status };
    } },
  }) as unknown as PodRuntimeReconciler;
  await runtime.refreshCsiVolumeReports([current]);
  const first = (current.status?.volumeHealth as Array<{ lastTransitionTime: string }>)[0]!;
  assert.ok(first.lastTransitionTime);
  assert.equal(runtime.csiVolumeStats()[0]?.usedBytes, 42n);
  await runtime.refreshCsiVolumeReports([current]);
  assert.equal(calls, 1);
  assert.equal(writes.length, 1);
  now += 61_000;
  fresh = reports(undefined, true);
  await runtime.refreshCsiVolumeReports([current]);
  assert.equal(runtime.csiVolumeStats()[0]?.usedBytes, 42n);
  assert.equal((current.status?.volumeHealth as Array<{ lastTransitionTime: string }>)[0]?.lastTransitionTime, first.lastTransitionTime);
  now += 61_000;
  fresh = reports("False", true);
  await runtime.refreshCsiVolumeReports([current]);
  const health = current.status?.volumeHealth as Array<{ healthConditions: Array<{ status: string }> }>;
  assert.equal(health[0]?.healthConditions[0]?.status, "False");
  now += 61_000;
  fresh = reports(undefined, false);
  await runtime.refreshCsiVolumeReports([current]);
  assert.equal(current.status?.volumeHealth, undefined);
  assert.deepEqual(runtime.csiVolumeStats(), []);
  await runtime.refreshCsiVolumeReports([current], AbortSignal.abort());
  assert.equal(calls, 4);
});

test("resource health updates only matching active Pods and preserves allocation ownership", async () => {
  const current = pod(), stale = { ...pod(), metadata: { ...pod().metadata, uid: "old" } };
  let patches = 0;
  const retained: string[][] = [];
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    hostIp: "10.0.0.1", hostIps: ["10.0.0.1"], podQosOptions: {}, resourceHealth: { enabled: true, message: true },
    activePods: new Map([["uid", current]]), resourceManagerOperations: Promise.resolve(),
    deviceManager: { resourceStatus: () => [{ name: "example.com/gpu", resources: [] }],
      prune: async (uids: Set<string>) => { retained.push([...uids].sort()); } },
    draPlugins: { resourceStatus: () => [{ name: "example.com/dra", resources: [] }] },
    cpuManager: { prune: async (uids: Set<string>) => { retained.push([...uids].sort()); } },
    memoryManager: { prune: async (uids: Set<string>) => { retained.push([...uids].sort()); } },
    api: { async get() { return current; },
      async patchStatus(_path: string, _version: string, status: Record<string, unknown>) { patches++; return { ...current, status }; } },
  }) as unknown as PodRuntimeReconciler;
  await runtime.refreshResourceHealth(new AbortController().signal);
  const statuses = current.status?.containerStatuses as Array<{ allocatedResourcesStatus: Array<{ name: string }> }>;
  assert.deepEqual(statuses[0]?.allocatedResourcesStatus.map((entry) => entry.name), ["example.com/gpu", "example.com/dra"]);
  assert.equal(patches, 1);
  await runtime.refreshResourceHealth(new AbortController().signal);
  assert.equal(patches, 1);
  const api = (runtime as unknown as { api: { get(): Promise<KubernetesObject> } }).api;
  api.get = async () => stale;
  current.status = { ...current.status, containerStatuses: [{ name: "app" }] };
  await runtime.refreshResourceHealth(new AbortController().signal);
  assert.equal(patches, 1);
  await runtime.pruneResourceAssignments(new Set(["next"]));
  assert.deepEqual(retained, [["next", "uid"], ["next", "uid"], ["next", "uid"]]);
});

test("resource health refresh handles static Pods, missing identities, conflicts, and failures", async (context) => {
  const logged: unknown[][] = [];
  context.mock.method(console, "error", (...args: unknown[]) => { logged.push(args); });
  const makeRuntime = (
    current: KubernetesObject,
    get: () => Promise<KubernetesObject>,
    patchStatus: () => Promise<KubernetesObject>,
  ): PodRuntimeReconciler => Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    api: { get, patchStatus },
    hostIp: "10.0.0.1",
    hostIps: ["10.0.0.1"],
    podQosOptions: {},
    resourceHealth: { enabled: true, message: true },
    activePods: new Map([[current.metadata.uid ?? "uid", current]]),
    deviceManager: { resourceStatus: () => [{ name: "example.com/gpu", resources: [] }] },
    draPlugins: { resourceStatus: () => [] },
  }) as unknown as PodRuntimeReconciler;
  const refresh = (runtime: PodRuntimeReconciler) => runtime.refreshResourceHealth(new AbortController().signal);

  for (const source of ["file", "http"]) {
    const current = pod();
    current.metadata.annotations = { "kubernetes.io/config.source": source };
    let reads = 0, writes = 0;
    const runtime = makeRuntime(current, async () => { reads++; return current; }, async () => {
      writes++;
      throw new KubernetesApiError(404, "NotFound", "mirror Pod is unavailable");
    });
    await refresh(runtime);
    assert.equal(reads, 0);
    assert.equal(writes, 1);
  }

  for (const missing of ["namespace", "name"] as const) {
    const current = pod();
    delete current.metadata[missing];
    let reads = 0, writes = 0;
    const runtime = makeRuntime(current, async () => { reads++; return current; }, async () => {
      writes++;
      return current;
    });
    await refresh(runtime);
    assert.equal(reads, 0);
    assert.equal(writes, 0);
  }

  for (const statusCode of [404, 409]) {
    const current = pod();
    const runtime = makeRuntime(current, async () => current, async () => {
      throw new KubernetesApiError(statusCode, statusCode === 404 ? "NotFound" : "Conflict", "status changed");
    });
    await refresh(runtime);
  }
  assert.equal(logged.length, 0);

  for (const failure of [
    new KubernetesApiError(503, "ServiceUnavailable", "API unavailable"),
    new Error("unexpected status failure"),
  ]) {
    const current = pod();
    const runtime = makeRuntime(current, async () => current, async () => { throw failure; });
    await refresh(runtime);
  }
  assert.equal(logged.length, 2);

  const controller = new AbortController();
  const current = pod();
  const runtime = makeRuntime(current, async () => {
    controller.abort();
    throw new Error("request cancelled");
  }, async () => current);
  await runtime.refreshResourceHealth(controller.signal);
  assert.equal(logged.length, 2);
});

test("resource health formatting preserves terminal Pods and clears stale container reports", () => {
  const current = pod();
  const resourceCalls: string[] = [];
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    resourceHealth: { enabled: true, message: true },
    deviceManager: { resourceStatus(_uid: string, name: string) {
      resourceCalls.push(name);
      return name === "app" ? [{ name: "example.com/gpu", resources: [] }] : [];
    } },
    draPlugins: { resourceStatus: () => [{ name: "example.com/dra", resources: [] }] },
  }) as unknown as {
    withResourceHealth(pod: KubernetesObject, status: Record<string, unknown>): Record<string, unknown>;
    configureResourceHealth(options: { enabled: boolean; message: boolean }): void;
  };
  for (const phase of ["Succeeded", "Failed"]) {
    const status = { phase, containerStatuses: [{ name: "app" }] };
    assert.strictEqual(runtime.withResourceHealth(current, status), status);
  }
  for (const containerStatuses of [null, "invalid"]) {
    const status = { phase: "Running", containerStatuses } as Record<string, unknown>;
    assert.strictEqual(runtime.withResourceHealth(current, status), status);
  }

  const status = runtime.withResourceHealth(current, { phase: "Running", containerStatuses: [
    null,
    { ready: true, allocatedResourcesStatus: [{ name: "stale" }] },
    { name: "missing-spec", allocatedResourcesStatus: [{ name: "stale" }] },
    { name: "app", allocatedResourcesStatus: [{ name: "stale" }] },
  ] });
  assert.deepEqual(status.containerStatuses, [
    { ready: true },
    { name: "missing-spec" },
    { name: "app", allocatedResourcesStatus: [
      { name: "example.com/gpu", resources: [] },
      { name: "example.com/dra", resources: [] },
    ] },
  ]);
  assert.deepEqual(resourceCalls, ["app"]);

  runtime.configureResourceHealth({ enabled: false, message: false });
  const disabled = runtime.withResourceHealth(current, { phase: "Running", containerStatuses: [
    { name: "app", allocatedResourcesStatus: [{ name: "stale" }] },
  ] });
  assert.deepEqual(disabled.containerStatuses, [{ name: "app" }]);
  assert.deepEqual(resourceCalls, ["app"]);
});
