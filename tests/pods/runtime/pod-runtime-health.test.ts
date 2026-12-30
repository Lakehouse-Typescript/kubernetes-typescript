import assert from "node:assert/strict";
import test from "node:test";
import { KubernetesApiError } from "../../../src/node/kubernetes-api-client.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { PodRuntimeReconciler } from "../../../src/node/pod-runtime-reconciler.js";
import type { CsiVolumeReports } from "../../../src/node/pod-volume-manager.js";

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

test("runtime CSI report cache preserves incomplete samples and clears removed mounts", async (context) => {
  let now = 100_000, calls = 0;
  context.mock.method(Date, "now", () => now);
  const previousStats = [{ name: "data", time: "2026-01-01T00:00:00Z", usedBytes: 42n }];
  const cachedReports = { ...reports(undefined, true), stats: previousStats };
  let fresh: CsiVolumeReports = { ...reports(undefined, true), stats: [], driverKnownNames: new Set<string>() };
  const cache = new Map([ ["uid", { observedAt: 0, reports: cachedReports }] ]);
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    csiVolumeReportsByPod: cache,
    volumeManager: { async csiVolumeReports() { calls++; return fresh; } },
  }) as unknown as {
    csiVolumeReports(current: KubernetesObject): Promise<CsiVolumeReports>;
    csiVolumeReportsByPod: typeof cache;
  };

  const withoutIdentity = await runtime.csiVolumeReports({ apiVersion: "v1", kind: "Pod", metadata: { name: "orphan" } });
  assert.equal(withoutIdentity.mountedNames.size, 0);
  assert.equal(calls, 0);

  assert.deepEqual((await runtime.csiVolumeReports(pod())).stats, previousStats);
  assert.equal(calls, 1);
  now += 60_001;
  fresh = reports(undefined, true);
  assert.deepEqual((await runtime.csiVolumeReports(pod())).stats, previousStats);
  assert.equal(calls, 2);
  now += 60_001;
  fresh = { ...reports(undefined, true), stats: [], mountedNames: new Set() };
  const removed = await runtime.csiVolumeReports(pod());
  assert.equal(removed.mountedNames.size, 0);
  assert.equal(runtime.csiVolumeReportsByPod.has("uid"), false);
  assert.equal(calls, 3);
});

test("CSI report refresh skips inactive Pods and contains volume manager failures", async (context) => {
  const errors: unknown[][] = [];
  context.mock.method(console, "error", (...args: unknown[]) => { errors.push(args); });
  const current = pod();
  const remote = { ...pod(), metadata: { ...pod().metadata, uid: "remote" }, spec: { ...pod().spec, nodeName: "other" } };
  const deleting = { ...pod(), metadata: { ...pod().metadata, uid: "deleting", deletionTimestamp: "2026-01-01T00:00:00Z" } };
  const terminal = { ...pod(), metadata: { ...pod().metadata, uid: "terminal" }, status: { phase: "Succeeded" } };
  let calls = 0;
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    nodeName: "node", activePods: new Map([["uid", current]]), reconciliations: new Map(),
    csiVolumeReportsByPod: new Map(),
    csiVolumeHealthEnabled: false,
    volumeManager: { async csiVolumeReports() { calls++; throw new Error("CSI report unavailable"); } },
    async writeStatus() { assert.fail("a failed report must leave status unchanged"); },
  }) as unknown as PodRuntimeReconciler;
  await runtime.refreshCsiVolumeReports([
    { ...pod(), metadata: { ...pod().metadata, namespace: undefined } }, remote, deleting, terminal, current,
  ]);
  assert.equal(calls, 1);
  assert.equal(errors.length, 1);
  assert.match(String(errors[0]?.[0]), /CSI volume report refresh failed for Pod ns\/web/);
});

test("CSI report refresh waits for Pod reconciliation and stops when cancelled", async () => {
  const current = pod();
  let releaseFirst!: () => void;
  const firstReconciliation = new Promise<void>((resolve) => { releaseFirst = resolve; });
  let reportsRead = 0, statusWrites = 0;
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    nodeName: "node", activePods: new Map([["uid", current]]),
    reconciliations: new Map([["ns/web/uid", firstReconciliation]]),
    csiVolumeReportsByPod: new Map(), csiVolumeHealthEnabled: false,
    async csiVolumeReports() { reportsRead++; return reports(undefined, false); },
    async writeStatus() { statusWrites++; },
  }) as unknown as {
    reconciliations: Map<string, Promise<void>>;
    refreshCsiVolumeReports(pods: KubernetesObject[], signal?: AbortSignal): Promise<void>;
  };
  const refresh = runtime.refreshCsiVolumeReports([current], new AbortController().signal);

  await new Promise<void>((resolve) => setImmediate(resolve));
  assert.equal(reportsRead, 0);
  releaseFirst();
  await refresh;
  assert.equal(reportsRead, 1);
  assert.equal(statusWrites, 1);

  let releaseSecond!: () => void;
  runtime.reconciliations.set("ns/web/uid", new Promise<void>((resolve) => { releaseSecond = resolve; }));
  const stop = new AbortController();
  const cancelledRefresh = runtime.refreshCsiVolumeReports([current], stop.signal);
  await new Promise<void>((resolve) => setImmediate(resolve));
  stop.abort();
  releaseSecond();
  await cancelledRefresh;

  assert.equal(reportsRead, 1);
  assert.equal(statusWrites, 1);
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
