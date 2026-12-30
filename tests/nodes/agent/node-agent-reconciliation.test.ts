import assert from "node:assert/strict";
import fs from "node:fs/promises";
import { syncBuiltinESMExports } from "node:module";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import { KubernetesApiError } from "../../../src/node/kubernetes-api-client.js";
import { NodeAgent } from "../../../src/node/node-agent.js";

function pod(uid: string, priority = 0): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { name: uid, namespace: "ns", uid, creationTimestamp: "2026-01-01T00:00:00Z" },
    spec: { nodeName: "node", priority }, status: { phase: "Pending" } };
}

test("deferred resize retries run in priority order and continue after a failure", async (context) => {
  const errors: unknown[] = [], attempted: string[] = [];
  context.mock.method(console, "error", (...args: unknown[]) => { errors.push(args); });
  const pending = (name: string, priority: number, reason = "Deferred"): KubernetesObject => ({
    ...pod(name, priority), status: { conditions: [{ type: "PodResizePending", reason }] },
  });
  const deleted = pending("deleted", 100);
  deleted.metadata.deletionTimestamp = "2026-01-01T00:00:00Z";
  const agent = Object.assign(Object.create(NodeAgent.prototype) as object, {
    nodeName: "node",
    api: { async list(path: string) {
      const query = new URL(path, "http://localhost").searchParams;
      assert.equal(query.get("fieldSelector"), "spec.nodeName=node");
      if (query.get("continue") === "next") return { metadata: { resourceVersion: "1" }, items: [pending("high", 10)] };
      return { metadata: { resourceVersion: "1", continue: "next" },
        items: [pending("low", 1), deleted, pending("infeasible", 20, "Infeasible")] };
    } },
    async reconcileAssignedPod(value: KubernetesObject) {
      attempted.push(value.metadata.name!);
      if (value.metadata.name === "high") throw new Error("temporary failure");
    },
  }) as unknown as { retryDeferredResizes(signal: AbortSignal): Promise<void> };
  const stop = new AbortController();
  await agent.retryDeferredResizes(stop.signal);
  assert.deepEqual(attempted, ["high", "low"]);
  assert.equal(errors.length, 1);
  stop.abort();
  await agent.retryDeferredResizes(stop.signal);
  assert.deepEqual(attempted, ["high", "low"]);
});

test("node bootstrap retries transient failures and propagates permanent failures", async (context) => {
  context.mock.method(console, "error", () => {});
  const calls: string[] = [];
  let attempts = 0;
  const agent = Object.assign(Object.create(NodeAgent.prototype) as object, {
    async ensureNode() {
      calls.push("node");
      if (++attempts === 1) throw new KubernetesApiError(503, "Unavailable", "retry");
    },
    async updateNodeStatus() { calls.push("status"); },
    async renewLease() { calls.push("lease"); },
  }) as unknown as { bootstrapNode(signal: AbortSignal): Promise<void> };
  await agent.bootstrapNode(new AbortController().signal);
  assert.deepEqual(calls, ["node", "node", "status", "lease"]);
  Object.assign(agent, { async ensureNode() { throw new KubernetesApiError(403, "Forbidden", "denied"); } });
  await assert.rejects(agent.bootstrapNode(new AbortController().signal), /denied/);
});

test("assigned Pod resync waits for a complete snapshot before cleanup and admission", async () => {
  const cursors: Array<string | null> = [], retained: string[][] = [], queued: string[] = [];
  const versions = new Map([["old", 1n]]);
  const running = { ...pod("running"), status: { phase: "Running" } };
  const pages = [
    { metadata: { resourceVersion: "1", continue: "stale" }, items: [pod("stale")] },
    new KubernetesApiError(410, "Expired", "expired"),
    { metadata: { resourceVersion: "2", continue: "next/+" }, items: [pod("pending")] },
    { metadata: { resourceVersion: "2" }, items: [running] },
  ];
  const record = async (uids: Set<string>) => { retained.push([...uids].sort()); };
  const agent = Object.assign(Object.create(NodeAgent.prototype) as object, {
    nodeName: "node", podVersions: versions, pendingDeletedPods: new Map(), staticPods: { getPods: () => [] },
    api: { async list(path: string) {
      assert.deepEqual(retained, []);
      assert.deepEqual(queued, []);
      assert.ok(versions.has("old"));
      const query = new URL(path, "http://localhost").searchParams;
      assert.equal(query.get("fieldSelector"), "spec.nodeName=node");
      assert.equal(query.get("limit"), "500");
      cursors.push(query.get("continue"));
      const page = pages.shift();
      if (page instanceof Error) throw page;
      return page;
    } },
    podRuntime: {
      async refreshResourceHealth() {}, cleanupOrphanedPodSandboxes: record, pruneResourceAssignments: record,
      cleanupOrphanedPodVolumes: record, cleanupOrphanedPodLogs: record,
    },
    draPlugins: { reconcileActivePods: record },
    queueAssignedPod(value: KubernetesObject) { queued.push(value.metadata.uid!); },
  }) as unknown as { resyncAssignedPods(signal: AbortSignal): Promise<string> };
  const signal = new AbortController().signal;
  assert.equal(await agent.resyncAssignedPods(signal), "2");
  assert.deepEqual(cursors, [null, "stale", null, "next/+"]);
  assert.deepEqual(retained, Array(5).fill(["pending", "running"]));
  assert.deepEqual(queued, ["running", "pending"]);
  assert.equal(versions.size, 0);

  retained.length = queued.length = 0;
  versions.set("old", 1n);
  pages.push({ metadata: { resourceVersion: "3", continue: "next" }, items: [pod("partial")] },
    { metadata: { resourceVersion: "4" }, items: [] });
  await assert.rejects(agent.resyncAssignedPods(signal), /share a resource version/);
  assert.deepEqual(retained, []);
  assert.deepEqual(queued, []);
  assert.ok(versions.has("old"));
});

test("assigned Pod resync preserves static and pending cleanup identities", async () => {
  const running = { ...pod("running"), status: { phase: "Running" } };
  const pending = pod("pending"), mirror = { ...pod("mirror"), metadata: { ...pod("mirror").metadata,
    annotations: { "kubernetes.io/config.mirror": "hash" } } };
  const queued: string[] = [], retained: string[][] = [], retired: string[] = [];
  const versions = new Map([["old", "1"], ["deleted", "2"], ["running", "3"]]);
  const agent = Object.assign(Object.create(NodeAgent.prototype) as object, {
    nodeName: "node", podVersions: versions, pendingDeletedPods: new Map([["deleted", 30]]), podWork: new Set(),
    staticPods: { getPods: () => [pod("static")] },
    api: { async list() { return { metadata: { resourceVersion: "12" }, items: [pending, mirror, running] }; } },
    podRuntime: {
      async refreshResourceHealth() {}, async retirePod(uid: string) { retired.push(uid); },
      async cleanupOrphanedPodSandboxes(uids: Set<string>) { retained.push([...uids].sort()); },
      async pruneResourceAssignments() {}, async cleanupOrphanedPodVolumes() {}, async cleanupOrphanedPodLogs() {},
    },
    draPlugins: { async reconcileActivePods() {} },
    queueAssignedPod(value: KubernetesObject) { queued.push(value.metadata.uid!); },
  }) as unknown as { resyncAssignedPods(signal: AbortSignal): Promise<string> };
  const signal = new AbortController().signal;
  assert.deepEqual(await Promise.all([agent.resyncAssignedPods(signal), agent.resyncAssignedPods(signal)]), ["12", "12"]);
  assert.deepEqual(retired, ["deleted"]);
  assert.deepEqual(retained, [["pending", "running", "static"]]);
  assert.deepEqual(queued, ["running", "pending"]);
  assert.deepEqual([...versions], [["running", "3"]]);
});

test("assigned Pod resync keeps pending cleanup after recoverable runtime failures", async (context) => {
  const errors: unknown[][] = [];
  context.mock.method(console, "error", (...values: unknown[]) => { errors.push(values); });
  const pending = new Map([["deleted", 30]]);
  const agent = Object.assign(Object.create(NodeAgent.prototype) as object, {
    nodeName: "node", podVersions: new Map(), pendingDeletedPods: pending, podWork: new Set(), staticPods: { getPods: () => [] },
    api: { async list() { return { metadata: { resourceVersion: "13" }, items: [] }; } },
    podRuntime: {
      async refreshResourceHealth() {}, async retirePod() { throw new Error("runtime cleanup unavailable"); },
      async cleanupOrphanedPodSandboxes() {}, async pruneResourceAssignments() {}, async cleanupOrphanedPodVolumes() {},
      async cleanupOrphanedPodLogs() { throw new Error("log directory unavailable"); },
    },
    draPlugins: { async reconcileActivePods() {} }, queueAssignedPod() {},
  }) as unknown as { resyncAssignedPods(signal: AbortSignal): Promise<string> };

  assert.equal(await agent.resyncAssignedPods(new AbortController().signal), "13");
  assert.deepEqual([...pending], [["deleted", 30]]);
  assert.ok(errors.some((values) => String(values[0]).includes("Pod runtime cleanup retry failed")));
  assert.ok(errors.some((values) => String(values[0]).includes("Pod log cleanup failed")));
});

test("node registration handles concurrent creation and shutdown status conflicts", async () => {
  const node: KubernetesObject = { apiVersion: "v1", kind: "Node", metadata: { name: "node", uid: "node-uid", resourceVersion: "4" },
    status: { conditions: [{ type: "Ready", status: "True" }, { type: "MemoryPressure", status: "False" }] } };
  const writes: Array<{ path: string; body: Record<string, unknown> }> = [];
  let exists = false, conflict = true, restored = false;
  const instance = Object.assign(Object.create(NodeAgent.prototype) as object, {
    nodeName: "node", providedNodeIP: "10.0.0.1", externalCloudProvider: true, nodeShuttingDown: true,
    api: {
      async get() { if (!exists) throw new KubernetesApiError(404, "NotFound", "missing"); return structuredClone(node); },
      async create(path: string, body: Record<string, unknown>) { writes.push({ path, body }); exists = true;
        throw new KubernetesApiError(409, "Conflict", "created"); },
      async patchStatus(path: string, _version: string, body: Record<string, unknown>) {
        if (conflict) { conflict = false; throw new KubernetesApiError(409, "Conflict", "changed"); }
        writes.push({ path, body });
      },
    },
    async updateNodeStatus() { restored = true; },
  }) as unknown as { ensureNode(signal: AbortSignal): Promise<void>; markNodeShuttingDown(signal: AbortSignal): Promise<void> };
  const signal = new AbortController().signal;
  await instance.ensureNode(signal);
  await instance.markNodeShuttingDown(signal);
  assert.equal(writes[0]?.path, "/api/v1/nodes");
  assert.equal((writes[0]?.body.metadata as { name: string }).name, "node");
  assert.ok((writes[0]?.body.spec as { taints: unknown[] }).taints.length);
  const conditions = writes[1]?.body.conditions as Array<{ type: string; status: string }>;
  assert.equal(conditions.find((condition) => condition.type === "Ready")?.status, "False");
  assert.ok(conditions.some((condition) => condition.type === "MemoryPressure"));
  assert.equal(restored, false);
});

test("node shutdown groups Pods by priority and records lifecycle events", async () => {
  const shutdowns: string[] = [], events: Array<Record<string, unknown>> = [];
  const first = pod("first"), critical = pod("critical", 2_000_000_000);
  const agent = Object.assign(Object.create(NodeAgent.prototype) as object, {
    nodeName: "node", gracefulNodeShutdown: { periods: [{ priority: 0, shutdownGracePeriodSeconds: 5 },
      { priority: 2_000_000_000, shutdownGracePeriodSeconds: 5 }] },
    podRuntime: { desiredPods: () => [first, critical], async shutdownPod(uid: string, seconds: number) { shutdowns.push(uid + ":" + seconds); } },
    staticPods: { getPods: () => [first] },
    api: { async get() { return { metadata: { uid: "node-uid" } }; },
      async create(_path: string, event: Record<string, unknown>) { events.push(event); } },
  }) as unknown as { shutdownPods(signal: AbortSignal): Promise<void>;
    recordNodeShutdownEvent(shuttingDown: boolean, signal: AbortSignal): Promise<void>; recordSwapVolumeWarning(signal: AbortSignal): Promise<void> };
  const signal = new AbortController().signal;
  await agent.shutdownPods(signal);
  await agent.recordNodeShutdownEvent(true, signal);
  await agent.recordNodeShutdownEvent(false, signal);
  await agent.recordSwapVolumeWarning(signal);
  assert.deepEqual(shutdowns, ["first:5", "critical:5"]);
  assert.deepEqual(events.map((event) => event.reason), ["NodeShutdown", "NodeShutdown", "PossibleMemoryBackedVolumesOnDisk"]);
  assert.match(String(events[1]?.message), /cancellation/);
});

test("node shutdown contains Pod failures and continues after the grace period", async (context) => {
  const errors: unknown[][] = [];
  context.mock.method(console, "error", (...values: unknown[]) => { errors.push(values); });
  const agent = Object.assign(Object.create(NodeAgent.prototype) as object, {
    gracefulNodeShutdown: { periods: [{ priority: 0, shutdownGracePeriodSeconds: 0 }] },
    podRuntime: {
      desiredPods: () => [pod("failure"), pod("slow")],
      async shutdownPod(uid: string) {
        if (uid === "failure") throw new Error("runtime refused shutdown");
        return new Promise<void>(() => {});
      },
    },
    staticPods: { getPods: () => [] },
  }) as unknown as { shutdownPods(signal: AbortSignal): Promise<void> };

  await agent.shutdownPods(new AbortController().signal);

  assert.ok(errors.some((values) => String(values[0]).includes("Pod shutdown failed for failure")));
  assert.ok(errors.some((values) => String(values[0]).includes("continued after the grace period")));
});

test("periodic node work retries after every kind of error", async (context) => {
  context.mock.method(console, "error", () => {});
  const agent = Object.create(NodeAgent.prototype) as { runPeriodic(signal: AbortSignal, ms: number, label: string, action: () => Promise<void>): Promise<void> };
  const stop = new AbortController();
  let attempts = 0;
  await agent.runPeriodic(stop.signal, 1, "sample", async () => {
    attempts++;
    if (attempts === 1) throw new KubernetesApiError(503, "Unavailable", "retry");
    if (attempts === 2) throw new KubernetesApiError(403, "Forbidden", "retry");
    if (attempts === 3) throw new Error("14 UNAVAILABLE: No connection established");
    stop.abort();
  });
  assert.equal(attempts, 4);
});

test("container log rotation contains a recoverable runtime failure", async (context) => {
  const errors: unknown[][] = [];
  context.mock.method(console, "error", (...values: unknown[]) => { errors.push(values); });
  const agent = Object.assign(Object.create(NodeAgent.prototype) as object, {
    containerLogMaxSizeBytes: 1024, containerLogMaxFiles: 3,
    podRuntime: { async rotatePodContainerLogs() { throw new Error("log directory is read-only"); } },
    async runPeriodic(_signal: AbortSignal, _interval: number, _label: string, action: () => Promise<void>) { await action(); },
  }) as unknown as { runContainerLogRotationLoop(signal: AbortSignal): Promise<void> };

  await agent.runContainerLogRotationLoop(new AbortController().signal);
  assert.match(String(errors[0]?.[0]), /Container log rotation failed/);
});

test("node lease, status, probe and deadline loops stop with their shared signal", async () => {
  const calls: string[] = [];
  let current = new AbortController();
  const action = async (name: string, signal: AbortSignal) => {
    assert.equal(signal, current.signal);
    calls.push(name);
    current.abort();
  };
  const agent = Object.assign(Object.create(NodeAgent.prototype) as object, {
    leaseRenewIntervalMs: 1_000, nodeStatusIntervalMs: 1_000,
    async renewLease(signal: AbortSignal) { await action("lease", signal); },
    async updateNodeStatus(signal: AbortSignal) { await action("status", signal); },
    podRuntime: {
      async probeDue(signal: AbortSignal) { await action("probe", signal); },
      async enforceActiveDeadlines(signal: AbortSignal) { await action("deadline", signal); },
    },
  }) as unknown as Record<"runLeaseLoop" | "runNodeStatusLoop" | "runProbeLoop" | "runActiveDeadlineLoop", (signal: AbortSignal) => Promise<void>>;
  for (const loop of ["runLeaseLoop", "runNodeStatusLoop", "runProbeLoop", "runActiveDeadlineLoop"] as const) {
    current = new AbortController();
    await agent[loop](current.signal);
    await agent[loop](current.signal);
  }
  assert.deepEqual(calls, ["lease", "status", "probe", "deadline"]);
});

test("node pressure loops reconcile static Pods and collect images before eviction", async (context) => {
  context.mock.method(console, "error", () => {});
  const assigned = pod("assigned"), staticPod = pod("static");
  const mirror = { ...pod("mirror"), metadata: { ...pod("mirror").metadata, annotations: { "kubernetes.io/config.mirror": "hash" } } };
  const actions: string[] = [];
  const imageFs = { availableBytesPressure: true, freeInodesPressure: false };
  let pressureReads = 0;
  let resource: string | undefined = "pid";
  let gcFails = false;
  const agent = Object.assign(Object.create(NodeAgent.prototype) as object, {
    nodeName: "node", storageCheckIntervalMs: 1000, containerLogMaxSizeBytes: 100, containerLogMaxFiles: 3,
    async runPeriodic(_signal: AbortSignal, _interval: number, _label: string, action: () => Promise<void>) { await action(); },
    api: { async list(path: string) {
      const query = new URL(path, "http://local").searchParams;
      assert.equal(query.get("fieldSelector"), "spec.nodeName=node");
      if (query.get("continue") === "next") return { metadata: { resourceVersion: "1" }, items: [assigned] };
      return { metadata: { resourceVersion: "1", continue: "next" }, items: [mirror] };
    } },
    staticPods: { getPods: () => [staticPod] },
    async resourcePressure() { pressureReads++; return { imageFs: pressureReads === 1 ? imageFs : undefined, evictionResource: resource }; },
    async processCountsByPodUid(pods: KubernetesObject[]) {
      assert.deepEqual(pods.map((item) => item.metadata.uid), ["assigned", "static"]);
      actions.push("pids"); return new Map([["assigned", 5]]);
    },
    imageGarbageCollector: { async collectIfNeeded(pods: KubernetesObject[]) {
      assert.deepEqual(pods.map((item) => item.metadata.uid), ["mirror", "assigned"]);
      actions.push("images"); if (gcFails) throw new Error("collection failed");
    } },
    podRuntime: {
      async enforceLocalStorageLimits(pods: KubernetesObject[]) {
        assert.deepEqual(pods.map((item) => item.metadata.uid), ["assigned", "static"]);
        actions.push("limits"); return new Map([["assigned", 123n]]);
      },
      async evictForNodePressure(_pods: KubernetesObject[], reason: string, usage: Map<string, bigint>, counts: Map<string, number>) {
        actions.push("evict:" + reason); assert.equal(usage.get("assigned"), 123n);
        if (reason === "pid") assert.equal(counts.get("assigned"), 5);
        else assert.equal(counts.size, 0);
      },
      async refreshCsiVolumeReports(pods: KubernetesObject[]) {
        assert.deepEqual(pods.map((item) => item.metadata.uid), ["assigned", "static"]); actions.push("csi");
      },
      async rotatePodContainerLogs(size: number, files: number) { assert.deepEqual([size, files], [100, 3]); actions.push("logs"); },
    },
  }) as unknown as { runStorageLimitLoop(signal: AbortSignal): Promise<void>; runCsiVolumeReportLoop(signal: AbortSignal): Promise<void>;
    runImageGarbageCollectionLoop(signal: AbortSignal): Promise<void>; runContainerLogRotationLoop(signal: AbortSignal): Promise<void> };
  const signal = new AbortController().signal;
  await agent.runStorageLimitLoop(signal);
  assert.deepEqual(actions, ["limits", "images", "pids", "evict:pid"]);
  assert.equal(pressureReads, 2);
  actions.length = 0; pressureReads = 0; resource = undefined;
  await agent.runStorageLimitLoop(signal);
  assert.deepEqual(actions, ["limits", "images"]);
  actions.length = 0; pressureReads = 0; resource = "imagefs"; gcFails = true;
  await agent.runStorageLimitLoop(signal);
  assert.deepEqual(actions, ["limits", "images", "evict:imagefs"]);
  actions.length = 0;
  await agent.runCsiVolumeReportLoop(signal);
  await agent.runImageGarbageCollectionLoop(signal);
  await agent.runContainerLogRotationLoop(signal);
  assert.deepEqual(actions, ["csi", "images", "logs"]);
});

test("PID pressure counts processes by normalized Pod cgroup identity", async () => {
  const originalRead = fs.readFile, originalList = fs.readdir;
  const uid = "aabbccdd-1122-3344-5566-778899aabbcc";
  Object.assign(fs, {
    readdir: async (path: unknown, ...args: unknown[]) => path === "/proc" ? ["1", "2", "3", "4", "self"] : Reflect.apply(originalList, fs, [path, ...args]),
    readFile: async (path: unknown, ...args: unknown[]) => {
      if (path === "/proc/1/cgroup") return `0::/kubepods/pod${uid}/container`;
      if (path === "/proc/2/cgroup") return `0::/kubepods/pod${uid.replaceAll("-", "_")}.slice`;
      if (path === "/proc/3/cgroup") return "0::/system.slice";
      if (path === "/proc/4/cgroup") throw new Error("process exited");
      return Reflect.apply(originalRead, fs, [path, ...args]);
    },
  });
  syncBuiltinESMExports();
  try {
    const agent = Object.create(NodeAgent.prototype) as { processCountsByPodUid(pods: KubernetesObject[], signal: AbortSignal): Promise<Map<string, number>> };
    assert.deepEqual(await agent.processCountsByPodUid([pod(uid), pod("other")], new AbortController().signal), new Map([[uid, 2], ["other", 0]]));
    const stop = new AbortController(); stop.abort();
    assert.deepEqual(await agent.processCountsByPodUid([pod(uid)], stop.signal), new Map([[uid, 0]]));
  } finally { Object.assign(fs, { readFile: originalRead, readdir: originalList }); syncBuiltinESMExports(); }
});
