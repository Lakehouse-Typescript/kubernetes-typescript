import assert from "node:assert/strict";
import { mkdir, mkdtemp, readdir, rm, stat, utimes, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { KubernetesApiError } from "../../../src/node/kubernetes-api-client.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { PodRuntimeReconciler } from "../../../src/node/pod-runtime-reconciler.js";

const podUidLabel = "io.kubernetes.pod.uid";
const podNamespaceLabel = "io.kubernetes.pod.namespace";
const podNameLabel = "io.kubernetes.pod.name";

function pod(uid: string): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { uid, name: "web", namespace: "default" },
    spec: { nodeName: "node-1", containers: [{ name: "app" }] }, status: { phase: "Running" } };
}

test("shutdown coalesces overlapping requests and records successful Pods after status write failure", async (context) => {
  const errors: unknown[][] = [];
  context.mock.method(console, "error", (...args: unknown[]) => { errors.push(args); });
  const current = pod("succeeded");
  current.metadata.generation = 4;
  current.spec!.terminationGracePeriodSeconds = 3;
  current.status = { phase: "Succeeded", conditions: [{ type: "Initialized", status: "True" }] };
  const pendingPods = new Map([["default/web/succeeded", {}], ["default/other/keep", {}]]);
  const shutdownStatuses = new Map<string, Record<string, unknown>>();
  let finishTermination!: () => void;
  const terminationGate = new Promise<void>((resolve) => { finishTermination = resolve; });
  let terminationCount = 0;
  const requestedStatusKinds: Array<[boolean, boolean, string]> = [];
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    pendingPods,
    reconciliations: new Map(),
    activePods: new Map([["succeeded", current]]),
    retiredPods: new Set(),
    retirements: new Map(),
    shutdownPodStatuses: shutdownStatuses,
    async stoppedContainerStatuses(_pod: KubernetesObject, init: boolean, _stopped: unknown[], _message: string,
      ephemeral: boolean, reason: string) {
      requestedStatusKinds.push([init, ephemeral, reason]);
      return [];
    },
    podConditions(_previous: Record<string, unknown>, initialized: boolean) {
      assert.equal(initialized, true);
      return [{ type: "Initialized", status: "True" }, { type: "DisruptionTarget", status: "False" }];
    },
    async terminatePod(_uid: string, grace: number, afterStop: (stopped: unknown[]) => Promise<void>) {
      terminationCount++;
      assert.equal(grace, 3);
      await afterStop([]);
      await terminationGate;
    },
    async writeStatus() { throw new Error("status store unavailable"); },
  }) as unknown as PodRuntimeReconciler;

  const first = runtime.shutdownPod("succeeded", 8);
  await new Promise<void>((resolve) => setImmediate(resolve));
  const second = runtime.shutdownPod("succeeded", 1);
  assert.equal(terminationCount, 1);
  finishTermination();
  await Promise.all([first, second]);

  const recorded = shutdownStatuses.get("succeeded");
  assert.equal(recorded?.phase, "Succeeded");
  assert.equal(recorded?.reason, "Terminated");
  assert.equal(pendingPods.has("default/web/succeeded"), false);
  assert.equal(pendingPods.has("default/other/keep"), true);
  assert.deepEqual(requestedStatusKinds, [[true, false, "Error"], [false, false, "Error"], [false, true, "Error"]]);
  assert.equal((recorded?.conditions as Array<Record<string, unknown>>).some((condition) => condition.type === "DisruptionTarget" &&
    condition.observedGeneration === 4), true);
  assert.equal(errors.length, 1);
  assert.equal(errors[0]?.[0], "Pod shutdown status could not be recorded");
  assert.equal((runtime as unknown as { retirements: Map<string, unknown> }).retirements.size, 0);
});

test("shutdown skips missing and already-retired Pods", async () => {
  const retiredPod = pod("retired");
  const terminated: string[] = [];
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    pendingPods: new Map(),
    reconciliations: new Map(),
    activePods: new Map([["retired", retiredPod]]),
    retiredPods: new Set(["retired"]),
    retirements: new Map(),
    async terminatePod(uid: string) { terminated.push(uid); },
  }) as unknown as PodRuntimeReconciler;
  await runtime.shutdownPod("missing", 0);
  await runtime.shutdownPod("retired", 0);
  assert.deepEqual(terminated, []);
});

test("shutdown applies the default grace period and handles a Pod without status", async () => {
  const current: KubernetesObject = { apiVersion: "v1", kind: "Pod",
    metadata: { uid: "pending", name: "pending", namespace: "default" }, spec: {} };
  const shutdownStatuses = new Map<string, Record<string, unknown>>();
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    pendingPods: new Map(), reconciliations: new Map(), activePods: new Map([["pending", current]]),
    retiredPods: new Set(), retirements: new Map(), shutdownPodStatuses: shutdownStatuses,
    stoppedContainerStatuses() { return Promise.resolve([]); },
    podConditions(_previous: Record<string, unknown>, initialized: boolean) {
      assert.equal(initialized, false);
      return [];
    },
    async terminatePod(_uid: string, grace: number, afterStop: (stopped: unknown[]) => Promise<void>) {
      assert.equal(grace, 5);
      await afterStop([]);
    },
    async writeStatus() {},
  }) as unknown as PodRuntimeReconciler;
  await runtime.shutdownPod("pending", 5);
  assert.equal(shutdownStatuses.get("pending")?.phase, "Failed");
});

test("orphan volume cleanup stops after cancellation during termination", async () => {
  const controller = new AbortController();
  const cleaned: string[] = [];
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    activePods: new Map(),
    volumeManager: { async orphanedPodVolumeUids() { return ["first", "later"]; } },
    async terminatePod(uid: string) {
      cleaned.push(uid);
      controller.abort();
      throw new Error("termination cancelled");
    },
  }) as unknown as PodRuntimeReconciler;
  await runtime.cleanupOrphanedPodVolumes([], controller.signal);
  assert.deepEqual(cleaned, ["first"]);
});

test("sandbox cleanup forgets stale shutdown state and retires only missing Pod identities", async () => {
  const staleTime = Date.now() - 11 * 60_000;
  const retiredPods = new Map([["stale", staleTime], ["fresh", Date.now()]]);
  const shutdownPodStatuses = new Map([["active", {}], ["gone", {}]]);
  const lookups: string[] = [];
  const retired: string[] = [];
  const labels = (uid: string) => ({ [podUidLabel]: uid, [podNamespaceLabel]: "default", [podNameLabel]: uid });
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    nodeName: "node-1",
    retiredPods,
    shutdownPodStatuses,
    activePods: new Map([["active", pod("active")]]),
    cri: { async listPodSandboxes() { return { items: [
      { labels: {} },
      { labels: labels("active") },
      { labels: labels("existing") },
      { labels: labels("existing") },
      { labels: labels("gone") },
    ] }; } },
    api: { async get(path: string) {
      lookups.push(path);
      if (path.endsWith("/existing")) return { metadata: { uid: "existing" } };
      throw new KubernetesApiError(404, "NotFound", "Pod is gone");
    } },
    async retirePod(uid: string, grace: number) { assert.equal(grace, 0); retired.push(uid); },
  }) as unknown as PodRuntimeReconciler;

  await runtime.cleanupOrphanedPodSandboxes(["active"]);
  assert.equal(retiredPods.has("stale"), false);
  assert.equal(retiredPods.has("fresh"), true);
  assert.deepEqual([...shutdownPodStatuses.keys()], ["active"]);
  assert.deepEqual(lookups, ["/api/v1/namespaces/default/pods/existing", "/api/v1/namespaces/default/pods/gone"]);
  assert.deepEqual(retired, ["gone"]);
});

test("sandbox cleanup propagates failures when a Pod lookup is unavailable", async () => {
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    nodeName: "node-1", retiredPods: new Map(), shutdownPodStatuses: new Map(), activePods: new Map(),
    cri: { async listPodSandboxes() { return { items: [{ labels: {
      [podUidLabel]: "orphan", [podNamespaceLabel]: "default", [podNameLabel]: "orphan",
    } }] }; } },
    api: { async get() { throw new KubernetesApiError(503, "Unavailable", "API temporarily unavailable"); } },
  }) as unknown as PodRuntimeReconciler;
  await assert.rejects(runtime.cleanupOrphanedPodSandboxes([]), /API temporarily unavailable/);
});

test("sandbox cleanup accepts incomplete runtime records and forwards an active signal", async () => {
  let listCalls = 0;
  let options: unknown;
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    nodeName: "node-1", retiredPods: new Map(), shutdownPodStatuses: new Map(), activePods: new Map(),
    cri: { async listPodSandboxes(_request: unknown, requestOptions?: unknown) {
      options = requestOptions;
      listCalls++;
      return listCalls === 1 ? {} : { items: [{}, { labels: null }] };
    } },
  }) as unknown as PodRuntimeReconciler;
  const controller = new AbortController();
  await runtime.cleanupOrphanedPodSandboxes([], controller.signal);
  await runtime.cleanupOrphanedPodSandboxes([], controller.signal);
  assert.equal(listCalls, 2);
  assert.deepEqual(options, { signal: controller.signal });
});

test("namespace release rechecks active Pods after listing remaining sandboxes", async () => {
  const activePods = new Map<string, KubernetesObject>();
  const released: string[] = [];
  const listedOptions: unknown[] = [];
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    nodeName: "node-1", retiredPods: new Map(), shutdownPodStatuses: new Map(), activePods,
    userNamespaces: { async allocatedPods() { return ["raced"]; }, async release(uid: string) { released.push(uid); } },
    cri: { async listPodSandboxes(_request: Record<string, unknown>, options?: unknown) {
      listedOptions.push(options);
      if (listedOptions.length > 1) activePods.set("raced", pod("raced"));
      return { items: [] };
    } },
  }) as unknown as PodRuntimeReconciler;
  const controller = new AbortController();
  await runtime.cleanupOrphanedPodSandboxes([], controller.signal);
  assert.equal(listedOptions.length, 2);
  assert.deepEqual(listedOptions, [{ signal: controller.signal }, { signal: controller.signal }]);
  assert.deepEqual(released, []);
});

test("sandbox cleanup stops after cancellation during orphan retirement", async () => {
  const controller = new AbortController();
  let namespaceLookupCount = 0;
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    nodeName: "node-1", retiredPods: new Map(), shutdownPodStatuses: new Map(), activePods: new Map(),
    userNamespaces: { async allocatedPods() { namespaceLookupCount++; return ["orphan"]; } },
    cri: { async listPodSandboxes() { return { items: [{ labels: {
      [podUidLabel]: "orphan", [podNamespaceLabel]: "default", [podNameLabel]: "orphan",
    } }] }; } },
    api: { async get() { throw new KubernetesApiError(404, "NotFound", "Pod is gone"); } },
    async retirePod() { controller.abort(); throw new Error("retirement cancelled"); },
  }) as unknown as PodRuntimeReconciler;
  await runtime.cleanupOrphanedPodSandboxes([], controller.signal);
  assert.equal(namespaceLookupCount, 0);
});

test("orphan log cleanup removes old directories and preserves recent or active data", async () => {
  const root = await mkdtemp(join(tmpdir(), "kts-pod-log-cleanup-"));
  const oldUid = "a".repeat(32);
  const recentUid = "b".repeat(32);
  const requestedActiveUid = "c".repeat(32);
  const runtimeActiveUid = "d".repeat(32);
  const oldPath = join(root, `default_web_${oldUid}`);
  const recentPath = join(root, `default_web_${recentUid}`);
  const requestedActivePath = join(root, `default_web_${requestedActiveUid}`);
  const runtimeActivePath = join(root, `default_web_${runtimeActiveUid}`);
  try {
    for (const path of [oldPath, recentPath, requestedActivePath, runtimeActivePath]) await mkdir(path);
    await mkdir(join(root, "invalid_name"));
    await writeFile(join(root, `default_web_${"e".repeat(32)}`), "not a directory");
    const oldTime = new Date(Date.now() - 120_000);
    await utimes(oldPath, oldTime, oldTime);
    await utimes(requestedActivePath, oldTime, oldTime);
    await utimes(runtimeActivePath, oldTime, oldTime);
    const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
      podLogsDirectory: root,
      activePods: new Map([[runtimeActiveUid, pod(runtimeActiveUid)]]),
    }) as unknown as PodRuntimeReconciler;

    await runtime.cleanupOrphanedPodLogs([requestedActiveUid]);
    await assert.rejects(stat(oldPath), { code: "ENOENT" });
    assert.equal((await stat(recentPath)).isDirectory(), true);
    assert.equal((await stat(requestedActivePath)).isDirectory(), true);
    assert.equal((await stat(runtimeActivePath)).isDirectory(), true);
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("orphan log cleanup propagates a non-missing directory error", async () => {
  const root = await mkdtemp(join(tmpdir(), "kts-pod-log-path-"));
  const filePath = join(root, "not-a-directory");
  try {
    await writeFile(filePath, "file");
    const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
      podLogsDirectory: filePath, activePods: new Map(),
    }) as unknown as PodRuntimeReconciler;
    await assert.rejects(runtime.cleanupOrphanedPodLogs([]), { code: "ENOTDIR" });
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("orphan log cleanup quietly handles a directory that has already disappeared", async () => {
  const root = await mkdtemp(join(tmpdir(), "kts-pod-log-missing-"));
  try {
    const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
      podLogsDirectory: join(root, "missing"), activePods: new Map(),
    }) as unknown as PodRuntimeReconciler;
    await runtime.cleanupOrphanedPodLogs([]);
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("log rotation skips incomplete runtime records and reopens valid active containers", async () => {
  const root = await mkdtemp(join(tmpdir(), "kts-pod-log-rotation-"));
  const uid = "f".repeat(32);
  const logPath = join(root, `default_web_${uid}`, "app", "0.log");
  const reopened: string[] = [];
  try {
    await mkdir(join(root, `default_web_${uid}`, "app"), { recursive: true });
    await writeFile(logPath, "oversized");
    const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
      podLogsDirectory: root,
      activePods: new Map([[uid, pod(uid)]]),
      cri: {
        async listContainers() { return { containers: [
          { id: "missing-pod", labels: {}, metadata: { name: "app", attempt: 0 } },
          { id: "missing-active-pod", labels: { [podUidLabel]: "unknown" }, metadata: { name: "app", attempt: 0 } },
          { id: "missing-name", labels: { [podUidLabel]: uid }, metadata: { attempt: 0 } },
          { id: "valid", labels: { [podUidLabel]: uid }, metadata: { name: "app", attempt: 0 } },
        ] }; },
        async reopenContainerLog(request: { container_id: string }) { reopened.push(request.container_id); },
      },
    }) as unknown as PodRuntimeReconciler;

    await runtime.rotatePodContainerLogs(1, 2);
    assert.deepEqual(reopened, ["valid"]);
    assert.equal((await readdir(join(root, `default_web_${uid}`, "app"))).some((name) => name.startsWith("0.log.")), true);
    const emptyRuntime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
      activePods: new Map(), cri: { async listContainers() { return {}; } },
    }) as unknown as PodRuntimeReconciler;
    await emptyRuntime.rotatePodContainerLogs(1, 2);
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("log rotation restores the source and reports a retryable reopen failure", async (context) => {
  const root = await mkdtemp(join(tmpdir(), "kts-pod-log-reopen-failure-"));
  const uid = "9".repeat(32);
  const logPath = join(root, `default_web_${uid}`, "app", "0.log");
  const errors: unknown[][] = [];
  context.mock.method(console, "error", (...args: unknown[]) => { errors.push(args); });
  try {
    await mkdir(join(root, `default_web_${uid}`, "app"), { recursive: true });
    await writeFile(logPath, "oversized");
    const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
      podLogsDirectory: root,
      activePods: new Map([[uid, pod(uid)]]),
      cri: {
        async listContainers() { return { containers: [{ id: "container", labels: { [podUidLabel]: uid },
          metadata: { name: "app", attempt: 0 } }] }; },
        async reopenContainerLog() { throw new Error("reopen failed"); },
      },
    }) as unknown as PodRuntimeReconciler;
    await runtime.rotatePodContainerLogs(1, 2);
    assert.equal((await stat(logPath)).isFile(), true);
    assert.equal(errors.length, 1);
    assert.match(String(errors[0]?.[0]), /Container log rotation will retry/);
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});
