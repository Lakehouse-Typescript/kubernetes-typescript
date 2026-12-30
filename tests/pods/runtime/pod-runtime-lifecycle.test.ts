import assert from "node:assert/strict";
import test from "node:test";
import { KubernetesApiError } from "../../../src/node/kubernetes-api-client.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { PodRuntimeReconciler } from "../../../src/node/pod-runtime-reconciler.js";

function pod(name: string, spec: Record<string, unknown> = {}, status: Record<string, unknown> = {}): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "ns", uid: name },
    spec: { containers: [{ name: "app" }], ...spec }, status };
}

test("runtime reconciles due probes, restarts and image pulls", async (context) => {
  const now = Date.now();
  context.mock.method(Date, "now", () => now);
  const status = { containerStatuses: [{ name: "app", containerID: "cri://1", started: false, state: { running: {} } }] };
  const items = [pod("startup", { containers: [{ name: "app", startupProbe: {}, readinessProbe: {} }] }, status),
    pod("restart"), pod("image"), pod("later"), pod("ready", { containers: [{ name: "app", readinessProbe: {} }] },
      { containerStatuses: [{ name: "app", containerID: "cri://1", started: true, state: { running: {} } }] })];
  const reconciled: string[] = [];
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    stoppingPods: new Set(),
    activePods: new Map(items.map((item) => [item.metadata.uid, item])), reconciliations: new Map(),
    imagePullCoordinator: { duePods: () => new Set(["image"]) },
    probeStates: new Map([["ready/app/readiness", { containerId: "cri://1", nextProbeAt: now + 1_000, target: { type: "readiness", pod: items[4] } }]]),
    cri: { async listContainers() { return { containers: [{ id: "1", state: "CONTAINER_RUNNING" }] }; } },
    retryStates: new Map([["restart/app", { retryAt: now }], ["later/app", { retryAt: now + 1_000 }]]),
    async reconcile(item: KubernetesObject) { reconciled.push(String(item.metadata.name)); },
  }) as unknown as PodRuntimeReconciler;
  await runtime.probeDue();
  assert.deepEqual(reconciled.sort(), ["image", "restart", "startup"]);
  await runtime.probeDue(AbortSignal.abort());
  assert.equal(reconciled.length, 3);
});

test("runtime cleans orphan volumes and cancels in-flight work during shutdown", async () => {
  const controller = new AbortController(), cleaned: string[] = [];
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    activePods: new Map([["active", pod("active")]]), pendingPods: new Map([["pending", {}]]),
    reconciliationControllers: new Map([["task", controller]]),
    volumeManager: { async orphanedPodVolumeUids(active: Set<string>) {
      assert.deepEqual([...active].sort(), ["active", "listed"]);
      return ["active", "listed", "orphan"];
    } },
    async terminatePod(uid: string, grace: number) { assert.equal(grace, 0); cleaned.push(uid); },
  }) as unknown as PodRuntimeReconciler;
  await runtime.cleanupOrphanedPodVolumes(["listed"]);
  assert.deepEqual(cleaned, ["orphan"]);
  runtime.setNodeShuttingDown(false);
  assert.equal(controller.signal.aborted, false);
  runtime.setNodeShuttingDown(true);
  assert.equal(controller.signal.aborted, true);
  assert.equal((runtime as unknown as { pendingPods: Map<string, unknown> }).pendingPods.size, 0);
  await runtime.cleanupOrphanedPodVolumes(["listed"], AbortSignal.abort());
  assert.deepEqual(cleaned, ["orphan"]);
});

test("new Pods are rejected consistently while the node shuts down", async () => {
  const writes: Array<{ name: string | undefined; status: Record<string, unknown> }> = [];
  const active = pod("active", { nodeName: "node" }, { phase: "Running" });
  const pending = pod("new", { nodeName: "node" }, { phase: "Pending" });
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    nodeName: "node", nodeShuttingDown: true, retiredPods: new Map(), retirements: new Map(),
    deadlineExceededPods: new Set(), evictionsInProgress: new Set(), activePods: new Map([["active", active]]),
    shutdownPodStatuses: new Map(), pendingPods: new Map(), reconciliationControllers: new Map(),
    async writeStatus(item: KubernetesObject, status: Record<string, unknown>) { writes.push({ name: item.metadata.name, status }); },
  }) as unknown as PodRuntimeReconciler;
  await runtime.reconcile(active);
  await runtime.reconcile(pod("elsewhere", { nodeName: "other" }, { phase: "Pending" }));
  await runtime.reconcile(pod("finished", { nodeName: "node" }, { phase: "Succeeded" }));
  await runtime.reconcile({ ...pending, metadata: { ...pending.metadata, uid: undefined } });
  assert.deepEqual<typeof writes>(writes, []);
  await runtime.reconcile(pending);
  assert.equal(writes[0]?.status.phase, "Failed");
  assert.equal(writes[0]?.status.reason, "NodeShutdown");
  runtime.setNodeShuttingDown(false);
  await runtime.reconcile(pending);
  assert.deepEqual(writes[1], writes[0]);
});

test("runtime reconciliation ignores incomplete, retired, evicting and expired identities", async () => {
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    retiredPods: new Map([["retired", Date.now()]]),
    retirements: new Map(),
    deadlineExceededPods: new Set(["expired"]),
    evictionsInProgress: new Set(["evicting"]),
  }) as unknown as PodRuntimeReconciler;
  const base: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "default" } };
  await runtime.reconcile(base);
  for (const uid of ["retired", "expired", "evicting"]) {
    await runtime.reconcile({ ...base, metadata: { ...base.metadata, uid } });
  }
});

test("runtime reconciliation coalesces active work and clears state for reassigned Pods", async () => {
  const pod: KubernetesObject = {
    apiVersion: "v1",
    kind: "Pod",
    metadata: { name: "web", namespace: "default", uid: "uid" },
    spec: { nodeName: "node" },
    status: { phase: "Running" },
  };
  let processed = 0;
  const pendingPods = new Map<string, unknown>();
  const activeTask = Promise.resolve();
  const activeRuntime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    stoppingPods: new Set(),
    nodeName: "node",
    nodeShuttingDown: false,
    retiredPods: new Map(),
    retirements: new Map(),
    deadlineExceededPods: new Set(),
    evictionsInProgress: new Set(),
    shutdownPodStatuses: new Map(),
    evictedPods: new Set(),
    admissionRejections: new Map(),
    activePods: new Map(),
    pendingPods,
    reconciliations: new Map([["default/web/uid", activeTask]]),
    async processPendingPods() { processed++; },
  }) as unknown as PodRuntimeReconciler;
  await activeRuntime.reconcile(pod);
  assert.equal(processed, 0);
  assert.ok(pendingPods.has("default/web/uid"));

  const activePods = new Map([["uid", pod]]);
  const cleared: string[] = [];
  const reassignedPending = new Map<string, unknown>();
  const reassignedRuntime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    stoppingPods: new Set(),
    nodeName: "node",
    nodeShuttingDown: false,
    retiredPods: new Map(),
    retirements: new Map(),
    deadlineExceededPods: new Set(),
    evictionsInProgress: new Set(),
    shutdownPodStatuses: new Map(),
    evictedPods: new Set(),
    admissionRejections: new Map(),
    activePods,
    pendingPods: reassignedPending,
    reconciliations: new Map(),
    clearPodProbeStates(uid: string) { cleared.push("probe:" + uid); },
    imagePullCoordinator: { clearPod(uid: string) { cleared.push("image:" + uid); } },
    async processPendingPods(key: string) { reassignedPending.delete(key); },
  }) as unknown as PodRuntimeReconciler;
  await reassignedRuntime.reconcile({ ...pod, spec: { nodeName: "other" } });
  assert.equal(activePods.has("uid"), false);
  assert.deepEqual(cleared, ["probe:uid", "image:uid"]);
});

test("queued reconciliations retry pending Pods and report follow-up failures", async (context) => {
  const errors: unknown[][] = [];
  context.mock.method(console, "error", (...args: unknown[]) => { errors.push(args); });
  const current = pod("queued", { nodeName: "node" }, { phase: "Running" });
  const key = "ns/queued/queued";
  const pendingPods = new Map<string, { pod: KubernetesObject; signal?: AbortSignal }>();
  let processCount = 0;
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    stoppingPods: new Set(),
    nodeName: "node", nodeShuttingDown: false, retiredPods: new Map(), retirements: new Map(),
    deadlineExceededPods: new Set(), evictionsInProgress: new Set(), shutdownPodStatuses: new Map(),
    evictedPods: new Set(), admissionRejections: new Map(), activePods: new Map(), pendingPods,
    reconciliations: new Map(),
    async processPendingPods() {
      processCount++;
      if (processCount === 1) pendingPods.set(key, { pod: current });
      else { pendingPods.delete(key); throw new Error("queued work failed"); }
    },
  }) as unknown as PodRuntimeReconciler;

  await runtime.reconcile(current);
  await new Promise<void>((resolve) => setImmediate(resolve));
  assert.equal(processCount, 2);
  assert.equal(pendingPods.size, 0);
  assert.equal(errors.length, 1);
  assert.match(String(errors[0]?.[0]), /queued Pod reconciliation failed/);
});

test("active deadline reconciliation reports asynchronous failures", async (context) => {
  const errors: unknown[][] = [];
  context.mock.method(console, "error", (...args: unknown[]) => { errors.push(args); });
  const expired = pod("expired", { activeDeadlineSeconds: 0 }, { startTime: "2020-01-01T00:00:00Z" });
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    stoppingPods: new Set(),
    activePods: new Map([["expired", expired]]), reconciliations: new Map(),
    async reconcile() { throw new Error("deadline update failed"); },
  }) as unknown as PodRuntimeReconciler;

  runtime.enforceActiveDeadlines();
  await new Promise<void>((resolve) => setImmediate(resolve));
  assert.equal(errors.length, 1);
  assert.equal(errors[0]?.[0], "Pod active deadline reconciliation failed");
});

test("runtime rejects a host-port conflict while ignoring completed reservations", async () => {
  const running = pod("running", { nodeName: "node", containers: [{ name: "app", ports: [{ containerPort: 80, hostPort: 8080 }] }] },
    { phase: "Running" });
  const completed = pod("completed", { nodeName: "node", containers: [{ name: "app", ports: [{ containerPort: 80, hostPort: 8080 }] }] },
    { phase: "Succeeded" });
  const incoming = pod("incoming", { nodeName: "node", containers: [{ name: "app", ports: [{ containerPort: 80, hostPort: 8080 }] }] },
    { phase: "Pending" });
  const warnings: unknown[][] = [], writes: Array<Record<string, unknown>> = [];
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    nodeName: "node", nodeShuttingDown: false, retiredPods: new Map(), retirements: new Map(),
    deadlineExceededPods: new Set(), evictionsInProgress: new Set(), shutdownPodStatuses: new Map(),
    evictedPods: new Set(), admissionRejections: new Map(),
    activePods: new Map([["running", running], ["completed", completed]]),
    async recordPodWarningEvent(...args: unknown[]) { warnings.push(args); },
    podConditions() { return []; },
    async writeStatus(_current: KubernetesObject, status: Record<string, unknown>) { writes.push(status); },
  }) as unknown as PodRuntimeReconciler;

  await runtime.reconcile(incoming);
  assert.equal(warnings.length, 1);
  assert.equal(warnings[0]?.[1], "NodePorts");
  assert.equal(writes[0]?.phase, "Failed");
  assert.equal(writes[0]?.reason, "NodePorts");
  assert.equal((runtime as unknown as { activePods: Map<string, KubernetesObject> }).activePods.has("incoming"), false);
});

test("orphan runtime cleanup logs retryable volume and sandbox failures", async (context) => {
  const errors: unknown[][] = [];
  context.mock.method(console, "error", (...args: unknown[]) => { errors.push(args); });
  const sandbox = { id: "sandbox", labels: {
    "io.kubernetes.pod.uid": "orphan", "io.kubernetes.pod.namespace": "ns", "io.kubernetes.pod.name": "web",
  } };
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    retiredPods: new Map(), shutdownPodStatuses: new Map(), activePods: new Map(),
    volumeManager: { async orphanedPodVolumeUids() { return ["volume-orphan"]; } },
    cri: { async listPodSandboxes() { return { items: [sandbox] }; } },
    api: { async get() { throw new KubernetesApiError(404, "NotFound", "Pod is gone"); } },
    async terminatePod(uid: string) { throw new Error("termination failed for " + uid); },
    async retirePod(uid: string) { throw new Error("retirement failed for " + uid); },
  }) as unknown as PodRuntimeReconciler;

  await runtime.cleanupOrphanedPodVolumes([]);
  await runtime.cleanupOrphanedPodSandboxes([]);
  assert.equal(errors.length, 2);
  assert.match(String(errors[0]?.[0]), /orphaned volume cleanup for Pod UID volume-orphan will retry/);
  assert.match(String(errors[1]?.[0]), /orphaned sandbox cleanup for Pod UID orphan will retry/);
});

test("orphan sandbox cleanup releases only unreferenced user namespace allocations", async () => {
  const listed: unknown[] = [];
  const released: string[] = [];
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    nodeName: "node", retiredPods: new Map(), shutdownPodStatuses: new Map(), activePods: new Map([["runtime-active", pod("runtime-active")]]),
    userNamespaces: {
      async allocatedPods() { return ["requested-active", "empty", "remaining", "runtime-active"]; },
      async release(uid: string) { released.push(uid); },
    },
    cri: { async listPodSandboxes(request: unknown) {
      listed.push(request);
      return listed.length === 3 ? { items: [{ id: "still-running" }] } : { items: [] };
    } },
  }) as unknown as PodRuntimeReconciler;

  await runtime.cleanupOrphanedPodSandboxes(["requested-active"]);
  assert.equal(listed.length, 3);
  assert.deepEqual(released, ["empty"]);

  let cancelledLookups = 0;
  const cancelled = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    nodeName: "node", retiredPods: new Map(), shutdownPodStatuses: new Map(), activePods: new Map(),
    userNamespaces: { async allocatedPods() { return ["pending"]; }, async release() { cancelledLookups++; } },
    cri: { async listPodSandboxes() { cancelledLookups++; return { items: [] }; } },
  }) as unknown as PodRuntimeReconciler;
  await cancelled.cleanupOrphanedPodSandboxes([], AbortSignal.abort());
  assert.equal(cancelledLookups, 1);
});

test("recursive read-only mount support handles requests, capability failures, and cancellation", async () => {
  type RuntimeMethods = {
    supportsRecursiveReadOnlyMounts(spec: Record<string, unknown>, signal?: AbortSignal): Promise<boolean>;
  };
  const requested = { containers: [{ volumeMounts: [{ recursiveReadOnly: "Enabled" }] }] };
  const notRequested = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    cri: { async runtimeStatus() { throw new Error("capabilities must not be queried"); } },
  }) as unknown as RuntimeMethods;
  assert.equal(await notRequested.supportsRecursiveReadOnlyMounts({ containers: [] }), false);

  const withSupport = (supported: boolean) => Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    runtimeMountCapabilities: { expiresAt: Date.now() + 30_000, value: {
      handlers: new Map([["", { recursiveReadOnlyMounts: supported, userNamespaces: false }]]),
      mountOptions: false, userNamespacesHostNetwork: false,
    } },
    cri: { async runtimeStatus() { throw new Error("cached capabilities should be used"); } },
  }) as unknown as RuntimeMethods;
  assert.equal(await withSupport(true).supportsRecursiveReadOnlyMounts(requested), true);
  assert.equal(await withSupport(false).supportsRecursiveReadOnlyMounts(requested), false);

  const failed = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    cri: { async runtimeStatus() { throw new Error("runtime status unavailable"); } },
  }) as unknown as RuntimeMethods;
  assert.equal(await failed.supportsRecursiveReadOnlyMounts(requested), false);
  await assert.rejects(failed.supportsRecursiveReadOnlyMounts(requested, AbortSignal.abort()), { name: "AbortError" });
});

test("Pod resize admission defers unavailable capacity and propagates cancellation", async () => {
  type RuntimeMethods = {
    admitPodResize(pod: KubernetesObject, previousStatus: Record<string, unknown>, signal?: AbortSignal): Promise<{
      admitted: boolean; reason?: string; message?: string;
    }>;
  };
  const current = pod("resize", { containers: [{ name: "app", resources: { requests: { cpu: "1" } } }] });
  const unavailable = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    nodeName: "worker", cpuManager: undefined, memoryManager: undefined,
    podHasResizeRequest() { return true; },
    api: { async get() { throw undefined; }, async list() { return { items: [] }; } },
  }) as unknown as RuntimeMethods;
  const deferred = await unavailable.admitPodResize(current, {});
  assert.equal(deferred.admitted, false);
  assert.equal(deferred.reason, "Deferred");
  assert.equal(deferred.message, "Node resource availability could not be checked");

  const cancelled = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    nodeName: "worker", cpuManager: undefined, memoryManager: undefined,
    podHasResizeRequest() { return true; },
    api: { async get() { throw new Error("request cancelled"); }, async list() { return { items: [] }; } },
  }) as unknown as RuntimeMethods;
  const controller = new AbortController();
  controller.abort();
  await assert.rejects(cancelled.admitPodResize(current, {}, controller.signal), /request cancelled/);
});

test("runtime mount capabilities share refreshes and recover after a failed status call", async (context) => {
  let now = Date.now(), calls = 0, fail = false;
  context.mock.method(Date, "now", () => now);
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    cri: { async runtimeStatus() {
      calls++;
      if (fail) throw new Error("runtime temporarily unavailable");
      return { features: { mount_options: true, user_namespaces_host_network: true }, runtime_handlers: [
        { name: "runc", features: { recursive_read_only_mounts: true, user_namespaces: true } },
      ] };
    } },
  }) as unknown as { mountCapabilities(signal?: AbortSignal): Promise<{ mountOptions: boolean; userNamespacesHostNetwork: boolean;
    handlers: Map<string, { recursiveReadOnlyMounts: boolean; userNamespaces: boolean }> }> };
  const [first, second] = await Promise.all([runtime.mountCapabilities(), runtime.mountCapabilities()]);
  assert.equal(first, second);
  assert.equal(calls, 1);
  assert.equal(first.mountOptions, true);
  assert.equal(first.userNamespacesHostNetwork, true);
  assert.deepEqual(first.handlers.get("runc"), { recursiveReadOnlyMounts: true, userNamespaces: true });
  now += 30_001;
  fail = true;
  await assert.rejects(runtime.mountCapabilities(), /temporarily unavailable/);
  fail = false;
  await runtime.mountCapabilities();
  assert.equal(calls, 3);
  await assert.rejects(runtime.mountCapabilities(AbortSignal.abort()));
  assert.equal(calls, 3);
});
