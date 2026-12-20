import assert from "node:assert/strict";
import test from "node:test";
import type { KubernetesObject } from "../src/api/types.js";
import { PodRuntimeReconciler } from "../src/node/pod-runtime-reconciler.js";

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
    activePods: new Map(items.map((item) => [item.metadata.uid, item])),
    imagePullCoordinator: { duePods: () => new Set(["image"]) },
    probeStates: new Map([["ready/app/readiness", { containerId: "cri://1", nextProbeAt: now + 1_000 }]]),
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
  assert.deepEqual(writes, []);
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
