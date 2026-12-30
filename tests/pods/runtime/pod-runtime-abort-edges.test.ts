import assert from "node:assert/strict";
import { mkdir, mkdtemp, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import { PodRuntimeReconciler } from "../../../src/node/pod-runtime-reconciler.js";

const podUidLabel = "io.kubernetes.pod.uid";

function pod(uid: string): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { uid, name: "web", namespace: "default" },
    spec: { nodeName: "node-1", containers: [{ name: "app" }] }, status: { phase: "Running" } };
}

test("aborted cleanup and event operations stop before making changes", async () => {
  const signal = AbortSignal.abort();
  const current = pod("orphan");
  const reconciler = Object.create(PodRuntimeReconciler.prototype) as PodRuntimeReconciler;
  await reconciler.refreshCsiVolumeReports([current], signal);

  let terminated = false;
  const volumes = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    activePods: new Map(),
    volumeManager: { async orphanedPodVolumeUids() { return ["orphan"]; } },
    async terminatePod() { terminated = true; },
  }) as unknown as PodRuntimeReconciler;
  await volumes.cleanupOrphanedPodVolumes([], signal);
  assert.equal(terminated, false);

  const sandboxes = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    nodeName: "node-1", activePods: new Map(), retiredPods: new Map(), shutdownPodStatuses: new Map(),
    cri: { async listPodSandboxes() { return { items: [{ labels: {} }] }; } },
  }) as unknown as PodRuntimeReconciler;
  await sandboxes.cleanupOrphanedPodSandboxes([], signal);

  let released = false;
  const allocations = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    nodeName: "node-1", activePods: new Map(), retiredPods: new Map(), shutdownPodStatuses: new Map(),
    cri: { async listPodSandboxes() { return { items: [] }; } },
    userNamespaces: { async allocatedPods() { return ["orphan"]; }, async release() { released = true; } },
  }) as unknown as PodRuntimeReconciler;
  await allocations.cleanupOrphanedPodSandboxes([], signal);
  assert.equal(released, false);

  const logs = await mkdtemp(join(tmpdir(), "kts-aborted-log-cleanup-"));
  try {
    await mkdir(join(logs, `default_web_${"a".repeat(32)}`));
    const logCleanup = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
      podLogsDirectory: logs, activePods: new Map(),
    }) as unknown as PodRuntimeReconciler;
    await logCleanup.cleanupOrphanedPodLogs([], signal);
  } finally {
    await rm(logs, { recursive: true, force: true });
  }

  let listed = false;
  const logRotation = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    activePods: new Map(),
    cri: { async listContainers() { listed = true; return { containers: [{ id: "container", labels: {}, metadata: {} }] }; } },
  }) as unknown as PodRuntimeReconciler;
  await logRotation.rotatePodContainerLogs(1, 2, signal);
  assert.equal(listed, true);

  await reconciler.evictPod(current, "pressure", signal);
  const internalEvents = reconciler as unknown as {
    recordEvictionEvent(currentPod: KubernetesObject, message: string, abortSignal?: AbortSignal): Promise<void>;
  };
  await internalEvents.recordEvictionEvent(current, "pressure", signal);
});

test("storage accounting returns when cancellation arrives between Pods", async () => {
  const controller = new AbortController();
  const current = [pod("first"), pod("second")];
  const reconciler = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    nodeName: "node-1", podLogsDirectory: tmpdir(),
    cri: { async listContainerStats() { return { stats: [] }; } },
    volumeManager: { async localVolumeUsage() { controller.abort(); return []; } },
  }) as unknown as PodRuntimeReconciler;
  const usage = await reconciler.enforceLocalStorageLimits(current, controller.signal);
  assert.deepEqual([...usage.keys()], ["first"]);
});

test("log rotation restores a file and stops quietly when reopening is cancelled", async () => {
  const root = await mkdtemp(join(tmpdir(), "kts-aborted-log-rotation-"));
  const uid = "b".repeat(32);
  const logPath = join(root, `default_web_${uid}`, "app", "0.log");
  await mkdir(join(root, `default_web_${uid}`, "app"), { recursive: true });
  await writeFile(logPath, "oversized log");
  const controller = new AbortController();
  let reopenCalls = 0;
  const reconciler = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    nodeName: "node-1", podLogsDirectory: root, activePods: new Map([[uid, pod(uid)]]),
    cri: {
      async listContainers() { return { containers: [{ id: "container", labels: { [podUidLabel]: uid }, metadata: { name: "app", attempt: 0 } }] }; },
      async reopenContainerLog() { reopenCalls++; controller.abort(); throw new Error("reopen cancelled"); },
    },
  }) as unknown as PodRuntimeReconciler;
  try {
    await reconciler.rotatePodContainerLogs(1, 2, controller.signal);
    assert.equal(reopenCalls, 1);
    assert.ok((await stat(logPath)).isFile());
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("CSI report refresh discards a result after cancellation and preserves sparse health conditions", async () => {
  const controller = new AbortController();
  const reports = {
    stats: [],
    health: new Map([["data", [{ message: "healthy" }]]]),
    mountedNames: new Set(["data"]),
    statsSupportedNames: new Set<string>(),
    statsUpdatedNames: new Set<string>(),
    driverKnownNames: new Set<string>(),
    healthSupportedNames: new Set<string>(),
    healthUpdatedNames: new Set(["data"]),
  };
  const cache = new Map();
  const reconciler = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    csiVolumeHealthEnabled: true,
    csiVolumeReportsByPod: cache,
    volumeManager: { async csiVolumeReports() { controller.abort(); return reports; } },
  }) as unknown as PodRuntimeReconciler;
  const internals = reconciler as unknown as {
    csiVolumeReports(current: KubernetesObject, signal?: AbortSignal): Promise<unknown>;
    podVolumeHealthStatus(value: typeof reports, previousStatus: Record<string, unknown>): Array<Record<string, unknown>> | undefined;
  };
  await internals.csiVolumeReports(pod("csi"), controller.signal);
  assert.equal(cache.size, 0);
  const health = internals.podVolumeHealthStatus(reports, {});
  assert.equal(health?.[0]?.name, "data");
  assert.deepEqual(health?.[0]?.healthConditions, [{ message: "healthy" }]);
});
