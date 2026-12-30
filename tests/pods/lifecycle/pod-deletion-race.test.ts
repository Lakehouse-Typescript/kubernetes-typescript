import assert from "node:assert/strict";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import { KubernetesApiError } from "../../../src/node/kubernetes-api-client.js";
import { PodRuntimeReconciler } from "../../../src/node/pod-runtime-reconciler.js";

for (const concurrentRetirement of [false, true]) test(`a deleted Pod is retired after a status update returns 404${concurrentRetirement ? " during cleanup" : ""}`, async () => {
  let rejectStatus!: (error: Error) => void;
  let statusStarted!: () => void;
  const started = new Promise<void>((resolve) => { statusStarted = resolve; });
  let finishCleanup!: () => void;
  const cleanup = new Promise<void>((resolve) => { finishCleanup = resolve; });
  let cleanupStarted!: () => void;
  const cleaning = new Promise<void>((resolve) => { cleanupStarted = resolve; });
  let stops = 0;
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    stoppingPods: new Set(),
    nodeName: "worker", hostIp: "192.0.2.1", hostIps: ["192.0.2.1"],
    retiredPods: new Map(), retirements: new Map(), evictionsInProgress: new Set(), evictedPods: new Set(), deadlineExceededPods: new Set(),
    activePods: new Map(), admissionRejections: new Map(), pendingPods: new Map(), reconciliations: new Map(),
    shutdownPodStatuses: new Map(), retryStates: new Map(), reconciliationControllers: new Map(),
    api: { patchStatus: () => new Promise((_resolve, reject) => { rejectStatus = reject; statusStarted(); }) },
    async reconcilePod(pod: KubernetesObject) { await runtime.writeStatus(pod, { phase: "Running" }); },
    async terminatePod() { stops += 1; cleanupStarted(); await cleanup; },
  }) as unknown as {
    reconcile(pod: KubernetesObject): Promise<void>;
    retirePod(uid: string, grace: number): Promise<void>;
    writeStatus(pod: KubernetesObject, status: Record<string, unknown>): Promise<void>;
  };
  const pod: KubernetesObject = {
    apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "default", uid: "uid" },
    spec: { nodeName: "worker" },
  };
  const reconciliation = runtime.reconcile(pod);
  await started;
  const retirement = concurrentRetirement ? runtime.retirePod("uid", 0) : undefined;
  rejectStatus(new KubernetesApiError(404, "NotFound", "Pod was deleted"));
  await reconciliation;
  await cleaning;
  const joined = runtime.retirePod("uid", 0);
  finishCleanup();
  await Promise.all([retirement, joined]);
  await runtime.reconcile(pod);
  assert.equal(stops, 1);
});
