import assert from "node:assert/strict";
import test from "node:test";
import type { KubernetesObject } from "../src/api/types.js";
import { PodRuntimeReconciler } from "../src/node/pod-runtime-reconciler.js";

const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "default", uid: "uid" },
  spec: { nodeName: "node", containers: [{ name: "web" }] } };

test("startup, readiness and liveness probes respect their thresholds and periods", async (context) => {
  let now = Date.parse("2026-01-01T00:00:00Z");
  context.mock.method(Date, "now", () => now);
  const answers: Record<string, boolean[]> = { startup: [false, true], readiness: [false, true, true], liveness: [true, false, false] };
  const calls: string[] = [], stops: unknown[][] = [];
  const probeStates = new Map();
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    probeStates, retryStates: new Map(),
    probeRunner: { async run({ action }: { action: { marker: string } }) {
      calls.push(action.marker);
      return answers[action.marker]!.shift();
    } },
    async stopContainerWithPreStop(...args: unknown[]) { stops.push(args); },
  }) as unknown as {
    applyProbes(pod: KubernetesObject, container: object, outcome: object, previous: object | undefined, ip: string, init: boolean):
      Promise<{ state: string; status: { started: boolean; ready: boolean; state: object }; restartRequested?: boolean }>;
    hasDueProbe(pod: KubernetesObject, now: number): boolean;
  };
  const container = { name: "web", startupProbe: { marker: "startup", periodSeconds: 1, failureThreshold: 2 },
    readinessProbe: { marker: "readiness", periodSeconds: 1, successThreshold: 2 },
    livenessProbe: { marker: "liveness", periodSeconds: 1, failureThreshold: 2, terminationGracePeriodSeconds: 7 } };
  const outcome = { state: "running", runtimeId: "runtime-id", status: { containerID: "containerd://runtime-id", restartCount: 2,
    state: { running: { startedAt: new Date(now).toISOString() } } } };
  const current = structuredClone(pod);
  current.spec = { ...current.spec, containers: [container] };
  const setStatus = (status: object): void => { current.status = { containerStatuses: [{ name: "web", containerID: "containerd://runtime-id", ...status }] }; };
  setStatus({ started: false, state: outcome.status.state });
  assert.equal(runtime.hasDueProbe(current, now), true);
  let result = await runtime.applyProbes(current, container, outcome, undefined, "10.0.0.1", false);
  assert.equal(result.status.started, false);
  assert.deepEqual(calls, ["startup"]);
  setStatus(result.status);
  assert.equal(runtime.hasDueProbe(current, now), false);
  now += 1000;
  assert.equal(runtime.hasDueProbe(current, now), true);
  result = await runtime.applyProbes(current, container, outcome, result.status, "10.0.0.1", false);
  assert.equal(result.status.started, true);
  assert.equal(result.status.ready, false);
  now += 1000;
  result = await runtime.applyProbes(current, container, outcome, result.status, "10.0.0.1", false);
  assert.equal(result.status.ready, false);
  now += 1000;
  result = await runtime.applyProbes(current, container, outcome, result.status, "10.0.0.1", false);
  assert.equal(result.state, "waiting");
  assert.equal(result.restartRequested, true);
  assert.equal((result.status.state as { waiting: { reason: string } }).waiting.reason, "LivenessProbeFailed");
  assert.equal(stops.length, 1);
  assert.equal(stops[0]?.[4], 7);
  assert.equal(probeStates.size, 0);
  assert.deepEqual(calls, ["startup", "startup", "readiness", "liveness", "readiness", "liveness", "readiness", "liveness"]);
});

test("an aborted probe leaves the running container unchanged", async () => {
  const controller = new AbortController();
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    probeStates: new Map(), probeRunner: { async run() { controller.abort(); return false; } },
  }) as unknown as { applyProbes(pod: KubernetesObject, container: object, outcome: object, previous: undefined,
    ip: string, init: boolean, signal: AbortSignal): Promise<object> };
  const outcome = { state: "running", runtimeId: "id", status: { state: { running: {} } } };
  assert.equal(await runtime.applyProbes(pod, { name: "web", startupProbe: { failureThreshold: 1 } }, outcome,
    undefined, "10.0.0.1", false, controller.signal), outcome);
});

test("a failed startup probe stops the container and clears its probe state", async () => {
  const stopped: string[] = [];
  const probeStates = new Map();
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    probeStates,
    probeRunner: { async run() { return false; } },
    async stopContainerWithPreStop(_pod: KubernetesObject, _container: object, containerId: string) { stopped.push(containerId); },
  }) as unknown as {
    applyProbes(pod: KubernetesObject, container: object, outcome: object, previous: undefined, ip: string, init: boolean):
      Promise<{ state: string; status: { state: { waiting?: { reason?: string } } }; restartRequested?: boolean }>;
    clearPodProbeStates(uid: string): void;
  };
  const statefulPod = structuredClone(pod);
  const outcome = { state: "running", runtimeId: "runtime-id", status: { containerID: "containerd://runtime-id", restartCount: 1,
    state: { running: { startedAt: "not-a-date" } } } };
  const failed = await runtime.applyProbes(statefulPod, { name: "web", image: "example/web", startupProbe: {
    failureThreshold: 1,
  } }, outcome, undefined, "10.0.0.1", false);
  assert.equal(failed.state, "waiting");
  assert.equal(failed.status.state.waiting?.reason, "StartupProbeFailed");
  assert.equal(failed.restartRequested, true);
  assert.deepEqual(stopped, ["runtime-id"]);

  probeStates.set("uid/web/startup", { containerId: "old" });
  probeStates.set("other/web/startup", { containerId: "other" });
  runtime.clearPodProbeStates("uid");
  assert.deepEqual([...probeStates.keys()], ["other/web/startup"]);
});
