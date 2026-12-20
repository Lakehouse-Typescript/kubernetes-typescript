import assert from "node:assert/strict";
import test from "node:test";
import type { KubernetesObject } from "../src/api/types.js";
import { PodRuntimeReconciler } from "../src/node/pod-runtime-reconciler.js";

type ObjectValue = Record<string, unknown>;
const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "default", uid: "uid" },
  spec: { restartPolicy: "Always", terminationGracePeriodSeconds: 10 } };
const current = { requests: { cpu: "100m", memory: "128Mi" }, limits: { cpu: "1", memory: "256Mi" } };
const desired = { requests: { cpu: "200m", memory: "128Mi" }, limits: { cpu: "2", memory: "256Mi" } };

interface ContainerRuntime {
  ensureContainer(pod: KubernetesObject, spec: ObjectValue, sandbox: string, config: ObjectValue, podName: string,
    namespace: string, uid: string, init: boolean, volumes: ObjectValue, status: ObjectValue | undefined,
    ip: string, signal?: AbortSignal, ephemeral?: boolean, admitted?: boolean): Promise<{ state: string; status: ObjectValue }>;
}

function fixture(state = "CONTAINER_RUNNING") {
  const calls: string[] = [];
  const retryStates = new Map<string, { retryAt: number; delayMs: number }>();
  let updateFailure: unknown;
  let startFailure = false;
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    retryStates,
    cpuManager: { affinity() { return "0-1"; } },
    cri: {
      async listContainers() { return { containers: [{ id: "container", state, created_at: "1", metadata: { name: "app", attempt: 2 },
        labels: { "io.kubernetes.pod.uid": "uid", "io.kubernetes.container.type": "container" } }] }; },
      async updateContainerResources() { calls.push("update"); if (updateFailure !== undefined) throw updateFailure; },
      async removeContainer() { calls.push("remove"); },
    },
    async readContainerOutcome() { return state === "CONTAINER_EXITED"
      ? { state: "terminated", exitCode: 1, status: { state: { terminated: { exitCode: 1 } } } }
      : { state: "running", status: { state: { running: {} } } }; },
    updateResourcesForContainer() { return {}; },
    memoryResources() { return {}; },
    async stopContainerWithPreStop() { calls.push("stop"); },
    clearContainerProbeStates() { calls.push("clear-probes"); },
    async startContainerWithLifecycle() { calls.push("start-existing"); return true; },
    async createAndStartContainer() {
      calls.push("start");
      if (startFailure) throw new Error("creation failed");
      return { state: "running", status: { state: { running: {} } } };
    },
  }) as unknown as ContainerRuntime;
  const ensure = (options: { restart?: boolean; admitted?: boolean; status?: ObjectValue; specResources?: ObjectValue; signal?: AbortSignal } = {}) =>
    runtime.ensureContainer(pod, { name: "app", image: "image", resources: options.specResources ?? desired,
      ...(options.restart ? { resizePolicy: [{ resourceName: "cpu", restartPolicy: "RestartContainer" }] } : {}) },
    "sandbox", {}, "web", "default", "uid", false, {}, options.status ?? { resources: current }, "10.0.0.1",
    options.signal, false, options.admitted ?? true);
  return { calls, ensure, retryStates,
    failUpdate: (error: unknown = new Error("runtime unavailable")) => { updateFailure = error; },
    failStart: () => { startFailure = true; } };
}

test("container resize applies admitted resources and preserves deferred allocation", async () => {
  const f = fixture();
  const deferred = await f.ensure({ admitted: false });
  assert.deepEqual(deferred.status.resources, current);
  assert.deepEqual(deferred.status.allocatedResources, current.requests);
  assert.deepEqual(f.calls, []);
  const applied = await f.ensure();
  assert.deepEqual(applied.status.resources, desired);
  assert.deepEqual(f.calls, ["update"]);
  f.failUpdate();
  await assert.rejects(f.ensure(), /resource update failed: runtime unavailable/);
  const nonError = fixture();
  nonError.failUpdate("raw runtime failure");
  await assert.rejects(nonError.ensure(), /resource update failed: raw runtime failure/);
});

test("container resize restarts only when its resource policy requires it", async () => {
  const f = fixture();
  const result = await f.ensure({ restart: true });
  assert.equal(result.state, "running");
  assert.deepEqual(result.status.resources, desired);
  assert.deepEqual(f.calls, ["stop", "remove", "clear-probes", "start"]);
});

test("a created container is recreated only after its resize is admitted", async () => {
  const deferred = fixture("CONTAINER_CREATED");
  await deferred.ensure({ admitted: false });
  assert.deepEqual(deferred.calls, ["start-existing"]);

  const admitted = fixture("CONTAINER_CREATED");
  const result = await admitted.ensure();
  assert.deepEqual(admitted.calls, ["remove", "start"]);
  assert.deepEqual(result.status.resources, desired);

  const failed = fixture("CONTAINER_CREATED");
  failed.failStart();
  await assert.rejects(failed.ensure(), /could not be recreated with its resized resources/);
  assert.deepEqual(failed.calls, ["remove", "start"]);
});

test("a failed resize restart reports the container name", async () => {
  const f = fixture();
  f.failStart();
  await assert.rejects(f.ensure({ restart: true }), /Container app could not be restarted for its resource resize/);
  assert.deepEqual(f.calls, ["stop", "remove", "clear-probes", "start"]);
});

test("exited containers back off before restarting and retain the termination state", async (context) => {
  let now = 1_000;
  context.mock.method(Date, "now", () => now);
  const f = fixture("CONTAINER_EXITED");
  const first = await f.ensure();
  assert.equal((first.status.state as { waiting: { reason: string } }).waiting.reason, "CrashLoopBackOff");
  assert.deepEqual(first.status.lastState, { terminated: { exitCode: 1 } });
  await f.ensure();
  assert.deepEqual(f.calls, []);
  now += 1_001;
  const restarted = await f.ensure();
  assert.equal(restarted.state, "running");
  assert.deepEqual(restarted.status.lastState, { terminated: { exitCode: 1 } });
  assert.deepEqual(f.calls, ["remove", "start"]);
});

test("container resize uses default grace and forwards cancellation to CRI operations", async () => {
  const previousSpec = pod.spec;
  const restart = fixture();
  const signal = new AbortController().signal;
  try {
    pod.spec = { restartPolicy: "Always" };
    await restart.ensure({ restart: true, signal });
    assert.deepEqual(restart.calls, ["stop", "remove", "clear-probes", "start"]);

    const running = fixture();
    running.retryStates.set("uid/app", { retryAt: Date.now() + 10_000, delayMs: 1_000 });
    await running.ensure({ signal });
    assert.equal(running.retryStates.get("uid/app")?.retryAt, 0);
  } finally {
    pod.spec = previousSpec;
  }

  const created = fixture("CONTAINER_CREATED");
  await created.ensure({ signal });
  assert.deepEqual(created.calls, ["remove", "start"]);
});

test("container resize advances a zero-delay restart backoff", async () => {
  const f = fixture("CONTAINER_EXITED");
  f.retryStates.set("uid/app", { retryAt: 0, delayMs: 1_000 });
  const waiting = await f.ensure();
  assert.equal((waiting.status.state as { waiting: { reason: string } }).waiting.reason, "CrashLoopBackOff");
  assert.equal(f.retryStates.get("uid/app")?.delayMs, 2_000);
  assert.ok((f.retryStates.get("uid/app")?.retryAt ?? 0) > Date.now());
  assert.deepEqual(f.calls, []);
});
