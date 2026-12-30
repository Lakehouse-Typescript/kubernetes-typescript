import assert from "node:assert/strict";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import { PodRuntimeReconciler } from "../../../src/node/pod-runtime-reconciler.js";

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
  const retryStates = new Map<string, { retryAt: number; delayMs: number; restartedAt?: number; configuration?: string }>();
  const events: string[] = [];
  let updateFailure: unknown;
  let finishedAt: number | undefined;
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
      ? { state: "terminated", exitCode: 1, status: { state: { terminated: { exitCode: 1,
        ...(finishedAt === undefined ? {} : { finishedAt: new Date(finishedAt).toISOString() }) } } } }
      : { state: "running", status: { state: { running: {} } } }; },
    recordPodWarningEvent(_pod: KubernetesObject, reason: string, message: string) { events.push(`${reason}: ${message}`); },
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
  const ensure = (options: { image?: string; restart?: boolean; admitted?: boolean; status?: ObjectValue; specResources?: ObjectValue;
    resizePolicy?: ObjectValue[]; signal?: AbortSignal } = {}) =>
    runtime.ensureContainer(pod, { name: "app", image: options.image ?? "image", resources: options.specResources ?? desired,
      ...(options.resizePolicy !== undefined ? { resizePolicy: options.resizePolicy } :
        options.restart ? { resizePolicy: [{ resourceName: "cpu", restartPolicy: "RestartContainer" }] } : {}) },
    "sandbox", {}, "web", "default", "uid", false, {}, options.status ?? { resources: current }, "10.0.0.1",
    options.signal, false, options.admitted ?? true);
  return { calls, ensure, retryStates, events, exitAt: (time: number) => { finishedAt = time; },
    failUpdate: (error: unknown = new Error("runtime unavailable")) => { updateFailure = error; },
    failStart: () => { startFailure = true; } };
}

test("container resize applies admitted resources and preserves deferred allocation", async () => {
  const f = fixture();
  const deferred = await f.ensure({ admitted: false });
  assert.deepEqual(deferred.status.resources, current);
  assert.deepEqual(deferred.status.allocatedResources, current.requests);
  assert.deepEqual(f.calls, []);
  const existingAllocation = await f.ensure({ admitted: false, status: { resources: current, allocatedResources: { cpu: "50m" } } });
  assert.deepEqual(existingAllocation.status.allocatedResources, { cpu: "50m" });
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

  const unrelatedResource = fixture();
  await unrelatedResource.ensure({ resizePolicy: [{ resourceName: "ephemeral-storage", restartPolicy: "RestartContainer" }] });
  assert.deepEqual(unrelatedResource.calls, ["update"]);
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

type Waiting = { waiting: { reason: string; message: string } };

test("a crashing container restarts at once and then waits 10 to 300 seconds from its exit", async (context) => {
  let now = Date.UTC(2026, 0, 1);
  context.mock.method(Date, "now", () => now);
  const f = fixture("CONTAINER_EXITED");
  const waits = [[0, ""], [10, "10s"], [20, "20s"], [40, "40s"], [80, "1m20s"], [160, "2m40s"], [300, "5m0s"], [300, "5m0s"]] as const;
  for (const [index, [seconds, text]] of waits.entries()) {
    now += 1_000;
    const exitedAt = now;
    f.exitAt(exitedAt);
    f.calls.length = 0;
    f.events.length = 0;
    if (seconds > 0) {
      // The kubelet counts from the exit, however late it is noticed.
      for (const later of [3_000, seconds * 1_000 - 1]) {
        now = exitedAt + later;
        const outcome = await f.ensure();
        assert.deepEqual((outcome.status.state as Waiting).waiting, { reason: "CrashLoopBackOff",
          message: `back-off ${text} restarting failed container=app pod=web_default(uid)` });
        assert.ok((outcome.status.lastState as ObjectValue).terminated !== undefined);
        assert.equal(f.retryStates.get("uid/app")?.retryAt, exitedAt + seconds * 1_000);
      }
      assert.deepEqual(f.calls, [], `restart ${index}`);
      assert.deepEqual(f.events, ["BackOff: Back-off restarting failed container app in pod web_default(uid)"]);
      now = exitedAt + seconds * 1_000;
    }
    const restarted = await f.ensure();
    assert.equal(restarted.state, "running", `restart ${index}`);
    assert.ok((restarted.status.lastState as ObjectValue).terminated !== undefined);
    assert.deepEqual(f.calls, ["remove", "start"]);
    assert.equal(f.retryStates.get("uid/app")?.retryAt, 0);
  }
});

test("an exit without a finish time backs off from the last restart", async (context) => {
  let now = Date.UTC(2026, 0, 1);
  context.mock.method(Date, "now", () => now);
  const f = fixture("CONTAINER_EXITED");
  assert.equal((await f.ensure()).state, "running");
  now += 9_999;
  assert.equal((await f.ensure()).state, "waiting");
  now += 1;
  assert.equal((await f.ensure()).state, "running");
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

test("the restart backoff starts over after ten minutes, a new image or new resources", async (context) => {
  let now = Date.UTC(2026, 0, 1);
  context.mock.method(Date, "now", () => now);
  for (const [name, ranSeconds, options, state] of [
    ["nothing changed", 600, {}, "waiting"],
    ["ten minutes passed", 601, {}, "running"],
    ["new image", 1, { image: "image:fixed" }, "running"],
    ["new resources", 1, { specResources: current }, "running"],
  ] as const) {
    const f = fixture("CONTAINER_EXITED");
    for (let restart = 0; restart < 7; restart += 1) {
      f.exitAt(now);
      now += 300_000;
      await f.ensure();
    }
    assert.equal(f.retryStates.get("uid/app")?.delayMs, 300_000);
    now += ranSeconds * 1_000;
    f.exitAt(now);
    assert.equal((await f.ensure(options)).state, state, name);
    assert.equal(f.retryStates.get("uid/app")?.delayMs, state === "running" ? 10_000 : 300_000, name);
  }
});
