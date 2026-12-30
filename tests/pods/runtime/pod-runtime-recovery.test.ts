import assert from "node:assert/strict";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import { CpuManagerAdmissionError } from "../../../src/node/cpu-manager.js";
import { KubernetesApiError } from "../../../src/node/kubernetes-api-client.js";
import { MemoryManagerAdmissionError } from "../../../src/node/memory-manager.js";
import { effectivePodResourceState } from "../../../src/node/pod-resource-state.js";
import { PodRuntimeReconciler } from "../../../src/node/pod-runtime-reconciler.js";
import { SysctlAllowlist } from "../../../src/node/sysctl-allowlist.js";
import { TopologyAffinityError } from "../../../src/node/topology-manager.js";

function pod(): KubernetesObject {
  return {
    apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "default", uid: "uid" },
    spec: { nodeName: "node-1", containers: [{ name: "web", image: "web:1" }] },
  };
}

function runtime() {
  const statuses: Array<Record<string, unknown>> = [];
  const events: Array<{ reason: string; message: string }> = [];
  const stops: unknown[] = [];
  const retryStates = new Map<string, { retryAt: number; delayMs: number }>();
  const volumeSetupFailures = new Map<string, string>();
  const deadlineExceededPods = new Set<string>();
  const instance = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    nodeName: "node-1", hostIp: "192.0.2.1", hostIps: ["192.0.2.1"],
    sysctlAllowlist: new SysctlAllowlist(), retryStates, volumeSetupFailures, deadlineExceededPods,
    draPlugins: { async preparePod() {} },
    async ensureSandbox() { return { id: "sandbox", config: {} }; },
    cri: { async podSandboxStatus() { return { status: { network: { ip: "10.0.0.2" } } }; } },
    networkPolicy: { async protectPod() {} },
    volumeManager: { async prepare() { return {}; } },
    recordPodWarningEvent(_pod: KubernetesObject, reason: string, message: string) { events.push({ reason, message }); },
    recordPodEvent(_pod: KubernetesObject, _type: string, reason: string, message: string) { events.push({ reason, message }); },
    async terminatePod(_uid: string, grace: unknown, afterStop?: (containers: unknown[]) => Promise<void>) {
      stops.push(grace);
      await afterStop?.([]);
    },
    async stoppedContainerStatuses() { return []; },
    async writeStatus(_pod: KubernetesObject, status: Record<string, unknown>) { statuses.push(status); },
  }) as unknown as { reconcilePod(pod: KubernetesObject, signal?: AbortSignal): Promise<void> };
  return { instance, statuses, events, stops, retryStates, volumeSetupFailures, deadlineExceededPods };
}

for (const error of [
  new CpuManagerAdmissionError("SMT Alignment Error: two CPUs required"),
  new MemoryManagerAdmissionError("Memory is unavailable", "MemoryManagerError"),
  new TopologyAffinityError("pod"),
]) {
  test(`node admission publishes ${error.reason} and stops the Pod`, async () => {
    const state = runtime();
    Object.assign(state.instance, { draPlugins: { async preparePod() { throw error; } } });
    await state.instance.reconcilePod(pod());
    assert.deepEqual(state.stops, [0]);
    assert.deepEqual(state.events, [{ reason: error.reason, message: error.message }]);
    assert.equal(state.statuses[0]?.phase, "Failed");
    assert.equal(state.statuses[0]?.reason, error.reason);
    assert.equal(state.statuses[0]?.message, error.message);
    assert.equal(state.retryStates.size, 0);
  });
}

test("a failed volume mount stays pending and emits one event until recovery", async () => {
  const state = runtime();
  const current = pod();
  current.spec = { ...current.spec, initContainers: [{ name: "setup", image: "setup:1" }] };
  Object.assign(state.instance, { volumeManager: { async prepare() { throw new Error("volume unavailable"); } } });
  await state.instance.reconcilePod(current);
  assert.equal(state.statuses[0]?.phase, "Pending");
  assert.deepEqual((state.statuses[0]?.containerStatuses as Array<{ state: { waiting: { reason: string } } }>)[0]?.state,
    { waiting: { reason: "PodInitializing", message: "" } });
  assert.equal(state.volumeSetupFailures.get("uid"), "volume unavailable");
  for (const retry of state.retryStates.values()) retry.retryAt = 0;
  await state.instance.reconcilePod(current);
  assert.deepEqual(state.events, [{ reason: "FailedMount", message: "volume unavailable" }]);
  assert.equal([...state.retryStates.values()][0]?.delayMs, 2_000);
  for (const retry of state.retryStates.values()) retry.retryAt = 0;
  current.status = { phase: "Running" };
  await state.instance.reconcilePod(current);
  assert.equal(state.statuses.length, 2);
  const sandbox = state.instance as unknown as {
    preparePodSandbox(pod: KubernetesObject, spec: unknown, uid: string, namespace: string, name: string, status: unknown): Promise<unknown>;
  };
  Object.assign(state.instance, { volumeManager: { async prepare() { return {}; } } });
  await sandbox.preparePodSandbox(current, current.spec, "uid", "default", "web", current.status);
  assert.equal(state.volumeSetupFailures.size, 0);
});

test("transient runtime failures back off and preserve previous container status", async () => {
  const state = runtime();
  let attempts = 0;
  Object.assign(state.instance, { draPlugins: { async preparePod() { attempts += 1; throw new Error("runtime offline"); } } });
  const current = pod();
  current.status = { phase: "Running", containerStatuses: [{ name: "web", restartCount: 2 }] };
  await state.instance.reconcilePod(current);
  await state.instance.reconcilePod(current);
  assert.equal(attempts, 1);
  assert.deepEqual(state.statuses[0]?.containerStatuses, [{
    name: "web", restartCount: 2, ready: false, state: { waiting: { reason: "ContainerCreating", message: "runtime offline" } },
  }]);
  const retry = [...state.retryStates.values()][0]!;
  retry.retryAt = 0;
  retry.delayMs = 8_000;
  await state.instance.reconcilePod(current);
  assert.equal(attempts, 2);
  assert.equal([...state.retryStates.values()][0]?.delayMs, 10_000);
});

test("a failed restart-all preserves initialization and the restarting condition", async () => {
  const state = runtime(), current = pod();
  current.status = { phase: "Running", conditions: [
    { type: "Initialized", status: "True" }, { type: "AllContainersRestarting", status: "True" },
  ] };
  Object.assign(state.instance, { draPlugins: { async preparePod() { throw new Error("runtime unavailable"); } } });
  await state.instance.reconcilePod(current);
  assert.equal(state.statuses[0]?.phase, "Pending");
  const conditions = state.statuses[0]?.conditions as Array<{ type: string; status: string; reason: string }>;
  assert.equal(conditions.find((entry) => entry.type === "Initialized")?.status, "True");
  assert.equal(conditions.find((entry) => entry.type === "AllContainersRestarting")?.reason, "RestartAllContainers");
  assert.equal([...state.retryStates.values()][0]?.delayMs, 1_000);
});

test("a failed Pod-level resize reports the in-progress error without losing running status", async () => {
  const state = runtime(), original = pod();
  original.spec = { ...original.spec, resources: { requests: { cpu: "1" }, limits: { cpu: "2" } } };
  const current = structuredClone(original);
  current.spec = { ...current.spec, resources: { requests: { cpu: "1500m" }, limits: { cpu: "3" } } };
  current.status = { ...effectivePodResourceState(original), phase: "Running", conditions: [{ type: "Initialized", status: "True" }],
    containerStatuses: [{ name: "web", state: { running: {} } }] };
  Object.assign(state.instance, {
    podLevelResizeEnabled: true, podQosOptions: {},
    async admitPodResize() { return { changed: true, admitted: true }; },
    async validateMemoryResize() { return undefined; },
    cri: { async podSandboxStatus() { return { status: { network: { ip: "10.0.0.2" } } }; },
      async updatePodSandboxResources() { throw new Error("runtime unavailable"); } },
  });
  await state.instance.reconcilePod(current);
  assert.equal(state.statuses.length, 2);
  assert.equal(state.statuses[1]?.phase, "Running");
  const conditions = state.statuses[1]?.conditions as Array<{ type: string; reason: string; message: string }>;
  const resize = conditions.find((entry) => entry.type === "PodResizeInProgress");
  assert.equal(resize?.reason, "Error");
  assert.match(resize?.message ?? "", /runtime unavailable/);
  assert.deepEqual(state.statuses[1]?.containerStatuses, current.status.containerStatuses);
});

for (const statusCode of [404, 409, 503]) {
  test(`reconciliation handles API status ${statusCode}`, async () => {
    const state = runtime();
    const error = new KubernetesApiError(statusCode, "Failure", "request failed");
    Object.assign(state.instance, { draPlugins: { async preparePod() { throw error; } } });
    if (statusCode === 503) await assert.rejects(state.instance.reconcilePod(pod()), (caught) => caught === error);
    else await state.instance.reconcilePod(pod());
    assert.equal(state.statuses.length, 0);
    assert.equal(state.retryStates.size, 0);
  });
}

test("an expired Pod is stopped and marked failed once", async () => {
  const state = runtime();
  const current = pod();
  current.spec = { ...current.spec, activeDeadlineSeconds: 5, terminationGracePeriodSeconds: 10 };
  current.status = { phase: "Running", startTime: "2000-01-01T00:00:00Z", conditions: [{ type: "Initialized", status: "True" }] };
  await state.instance.reconcilePod(current);
  await state.instance.reconcilePod(current);
  assert.deepEqual(state.stops, [10]);
  assert.equal(state.statuses[0]?.phase, "Failed");
  assert.equal(state.statuses[0]?.reason, "DeadlineExceeded");
  assert.equal(state.events[0]?.reason, "DeadlineExceeded");
  assert.equal(state.deadlineExceededPods.has("uid"), true);
});

test("container outcomes preserve termination messages, timestamps and stop signals", async () => {
  const directory = await mkdtemp(join(tmpdir(), "pod-outcome-"));
  const termination = join(directory, "termination");
  let status: Record<string, unknown> | undefined = {
    state: "CONTAINER_EXITED", exit_code: 42, reason: "Error", message: "runtime message",
    image_ref: "sha256:image", started_at: "1700000000000000000", finished_at: "1700000001000000000",
    stop_signal: "SIGNAL_SIGTERM", mounts: [{ container_path: "/dev/termination-log", host_path: termination }],
  };
  const instance = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    podDataDirectory: directory, podLogsDirectory: directory, handlerFeatures: { stopSignals: true },
    cri: { async containerStatus() { return { status }; }, async ensureCompatible() { return { runtime_name: "containerd" }; } },
  }) as unknown as {
    readContainerOutcome(id: string, name: string, image: string, attempt: number, spec: Record<string, unknown>, pod: KubernetesObject):
      Promise<{ state: string; exitCode?: number; status: Record<string, unknown> }>;
  };
  try {
    await writeFile(termination, "application message");
    const exited = await instance.readContainerOutcome("id", "web", "web:1", 2, {}, pod());
    assert.equal(exited.state, "terminated");
    assert.equal(exited.exitCode, 42);
    assert.equal(exited.status.containerID, "containerd://id");
    assert.equal(exited.status.stopSignal, "SIGTERM");
    assert.deepEqual(exited.status.state, { terminated: { exitCode: 42, reason: "Error",
      message: "runtime message: application message", containerID: "containerd://id", image: "web:1", imageID: "sha256:image",
      startedAt: "2023-11-14T22:13:20.000Z", finishedAt: "2023-11-14T22:13:21.000Z" } });
    status = { state: "CONTAINER_RUNNING", started_at: "invalid" };
    const running = await instance.readContainerOutcome("id", "web", "web:1", 2, { readinessProbe: {} }, pod());
    assert.equal(running.state, "running");
    assert.equal(running.status.ready, false);
    assert.deepEqual(running.status.state, { running: {} });
    status = { state: "CONTAINER_CREATED" };
    assert.equal((await instance.readContainerOutcome("id", "web", "web:1", 2, {}, pod())).state, "waiting");
    status = undefined;
    assert.equal((await instance.readContainerOutcome("id", "web", "web:1", 2, {}, pod())).state, "waiting");
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test("container outcomes fill missing identity and runtime metadata safely", async () => {
  const directory = await mkdtemp(join(tmpdir(), "pod-outcome-fallbacks-"));
  const termination = join(directory, "termination");
  let status: Record<string, unknown> = {};
  const handlerFeatures = { stopSignals: false };
  const instance = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    podDataDirectory: directory, podLogsDirectory: directory, handlerFeatures,
    cri: { async containerStatus() { return { status }; }, async ensureCompatible() { return { runtime_name: "containerd" }; } },
  }) as unknown as {
    readContainerOutcome(id: string, name: string, image: string, attempt: number, spec: Record<string, unknown>, pod: KubernetesObject):
      Promise<{ state: string; exitCode?: number; status: Record<string, unknown> }>;
  };
  try {
    await writeFile(termination, "fallback termination message");
    status = { state: "CONTAINER_EXITED", image_id: "sha256:image", started_at: "1700000000000000000",
      mounts: [{ container_path: "/dev/termination-log", host_path: termination }] };
    const exited = await instance.readContainerOutcome("id", "web", "web:1", 0,
      { terminationMessagePath: "/dev/termination-log" }, { ...pod(), metadata: {} });
    assert.equal(exited.state, "terminated");
    assert.equal(exited.exitCode, 0);
    assert.equal(exited.status.imageID, "sha256:image");
    assert.equal(exited.status.stopSignal, undefined);
    assert.deepEqual(exited.status.state, { terminated: {
      exitCode: 0, reason: "Completed", message: "fallback termination message", containerID: "containerd://id",
      image: "web:1", imageID: "sha256:image", startedAt: "2023-11-14T22:13:20.000Z",
    } });

    status = { state: "CONTAINER_EXITED", exit_code: 17 };
    const failed = await instance.readContainerOutcome("id", "web", "web:1", 0,
      { terminationMessagePath: "" }, pod());
    assert.deepEqual(failed.status.state, { terminated: {
      exitCode: 17, reason: "Error", message: "", containerID: "containerd://id", image: "web:1", imageID: "",
    } });

    status = { state: 12 };
    assert.equal((await instance.readContainerOutcome("id", "web", "web:1", 0, {}, pod())).state, "waiting");

    handlerFeatures.stopSignals = true;
    status = { state: "CONTAINER_RUNNING", image_id: "sha256:running", started_at: "1700000000000000000",
      stop_signal: "SIGNAL_SIGTERM" };
    const running = await instance.readContainerOutcome("id", "web", "web:1", 0, {}, pod());
    assert.equal(running.state, "running");
    assert.equal(running.status.ready, true);
    assert.equal(running.status.stopSignal, "SIGTERM");
    assert.deepEqual(running.status.state, { running: { startedAt: "2023-11-14T22:13:20.000Z" } });
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test("container outcomes omit out-of-range timestamps and use the CRI ID prefix fallback", async () => {
  const status: Record<string, unknown> = {
    state: "CONTAINER_RUNNING",
    image_ref: "sha256:runtime-image",
    started_at: "90071992547409910000000000",
    finished_at: "-1",
  };
  const instance = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    handlerFeatures: { stopSignals: false },
    cri: {
      async containerStatus() { return { status }; },
      async ensureCompatible() { return { runtime_name: "" }; },
    },
  }) as unknown as {
    readContainerOutcome(id: string, name: string, image: string, attempt: number, spec: Record<string, unknown>, pod: KubernetesObject):
      Promise<{ state: string; status: Record<string, unknown> }>;
  };

  const outcome = await instance.readContainerOutcome("id", "web", "web:1", 0, {}, pod());

  assert.equal(outcome.state, "running");
  assert.equal(outcome.status.containerID, "cri://id");
  assert.equal(outcome.status.imageID, "sha256:runtime-image");
  assert.deepEqual(outcome.status.state, { running: {} });
});
