import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import type { KubernetesObject } from "../src/api/types.js";
import { PodRuntimeReconciler } from "../src/node/pod-runtime-reconciler.js";

type Value = Record<string, unknown>;
type Runtime = {
  initializeUserNamespaces(): Promise<void>;
  requestReconciliation(pod: KubernetesObject, signal?: AbortSignal): void;
  createAndStartContainer(...args: unknown[]): Promise<{ state: string; status: Value }>;
  podWithReportedContainerResources(pod: KubernetesObject): KubernetesObject;
  admitPodResize(pod: KubernetesObject, previousStatus: Value): Promise<Value>;
  stoppedContainerStatuses(pod: KubernetesObject, init: boolean, stopped: Value[], message: string,
    ephemeral?: boolean, fallbackReason?: string): Promise<Value[]>;
  podVolumeHealthStatus(reports: Value, previousStatus: Value): Value[] | undefined;
  evictForNodePressure(pods: KubernetesObject[], resource: "memory" | "nodefs" | "imagefs" | "pid",
    usage: Map<string, { memoryBytes: bigint; imageFilesystemBytes: bigint; nodeFilesystemBytes?: bigint }>,
    processCounts?: Map<string, number>, signal?: AbortSignal): Promise<void>;
  reconcilePod(pod: KubernetesObject, signal?: AbortSignal): Promise<void>;
};

function pod(): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "default", uid: "uid" },
    spec: { containers: [{ name: "app" }] } };
}

test("Pod runtime initializes optional user namespaces", async () => {
  const calls: string[] = [];
  const configured = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    userNamespaces: { async initialize() { calls.push("initialize"); } },
  }) as Runtime;
  await configured.initializeUserNamespaces();
  assert.deepEqual(calls, ["initialize"]);

  const disabled = Object.create(PodRuntimeReconciler.prototype) as Runtime;
  await disabled.initializeUserNamespaces();
  assert.deepEqual(calls, ["initialize"]);
});

test("probe reconciliation uses the active Pod and reports failed work", async (context) => {
  const requested = pod();
  const latest = pod();
  latest.metadata.resourceVersion = "2";
  const seen: KubernetesObject[] = [];
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    activePods: new Map([["uid", latest]]),
    async reconcile(current: KubernetesObject) { seen.push(current); },
  }) as Runtime;
  runtime.requestReconciliation(requested);
  assert.deepEqual(seen, [latest]);

  const withoutUid = pod();
  delete withoutUid.metadata.uid;
  runtime.requestReconciliation(withoutUid);
  assert.equal(seen[1], withoutUid);

  const errors: unknown[][] = [];
  context.mock.method(console, "error", (...values: unknown[]) => { errors.push(values); });
  const failing = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    activePods: new Map(),
    async reconcile() { throw new Error("reconcile failed"); },
  }) as Runtime;
  failing.requestReconciliation(requested);
  await new Promise<void>((resolve) => setImmediate(resolve));
  assert.equal(errors[0]?.[0], "probe-triggered Pod reconciliation failed");
  assert.match(String(errors[0]?.[1]), /reconcile failed/);
});

async function containerRuntime(stopSignals: boolean) {
  const directory = await mkdtemp(join(tmpdir(), "pod-runtime-stop-signal-"));
  const created: Array<{ config: { stop_signal?: string } }> = [];
  const instance = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    podDataDirectory: join(directory, "pods"),
    podLogsDirectory: join(directory, "logs"),
    clusterDomain: "cluster.local",
    handlerFeatures: { stopSignals },
    draPlugins: { containerDevices() { return []; } },
    volumeManager: { async containerSettings() { return { command: [], args: [], envs: [], mounts: [], devices: [] }; } },
    async ensureImageVolumes() { return new Map(); },
    async ensureImageForPod() { return { reference: "sha256:image", runtimeHandler: "" }; },
    recordContainerEvent() {},
    cri: {
      async createContainer(request: { config: { stop_signal?: string } }) { created.push(request); return { container_id: "container" }; },
      async startContainer() {},
      async containerStatus() { return { status: { state: "CONTAINER_RUNNING", image_id: "sha256:image" } }; },
      async ensureCompatible() { return { runtime_name: "containerd" }; },
    },
  }) as Runtime;
  return {
    instance,
    created,
    create: (stopSignal: string) => instance.createAndStartContainer(
      pod(), { name: "app", image: "example/app:v1", lifecycle: { stopSignal } }, "sandbox", {}, "app", "web", "default", "uid",
      "example/app:v1", {}, 0, false, {}, "", undefined, false, [],
    ),
    close: () => rm(directory, { recursive: true, force: true }),
  };
}

test("container stop signals map to CRI values and reject unsupported signals", async () => {
  const enabled = await containerRuntime(true);
  try {
    const result = await enabled.create("SIGUSR1");
    assert.equal(result.state, "running");
    assert.equal(enabled.created[0]?.config.stop_signal, "SIGNAL_SIGUSR1");
    await assert.rejects(enabled.create("SIGUNKNOWN"), /unsupported stop signal/);
    assert.equal(enabled.created.length, 1);
  } finally {
    await enabled.close();
  }

  const disabled = await containerRuntime(false);
  try {
    await disabled.create("SIGUNKNOWN");
    assert.equal(disabled.created[0]?.config.stop_signal, undefined);
  } finally {
    await disabled.close();
  }
});

test("reported container resources preserve allocated requests and init containers", () => {
  const runtime = Object.create(PodRuntimeReconciler.prototype) as Runtime;
  const original: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "web" },
    spec: { containers: [
      { name: "reported", resources: { requests: { cpu: "1" }, limits: { cpu: "2" } } },
      { name: "allocated", resources: { limits: { memory: "2Gi" } } },
      { name: "desired", resources: { requests: { cpu: "500m" } } },
      null,
    ], initContainers: [{ name: "init", resources: { limits: { memory: "1Gi" } } }] },
    status: { containerStatuses: [
      { name: "reported", resources: { requests: { cpu: "1500m" } } },
      { name: "allocated", allocatedResources: { cpu: "2" } },
    ], initContainerStatuses: [{ name: "init", allocatedResources: { memory: "1Gi" } }] } };
  const result = runtime.podWithReportedContainerResources(original);
  const containers = result.spec?.containers as Array<Record<string, unknown> | null>;
  assert.deepEqual((containers[0]?.resources as Value), { requests: { cpu: "1500m" } });
  assert.deepEqual((containers[1]?.resources as Value), { limits: { memory: "2Gi" }, requests: { cpu: "2" } });
  assert.deepEqual(containers[2]?.resources, { requests: { cpu: "500m" } });
  assert.equal(containers[3], null);
  assert.deepEqual((result.spec?.initContainers as Array<Value>)[0]?.resources,
    { limits: { memory: "1Gi" }, requests: { memory: "1Gi" } });
  assert.deepEqual(original.spec?.containers && (original.spec.containers as Array<Value>)[0]?.resources,
    { requests: { cpu: "1" }, limits: { cpu: "2" } });
});

test("resize admission rejects static-manager resizes for Guaranteed Pods", async () => {
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    cpuManager: {},
    podHasResizeRequest: () => true,
  }) as Runtime;
  const guaranteed = pod();
  guaranteed.spec = { containers: [{ name: "app", resources: {
    requests: { cpu: "1", memory: "1Gi" }, limits: { cpu: "1", memory: "1Gi" },
  } }] };
  assert.deepEqual(await runtime.admitPodResize(guaranteed, {}), {
    changed: true,
    admitted: false,
    reason: "Infeasible",
    message: "In-place resize is unavailable for Guaranteed Pods with a static resource manager policy",
  });
});

test("stopped container status reconstruction chooses recent CRI state and falls back to status", async () => {
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    async readContainerOutcome(id: string) {
      if (id.startsWith("error")) throw new Error("CRI state unavailable");
      return { state: "terminated", exitCode: 0, status: { name: "app", containerID: id } };
    },
  }) as Runtime;
  const object: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "default", uid: "uid" },
    spec: { containers: [
      { name: "app", image: "example/app" }, { name: "error-without-status" }, { name: "error-with-status" },
      { name: "terminated" }, { name: "running" }, { name: "waiting" }, { name: "absent" }, { name: 7 },
    ] },
    status: { containerStatuses: [
      { name: "error-with-status", state: {} },
      { name: "terminated", state: { terminated: { exitCode: "0" } } },
      { name: "running", containerID: "old-running", state: { running: { startedAt: "2026-12-20T12:00:00Z" } } },
      { name: "waiting", state: { waiting: { reason: "ContainerCreating" } } },
    ] } };
  const stopped = [
    { id: "app-old", created_at: "10", labels: { "io.kubernetes.container.name": "app" } },
    { id: "app-new", created_at: "20", labels: { "io.kubernetes.container.name": "app" } },
    { id: "error-no-status", created_at: "8", metadata: { name: "error-without-status" } },
    { id: "error-old-status", created_at: "9", labels: { "io.kubernetes.container.name": "error-with-status" } },
  ];
  const statuses = await runtime.stoppedContainerStatuses(object, false, stopped, "Pod was evicted", false, "Evicted");
  assert.deepEqual(statuses.map((entry) => entry.name), ["app", "error-with-status", "terminated", "running", "waiting"]);
  assert.equal(statuses[0]?.containerID, "app-new");
  assert.deepEqual(statuses.find((entry) => entry.name === "terminated")?.state, { terminated: { exitCode: "0" } });
  const running = statuses.find((entry) => entry.name === "running")?.state as Value;
  assert.equal((running.terminated as Value).exitCode, 137);
  assert.equal((running.terminated as Value).reason, "Evicted");
  assert.equal(statuses.find((entry) => entry.name === "waiting")?.ready, false);
});

test("volume health status retains supported reports and skips unknown data", () => {
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, { csiVolumeHealthEnabled: true }) as Runtime;
  const oldTime = "2026-12-19T10:00:00Z";
  const conditions = [{ status: "Healthy", reason: "ok" }];
  const reports: Value = {
    mountedNames: new Set(["updated", "supported", "unknown-driver", "unsupported", "new-without-health"]),
    healthUpdatedNames: new Set(["updated"]),
    health: new Map([["updated", conditions]]),
    healthSupportedNames: new Set(["supported"]),
    driverKnownNames: new Set(["supported", "unsupported"]),
  };
  const previous: Value = { volumeHealth: [
    { name: "updated", healthConditions: conditions, lastTransitionTime: oldTime },
    { name: "supported", healthConditions: conditions, lastTransitionTime: oldTime },
    { name: "unknown-driver", healthConditions: conditions, lastTransitionTime: oldTime },
    { name: "unsupported", healthConditions: conditions, lastTransitionTime: oldTime },
  ] };
  const result = runtime.podVolumeHealthStatus(reports, previous)!;
  assert.deepEqual(result.map((entry) => entry.name), ["updated", "supported", "unknown-driver"]);
  assert.ok(result.every((entry) => entry.lastTransitionTime === oldTime));
  const disabled = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, { csiVolumeHealthEnabled: false }) as Runtime;
  assert.equal(disabled.podVolumeHealthStatus(reports, previous), undefined);
});

test("node pressure eviction ranks memory use and process counts", async () => {
  const evicted: string[] = [];
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    nodeName: "worker",
    evictionsInProgress: new Set<string>(),
    evictedPods: new Set<string>(),
    async evictPod(current: KubernetesObject, message: string) {
      evicted.push(String(current.metadata.uid) + ":" + message);
    },
  }) as Runtime;
  const makePod = (uid: string, request: string, priority = 0): KubernetesObject => ({
    apiVersion: "v1", kind: "Pod", metadata: { name: uid, namespace: "default", uid },
    spec: { nodeName: "worker", priority, containers: [{ name: "app", resources: { requests: { memory: request } } }] },
    status: { phase: "Running" },
  });
  const p1 = makePod("p1", "200", 0), p2 = makePod("p2", "100", 0), p3 = makePod("p3", "100", 1), p4 = makePod("p4", "100", 0);
  const usage = new Map([
    ["p1", { memoryBytes: 700n, imageFilesystemBytes: 0n, nodeFilesystemBytes: 0n }],
    ["p2", { memoryBytes: 600n, imageFilesystemBytes: 0n, nodeFilesystemBytes: 0n }],
    ["p3", { memoryBytes: 500n, imageFilesystemBytes: 0n, nodeFilesystemBytes: 0n }],
    ["p4", { memoryBytes: 50n, imageFilesystemBytes: 0n, nodeFilesystemBytes: 0n }],
  ]);
  await runtime.evictForNodePressure([p1, p2, p3, p4], "memory", usage);
  assert.equal(evicted.length, 1);
  assert.match(evicted[0]!, /^p1:The node was low on resource: memory/);

  const byCount = [makePod("low", "100"), makePod("high", "100")];
  await runtime.evictForNodePressure(byCount, "pid", new Map(), new Map([["low", 2], ["high", 12]]));
  assert.match(evicted[1]!, /^high:The node was low on resource: process ID capacity/);
  await runtime.evictForNodePressure(byCount, "pid", new Map(), new Map([["low", 2]]));
  assert.match(evicted[2]!, /^high:The node was low on resource: process ID capacity/);
  await runtime.evictForNodePressure(byCount, "nodefs", new Map([
    ["low", { memoryBytes: 0n, imageFilesystemBytes: 0n, nodeFilesystemBytes: 200n }],
    ["high", { memoryBytes: 0n, imageFilesystemBytes: 0n, nodeFilesystemBytes: 500n }],
  ]));
  assert.match(evicted[3]!, /^high:The node was low on resource: ephemeral-storage/);
  await runtime.evictForNodePressure(byCount, "imagefs", new Map([
    ["low", { memoryBytes: 0n, imageFilesystemBytes: 200n }],
    ["high", { memoryBytes: 0n, imageFilesystemBytes: 500n }],
  ]));
  assert.match(evicted[4]!, /^high:The node was low on resource: ephemeral-storage/);

  const priorCalls = evicted.length;
  await runtime.evictForNodePressure(byCount, "memory", new Map(), new Map(), AbortSignal.abort());
  assert.equal(evicted.length, priorCalls);
});

test("pod reconciliation reports unsupported volume features and resumes restart-all requests", async () => {
  const failedStatuses: Value[] = [], warnings: string[] = [], terminations: string[] = [];
  const unsupportedRuntime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    nodeName: "worker",
    retryStates: new Map(),
    deadlineExceededPods: new Set(),
    sysctlAllowlist: { forbidden: () => undefined },
    volumeBindMountOptions: true,
    hostIp: "192.0.2.20",
    draPlugins: { async preparePod() { assert.fail("unsupported features must short-circuit before DRA preparation"); } },
    async mountCapabilities() { return { mountOptions: false }; },
    async terminatePod(uid: string) { terminations.push(uid); },
    recordPodWarningEvent(_pod: KubernetesObject, reason: string) { warnings.push(reason); },
    podConditions() { return []; },
    async writeStatus(_pod: KubernetesObject, status: Value) { failedStatuses.push(status); },
  }) as Runtime;
  const unsupported = pod();
  unsupported.spec = { nodeName: "worker", containers: [{ name: "app", volumeMounts: [{
    name: "data", mountPath: "/data", bindMountOptions: ["ro"],
  }] }] };
  await unsupportedRuntime.reconcilePod(unsupported);
  assert.deepEqual(terminations, ["uid"]);
  assert.deepEqual(warnings, ["PodFeatureUnsupported"]);
  assert.equal(failedStatuses[0]?.reason, "PodFeatureUnsupported");
  assert.equal(failedStatuses[0]?.hostIP, "192.0.2.20");

  const restarts: string[] = [];
  const restartRuntime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    nodeName: "worker",
    retryStates: new Map(),
    deadlineExceededPods: new Set(),
    sysctlAllowlist: { forbidden: () => undefined },
    volumeBindMountOptions: false,
    draPlugins: { async preparePod() {} },
    async preparePodSandbox() { return {
      sandbox: { id: "sandbox", config: {} }, podIp: "10.0.0.2", preparedVolumes: {}, baseStatus: {},
    }; },
    async restartAllContainers(_current: KubernetesObject, sandboxId: string) { restarts.push(sandboxId); },
  }) as Runtime;
  const restarting = pod();
  restarting.spec = { nodeName: "worker", containers: [{ name: "app" }] };
  restarting.status = { conditions: [{ type: "AllContainersRestarting", status: "True" }] };
  await restartRuntime.reconcilePod(restarting);
  assert.deepEqual(restarts, ["sandbox"]);
});
