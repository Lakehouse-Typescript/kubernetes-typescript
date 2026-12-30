import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import { KubernetesApiError } from "../../../src/node/kubernetes-api-client.js";
import { PodRuntimeReconciler } from "../../../src/node/pod-runtime-reconciler.js";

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
  }) as unknown as Runtime;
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
    stoppingPods: new Set(),
    activePods: new Map([["uid", latest]]),
    async reconcile(current: KubernetesObject) { seen.push(current); },
  }) as unknown as Runtime;
  runtime.requestReconciliation(requested);
  assert.deepEqual(seen, [latest]);

  const gone = pod();
  gone.metadata.uid = "gone";
  runtime.requestReconciliation(gone);
  assert.deepEqual(seen, [latest], "a Pod that this node no longer runs must not start again");

  const errors: unknown[][] = [];
  context.mock.method(console, "error", (...values: unknown[]) => { errors.push(values); });
  const failing = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    stoppingPods: new Set(),
    activePods: new Map([["uid", latest]]),
    async reconcile() { throw new Error("reconcile failed"); },
  }) as unknown as Runtime;
  failing.requestReconciliation(requested);
  await new Promise<void>((resolve) => setImmediate(resolve));
  assert.equal(errors[0]?.[0], "Requested Pod reconciliation failed");
  assert.match(String(errors[0]?.[1]), /reconcile failed/);
});

test("deleted Pod cleanup failures are logged for retry", async (context) => {
  const errors: unknown[][] = [];
  context.mock.method(console, "error", (...values: unknown[]) => { errors.push(values); });
  const current = pod();
  current.spec = { nodeName: "node-1", containers: [{ name: "app" }] };
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    stoppingPods: new Set(),
    nodeName: "node-1", activePods: new Map([["uid", current]]), retiredPods: new Map(), retirements: new Map(),
    deadlineExceededPods: new Set(), evictionsInProgress: new Set(), shutdownPodStatuses: new Map(), evictedPods: new Set(),
    admissionRejections: new Map(), pendingPods: new Map(), reconciliations: new Map(), reconciliationControllers: new Map(),
    hostIp: "192.0.2.1", hostIps: ["192.0.2.1"], podQosOptions: {},
    withResourceHealth(_pod: KubernetesObject, status: Value) { return status; },
    api: { async patchStatus() { throw new KubernetesApiError(404, "NotFound", "Pod disappeared"); } },
    async reconcilePod(pod: KubernetesObject, signal?: AbortSignal) {
      await writeStatus.call(runtime, pod, { ...pod.status }, signal);
    },
    async retirePod() { throw new Error("container cleanup unavailable"); },
  }) as unknown as PodRuntimeReconciler;
  const writeStatus = (PodRuntimeReconciler.prototype as unknown as {
    writeStatus(pod: KubernetesObject, status: Value, signal?: AbortSignal): Promise<void>;
  }).writeStatus;
  const internal = runtime as unknown as { requestReconciliation(pod: KubernetesObject): void };

  internal.requestReconciliation(current);
  await new Promise<void>((resolve) => setImmediate(resolve));

  assert.equal(errors[0]?.[0], "Deleted Pod runtime cleanup will retry during resync");
  assert.match(String(errors[0]?.[1]), /container cleanup unavailable/);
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
  }) as unknown as Runtime;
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
  }) as unknown as Runtime;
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
  }) as unknown as Runtime;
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
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, { csiVolumeHealthEnabled: true }) as unknown as Runtime;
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
  const disabled = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, { csiVolumeHealthEnabled: false }) as unknown as Runtime;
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
  }) as unknown as Runtime;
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

  const podLevelRequest = makePod("pod-level-request", "0");
  podLevelRequest.spec = { ...podLevelRequest.spec, containers: [{ name: "app" }], resources: { requests: { memory: "200" } } };
  const containerRequest = makePod("container-request", "100");
  await runtime.evictForNodePressure([podLevelRequest, containerRequest], "memory", new Map([
    ["pod-level-request", { memoryBytes: 150n, imageFilesystemBytes: 0n }],
    ["container-request", { memoryBytes: 120n, imageFilesystemBytes: 0n }],
  ]));
  assert.match(evicted[1]!, /^container-request:The node was low on resource: memory/);

  const byCount = [makePod("low", "100"), makePod("high", "100")];
  await runtime.evictForNodePressure(byCount, "pid", new Map(), new Map([["low", 2], ["high", 12]]));
  assert.match(evicted[2]!, /^high:The node was low on resource: process ID capacity/);
  await runtime.evictForNodePressure(byCount, "pid", new Map(), new Map([["low", 2]]));
  assert.match(evicted[3]!, /^high:The node was low on resource: process ID capacity/);
  await runtime.evictForNodePressure(byCount, "nodefs", new Map([
    ["low", { memoryBytes: 0n, imageFilesystemBytes: 0n, nodeFilesystemBytes: 200n }],
    ["high", { memoryBytes: 0n, imageFilesystemBytes: 0n, nodeFilesystemBytes: 500n }],
  ]));
  assert.match(evicted[4]!, /^high:The node was low on resource: ephemeral-storage/);
  await runtime.evictForNodePressure(byCount, "imagefs", new Map([
    ["low", { memoryBytes: 0n, imageFilesystemBytes: 200n }],
    ["high", { memoryBytes: 0n, imageFilesystemBytes: 500n }],
  ]));
  assert.match(evicted[5]!, /^high:The node was low on resource: ephemeral-storage/);

  const priorCalls = evicted.length;
  await runtime.evictForNodePressure(byCount, "memory", new Map(), new Map(), AbortSignal.abort());
  assert.equal(evicted.length, priorCalls);
});

test("node pressure accounts for init container peaks and Pod overhead", async () => {
  const evicted: string[] = [];
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    nodeName: "worker",
    evictionsInProgress: new Set<string>(),
    evictedPods: new Set<string>(),
    async evictPod(current: KubernetesObject) { evicted.push(String(current.metadata.uid)); },
  }) as unknown as Runtime;
  const initHeavy: KubernetesObject = {
    apiVersion: "v1", kind: "Pod", metadata: { name: "init-heavy", uid: "init-heavy" },
    spec: {
      nodeName: "worker",
      containers: [
        { name: "app", resources: { requests: { memory: "100" } } },
        { name: "no-resources" },
      ],
      initContainers: [
        { name: "sidecar", restartPolicy: "Always", resources: { requests: { memory: "20" } } },
        { name: "setup", resources: { requests: { memory: "200" } } },
        { name: "no-resources" },
      ],
      overhead: { memory: "10" },
    },
  };
  const applicationHeavy: KubernetesObject = {
    apiVersion: "v1", kind: "Pod", metadata: { name: "application-heavy", uid: "application-heavy" },
    spec: {
      nodeName: "worker",
      containers: [{ name: "app", resources: { requests: { memory: "150" } } }],
      overhead: { memory: "10" },
    },
  };

  await runtime.evictForNodePressure([initHeavy, applicationHeavy], "memory", new Map([
    ["init-heavy", { memoryBytes: 200n, imageFilesystemBytes: 0n }],
    ["application-heavy", { memoryBytes: 180n, imageFilesystemBytes: 0n }],
  ]));

  assert.deepEqual(evicted, ["application-heavy"]);
});

test("node pressure leaves critical, terminating, retired, and ineligible Pods untouched", async () => {
  const evicted: string[] = [];
  const inProgress = new Set(["in-progress"]);
  const alreadyEvicted = new Set(["already-evicted"]);
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    nodeName: "worker",
    evictionsInProgress: inProgress,
    evictedPods: alreadyEvicted,
    async evictPod(current: KubernetesObject) { evicted.push(String(current.metadata.uid)); },
  }) as unknown as Runtime;
  const makePod = (uid: string, overrides: Partial<KubernetesObject> = {}): KubernetesObject => ({
    apiVersion: "v1", kind: "Pod", metadata: { name: uid, namespace: "default", uid },
    spec: { nodeName: "worker", priority: 0, containers: [{ name: "app" }] },
    status: { phase: "Running" },
    ...overrides,
  });
  const critical = makePod("critical", { spec: { nodeName: "worker", priority: 2_000_000_000 } });
  const terminating = makePod("terminating", { metadata: {
    name: "terminating", namespace: "default", uid: "terminating", deletionTimestamp: "2026-12-22T00:00:00Z",
  } });
  const succeeded = makePod("succeeded", { status: { phase: "Succeeded" } });
  const failed = makePod("failed", { status: { phase: "Failed" } });
  const elsewhere = makePod("elsewhere", { spec: { nodeName: "other", containers: [{ name: "app" }] } });
  const missingUid = makePod("missing-uid", { metadata: { name: "missing-uid", namespace: "default" } });

  await runtime.evictForNodePressure([
    critical,
    terminating,
    succeeded,
    failed,
    elsewhere,
    missingUid,
    makePod("already-evicted"),
    makePod("in-progress"),
  ], "memory", new Map());

  assert.deepEqual(evicted, []);
});

test("eviction ignores a Pod without a runtime identity", async () => {
  const runtime = Object.create(PodRuntimeReconciler.prototype) as unknown as {
    evictPod(current: KubernetesObject, message: string): Promise<void>;
  };
  const incomplete: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "missing-uid", namespace: "default" } };

  await runtime.evictPod(incomplete, "node pressure");
});

test("node pressure orders missing samples, malformed priorities, and equal-request usage", async () => {
  const evicted: string[] = [];
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    nodeName: "worker",
    evictionsInProgress: new Set<string>(),
    evictedPods: new Set<string>(),
    async evictPod(current: KubernetesObject) { evicted.push(String(current.metadata.uid)); },
  }) as unknown as Runtime;
  const makePod = (uid: string, priority: unknown = 0, withStatus = true): KubernetesObject => ({
    apiVersion: "v1", kind: "Pod", metadata: { name: uid, namespace: "default", uid },
    spec: { nodeName: "worker", priority, containers: [{ name: "app", resources: { requests: { memory: "100" } } }] },
    ...(withStatus ? { status: { phase: "Running" } } : {}),
  });
  const usage = (bytes: bigint) => ({ memoryBytes: bytes, imageFilesystemBytes: 0n, nodeFilesystemBytes: 0n });

  const missingSample = makePod("missing-sample", 0, false);
  const sampled = makePod("sampled");
  await runtime.evictForNodePressure([sampled, missingSample], "memory", new Map([["sampled", usage(200n)]]));
  assert.equal(evicted.at(-1), "missing-sample");
  await runtime.evictForNodePressure([missingSample, sampled], "memory", new Map([["sampled", usage(200n)]]));
  assert.equal(evicted.at(-1), "missing-sample");

  const noSampleA = makePod("no-sample-a");
  const noSampleB = makePod("no-sample-b");
  await runtime.evictForNodePressure([noSampleA, noSampleB], "memory", new Map());
  assert.equal(evicted.at(-1), "no-sample-a");

  const malformedPriority = makePod("malformed-priority", "invalid");
  const higherPriority = makePod("higher-priority", 1);
  await runtime.evictForNodePressure([higherPriority, malformedPriority], "memory", new Map([
    ["malformed-priority", usage(200n)],
    ["higher-priority", usage(200n)],
  ]));
  assert.equal(evicted.at(-1), "malformed-priority");

  const lowPriority = makePod("low-priority", 0);
  const highPriority = makePod("high-priority", 1);
  await runtime.evictForNodePressure([highPriority, lowPriority], "pid", new Map(), new Map([
    ["low-priority", 1],
    ["high-priority", 20],
  ]));
  assert.equal(evicted.at(-1), "low-priority");

  const unknownCountA = makePod("unknown-count-a");
  const unknownCountB = makePod("unknown-count-b");
  const knownCount = makePod("known-count");
  await runtime.evictForNodePressure([unknownCountA, unknownCountB], "pid", new Map(), new Map());
  assert.equal(evicted.at(-1), "unknown-count-a");
  await runtime.evictForNodePressure([knownCount, unknownCountA], "pid", new Map(), new Map([["known-count", 5]]));
  assert.equal(evicted.at(-1), "unknown-count-a");
  await runtime.evictForNodePressure([unknownCountA, knownCount], "pid", new Map(), new Map([["known-count", 5]]));
  assert.equal(evicted.at(-1), "unknown-count-a");

  const belowRequest = makePod("below-request");
  const aboveRequest = makePod("above-request");
  const thresholdUsage = new Map([["below-request", usage(50n)], ["above-request", usage(150n)]]);
  await runtime.evictForNodePressure([belowRequest, aboveRequest], "memory", thresholdUsage);
  assert.equal(evicted.at(-1), "above-request");
  await runtime.evictForNodePressure([aboveRequest, belowRequest], "memory", thresholdUsage);
  assert.equal(evicted.at(-1), "above-request");

  const smallerSurplus = makePod("smaller-surplus");
  const largerSurplus = makePod("larger-surplus");
  const surplusUsage = new Map([["smaller-surplus", usage(200n)], ["larger-surplus", usage(300n)]]);
  await runtime.evictForNodePressure([smallerSurplus, largerSurplus], "memory", surplusUsage);
  assert.equal(evicted.at(-1), "larger-surplus");
  await runtime.evictForNodePressure([largerSurplus, smallerSurplus], "memory", surplusUsage);
  assert.equal(evicted.at(-1), "larger-surplus");

  const missingSpec = makePod("missing-spec");
  delete missingSpec.spec;
  const priorCalls = evicted.length;
  await runtime.evictForNodePressure([missingSpec], "memory", new Map());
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
  }) as unknown as Runtime;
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
  }) as unknown as Runtime;
  const restarting = pod();
  restarting.spec = { nodeName: "worker", containers: [{ name: "app" }] };
  restarting.status = { conditions: [{ type: "AllContainersRestarting", status: "True" }] };
  await restartRuntime.reconcilePod(restarting);
  assert.deepEqual(restarts, ["sandbox"]);
});

test("runtime class, DNS and image inspection errors are reported with their context", async () => {
  const warnings: Array<{ reason: string; message: string }> = [];
  let runtimeClass: unknown = {};
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    runtimeClassInImage: false,
    api: { async get() { return runtimeClass; } },
    cri: { async imageStatus() { throw new Error("image inspection unavailable"); } },
    recordPodWarningEvent(_pod: KubernetesObject, reason: string, message: string) { warnings.push({ reason, message }); },
  }) as unknown as {
    runtimeHandlerForPod(spec: Value): Promise<string>;
    ensureImageForPod(pod: KubernetesObject, image: string, policy: string, sandboxConfig: Value, signal?: AbortSignal):
      Promise<{ reason?: string; message?: string }>;
  };
  await assert.rejects(runtime.runtimeHandlerForPod({ runtimeClassName: "isolated" }), /does not define a CRI handler/);
  runtimeClass = { handler: "isolated" };
  assert.equal(await runtime.runtimeHandlerForPod({ runtimeClassName: "isolated" }), "isolated");

  const current = pod();
  const resolution = await runtime.ensureImageForPod(current, "registry.example/app:v1", "IfNotPresent", {});
  assert.deepEqual(resolution, { reason: "ErrImageInspect", message: "image inspection unavailable" });
  assert.deepEqual(warnings, [{ reason: "InspectFailed", message: "image inspection unavailable" }]);
  await assert.rejects(runtime.ensureImageForPod(current, "registry.example/app:v1", "IfNotPresent", {}, AbortSignal.abort()),
    /image inspection unavailable/);

  const dns = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    resolvConf: join(tmpdir(), "kubernetes-typescript-missing-resolver-config-" + process.pid),
  }) as unknown as { podDnsConfig(spec: Value, namespace: string): unknown };
  assert.throws(() => dns.podDnsConfig({}, "default"), /Could not load node resolver configuration/);
});

test("image volume status and rejected Pod events keep status reporting bounded", async (context) => {
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    imageVolumeWithDigest: false,
  }) as unknown as {
    withVolumeMountStatus(outcome: { status: Value }, container: Value, prepared: {
      imageSpecs: Map<string, { image?: string }>;
      recursiveReadOnlySupported: boolean;
    }): { status: Value };
    recordPodEvent(pod: KubernetesObject, type: "Normal" | "Warning", reason: string, message: string): void;
  };
  const status = runtime.withVolumeMountStatus({ status: { containerID: "runtime-id" } }, {
    volumeMounts: [{ name: "image", mountPath: "/image", readOnly: true, recursiveReadOnly: "Enabled" }],
  }, { imageSpecs: new Map([["image", { image: "registry.example/image@sha256:digest" }]]), recursiveReadOnlySupported: true });
  assert.deepEqual(status.status.volumeMounts, [{ name: "image", mountPath: "/image", readOnly: true,
    recursiveReadOnly: "Enabled" }]);

  const errors: unknown[][] = [];
  context.mock.method(console, "error", (...values: unknown[]) => { errors.push(values); });
  Object.assign(runtime, { podEvents: { normal() { return Promise.reject(new Error("event store unavailable")); } } });
  runtime.recordPodEvent(pod(), "Normal", "Started", "container started");
  await new Promise<void>((resolve) => setImmediate(resolve));
  assert.equal(errors[0]?.[0], "Pod default/web event could not be recorded");
  assert.match(String(errors[0]?.[1]), /event store unavailable/);
});

test("eviction event write failures do not block Pod reconciliation", async (context) => {
  const errors: unknown[][] = [];
  context.mock.method(console, "error", (...values: unknown[]) => { errors.push(values); });
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    nodeName: "worker",
    api: { async create() { throw new Error("event API unavailable"); } },
  }) as unknown as { recordEvictionEvent(pod: KubernetesObject, message: string): Promise<void> };
  await runtime.recordEvictionEvent(pod(), "memory pressure");
  assert.equal(errors[0]?.[0], "Pod default/web eviction event could not be recorded");
  assert.match(String(errors[0]?.[1]), /event API unavailable/);
});

test("init and application container reconciliation propagate restart-all requests", async () => {
  const restarts: string[] = [];
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    async ensureContainer(_pod: KubernetesObject, container: Value) {
      return { state: "running", status: { name: container.name, resources: {}, allocatedResources: {} } };
    },
    withVolumeMountStatus(outcome: Value) { return outcome; },
    async applyProbes(_pod: KubernetesObject, _container: Value, outcome: Value) {
      return { ...outcome, restartAllRequested: true };
    },
    async restartAllContainers(_pod: KubernetesObject, sandboxId: string) { restarts.push(sandboxId); },
  }) as unknown as {
    reconcileInitContainers(context: Value): Promise<{ complete: boolean }>;
    reconcileApplicationContainers(context: Value, containers: Value[], restartRequested: boolean): Promise<{ complete: boolean }>;
  };
  const context: Value = {
    pod: pod(), spec: { containers: [{ name: "app" }], restartPolicy: "Always" }, previousStatus: {}, baseStatus: {},
    sandbox: { id: "sandbox", config: {} }, name: "web", namespace: "default", uid: "uid", podIp: "10.0.0.2",
    preparedVolumes: { imageSpecs: new Map(), recursiveReadOnlySupported: false }, resizeAdmission: { admitted: true },
    initContainers: [{ name: "init", image: "example/init" }],
  };
  assert.equal((await runtime.reconcileInitContainers(context)).complete, false);
  assert.equal((await runtime.reconcileApplicationContainers(context, [{ name: "app", image: "example/app" }], false)).complete, false);
  assert.deepEqual(restarts, ["sandbox", "sandbox"]);
});

test("host-network sandbox preparation preserves the Pod's assigned addresses", async () => {
  const directory = await mkdtemp(join(tmpdir(), "pod-runtime-host-network-"));
  let volumeOptions: Value | undefined;
  const preparedVolumes = { volumes: new Map(), imageSpecs: new Map(), recursiveReadOnlySupported: false };
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    podDataDirectory: join(directory, "pods"),
    hostIp: "192.0.2.10",
    hostIps: ["192.0.2.10", "2001:db8::10"],
    volumeSetupFailures: new Set(),
    cri: { async podSandboxStatus() { return { status: { network: { ip: "10.0.0.2" } } }; } },
    async ensureSandbox() { return { id: "sandbox", config: {} }; },
    buildSandboxConfig() { return {}; },
    volumeManager: { async prepare(_pod: KubernetesObject, _signal: AbortSignal | undefined, options: Value) {
      volumeOptions = options;
      return preparedVolumes;
    } },
  }) as unknown as {
    preparePodSandbox(pod: KubernetesObject, spec: Value, uid: string, namespace: string, name: string, previousStatus: Value):
      Promise<{ podIp: string | undefined; baseStatus: Value }>;
  };
  const current = pod();
  current.spec = { hostNetwork: true, containers: [{ name: "app" }] };
  try {
    const result = await runtime.preparePodSandbox(current, current.spec, "uid", "default", "web", {
      podIP: "198.51.100.20", podIPs: [{ ip: "198.51.100.20" }, { ip: "2001:db8::20" }],
    });
    assert.equal(result.podIp, "198.51.100.20");
    assert.deepEqual(result.baseStatus.podIPs, [{ ip: "198.51.100.20" }, { ip: "2001:db8::20" }]);
    assert.equal(volumeOptions?.hostIP, "192.0.2.10");
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});
