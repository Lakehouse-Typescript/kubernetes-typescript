import assert from "node:assert/strict";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import { KubernetesApiError } from "../../../src/node/kubernetes-api-client.js";
import { PodRuntimeReconciler } from "../../../src/node/pod-runtime-reconciler.js";

type Value = Record<string, unknown>;

const nameLabel = "io.kubernetes.container.name";
const typeLabel = "io.kubernetes.container.type";
const restartLabel = "io.kubernetes.container.restart-policy";
const indexLabel = "io.kubernetes.container.init-index";

function fixture() {
  const current: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "default", uid: "uid" },
    spec: { nodeName: "node", terminationGracePeriodSeconds: 20,
      initContainers: [{ name: "first", restartPolicy: "Always" }, { name: "second", restartPolicy: "Always" }],
      containers: [{ name: "app" }] },
    status: { phase: "Running", podIP: "10.0.0.2", conditions: [{ type: "Initialized", status: "True" }],
      initContainerStatuses: ["first", "second"].map((name) => ({ name, state: { running: {} } })),
      containerStatuses: [{ name: "app", containerID: "runtime://app", state: { running: {} } }] } };
  const calls: string[] = [], statuses: Array<Record<string, unknown>> = [], events: Array<Record<string, unknown>> = [];
  const containers = [
    { id: "first", state: "CONTAINER_RUNNING", labels: { [nameLabel]: "first", [typeLabel]: "init", [restartLabel]: "Always", [indexLabel]: "0" } },
    { id: "app", state: "CONTAINER_RUNNING", labels: { [nameLabel]: "app" } },
    { id: "second", state: "CONTAINER_RUNNING", labels: { [nameLabel]: "second", [typeLabel]: "init", [restartLabel]: "Always", [indexLabel]: "1" } },
  ];
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    stoppingPods: new Set(),
    nodeName: "node", activePods: new Map([["uid", current]]), reconciliations: new Map(), pendingPods: new Map(),
    retirements: new Map(), retiredPods: new Map(), shutdownPodStatuses: new Map(), deadlineExceededPods: new Set(),
    evictionsInProgress: new Set(), evictedPods: new Set(),
    retryStates: new Map(),
    csiVolumeReportsByPod: new Map(), volumeSetupFailures: new Map(), probeStates: new Map(), resourceManagerOperations: Promise.resolve(),
    api: { async get() { return current; }, async create(_path: string, event: Record<string, unknown>) { events.push(event); } },
    cri: {
      async listPodSandboxes() { return { items: [{ id: "sandbox" }] }; },
      async podSandboxStatus() { return { status: { network: { ip: "10.0.0.2" } } }; },
      async listContainers() { return { containers }; },
      async stopContainer(request: { container_id: string }) { calls.push("stop:" + request.container_id); },
      async removeContainer(request: { container_id: string }) { calls.push("remove:" + request.container_id); },
      async stopPodSandbox() { calls.push("stop:sandbox"); },
      async removePodSandbox() { calls.push("remove:sandbox"); },
    },
    async readContainerOutcome() { throw new Error("runtime status unavailable"); },
    async writeStatus(_pod: KubernetesObject, status: Record<string, unknown>) { statuses.push(status); },
    networkPolicy: { async releasePod() { calls.push("release:network"); } },
    volumeManager: { async cleanupPod() { calls.push("cleanup:volumes"); } },
    draPlugins: { async unpreparePod() { calls.push("cleanup:dra"); } },
    imagePullCoordinator: { clearPod() { calls.push("cleanup:images"); } },
  }) as unknown as PodRuntimeReconciler;
  return { runtime, current, calls, statuses, events };
}

test("eviction records a failed status and stops sidecars in reverse order", async () => {
  const { runtime, current, calls, statuses, events } = fixture();
  await runtime.evictPod(current, "memory pressure");
  assert.deepEqual(calls.slice(0, 3), ["stop:app", "stop:second", "stop:first"]);
  assert.deepEqual(calls.slice(-5), ["remove:sandbox", "release:network", "cleanup:volumes", "cleanup:dra", "cleanup:images"]);
  assert.equal(events[0]?.reason, "Evicted");
  const status = statuses[0]!;
  assert.equal(status.phase, "Failed");
  assert.equal(status.reason, "Evicted");
  assert.equal((status.conditions as Array<{ type: string; status: string }>).find((entry) => entry.type === "DisruptionTarget")?.status, "True");
  assert.equal(((status.containerStatuses as Array<{ state: { terminated: { exitCode: number } } }>)[0]?.state.terminated.exitCode), 137);
  await runtime.evictPod(current, "duplicate");
  assert.equal(statuses.length, 1);
  const terminated: string[] = [];
  Object.assign(runtime, { async terminatePod(uid: string) { terminated.push(uid); } });
  await runtime.reconcile(current);
  assert.deepEqual(terminated, ["uid"]);
});

test("eviction retires a Pod when its status update reports that it disappeared", async () => {
  const { runtime, current } = fixture();
  const retired = (runtime as unknown as { retiredPods: Map<string, number> }).retiredPods;
  const evicted = (runtime as unknown as { evictedPods: Set<string> }).evictedPods;
  const writeStatus = (PodRuntimeReconciler.prototype as unknown as {
    writeStatus(pod: KubernetesObject, status: Value, signal?: AbortSignal): Promise<void>;
  }).writeStatus;
  Object.assign(runtime, {
    hostIp: "192.0.2.1", hostIps: ["192.0.2.1"], podQosOptions: {},
    withResourceHealth(_pod: KubernetesObject, status: Value) { return status; },
    async stoppedContainerStatuses() { return []; },
    async terminatePod(_uid: string, _grace: number, afterStop?: (stopped: Value[]) => Promise<void>) {
      await afterStop?.([]);
    },
    api: {
      async get() { return current; },
      async create() {},
      async patchStatus() { throw new KubernetesApiError(404, "NotFound", "Pod disappeared"); },
    },
    writeStatus(pod: KubernetesObject, status: Value, signal?: AbortSignal) {
      return writeStatus.call(runtime, pod, status, signal);
    },
  });

  await runtime.evictPod(current, "memory pressure");

  assert.equal(retired.has("uid"), true);
  assert.equal(evicted.has("uid"), false);
});

test("node shutdown records termination and protects critical Pods from eviction", async () => {
  const { runtime, current, statuses, events } = fixture();
  const critical = structuredClone(current);
  critical.spec!.priority = 2_000_000_000;
  await runtime.evictPod(critical, "pressure");
  assert.equal(events.length, 0);
  await runtime.shutdownPod("uid", 5);
  assert.equal(statuses[0]?.reason, "Terminated");
  assert.equal(statuses[0]?.phase, "Failed");
  assert.match(String(statuses[0]?.message), /node shutdown/);
});

test("eviction cleans up a vanished Pod and ignores changed identities and assignments", async () => {
  const { runtime, current, events, statuses } = fixture();
  const stopped: string[] = [];
  const active = (runtime as unknown as { activePods: Map<string, KubernetesObject> }).activePods;
  Object.assign(runtime, { async terminatePod(uid: string, grace: number) { assert.equal(grace, 0); stopped.push(uid); } });
  for (const change of [
    (item: KubernetesObject) => { item.metadata.uid = "replacement"; },
    (item: KubernetesObject) => { item.spec!.nodeName = "other"; },
    (item: KubernetesObject) => { item.metadata.deletionTimestamp = "2026-01-01T00:00:00Z"; },
    (item: KubernetesObject) => { item.status!.phase = "Succeeded"; },
    (item: KubernetesObject) => { item.spec!.priority = 2_000_000_000; },
  ]) {
    const changed = structuredClone(current);
    change(changed);
    Object.assign(runtime, { api: { async get() { return changed; } } });
    await runtime.evictPod(current, "pressure");
  }
  assert.deepEqual(stopped, []);
  assert.deepEqual(events, []);
  assert.deepEqual(statuses, []);
  Object.assign(runtime, { api: { async get() { throw new KubernetesApiError(503, "Unavailable", "try again"); } } });
  await assert.rejects(runtime.evictPod(current, "pressure"), /try again/);
  Object.assign(runtime, { api: { async get() { throw new KubernetesApiError(404, "NotFound", "gone"); } } });
  await runtime.evictPod(current, "pressure");
  assert.deepEqual(stopped, ["uid"]);
  assert.equal(active.has("uid"), false);
});

test("Pod deletion completes with UID preconditions and tolerates an already removed Pod", async () => {
  const { runtime, current } = fixture();
  const internal = runtime as unknown as { completePodDeletion(pod: KubernetesObject): Promise<void> };
  const requests: Array<[string, Record<string, unknown>]> = [];
  let status = 404;
  Object.assign(runtime, { api: { async delete(path: string, options: Record<string, unknown>) {
    requests.push([path, options]);
    throw new KubernetesApiError(status, "Failure", "delete failed");
  } } });
  await internal.completePodDeletion(current);
  assert.deepEqual(requests[0], ["/api/v1/namespaces/default/pods/web", {
    apiVersion: "v1", kind: "DeleteOptions", gracePeriodSeconds: 0, preconditions: { uid: "uid" },
  }]);
  status = 503;
  await assert.rejects(internal.completePodDeletion(current), /delete failed/);
  for (const annotations of <Array<Record<string, string>>>[{ "kubernetes.io/config.source": "file" }, { "kubernetes.io/config.source": "http" },
    { "kubernetes.io/config.mirror": "mirror" }]) {
    await internal.completePodDeletion({ ...current, metadata: { ...current.metadata, annotations } });
  }
  await internal.completePodDeletion({ ...current, metadata: { ...current.metadata, deletionGracePeriodSeconds: 0 } });
  assert.equal(requests.length, 2);
});

test("Pod termination stops workloads before sidecars and cleans every resource manager", async () => {
  const current: KubernetesObject = {
    apiVersion: "v1",
    kind: "Pod",
    metadata: { name: "web", namespace: "default", uid: "uid", deletionGracePeriodSeconds: 0, deletionTimestamp: "2020-01-01T00:00:00Z" },
    spec: {
      hostNetwork: true,
      initContainers: [{ name: "side-old", restartPolicy: "Always" }, { name: "side-new", restartPolicy: "Always" },
        { name: "side-later", restartPolicy: "Always" }],
      containers: [{ name: "app" }, { name: "created" }],
    },
    status: { podIP: "10.0.0.2" },
  };
  const name = "io.kubernetes.container.name", type = "io.kubernetes.container.type";
  const restart = "io.kubernetes.container.restart-policy", index = "io.kubernetes.container.init-index";
  const containers = [
    { id: "app", state: "CONTAINER_RUNNING", labels: { [name]: "app" }, metadata: { name: "app" } },
    { id: "created", state: "CONTAINER_CREATED", labels: { [name]: "created" } },
    { id: "exited", state: "CONTAINER_EXITED", labels: { [name]: "app" } },
    { id: "", state: "CONTAINER_RUNNING", labels: { [name]: "app" } },
    { state: "CONTAINER_RUNNING", labels: { [name]: "app" } },
    { id: "side-old", state: "CONTAINER_RUNNING", created_at: "2", labels: { [name]: "side-old", [type]: "init", [restart]: "Always", [index]: "1" } },
    { id: "side-new", state: "CONTAINER_CREATED", created_at: "3", labels: { [name]: "side-new", [type]: "init", [restart]: "Always", [index]: "1" } },
    { id: "side-later", state: "CONTAINER_RUNNING", created_at: "1", labels: { [name]: "side-later", [type]: "init", [restart]: "Always", [index]: "2" } },
  ];
  const calls: string[] = [];
  const manager = (label: string) => ({ async removePod(uid: string) { calls.push(`${label}:${uid}`); } });
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    stoppingPods: new Set(),
    activePods: new Map([["uid", current]]),
    csiVolumeReportsByPod: new Map([["uid", []]]),
    volumeSetupFailures: new Map([["uid", []]]), retryStates: new Map([["uid/app", {}], ["other/app", {}]]),
    resourceManagerOperations: Promise.resolve(),
    hostIp: "192.0.2.1",
    hostIps: ["192.0.2.2"],
    cri: {
      async listPodSandboxes() { return { items: [{ id: "" }, { id: "sandbox" }] }; },
      async listContainers() { return { containers }; },
      async stopPodSandbox() { calls.push("stop:sandbox"); },
      async removePodSandbox() { calls.push("remove:sandbox"); },
    },
    async stopContainerWithPreStop(_pod: KubernetesObject, spec: Value | undefined, id: string, ip: string, grace: number, running: boolean) {
      calls.push(`stop:${id}:${spec?.name ?? "none"}:${ip}:${grace}:${running}`);
    },
    async removeStoppedContainer(id: string) { calls.push(`remove:${id}`); },
    networkPolicy: { async releasePod(uid: string) { calls.push(`network:${uid}`); } },
    volumeManager: { async cleanupPod(uid: string) { calls.push(`volumes:${uid}`); } },
    draPlugins: { async unpreparePod(uid: string) { calls.push(`dra:${uid}`); } },
    cgroups: { async removePod(uid: string) { calls.push(`cgroups:${uid}`); } },
    cpuManager: manager("cpu"),
    memoryManager: manager("memory"),
    deviceManager: manager("device"),
    userNamespaces: { async release(uid: string) { calls.push(`userns:${uid}`); } },
    clearPodProbeStates(uid: string) { calls.push(`probes:${uid}`); },
    imagePullCoordinator: { clearPod(uid: string) { calls.push(`images:${uid}`); } },
  }) as unknown as PodRuntimeReconciler;
  const afterStop: string[] = [];
  const signal = new AbortController().signal;
  await runtime.terminatePod("uid", 20, async (stopped) => { afterStop.push(...stopped.map((container) => String(container.id))); }, signal);

  assert.deepEqual(calls.slice(0, 6), [
    "probes:uid",
    "stop:app:app:192.0.2.2:0:true",
    "stop:created:created:192.0.2.2:0:false",
    "stop:side-later:side-later:192.0.2.2:0:true",
    "stop:side-new:side-new:192.0.2.2:0:false",
    "stop:side-old:side-old:192.0.2.2:0:true",
  ]);
  assert.deepEqual(afterStop, ["app", "created", "exited", "", "undefined", "side-later", "side-new", "side-old"]);
  assert.ok(calls.indexOf("remove:side-old") < calls.indexOf("stop:sandbox"));
  assert.deepEqual(calls.slice(-11), [
    "stop:sandbox", "remove:sandbox", "network:uid", "volumes:uid", "dra:uid", "cgroups:uid",
    "cpu:uid", "memory:uid", "device:uid", "userns:uid", "images:uid",
  ]);
  assert.equal(calls.at(-1), "images:uid");
  assert.equal((runtime as unknown as { activePods: Map<string, KubernetesObject> }).activePods.has("uid"), false);
});

test("Pod termination handles unavailable sandbox status and missing sandbox lists", async () => {
  const calls: string[] = [];
  let items: Array<{ id: string }> | undefined = [{ id: "gone" }];
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    stoppingPods: new Set(),
    activePods: new Map(),
    csiVolumeReportsByPod: new Map(),
    volumeSetupFailures: new Map(), retryStates: new Map(),
    resourceManagerOperations: Promise.resolve(),
    cri: {
      async listPodSandboxes() { return { items }; },
      async podSandboxStatus() { throw new Error("sandbox disappeared"); },
      async listContainers() { return { containers: [] }; },
      async stopPodSandbox() { calls.push("stop:sandbox"); },
      async removePodSandbox() { calls.push("remove:sandbox"); },
    },
    async removeStoppedContainer() {},
    networkPolicy: { async releasePod() {} },
    volumeManager: { async cleanupPod() {} },
    draPlugins: { async unpreparePod() {} },
    imagePullCoordinator: { clearPod() {} },
    clearPodProbeStates() {},
  }) as unknown as PodRuntimeReconciler;
  await runtime.terminatePod("missing", "invalid");
  assert.deepEqual(calls, ["stop:sandbox", "remove:sandbox"]);
  items = undefined;
  calls.length = 0;
  await runtime.terminatePod("missing", undefined);
  assert.deepEqual(calls, []);
});
