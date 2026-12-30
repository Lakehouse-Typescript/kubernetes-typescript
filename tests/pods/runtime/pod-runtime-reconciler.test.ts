import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import { normalizeKubernetesJsonTimes } from "../../../src/api/kubernetes-protobuf.js";
import { KubernetesApiError } from "../../../src/node/kubernetes-api-client.js";
import { PodRuntimeReconciler } from "../../../src/node/pod-runtime-reconciler.js";
import { SysctlAllowlist } from "../../../src/node/sysctl-allowlist.js";

function runtime(initState?: "waiting" | "running") {
  const calls: string[] = [];
  const statuses: Array<Record<string, unknown>> = [];
  const instance = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    nodeName: "node-1", hostIp: "192.0.2.1", hostIps: ["192.0.2.1"], retryStates: new Map(), volumeSetupFailures: new Map(),
    sysctlAllowlist: new SysctlAllowlist(),
    draPlugins: { async preparePod() {} },
    cri: { async podSandboxStatus() { return { status: { network: { ip: "10.0.0.2" } } }; } },
    networkPolicy: { async protectPod() { calls.push("network"); } },
    volumeManager: { async prepare() { calls.push("volumes"); return {}; } },
    async ensureSandbox() { return { id: "sandbox", config: {} }; },
    async admitPodResize() { return { changed: false, admitted: true }; },
    async ensureContainer(_pod: KubernetesObject, container: Record<string, unknown>) {
      const name = String(container.name);
      calls.push(name);
      if (name === "setup" && initState !== undefined) return { state: initState, status: { name, state: { [initState]: {} } } };
      if (name === "setup") return { state: "terminated", exitCode: 0, status: { name, state: { terminated: { exitCode: 0 } } } };
      return { state: "running", status: { name, started: true, ready: true, state: { running: {} } } };
    },
    async applyProbes(_pod: KubernetesObject, _container: unknown, outcome: unknown) { return outcome; },
    async writeStatus(_pod: KubernetesObject, status: Record<string, unknown>) { statuses.push(status); },
  }) as unknown as { reconcilePod(pod: KubernetesObject): Promise<void> };
  return { instance, calls, statuses };
}

function pod(): KubernetesObject {
  return {
    apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "default", uid: "uid" },
    spec: {
      nodeName: "node-1", containers: [{ name: "web" }],
      initContainers: [{ name: "sidecar", restartPolicy: "Always" }, { name: "setup" }],
      ephemeralContainers: [{ name: "debug" }],
    },
  };
}

test("only successful non-restartable init containers are ready after termination", async () => {
  const instance = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, { probeStates: new Map() }) as unknown as {
    applyProbes(pod: KubernetesObject, container: Record<string, unknown>, outcome: Record<string, unknown>,
      previous: undefined, ip: string, init: boolean): Promise<{ status: { ready: boolean; started: boolean } }>;
  };
  for (const [init, restartPolicy, exitCode, expected] of [
    [true, undefined, 0, true], [true, undefined, 1, false], [true, "Always", 0, false], [false, undefined, 0, false],
  ] as const) {
    const result = await instance.applyProbes(pod(), { restartPolicy }, {
      state: "terminated", exitCode, status: { ready: false, started: true, state: { terminated: { exitCode } } },
    }, undefined, "", init);
    assert.equal(result.status.ready, expected);
    assert.equal(result.status.started, false);
  }
  const running = await instance.applyProbes(pod(), {}, { state: "running", status: { ready: true, state: { running: {} } } }, undefined, "", true);
  assert.equal(running.status.ready, false);
  assert.equal(running.status.started, true);
});

test("Pod sandboxes are recreated when the latest sandbox has no network address", async () => {
  const directory = await mkdtemp(join(tmpdir(), "pod-sandbox-"));
  const calls: string[] = [];
  let attempt: unknown;
  const instance = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    podDataDirectory: directory,
    async ensurePodResources() {},
    async runtimeHandlerForPod() { return ""; },
    podDnsConfig() { return { warnings: [] }; },
    buildSandboxConfig(...args: unknown[]) { attempt = args[5]; return {}; },
    cri: {
      async listPodSandboxes() { return { items: [{ id: "old", state: "SANDBOX_READY", created_at: "1", metadata: { attempt: 3 } }] }; },
      async podSandboxStatus() { return { status: { network: { ip: "" } } }; },
      async stopPodSandbox() { calls.push("stop"); },
      async removePodSandbox() { calls.push("remove"); },
      async runPodSandbox() { calls.push("run"); return { pod_sandbox_id: "new" }; },
    },
  }) as unknown as { ensureSandbox(pod: KubernetesObject, spec: Record<string, unknown>, uid: string, namespace: string, name: string): Promise<{ id: string }> };
  try {
    assert.equal((await instance.ensureSandbox(pod(), {}, "uid", "default", "web")).id, "new");
    assert.deepEqual(calls, ["stop", "remove", "run"]);
    assert.equal(attempt, 4);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test("Pod reconciliation starts networking, sidecars and application containers in order", async () => {
  const { instance, calls, statuses } = runtime();
  await instance.reconcilePod(pod());
  assert.deepEqual(calls, ["network", "volumes", "debug", "sidecar", "setup", "web"]);
  const status = statuses.at(-1);
  assert.equal(status?.phase, "Running");
  assert.equal(status?.podIP, "10.0.0.2");
  assert.equal((status?.conditions as Array<{ type: string; status: string }>).find(
    (condition) => condition.type === "PodReadyToStartContainers",
  )?.status, "True");
  assert.deepEqual((status?.initContainerStatuses as Array<{ name: string }>).map((entry) => entry.name), ["sidecar", "setup"]);
});

test("node admission rejects an unapproved sysctl before starting the sandbox", async () => {
  const { instance, calls, statuses } = runtime();
  Object.assign(instance, {
    async terminatePod() { calls.push("terminate"); },
    recordPodWarningEvent() { calls.push("warning"); },
  });
  const current = pod();
  current.spec!.securityContext = { sysctls: [{ name: "kernel.msgmax", value: "1" }] };
  await instance.reconcilePod(current);
  assert.deepEqual(calls, ["terminate", "warning"]);
  assert.equal(statuses.at(-1)?.phase, "Failed");
  assert.equal(statuses.at(-1)?.reason, "SysctlForbidden");
});

test("short graceful termination runs preStop and preserves the minimum shutdown window", async () => {
  for (const grace of [0, 1]) {
    const calls: Array<number | string> = [];
    const current = pod();
    current.metadata.deletionGracePeriodSeconds = grace;
    current.metadata.deletionTimestamp = new Date(Date.now() + grace * 1_000).toISOString();
    current.spec = { nodeName: "node-1", hostNetwork: true, containers: [
      { name: "web", lifecycle: { preStop: { exec: { command: ["true"] } } } },
    ] };
    const instance = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
      stoppingPods: new Set(),
      activePods: new Map([["uid", current]]), hostIp: "192.0.2.1", hostIps: ["192.0.2.1"],
      probeStates: new Map(), retryStates: new Map(), csiVolumeReportsByPod: new Map(), volumeSetupFailures: new Map(),
      cri: {
        async listPodSandboxes() { return { items: [{ id: "sandbox" }] }; },
        async listContainers() { return { containers: [{ id: "container", state: "CONTAINER_RUNNING", metadata: { name: "web" } }] }; },
        async stopContainer(request: { timeout: number }) { calls.push(request.timeout); },
        async stopPodSandbox() {}, async removePodSandbox() {},
      },
      probeRunner: { async runLifecycle() { calls.push("preStop"); return true; } },
      volumeManager: { async cleanupPod() {} }, draPlugins: { async unpreparePod() {} },
      imagePullCoordinator: { clearPod() {} },
      async removeStoppedContainer() {},
      async withResourceManagers(work: () => Promise<void>) { await work(); },
    }) as unknown as {
      terminatePod(uid: string, grace: number, afterStop?: undefined, signal?: AbortSignal): Promise<void>;
    };
    await instance.terminatePod("uid", grace, undefined, grace === 0 ? undefined : new AbortController().signal);
    assert.deepEqual(calls, grace === 0 ? [2] : ["preStop", 2]);
  }
});

test("node status reports the observed Pod generation on owned conditions", async () => {
  let written: Record<string, unknown> | undefined;
  const instance = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    hostIp: "192.0.2.1", hostIps: ["192.0.2.1"], activePods: new Map(),
    withResourceHealth(_pod: KubernetesObject, status: Record<string, unknown>) { return status; },
    api: { async patchStatus(_path: string, _version: string, status: Record<string, unknown>) {
      written = status;
      return { status, metadata: { resourceVersion: "2" } };
    } },
  }) as unknown as { writeStatus(pod: KubernetesObject, status: Record<string, unknown>): Promise<void> };
  const current = pod();
  current.metadata.generation = 5;
  await instance.writeStatus(current, { conditions: [
    { type: "Ready", status: "True" }, { type: "example.com/approved", status: "True", observedGeneration: 2 },
  ] });
  assert.equal(written?.observedGeneration, 5);
  const conditions = written?.conditions as Array<{ type: string; status: string; observedGeneration?: number }>;
  for (const type of ["Ready", "PodScheduled", "PodReadyToStartContainers"]) {
    assert.equal(conditions.find((condition) => condition.type === type)?.observedGeneration, 5);
  }
  assert.equal(conditions.find((condition) => condition.type === "PodReadyToStartContainers")?.status, "False");
  assert.equal(conditions.find((condition) => condition.type === "example.com/approved")?.observedGeneration, 2);
});

test("Pod status writes update a separate active Pod instance", async () => {
  const active = pod();
  active.metadata.resourceVersion = "1";
  active.status = { phase: "Running" };
  const current = pod();
  current.metadata.resourceVersion = "1";
  current.status = { phase: "Running" };
  const instance = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    activePods: new Map([["uid", active]]), hostIps: ["192.0.2.1"], hostIp: "192.0.2.1",
    api: { async patchStatus(_path: string, version: string, status: Record<string, unknown>) {
      assert.equal(version, "1");
      return { status, metadata: { resourceVersion: "2" } };
    } },
  }) as unknown as { writeStatus(target: KubernetesObject, status: Record<string, unknown>): Promise<void> };

  await instance.writeStatus(current, { phase: "Failed" });

  assert.equal(active.status?.phase, "Failed");
  assert.equal(active.metadata.resourceVersion, "2");
});

test("finished Pod deletion tolerates a status write racing with Pod removal", async () => {
  const deletedPaths: string[] = [];
  const current = pod();
  current.metadata.resourceVersion = "1";
  current.status = { phase: "Running" };
  const instance = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    activePods: new Map(), hostIps: ["192.0.2.1"], hostIp: "192.0.2.1",
    api: {
      async patchStatus() { throw new KubernetesApiError(404, "NotFound", "Pod was removed"); },
      async delete(path: string) { deletedPaths.push(path); },
    },
    async terminatePod(_uid: string, _grace: unknown, afterStop: (containers: unknown[]) => Promise<void>) {
      await afterStop([]);
    },
    async stoppedContainerStatuses() { return []; },
  }) as unknown as {
    finishDeletingPod(target: KubernetesObject, uid: string, grace: number): Promise<void>;
  };

  await instance.finishDeletingPod(current, "uid", 0);

  assert.deepEqual(deletedPaths, ["/api/v1/namespaces/default/pods/web"]);
});

test("Pod status avoids writes for equivalent Kubernetes timestamps and field order", async () => {
  const writes: Array<Record<string, unknown>> = [];
  const instance = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    hostIp: "192.0.2.1", hostIps: ["192.0.2.1"], activePods: new Map(),
    withResourceHealth(_pod: KubernetesObject, status: Record<string, unknown>) { return status; },
    api: { async patchStatus(_path: string, _version: string, status: Record<string, unknown>) {
      writes.push(structuredClone(status));
      return normalizeKubernetesJsonTimes({ apiVersion: "v1", kind: "Pod", metadata: { resourceVersion: "2" }, status });
    } },
  }) as unknown as { writeStatus(pod: KubernetesObject, status: Record<string, unknown>): Promise<void> };
  const current = pod();
  await instance.writeStatus(current, { phase: "Running", containerStatuses: [
    { name: "web", state: { running: { startedAt: "2026-01-01T00:00:00.900Z" } } },
  ] });
  assert.equal(writes.length, 1);
  const reordered = Object.fromEntries(Object.entries(writes[0]!).reverse());
  await instance.writeStatus(current, reordered);
  assert.equal(writes.length, 1);
  reordered.containerStatuses = [{ name: "web", state: { running: { startedAt: "2026-01-01T00:00:01.100Z" } } }];
  await instance.writeStatus(current, reordered);
  assert.equal(writes.length, 2);
});

test("an init container that is waiting keeps application containers stopped", async () => {
  const { instance, calls, statuses } = runtime("waiting");
  await instance.reconcilePod(pod());
  assert.deepEqual(calls, ["network", "volumes", "debug", "sidecar", "setup"]);
  assert.equal(statuses.at(-1)?.phase, "Pending");
});

test("a running non-restartable init container keeps application containers stopped", async () => {
  const { instance, calls, statuses } = runtime("running");
  await instance.reconcilePod(pod());
  assert.deepEqual(calls, ["network", "volumes", "debug", "sidecar", "setup"]);
  assert.equal(statuses.at(-1)?.phase, "Pending");
  assert.equal((statuses.at(-1)?.conditions as Array<{ type: string; reason: string }>)
    .find((condition) => condition.type === "ContainersReady")?.reason, "InitContainerRunning");
});

for (const restartPolicy of ["Always", "Never"]) {
  test(`failed init containers block later containers with ${restartPolicy} policy`, async () => {
    const { instance, statuses } = runtime();
    const started: string[] = [];
    let requested = 0;
    Object.assign(instance, {
      async ensureContainer(_pod: KubernetesObject, container: Record<string, unknown>) {
        started.push(String(container.name));
        return { state: "terminated", exitCode: 1, status: { name: container.name, ready: false, state: { terminated: { exitCode: 1 } } } };
      },
      requestReconciliation() { requested += 1; },
    });
    const failing = pod();
    failing.spec = { nodeName: "node-1", restartPolicy, initContainers: [{ name: "first" }, { name: "second" }], containers: [{ name: "web" }] };
    await instance.reconcilePod(failing);
    assert.deepEqual(started, ["first"]);
    assert.equal(statuses.at(-1)?.phase, restartPolicy === "Never" ? "Failed" : "Pending");
    const init = statuses.at(-1)?.initContainerStatuses as Array<{ name: string; state: { waiting?: { reason: string } } }>;
    assert.deepEqual(init.map((entry) => entry.name), ["first", "second"]);
    assert.equal(init[1]?.state.waiting?.reason, "PodInitializing");
    const app = statuses.at(-1)?.containerStatuses as Array<{ state: { waiting?: { reason: string } } }>;
    assert.equal(app[0]?.state.waiting?.reason, "PodInitializing");
    const conditions = statuses.at(-1)?.conditions as Array<{ type: string; reason: string; message: string }>;
    assert.equal(conditions.find((condition) => condition.type === "Initialized")?.reason, "ContainersNotInitialized");
    assert.equal(conditions.find((condition) => condition.type === "Initialized")?.message, "containers with incomplete status: [first second]");
    assert.equal(requested, restartPolicy === "Never" ? 0 : 1);
  });
}

test("a restarting application container does not complete its Pod", async () => {
  const { instance, statuses } = runtime();
  let requested = 0;
  Object.assign(instance, {
    async ensureContainer() { return { state: "terminated", exitCode: 0, status: { name: "web", state: { terminated: { exitCode: 0 } } } }; },
    requestReconciliation() { requested += 1; },
  });
  const restarting = pod();
  restarting.spec = { nodeName: "node-1", restartPolicy: "Always", containers: [{ name: "web" }] };
  await instance.reconcilePod(restarting);
  assert.notEqual(statuses.at(-1)?.phase, "Succeeded");
  assert.equal(requested, 1);
});

for (const exitCode of [0, 143]) {
  test(`deleting a Pod publishes its terminal phase after containers stop (exit ${exitCode})`, async () => {
    const { instance, statuses } = runtime();
    const order: string[] = [];
    Object.assign(instance, {
      async terminatePod(_uid: string, _grace: unknown, afterStop: (containers: unknown[]) => Promise<void>) {
        order.push("stop");
        await afterStop([]);
        order.push("cleanup");
      },
      async stoppedContainerStatuses(_pod: KubernetesObject, init: boolean, _containers: unknown[], _message: string, ephemeral = false) {
        return init || ephemeral ? [] : [{ name: "web", state: { terminated: { exitCode } } }];
      },
    });
    const deleting = pod();
    deleting.metadata.deletionTimestamp = new Date().toISOString();
    deleting.metadata.deletionGracePeriodSeconds = 0;
    deleting.status = { phase: "Running", conditions: [{ type: "Initialized", status: "True" }] };
    await instance.reconcilePod(deleting);
    assert.deepEqual(order, ["stop", "cleanup"]);
    assert.equal(statuses.at(-1)?.phase, exitCode === 0 ? "Succeeded" : "Failed");
    assert.deepEqual(statuses.at(-1)?.containerStatuses, [{ name: "web", state: { terminated: { exitCode } } }]);
  });
}

test("a finished deleting Pod is removed with its UID after runtime cleanup", async () => {
  const { instance } = runtime();
  const order: string[] = [];
  Object.assign(instance, {
    api: { async delete(path: string, options: unknown) {
      order.push("delete");
      assert.equal(path, "/api/v1/namespaces/default/pods/web");
      assert.deepEqual(options, { apiVersion: "v1", kind: "DeleteOptions", gracePeriodSeconds: 0, preconditions: { uid: "uid" } });
    } },
    async terminatePod(_uid: string, _grace: unknown, afterStop: (containers: unknown[]) => Promise<void>) {
      order.push("stop");
      await afterStop([]);
      order.push("cleanup");
    },
    async stoppedContainerStatuses(_pod: KubernetesObject, init: boolean) {
      return init ? [] : [{ name: "web", state: { terminated: { exitCode: 0 } } }];
    },
    async writeStatus() { order.push("status"); },
  });
  const deleting = pod();
  deleting.metadata.deletionTimestamp = new Date(Date.now() + 30_000).toISOString();
  deleting.metadata.deletionGracePeriodSeconds = 30;
  deleting.status = { phase: "Running" };
  await instance.reconcilePod(deleting);
  assert.deepEqual(order, ["stop", "status", "cleanup", "delete"]);
});

test("finished Pod deletion skips static Pods and tolerates an already removed Pod", async () => {
  let deletes = 0;
  const instance = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    nodeName: "node-1",
    retryStates: new Map(),
    api: { async delete() { deletes += 1; throw new KubernetesApiError(404, "NotFound", "gone"); } },
    async terminatePod() {},
  }) as unknown as { reconcilePod(pod: KubernetesObject): Promise<void> };
  const deleting = pod();
  deleting.metadata.deletionTimestamp = new Date().toISOString();
  deleting.metadata.deletionGracePeriodSeconds = 30;
  deleting.status = { phase: "Succeeded" };
  await instance.reconcilePod(deleting);
  assert.equal(deletes, 1);
  deleting.metadata.annotations = { "kubernetes.io/config.mirror": "hash" };
  await instance.reconcilePod(deleting);
  assert.equal(deletes, 1);
});

test("Pod reconciliation skips incomplete identities, missing specs, and Pods on other nodes", async () => {
  const { instance, calls, statuses } = runtime();
  for (const field of ["namespace", "name", "uid"] as const) {
    const incomplete = pod();
    delete incomplete.metadata[field];
    await instance.reconcilePod(incomplete);
  }
  const missingSpec = pod();
  missingSpec.spec = null as unknown as undefined;
  await instance.reconcilePod(missingSpec);
  const otherNode = pod();
  (otherNode.spec as Record<string, unknown>).nodeName = "node-2";
  await instance.reconcilePod(otherNode);
  assert.deepEqual(calls, []);
  assert.deepEqual(statuses, []);
});

test("a Pod with no application containers records a retryable runtime failure", async () => {
  const { instance, statuses } = runtime();
  const empty = pod();
  empty.spec = { nodeName: "node-1", containers: [] };
  await instance.reconcilePod(empty);
  assert.equal(statuses.at(-1)?.phase, "Pending");
  assert.equal(statuses.at(-1)?.conditions instanceof Array, true);
  assert.match(String(statuses.at(-1)?.conditions && (statuses.at(-1)?.conditions as Array<{ message?: string }>)[0]?.message),
    /at least one application container/);
});

test("volume setup failures report named containers and skip incomplete entries", async () => {
  const { instance, statuses } = runtime();
  Object.assign(instance, {
    volumeManager: { async prepare() { throw new Error("volume is not ready"); } },
    async supportsRecursiveReadOnlyMounts() { return false; },
    recordPodWarningEvent() {},
  });
  const subject = pod();
  subject.spec = {
    nodeName: "node-1",
    initContainers: [{ name: "setup" }, { image: "missing-name" }],
    containers: [{ name: "web" }],
  };
  await instance.reconcilePod(subject);
  const status = statuses.at(-1);
  assert.equal(status?.phase, "Pending");
  assert.deepEqual(status?.initContainerStatuses, [{
    name: "setup", ready: false, started: false, restartCount: 0, image: "", imageID: "", containerID: "",
    state: { waiting: { reason: "ContainerCreating", message: "" } },
  }]);
  assert.deepEqual(status?.containerStatuses, [{
    name: "web", ready: false, started: false, restartCount: 0, image: "", imageID: "",
    state: { waiting: { reason: "PodInitializing", message: "" } },
  }]);
});

test("raw volume setup failures retain their message", async () => {
  const state = runtime();
  Object.assign(state.instance, { volumeManager: { async prepare() { throw "volume setup pending"; } }, recordPodWarningEvent() {} });

  await state.instance.reconcilePod(pod());

  assert.equal((state.instance as unknown as { volumeSetupFailures: Map<string, string> }).volumeSetupFailures.get("uid"),
    "volume setup pending");
  assert.equal(state.statuses.at(-1)?.phase, "Pending");
});
