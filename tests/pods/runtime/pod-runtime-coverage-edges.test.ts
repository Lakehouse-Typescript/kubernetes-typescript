import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import { PodRuntimeReconciler } from "../../../src/node/pod-runtime-reconciler.js";

function makePod(uid = "coverage"): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { uid, name: "web", namespace: "default" },
    spec: { nodeName: "node-1", containers: [{ name: "app" }] }, status: { phase: "Running" } };
}

function sandboxResizeHarness(
  previousResources: Record<string, string>,
  desiredResources: Record<string, string>,
  options: {
    podLevelResizeEnabled?: boolean;
    runtimeError?: unknown;
    cgroupError?: Error;
    previousOverhead?: Record<string, string>;
  } = {},
) {
  const previousStatus = { resources: { requests: { cpu: "1" }, limits: { cpu: "1" } } };
  const current = makePod("resize");
  current.spec = {
    containers: [{ name: "app" }],
    resources: { requests: { cpu: "2" }, limits: { cpu: "2" } },
  };
  current.status = {};
  const previousCgroups = { cpuRequestMilli: 1_000n, cpuLimitMilli: 1_000n, memoryLimitBytes: 1_024n, hugePages: new Map<bigint, bigint>() };
  const desiredCgroups = { cpuRequestMilli: 2_000n, cpuLimitMilli: 2_000n, memoryLimitBytes: 2_048n, hugePages: new Map<bigint, bigint>() };
  const updates: Array<{ resources: Record<string, string>; overhead?: unknown }> = [];
  const cgroupCalls: Array<Record<string, unknown>> = [];
  const reconciler = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    podLevelResizeEnabled: options.podLevelResizeEnabled ?? false,
    podQosOptions: {},
    podWithReportedContainerResources(value: KubernetesObject) { return value; },
    sandboxResizeResources(value: KubernetesObject) {
      const previous = value.status === previousStatus;
      return {
        resources: previous ? previousResources : desiredResources,
        ...(previous && options.previousOverhead !== undefined ? { overhead: options.previousOverhead } : {}),
      };
    },
    podCgroupResources(value: KubernetesObject) {
      return value.status === previousStatus ? previousCgroups : desiredCgroups;
    },
    cgroups: {
      async ensurePod(_uid: string, _qos: string, resources: Record<string, unknown>) {
        cgroupCalls.push(resources);
        if (options.cgroupError) throw options.cgroupError;
      },
    },
    cri: {
      async updatePodSandboxResources(request: { resources: Record<string, string> }) {
        updates.push(request);
        if (options.runtimeError !== undefined && request.resources.cpu_shares === "2048") throw options.runtimeError;
      },
    },
  }) as unknown as PodRuntimeReconciler;
  const internals = reconciler as unknown as {
    updateSandboxResourcesForResize(
      pod: KubernetesObject,
      sandboxId: string,
      status: Record<string, unknown>,
      phase: "before" | "after",
      signal?: AbortSignal,
    ): Promise<void>;
  };
  return { current, previousStatus, internals, updates, cgroupCalls, previousCgroups, desiredCgroups };
}

test("successful terminated application reconciliation records completion and terminates the Pod", async () => {
  const writes: Array<Record<string, unknown>> = [];
  const terminated: string[] = [];
  const reconciler = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    podContainerConditions() { return []; },
    async writeStatus(_pod: KubernetesObject, status: Record<string, unknown>) { writes.push(status); },
    async terminatePod(uid: string) { terminated.push(uid); },
  }) as unknown as PodRuntimeReconciler;
  const internals = reconciler as unknown as {
    finishPodReconciliation(context: unknown, initStatuses: Record<string, unknown>[], result: unknown): Promise<void>;
  };
  const current = makePod("completed");
  await internals.finishPodReconciliation({
    pod: current,
    spec: current.spec,
    previousStatus: {},
    baseStatus: {},
    sandbox: { id: "sandbox", config: {} },
    name: "web",
    namespace: "default",
    uid: "completed",
    podIp: undefined,
    preparedVolumes: {},
    resizeAdmission: { changed: false, admitted: true },
    initContainers: [],
  }, [], {
    statuses: [{ name: "app", state: { terminated: { exitCode: 0 } } }],
    running: false,
    waiting: false,
    failed: false,
    restartRequested: false,
    complete: true,
  });
  assert.equal(writes[0]?.phase, "Succeeded");
  assert.deepEqual(terminated, ["completed"]);
});

test("resize detection skips regular init containers without resize support", () => {
  const reconciler = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    podLevelResizeEnabled: false,
  }) as unknown as PodRuntimeReconciler;
  const internals = reconciler as unknown as {
    podHasResizeRequest(current: KubernetesObject, previousStatus: Record<string, unknown>): boolean;
  };
  assert.equal(internals.podHasResizeRequest({
    apiVersion: "v1", kind: "Pod", metadata: { uid: "resize" }, spec: { initContainers: [{ name: "setup" }] },
  }, {}), false);
});

test("stopped container selection handles equal, older, and newer creation timestamps", async () => {
  const reconciler = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    async readContainerOutcome(id: string, name: string) {
      return { state: "terminated", exitCode: 0, status: { name, containerID: id, state: { terminated: { exitCode: 0 } } } };
    },
  }) as unknown as PodRuntimeReconciler;
  const internals = reconciler as unknown as {
    stoppedContainerStatuses(current: KubernetesObject, init: boolean, stopped: Record<string, unknown>[], message: string):
      Promise<Array<Record<string, unknown>>>;
  };
  const statuses = await internals.stoppedContainerStatuses(makePod(), false, [
    { id: "old", created_at: "10", labels: { "io.kubernetes.container.name": "app" } },
    { id: "new", created_at: "20", labels: { "io.kubernetes.container.name": "app" } },
    { id: "middle-a", created_at: "15", labels: { "io.kubernetes.container.name": "app" } },
    { id: "middle-b", created_at: "15", labels: { "io.kubernetes.container.name": "app" } },
  ], "Pod stopped");
  assert.equal(statuses[0]?.containerID, "new");
});

test("sandbox reconciliation reuses the sole ready host-network sandbox", async () => {
  const directory = await mkdtemp(join(tmpdir(), "pod-sandbox-reuse-"));
  const calls: string[] = [];
  let attempt: unknown;
  try {
    const reconciler = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
      podDataDirectory: directory,
      async ensurePodResources() { calls.push("resources"); },
      podWithReportedContainerResources(current: KubernetesObject) { return current; },
      cri: {
        async listPodSandboxes() {
          calls.push("list");
          return { items: [{ id: "ready", state: "SANDBOX_READY", created_at: "3", metadata: { attempt: 2 } }] };
        },
        async podSandboxStatus() { calls.push("status"); return {}; },
        async stopPodSandbox() { calls.push("stop"); },
        async removePodSandbox() { calls.push("remove"); },
        async runPodSandbox() { calls.push("run"); return { pod_sandbox_id: "fresh" }; },
      },
      podDnsConfig() { calls.push("dns"); return { warnings: [], config: {} }; },
      buildSandboxConfig(...args: unknown[]) { attempt = args[5]; calls.push("build"); return { built: true }; },
    }) as unknown as PodRuntimeReconciler;
    const internals = reconciler as unknown as {
      ensureSandbox(current: KubernetesObject, spec: Record<string, unknown>, uid: string, namespace: string, name: string):
        Promise<{ id: string; config: unknown }>;
    };

    const result = await internals.ensureSandbox(makePod("reuse"), { hostNetwork: true }, "reuse", "default", "web");

    assert.equal(result.id, "ready");
    assert.deepEqual(calls, ["resources", "list", "build"]);
    assert.equal(attempt, 3);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test("sandbox reconciliation removes stale sandboxes and reports empty CRI IDs", async () => {
  const directory = await mkdtemp(join(tmpdir(), "pod-sandbox-replace-"));
  const calls: string[] = [];
  let attempt: unknown;
  try {
    const reconciler = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
      podDataDirectory: directory,
      async ensurePodResources() {},
      podWithReportedContainerResources(current: KubernetesObject) { return current; },
      async runtimeHandlerForPod() { calls.push("handler"); return "default-handler"; },
      podDnsConfig() {
        return { warnings: [{ reason: "DNSConfigForming", message: "warning" }], config: { searches: ["svc.local"] } };
      },
      recordPodWarningEvent(_current: KubernetesObject, reason: string, message: string) { calls.push(`warning:${reason}:${message}`); },
      cri: {
        async listPodSandboxes() {
          return { items: [
            { id: "", state: "SANDBOX_READY", created_at: "3" },
            { id: "duplicate", state: "SANDBOX_READY", created_at: "2" },
            { id: "stopped", state: "SANDBOX_NOTREADY", created_at: "1" },
          ] };
        },
        async stopPodSandbox({ pod_sandbox_id }: { pod_sandbox_id: string }) { calls.push(`stop:${pod_sandbox_id}`); },
        async removePodSandbox({ pod_sandbox_id }: { pod_sandbox_id: string }) { calls.push(`remove:${pod_sandbox_id}`); },
        async runPodSandbox() { calls.push("run"); return { pod_sandbox_id: "" }; },
      },
      buildSandboxConfig(...args: unknown[]) { attempt = args[5]; return {}; },
    }) as unknown as PodRuntimeReconciler;
    const internals = reconciler as unknown as {
      ensureSandbox(current: KubernetesObject, spec: Record<string, unknown>, uid: string, namespace: string, name: string): Promise<unknown>;
    };

    await assert.rejects(internals.ensureSandbox(makePod("replace"), {}, "replace", "default", "web"), /empty Pod sandbox ID/);

    assert.equal(attempt, 3);
    assert.deepEqual(calls, [
      "handler",
      "warning:DNSConfigForming:warning",
      "stop:duplicate",
      "remove:duplicate",
      "stop:stopped",
      "remove:stopped",
      "run",
    ]);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test("sandbox reconciliation validates user namespace support and configures isolated sandboxes", async () => {
  const unsupported = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    async ensurePodResources() {},
    podWithReportedContainerResources(current: KubernetesObject) { return current; },
    cri: { async listPodSandboxes() { return { items: [] }; } },
  }) as unknown as PodRuntimeReconciler;
  const unsupportedInternals = unsupported as unknown as {
    ensureSandbox(current: KubernetesObject, spec: Record<string, unknown>, uid: string, namespace: string, name: string): Promise<unknown>;
  };
  await assert.rejects(
    unsupportedInternals.ensureSandbox(makePod("unsupported"), { hostUsers: false }, "unsupported", "default", "web"),
    /UserNamespacesSupport feature is disabled/,
  );

  const handlerUnsupported = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    async ensurePodResources() {},
    podWithReportedContainerResources(current: KubernetesObject) { return current; },
    async runtimeHandlerForPod() { return "isolated"; },
    async mountCapabilities() {
      return { handlers: new Map([["isolated", { recursiveReadOnlyMounts: false, userNamespaces: false }]]),
        mountOptions: false, userNamespacesHostNetwork: false };
    },
    userNamespaces: { async getOrCreate() { return { mode: "POD" }; }, async hasAllocation() { return false; } },
    cri: { async listPodSandboxes() { return { items: [] }; } },
  }) as unknown as PodRuntimeReconciler;
  const handlerInternals = handlerUnsupported as unknown as {
    ensureSandbox(current: KubernetesObject, spec: Record<string, unknown>, uid: string, namespace: string, name: string): Promise<unknown>;
  };
  await assert.rejects(
    handlerInternals.ensureSandbox(makePod("unsupported-handler"), { hostUsers: false }, "unsupported-handler", "default", "web"),
    /does not support user namespaces/,
  );

  const directory = await mkdtemp(join(tmpdir(), "pod-sandbox-isolated-"));
  let configuredNamespace: unknown;
  const calls: string[] = [];
  try {
    const reconciler = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
      podDataDirectory: directory,
      userNamespacesHostNetwork: true,
      async ensurePodResources() {},
      podWithReportedContainerResources(current: KubernetesObject) { return current; },
      async runtimeHandlerForPod() { return "isolated"; },
      async mountCapabilities() {
        return { handlers: new Map([["isolated", { recursiveReadOnlyMounts: false, userNamespaces: true }]]),
          mountOptions: false, userNamespacesHostNetwork: true };
      },
      userNamespaces: {
        async getOrCreate(uid: string) { calls.push(`namespace:${uid}`); return { mode: "POD" }; },
        async hasAllocation() { return false; },
      },
      podDnsConfig() { return { warnings: [], config: { searches: ["svc.local"] } }; },
      async recordPodWarningEvent() {},
      cri: {
        async listPodSandboxes() { return { items: [] }; },
        async runPodSandbox() { calls.push("run"); return { pod_sandbox_id: "isolated-sandbox" }; },
      },
      buildSandboxConfig(...args: unknown[]) { configuredNamespace = args[7]; return {}; },
    }) as unknown as PodRuntimeReconciler;
    const internals = reconciler as unknown as {
      ensureSandbox(current: KubernetesObject, spec: Record<string, unknown>, uid: string, namespace: string, name: string): Promise<{ id: string }>;
    };

    const result = await internals.ensureSandbox(makePod("isolated"), { hostUsers: false, hostNetwork: true }, "isolated", "default", "web");

    assert.equal(result.id, "isolated-sandbox");
    assert.deepEqual(configuredNamespace, { mode: "POD" });
    assert.deepEqual(calls, ["namespace:isolated", "run"]);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test("sandbox resize applies growth before container work and reduction afterward", async () => {
  const defaults = sandboxResizeHarness({}, {});
  await defaults.internals.updateSandboxResourcesForResize(defaults.current, "sandbox", defaults.previousStatus, "before");
  assert.equal(defaults.updates.length, 0);
  assert.equal(defaults.cgroupCalls.length, 1);

  const unchanged = sandboxResizeHarness(
    { cpu_shares: "1024", cpu_quota: "50000", memory_limit_in_bytes: "1024" },
    { cpu_shares: "1024", cpu_quota: "50000", memory_limit_in_bytes: "1024" },
  );
  await unchanged.internals.updateSandboxResourcesForResize(unchanged.current, "sandbox", unchanged.previousStatus, "before");
  assert.equal(unchanged.updates.length, 0);
  assert.equal(unchanged.cgroupCalls.length, 1);

  const growth = sandboxResizeHarness(
    { cpu_shares: "1024", cpu_quota: "50000", memory_limit_in_bytes: "1024" },
    { cpu_shares: "2048", cpu_quota: "20000", memory_limit_in_bytes: "1024" },
  );
  await growth.internals.updateSandboxResourcesForResize(growth.current, "sandbox", growth.previousStatus, "before");
  assert.deepEqual(growth.updates[0]?.resources, {
    cpu_shares: "2048", cpu_quota: "50000", memory_limit_in_bytes: "1024",
  });
  assert.equal(growth.cgroupCalls[0]?.cpuRequestMilli, 2_000n);

  const reduction = sandboxResizeHarness(
    { cpu_shares: "2048", cpu_quota: "50000", memory_limit_in_bytes: "2048" },
    { cpu_shares: "1024", cpu_quota: "50000", memory_limit_in_bytes: "1024" },
  );
  await reduction.internals.updateSandboxResourcesForResize(reduction.current, "sandbox", reduction.previousStatus, "after");
  assert.deepEqual(reduction.updates[0]?.resources, {
    cpu_shares: "1024", cpu_quota: "50000", memory_limit_in_bytes: "1024",
  });
  assert.equal(reduction.cgroupCalls[0]?.cpuRequestMilli, 2_000n);

  const mixedDirections = sandboxResizeHarness(
    { cpu_shares: "2048", cpu_quota: "50000", memory_limit_in_bytes: "1024" },
    { cpu_shares: "1024", cpu_quota: "-1", memory_limit_in_bytes: "0" },
    { previousOverhead: { cpu_quota: "25000" } },
  );
  const signal = new AbortController().signal;
  await mixedDirections.internals.updateSandboxResourcesForResize(
    mixedDirections.current, "sandbox", mixedDirections.previousStatus, "before", signal,
  );
  assert.deepEqual(mixedDirections.updates[0]?.resources, {
    cpu_shares: "2048", cpu_quota: "-1", memory_limit_in_bytes: "0",
  });
  assert.equal(mixedDirections.cgroupCalls.length, 1);

  const unlimitedReduction = sandboxResizeHarness(
    { cpu_shares: "1024", cpu_quota: "-1", memory_limit_in_bytes: "0" },
    { cpu_shares: "1024", cpu_quota: "50000", memory_limit_in_bytes: "1024" },
  );
  await unlimitedReduction.internals.updateSandboxResourcesForResize(
    unlimitedReduction.current, "sandbox", unlimitedReduction.previousStatus, "after",
  );
  assert.deepEqual(unlimitedReduction.updates[0]?.resources, {
    cpu_shares: "1024", cpu_quota: "50000", memory_limit_in_bytes: "1024",
  });
});

test("sandbox resize handles runtime failures, pod-level errors, and cgroup rollback", async () => {
  const runtimeError = new Error("CRI resize unavailable");
  const bestEffort = sandboxResizeHarness(
    { cpu_shares: "1024", cpu_quota: "50000", memory_limit_in_bytes: "1024" },
    { cpu_shares: "2048", cpu_quota: "50000", memory_limit_in_bytes: "1024" },
    { runtimeError },
  );
  await bestEffort.internals.updateSandboxResourcesForResize(bestEffort.current, "sandbox", bestEffort.previousStatus, "before");
  assert.equal(bestEffort.updates.length, 1);
  assert.equal(bestEffort.cgroupCalls.length, 1);

  const podLevelFailure = sandboxResizeHarness(
    { cpu_shares: "1024", cpu_quota: "50000", memory_limit_in_bytes: "1024" },
    { cpu_shares: "2048", cpu_quota: "50000", memory_limit_in_bytes: "1024" },
    { podLevelResizeEnabled: true, runtimeError: "runtime rejected resources" },
  );
  await assert.rejects(
    podLevelFailure.internals.updateSandboxResourcesForResize(
      podLevelFailure.current, "sandbox", podLevelFailure.previousStatus, "before",
    ),
    /Pod-level resource update failed: runtime rejected resources/,
  );
  assert.equal(podLevelFailure.cgroupCalls.length, 0);

  const cgroupError = new Error("cgroup resize failed");
  const rollback = sandboxResizeHarness(
    { cpu_shares: "1024", cpu_quota: "50000", memory_limit_in_bytes: "1024" },
    { cpu_shares: "2048", cpu_quota: "50000", memory_limit_in_bytes: "1024" },
    { cgroupError, previousOverhead: { cpu_quota: "25000" } },
  );
  const signal = new AbortController().signal;
  await assert.rejects(
    rollback.internals.updateSandboxResourcesForResize(
      rollback.current, "sandbox", rollback.previousStatus, "before", signal,
    ),
    (error) => error === cgroupError,
  );
  assert.equal(rollback.updates.length, 2);
  assert.deepEqual(rollback.updates[1]?.resources, {
    cpu_shares: "1024", cpu_quota: "50000", memory_limit_in_bytes: "1024",
  });
});
