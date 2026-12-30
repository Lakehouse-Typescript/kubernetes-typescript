import assert from "node:assert/strict";
import test from "node:test";
import type { KubernetesObject } from "../../src/api/types.js";
import { decreasingMemoryLimits, memoryResizeError } from "../../src/node/pod-memory-resize.js";
import { PodRuntimeReconciler } from "../../src/node/pod-runtime-reconciler.js";

function pod(memory: string): KubernetesObject {
  return {
    apiVersion: "v1", kind: "Pod", metadata: { name: "app", namespace: "default", uid: "app" },
    spec: {
      containers: [{ name: "app", resources: { limits: { memory } } }],
      initContainers: [
        { name: "setup", resources: { limits: { memory } } },
        { name: "sidecar", restartPolicy: "Always", resources: { limits: { memory } } },
      ],
    },
    status: {
      containerStatuses: [{ name: "app", state: { running: {} }, resources: { limits: { memory } } }],
      initContainerStatuses: [
        { name: "setup", state: { terminated: {} }, resources: { limits: { memory } } },
        { name: "sidecar", state: { running: {} }, resources: { limits: { memory } } },
      ],
    },
  };
}

test("memory limits are checked for running containers and sidecars", () => {
  const limits = decreasingMemoryLimits(pod("256Mi"), pod("128Mi"), 512n, 256n);
  assert.equal(limits.pod, 256n);
  assert.deepEqual([...limits.containers], [["app", 134217728n], ["sidecar", 134217728n]]);
  assert.equal(memoryResizeError(limits, 255n, new Map([["app", 1n], ["sidecar", 0n]])), undefined);
  assert.match(memoryResizeError(limits, 256n, new Map([["app", 134217728n]])) ?? "", /below current usage/);
  assert.match(memoryResizeError(limits, undefined, new Map()) ?? "", /missing pod memory usage/);
  assert.equal(decreasingMemoryLimits(pod("128Mi"), pod("256Mi"), 256n, 512n).containers.size, 0);
  assert.equal(decreasingMemoryLimits(pod("128Mi"), pod("256Mi"), undefined, 512n).pod, 512n);
});

test("memory resize planning tolerates malformed specs and inactive containers", () => {
  const previous = {
    apiVersion: "v1", kind: "Pod", metadata: { name: "app", namespace: "default" },
    spec: 7, status: null,
  } as unknown as KubernetesObject;
  const desired: KubernetesObject = {
    apiVersion: "v1", kind: "Pod", metadata: { name: "app", namespace: "default" },
    spec: { containers: [
      { resources: { limits: { memory: "128Mi" } } },
      { name: "stopped", resources: { limits: { memory: "128Mi" } } },
    ] },
  };
  assert.deepEqual([...decreasingMemoryLimits(previous, desired, undefined, undefined).containers], []);
  assert.deepEqual([...decreasingMemoryLimits(previous, { ...desired, spec: null } as unknown as KubernetesObject,
    undefined, undefined).containers], []);

  const old = pod("256Mi");
  old.status = { containerStatuses: [{ name: "app", state: { terminated: {} } }] };
  const next = pod("128Mi");
  assert.deepEqual([...decreasingMemoryLimits(old, next, undefined, undefined).containers], []);
});

test("resize waits for usage before updating sandbox resources", async () => {
  const old = pod("256Mi"), desired = pod("128Mi");
  const updates: string[] = [];
  let usage = 268435456n;
  const instance = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    podLevelResizeEnabled: false,
    podQosOptions: {},
    cgroups: { async podMemoryUsage() { return usage; } },
    cri: {
      async listContainerStats() {
        return { stats: ["app", "sidecar"].map((name) => ({
          attributes: { metadata: { name } }, memory: { usage_bytes: { value: "1" } },
        })) };
      },
    },
    async admitPodResize() { return { changed: true, admitted: true }; },
    async writeStatus() { updates.push("status"); },
    async updateSandboxResourcesForResize() { updates.push("sandbox"); },
  }) as unknown as {
    preparePodResize(pod: KubernetesObject, status: Record<string, unknown>, base: Record<string, unknown>, sandbox: string):
      Promise<{ admitted: boolean; reason?: string; message?: string }>;
  };
  const pending = await instance.preparePodResize(desired, structuredClone(old.status!), {}, "sandbox");
  assert.equal(pending.admitted, false);
  assert.equal(pending.reason, "Deferred");
  assert.match(pending.message ?? "", /pod memory limit/);
  assert.deepEqual(updates, ["status"]);
  usage = 1n;
  const admitted = await instance.preparePodResize(desired, structuredClone(old.status!), {}, "sandbox");
  assert.equal(admitted.admitted, true);
  assert.deepEqual(updates, ["status", "status", "sandbox"]);
});

test("memory resize reads sandbox and container usage when cgroup usage is unavailable", async () => {
  const old = pod("256Mi"), desired = pod("128Mi");
  let unavailable = false, usage = "1";
  const calls: string[] = [];
  const instance = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    podLevelResizeEnabled: false, podQosOptions: {},
    cgroups: { async podMemoryUsage() { return undefined; } },
    cri: {
      async listPodSandboxStats() {
        calls.push("sandbox");
        if (unavailable) throw new Error("runtime unavailable");
        return { stats: [{ attributes: { id: "sandbox" }, linux: { memory: { usage_bytes: { value: usage } } } }] };
      },
      async listContainerStats() {
        calls.push("containers");
        return { stats: ["app", "sidecar"].map((name) => ({ attributes: { metadata: { name } }, memory: { usage_bytes: { value: "1" } } })) };
      },
    },
  }) as unknown as {
    validateMemoryResize(pod: KubernetesObject, previous: Record<string, unknown>, sandbox: string, signal?: AbortSignal): Promise<string | undefined>;
  };
  assert.equal(await instance.validateMemoryResize(desired, old.status!, "sandbox"), undefined);
  assert.deepEqual(calls, ["sandbox", "containers"]);
  usage = "268435456";
  assert.match(await instance.validateMemoryResize(desired, old.status!, "sandbox") ?? "", /below current usage/);
  unavailable = true;
  assert.match(await instance.validateMemoryResize(desired, old.status!, "sandbox") ?? "", /unable to read memory usage/);
  await assert.rejects(instance.validateMemoryResize(desired, old.status!, "sandbox", AbortSignal.abort()), /runtime unavailable/);
});
