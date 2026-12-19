import assert from "node:assert/strict";
import test from "node:test";
import type { KubernetesObject } from "../src/api/types.js";
import { PodRuntimeReconciler } from "../src/node/pod-runtime-reconciler.js";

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
    nodeName: "node", activePods: new Map([["uid", current]]), reconciliations: new Map(), pendingPods: new Map(),
    retirements: new Map(), retiredPods: new Map(), shutdownPodStatuses: new Map(), evictionsInProgress: new Set(), evictedPods: new Set(),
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
