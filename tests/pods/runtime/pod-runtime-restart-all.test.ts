import assert from "node:assert/strict";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import { PodRuntimeReconciler } from "../../../src/node/pod-runtime-reconciler.js";

function fixture(failStop = false) {
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "default", uid: "uid" },
    status: { phase: "Running", conditions: [{ type: "Initialized", status: "True" }],
      initContainerStatuses: [{ name: "init", restartCount: 1, containerID: "runtime://init" }],
      containerStatuses: [{ name: "app", restartCount: 2, containerID: "runtime://app", state: { running: {} } }],
      ephemeralContainerStatuses: [{ name: "debug", containerID: "runtime://debug" }] } };
  const calls: string[] = [], writes: Array<Record<string, unknown>> = [];
  const containers = [
    { id: "init", state: "CONTAINER_EXITED", metadata: { name: "init", attempt: 1 }, labels: { "io.kubernetes.pod.uid": "uid" } },
    { id: "app", state: "CONTAINER_RUNNING", metadata: { name: "app", attempt: 3 }, labels: { "io.kubernetes.pod.uid": "uid" } },
    { id: "debug", state: "CONTAINER_RUNNING", metadata: { name: "debug" },
      labels: { "io.kubernetes.pod.uid": "uid", "io.kubernetes.container.type": "ephemeral" } },
    { id: "other", state: "CONTAINER_RUNNING", metadata: { name: "other" }, labels: { "io.kubernetes.pod.uid": "other" } },
  ];
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    probeStates: new Map(),
    cri: {
      async listContainers() { return { containers }; },
      async stopContainer(request: { container_id: string }) {
        calls.push("stop:" + request.container_id);
        if (failStop) throw new Error("runtime unavailable");
      },
      async removeContainer(request: { container_id: string }) { calls.push("remove:" + request.container_id); },
    },
    async writeStatus(_pod: KubernetesObject, status: Record<string, unknown>) { writes.push(status); pod.status = status; },
    requestReconciliation() { calls.push("reconcile"); },
  }) as unknown as { restartAllContainers(pod: KubernetesObject, sandbox: string, signal?: AbortSignal): Promise<void> };
  return { pod, runtime, calls, writes };
}

test("restart-all resets owned application and init containers without touching ephemeral containers", async () => {
  const { pod, runtime, calls, writes } = fixture();
  await runtime.restartAllContainers(pod, "sandbox");
  assert.deepEqual(calls, ["stop:app", "remove:init", "remove:app", "reconcile"]);
  assert.equal(writes.length, 2);
  const condition = (writes[1]?.conditions as Array<{ type: string; status: string }>).find((entry) => entry.type === "AllContainersRestarting");
  assert.equal(condition?.status, "False");
  const app = (writes[1]?.containerStatuses as Array<{ restartCount: number; containerID?: string; state: unknown }>)[0]!;
  assert.equal(app.restartCount, 4);
  assert.equal(app.containerID, undefined);
  assert.deepEqual(app.state, { waiting: { reason: "ContainerCreating", message: "All containers are restarting" } });
  assert.deepEqual(writes[1]?.ephemeralContainerStatuses, [{ name: "debug", containerID: "runtime://debug" }]);
});

test("restart-all keeps its pending condition when stopping fails", async () => {
  const { pod, runtime, calls, writes } = fixture(true);
  await assert.rejects(runtime.restartAllContainers(pod, "sandbox"), /runtime unavailable/);
  assert.deepEqual(calls, ["stop:app"]);
  assert.equal(writes.length, 1);
  assert.equal((writes[0]?.conditions as Array<{ type: string; status: string }>)
    .find((entry) => entry.type === "AllContainersRestarting")?.status, "True");
});

test("restart-all resumes an existing restart and skips a Pod without an identity", async () => {
  const { pod, runtime, calls, writes } = fixture();
  pod.status!.conditions = [
    ...(pod.status!.conditions as Array<Record<string, unknown>>),
    { type: "AllContainersRestarting", status: "True", reason: "RestartAllContainers" },
  ];
  await runtime.restartAllContainers(pod, "sandbox", new AbortController().signal);
  assert.equal(writes.length, 1);
  assert.equal((writes[0]?.conditions as Array<{ type: string; status: string }>)
    .find((entry) => entry.type === "AllContainersRestarting")?.status, "False");
  assert.deepEqual(calls, ["stop:app", "remove:init", "remove:app", "reconcile"]);

  const missingIdentity = fixture();
  delete missingIdentity.pod.metadata.uid;
  await missingIdentity.runtime.restartAllContainers(missingIdentity.pod, "sandbox");
  assert.deepEqual(missingIdentity.calls, []);
  assert.deepEqual(missingIdentity.writes, []);
});
