import assert from "node:assert/strict";
import test from "node:test";
import { PodRuntimeReconciler } from "../../../src/node/pod-runtime-reconciler.js";

test("node Pod lists preserve desired specs and report only owned runtime Pods", async () => {
  const desired = { apiVersion: "v1", kind: "Pod", metadata: { uid: "desired", name: "pending", namespace: "ns" },
    spec: { containers: [{ name: "app", image: "app" }] } };
  const owner = { "kubernetes-typescript.io/node-name": "node" };
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    nodeName: "node", activePods: new Map([["desired", desired]]), cri: {
      listPodSandboxes: async () => ({ items: [
        { id: "ready", state: "SANDBOX_READY", labels: owner, metadata: { uid: "ready", name: "ready", namespace: "ns", attempt: 1 } },
        { id: "starting", state: "SANDBOX_NOTREADY", labels: owner, metadata: { uid: "starting", name: "starting", namespace: "ns" } },
        { id: "foreign", state: "SANDBOX_READY", labels: { "kubernetes-typescript.io/node-name": "other" },
          metadata: { uid: "foreign", name: "foreign", namespace: "ns" } },
      ] }),
      listContainers: async () => ({ containers: [
        { pod_sandbox_id: "ready", state: "CONTAINER_RUNNING", metadata: { name: "app" }, image: { image: "app" } },
        { pod_sandbox_id: "starting", state: "CONTAINER_RUNNING", metadata: { name: "sidecar" }, image: { image: "sidecar" } },
        { pod_sandbox_id: "foreign", state: "CONTAINER_RUNNING", metadata: { name: "foreign" } },
        { pod_sandbox_id: "ready", state: "CONTAINER_EXITED", metadata: { name: "finished" } },
      ] }),
    },
  }) as unknown as PodRuntimeReconciler;
  const copies = runtime.desiredPods();
  copies[0]!.metadata.name = "changed";
  assert.equal(runtime.desiredPods()[0]?.metadata.name, "pending");
  const running = await runtime.runningPods();
  assert.deepEqual(running.map(({ metadata, spec }) => ({ metadata, spec })), [
    { metadata: { uid: "ready", name: "ready", namespace: "ns" }, spec: { containers: [{ name: "app", image: "app" }] } },
    { metadata: { uid: "starting", name: "starting", namespace: "ns" }, spec: { containers: [{ name: "sidecar", image: "sidecar" }] } },
  ]);
});
