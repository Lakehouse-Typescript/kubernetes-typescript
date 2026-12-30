import assert from "node:assert/strict";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import { PodRuntimeReconciler, type PodStreamingRequest } from "../../../src/node/pod-runtime-reconciler.js";

test("runtime streaming preserves CRI order for equal sandbox and container timestamps", async () => {
  const pod: KubernetesObject = {
    apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "default", uid: "uid" },
    spec: { nodeName: "node" },
  };
  const selected: Array<[string, string]> = [];
  const sandboxes = ["sandbox-first", "sandbox-second"].map((id) => ({
    id, state: "SANDBOX_READY", created_at: "10",
  }));
  const containers = ["container-first", "container-second"].map((id) => ({
    id, state: "CONTAINER_RUNNING", created_at: "20",
    labels: { "io.kubernetes.pod.uid": "uid", "io.kubernetes.container.name": "app" },
  }));
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    nodeName: "node", activePods: new Map([["uid", pod]]),
    cri: {
      async listPodSandboxes() { return { items: sandboxes }; },
      async listContainers() { return { containers }; },
      async portForward(request: { pod_sandbox_id: string }) { selected.push(["sandbox", request.pod_sandbox_id]); return { url: "http://127.0.0.1:1234/stream" }; },
      async exec(request: { container_id: string }) { selected.push(["container", request.container_id]); return { url: "http://127.0.0.1:1234/stream" }; },
    },
  }) as unknown as PodRuntimeReconciler;
  const request: PodStreamingRequest = {
    operation: "portforward", namespace: "default", podName: "web", podUid: "uid", query: new URLSearchParams("port=80"),
  };

  await runtime.streamUrl(request);
  await runtime.streamUrl({ ...request, operation: "exec", containerName: "app", query: new URLSearchParams() });

  assert.deepEqual(selected, [["sandbox", "sandbox-first"], ["container", "container-first"]]);
});
