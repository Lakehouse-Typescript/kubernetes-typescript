import assert from "node:assert/strict";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import { PodRuntimeReconciler, PodStreamError, type PodStreamingRequest } from "../../../src/node/pod-runtime-reconciler.js";

test("Pod streams use the current running sandbox and preserve stream options", async () => {
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "default", uid: "uid" },
    spec: { nodeName: "node" } };
  const calls: Array<[string, object]> = [];
  let runningContainersAvailable = true;
  let url = "http://127.0.0.1:1234/stream";
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    nodeName: "node", activePods: new Map([["uid", pod]]),
    cri: {
      async listPodSandboxes() { return { items: [
        { id: "old", state: "SANDBOX_READY", created_at: "1" },
        { id: "current", state: "SANDBOX_READY", created_at: "2" },
        { id: "stopped", state: "SANDBOX_NOTREADY", created_at: "3" },
      ] }; },
      async listContainers() { return { containers: runningContainersAvailable ? [
        { id: "old", state: "CONTAINER_RUNNING", created_at: "1", labels: { "io.kubernetes.pod.uid": "uid", "io.kubernetes.container.name": "app" } },
        { id: "current", state: "CONTAINER_RUNNING", created_at: "2", labels: { "io.kubernetes.pod.uid": "uid", "io.kubernetes.container.name": "app" } },
      ] : [] }; },
      async exec(request: object) { calls.push(["exec", request]); return { url }; },
      async attach(request: object) { calls.push(["attach", request]); return { url }; },
      async portForward(request: object) { calls.push(["portforward", request]); return { url }; },
    },
  }) as unknown as PodRuntimeReconciler;
  const request: PodStreamingRequest = { operation: "exec", namespace: "default", podName: "web", podUid: "uid",
    containerName: "app", query: new URLSearchParams("command=echo&command=hello&stdout=true&stderr=true&tty=true") };
  assert.equal(await runtime.streamUrl(request), url);
  assert.deepEqual(calls[0], ["exec", { container_id: "current", cmd: ["echo", "hello"], stdin: false, stdout: true, stderr: false, tty: true }]);
  await runtime.streamUrl({ ...request, operation: "attach" });
  assert.deepEqual(calls[1], ["attach", { container_id: "current", stdin: false, stdout: true, stderr: false, tty: true }]);
  await runtime.streamUrl({ ...request, query: new URLSearchParams("command=echo&stdin=false&stdout=false&stderr=false&tty=false") });
  assert.deepEqual(calls[2], ["exec", { container_id: "current", cmd: ["echo"], stdin: false, stdout: false, stderr: false, tty: false }]);
  await runtime.streamUrl({ ...request, operation: "portforward", query: new URLSearchParams("ports=8080,9090&port=80") });
  assert.deepEqual(calls[3], ["portforward", { pod_sandbox_id: "current", port: [80, 8080, 9090] }]);
  const status = (code: number) => (error: unknown) => error instanceof PodStreamError && error.statusCode === code;
  await assert.rejects(runtime.streamUrl({ ...request, podUid: "missing" }), status(404));
  await assert.rejects(runtime.streamUrl({ ...request, signal: AbortSignal.abort() }), status(503));
  await assert.rejects(runtime.streamUrl({ ...request, containerName: undefined }), status(400));
  runningContainersAvailable = false;
  await assert.rejects(runtime.streamUrl(request), status(404));
  runningContainersAvailable = true;
  await assert.rejects(runtime.streamUrl({ ...request, query: new URLSearchParams("stdout=invalid") }), status(400));
  await assert.rejects(runtime.streamUrl({ ...request, operation: "portforward", query: new URLSearchParams("port=65536") }), status(400));
  url = "";
  await assert.rejects(runtime.streamUrl(request), status(502));
  url = "invalid";
  await assert.rejects(runtime.streamUrl(request), status(502));
  url = "ftp://127.0.0.1:1234/stream";
  await assert.rejects(runtime.streamUrl(request), status(502));
  url = "http://user:secret@127.0.0.1:1234/stream";
  await assert.rejects(runtime.streamUrl(request), status(502));
  url = undefined as unknown as string;
  await assert.rejects(runtime.streamUrl(request), status(502));
});
