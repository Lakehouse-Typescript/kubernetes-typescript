import assert from "node:assert/strict";
import test from "node:test";
import { resolveFeatureGates } from "../src/config/feature-gates.js";
import { effectivePodResourceState, podLevelResizeChanged, podWithReportedLevelResources } from "../src/node/pod-resource-state.js";
import { PodRuntimeReconciler } from "../src/node/pod-runtime-reconciler.js";
import { KubernetesApiClient, KubernetesApiError } from "../src/node/kubernetes-api-client.js";
import { podRequestsForScheduling } from "../src/scheduler/default-scheduler.js";
import { KubeApiServer } from "../src/server/kube-api-server.js";
import { mergePodResizeFields, validatePodResize } from "../src/server/pod-update-validation.js";
import type { KubernetesObject } from "../src/api/types.js";
import { nodeDeclaredFeatureCauses, podLevelResizeFeature } from "../src/api/node-declared-features.js";

function pod(): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { name: "p", namespace: "default" }, spec: {
    resources: { requests: { cpu: "1", memory: "1Gi" }, limits: { cpu: "2", memory: "2Gi" } },
    containers: [{ name: "app", image: "app", resources: { requests: { cpu: "500m", memory: "512Mi" } } }],
  } };
}

test("Pod-level resize preserves immutable resources and QoS", () => {
  assert.equal(resolveFeatureGates().InPlacePodLevelResourcesVerticalScaling, true);
  assert.equal(resolveFeatureGates({}, "1.36").InPlacePodLevelResourcesVerticalScaling, true);
  const old = pod(), candidate = pod();
  (candidate.spec!.resources as { requests: { cpu: string } }).requests.cpu = "1500m";
  const merged = mergePodResizeFields(candidate, old);
  assert.doesNotThrow(() => validatePodResize(merged, old));
  assert.throws(() => validatePodResize(merged, old, false), /invalid/);
  const removed = pod();
  delete removed.spec!.resources;
  assert.throws(() => validatePodResize(mergePodResizeFields(removed, old), old), /invalid/);
  const changed = pod();
  (changed.spec!.resources as { requests: Record<string, string> }).requests["hugepages-2Mi"] = "2Mi";
  assert.throws(() => validatePodResize(mergePodResizeFields(changed, old), old), /invalid/);
});

test("node state and scheduler retain allocated resources during resize", () => {
  const old = pod(), desired = pod();
  const state = effectivePodResourceState(old);
  (desired.spec!.resources as { requests: { cpu: string; memory: string } }).requests = { cpu: "500m", memory: "1536Mi" };
  desired.status = { ...state, containerStatuses: [{ name: "app", state: { running: {} } }] };
  assert.equal(podLevelResizeChanged(desired, desired.status), true);
  const reported = podWithReportedLevelResources(desired, desired.status, "reported");
  const held = podWithReportedLevelResources(desired, desired.status, "max");
  assert.equal(((reported.spec!.resources as { requests: { cpu: string } }).requests.cpu), "1");
  assert.equal(((held.spec!.resources as { requests: { memory: string } }).requests.memory), "1536Mi");
  const requests = podRequestsForScheduling(desired);
  assert.equal(requests.get("cpu"), 1000n);
  assert.equal(requests.get("memory"), 1610612736n);
  desired.status = { ...effectivePodResourceState(desired), containerStatuses: [{ name: "app", state: { running: {} } }] };
  assert.equal(podLevelResizeChanged(desired, desired.status), false);
  assert.equal(podRequestsForScheduling(desired).get("cpu"), 500n);
});

test("node checks capacity and applies Pod-level sandbox changes", async () => {
  const old = pod(), desired = pod();
  desired.status = { ...effectivePodResourceState(old), containerStatuses: [{ name: "app", state: { running: {} } }] };
  (desired.spec!.resources as { requests: { cpu: string } }).requests.cpu = "1500m";
  const updates: unknown[] = [];
  const node = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    nodeName: "node", podLevelResizeEnabled: true,
    api: { async get() { return { status: { allocatable: { cpu: "4", memory: "8Gi" } } }; }, async list() { return { items: [] }; } },
    cri: { async updatePodSandboxResources(request: unknown) { updates.push(request); } },
  }) as unknown as {
    admitPodResize(pod: KubernetesObject, status: Record<string, unknown>): Promise<{ changed: boolean; admitted: boolean }>;
    updateSandboxResourcesForResize(pod: KubernetesObject, sandbox: string, status: Record<string, unknown>, phase: "before" | "after"): Promise<void>;
    cri: { updatePodSandboxResources(): Promise<void> };
  };
  assert.deepEqual(await node.admitPodResize(desired, desired.status), { changed: true, admitted: true });
  await node.updateSandboxResourcesForResize(desired, "sandbox", desired.status, "before");
  assert.equal(updates.length, 1);
  node.cri.updatePodSandboxResources = async () => { throw new Error("runtime unavailable"); };
  await assert.rejects(node.updateSandboxResourcesForResize(desired, "sandbox", desired.status, "before"), /Pod-level resource update failed/);
  (desired.spec!.resources as { requests: { cpu: string } }).requests.cpu = "5";
  assert.equal((await node.admitPodResize(desired, desired.status)).admitted, false);
});

test("declared features use valid sorted unique names", () => {
  const node: KubernetesObject = { apiVersion: "v1", kind: "Node", metadata: { name: "node" },
    status: { declaredFeatures: ["Alpha", "Beta/subFeature"] } };
  assert.deepEqual(nodeDeclaredFeatureCauses(node), []);
  node.status = { declaredFeatures: ["Beta", "Alpha", "Alpha", "invalid-name"] };
  assert.equal(nodeDeclaredFeatureCauses(node).length, 3);
});

test("bound Pod resource changes require the node's declared feature", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token" });
  await server.listen();
  const native = (server as unknown as { server: { address(): { port: number } } }).server;
  const base = `http://127.0.0.1:${native.address().port}/api/v1`;
  const headers = { authorization: "Bearer admin-token", "content-type": "application/json" };
  const send = (path: string, method: string, body: unknown, patch = false) => fetch(base + path, {
    method, headers: { ...headers, ...(patch ? { "content-type": "application/merge-patch+json" } : {}) }, body: JSON.stringify(body),
  });
  try {
    const created = await send("/namespaces/default/pods", "POST", { ...pod(), spec: { ...pod().spec, nodeName: "worker" } });
    assert.equal(created.status, 201, await created.text());
    const resize = () => send("/namespaces/default/pods/p/resize", "PATCH", { spec: { resources: { requests: { cpu: "1500m" } } } }, true);
    assert.equal((await resize()).status, 403);
    const node = await send("/nodes", "POST", { apiVersion: "v1", kind: "Node", metadata: { name: "worker" } });
    assert.equal(node.status, 201, await node.text());
    const client = new KubernetesApiClient(base.replace(/\/api\/v1$/, ""), "admin-token");
    await assert.rejects(client.patchStatus("/api/v1/nodes/worker", undefined, {
      daemonEndpoints: { kubeletEndpoint: { Port: "10250" } },
    }), (error: unknown) => error instanceof KubernetesApiError && /kubeletEndpoint.Port/.test(error.message));
    assert.equal((await resize()).status, 403);
    const status = await send("/nodes/worker/status", "PATCH", { status: {
      declaredFeatures: [podLevelResizeFeature], daemonEndpoints: { kubeletEndpoint: { Port: 10250 } },
    } }, true);
    assert.equal(status.status, 200, await status.text());
    const allowed = await resize();
    assert.equal(allowed.status, 200, await allowed.text());
  } finally { await server.close(); }
});

test("the resize subresource honors the Pod-level scaling gate", async () => {
  for (const enabled of [true, false]) {
    const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token",
      inPlacePodLevelResourcesVerticalScaling: enabled });
    await server.listen();
    const native = (server as unknown as { server: { address(): { port: number } } }).server;
    const base = `http://127.0.0.1:${native.address().port}/api/v1/namespaces/default/pods`;
    const headers = { authorization: "Bearer admin-token", "content-type": "application/json" };
    try {
      const created = await fetch(base, { method: "POST", headers, body: JSON.stringify(pod()) });
      assert.equal(created.status, 201, await created.text());
      const patch = (path: string) => fetch(base + path, { method: "PATCH", headers: { ...headers, "content-type": "application/merge-patch+json" },
        body: JSON.stringify({ spec: { resources: { requests: { cpu: "1500m" } } } }) });
      const normal = await patch("/p");
      assert.equal(normal.status, 422, await normal.text());
      const resize = await patch("/p/resize");
      const body = await resize.text();
      assert.equal(resize.status, enabled ? 200 : 422, body);
      if (enabled) assert.equal((JSON.parse(body) as { spec: { resources: { requests: { cpu: string } } } }).spec.resources.requests.cpu, "1500m");
    } finally { await server.close(); }
  }
});
