import assert from "node:assert/strict";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import { podActiveDeadline } from "../../../src/node/pod-active-deadline.js";
import { PodRuntimeReconciler } from "../../../src/node/pod-runtime-reconciler.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";

function pod(seconds?: number, start?: string): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "default", uid: "uid" },
    spec: { nodeName: "worker", terminationGracePeriodSeconds: 12, containers: [{ name: "web", image: "web" }],
      ...(seconds === undefined ? {} : { activeDeadlineSeconds: seconds }) },
    status: { phase: "Running", ...(start === undefined ? {} : { startTime: start }) } };
}

test("active deadlines use the node start time and include the boundary", () => {
  const start = "2026-01-01T00:00:00.000Z";
  assert.equal(podActiveDeadline(pod(5, start)), Date.parse(start) + 5_000);
  assert.equal(podActiveDeadline(pod(0, start)), Date.parse(start));
  assert.equal(podActiveDeadline(pod(5)), undefined);
  assert.equal(podActiveDeadline(pod(5, "invalid")), undefined);
  for (const seconds of [-1, 1.5, 2_147_483_648]) assert.equal(podActiveDeadline(pod(seconds, start)), undefined);
});

test("expired Pods stop with their grace period and report a terminal status", async () => {
  const calls: unknown[] = [];
  const statuses: Array<Record<string, unknown>> = [];
  const instance = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    nodeName: "worker", retryStates: new Map(), deadlineExceededPods: new Set(),
    recordPodEvent(_pod: KubernetesObject, type: string, reason: string) { calls.push([type, reason]); },
    async terminatePod(_uid: string, grace: unknown, afterStop: (containers: unknown[]) => Promise<void>) {
      calls.push(["stop", grace]);
      await afterStop([]);
    },
    async stoppedContainerStatuses() { return []; },
    async writeStatus(_pod: KubernetesObject, status: Record<string, unknown>) { statuses.push(status); },
  }) as unknown as { reconcilePod(pod: KubernetesObject): Promise<void>; deadlineExceededPods: Set<string> };
  await instance.reconcilePod(pod(1, new Date(Date.now() - 2_000).toISOString()));
  assert.deepEqual(calls, [["Normal", "DeadlineExceeded"], ["stop", 12]]);
  assert.equal(statuses[0]?.phase, "Failed");
  assert.equal(statuses[0]?.reason, "DeadlineExceeded");
  assert.equal((statuses[0]?.conditions as Array<{ type: string; status: string }>).find((c) => c.type === "Ready")?.status, "False");
  assert.ok(instance.deadlineExceededPods.has("uid"));
});

test("deadline polling schedules only expired active Pods without a reconciliation in progress", () => {
  const expired = pod(1, new Date(Date.now() - 2_000).toISOString());
  const make = (uid: string, changes: Partial<KubernetesObject>): KubernetesObject => ({
    ...structuredClone(expired), metadata: { ...expired.metadata, name: uid, uid }, ...changes,
  });
  const pods = [expired, make("future", { status: { phase: "Running", startTime: new Date().toISOString() },
    spec: { ...expired.spec, activeDeadlineSeconds: 100 } }),
    make("done", { status: { ...expired.status, phase: "Failed" } }),
    make("deleting", { metadata: { name: "deleting", uid: "deleting", namespace: "default", deletionTimestamp: new Date().toISOString() } }),
    make("busy", {})];
  const scheduled: string[] = [];
  const instance = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    stoppingPods: new Set(),
    activePods: new Map(pods.map((item) => [item.metadata.uid, item])),
    reconciliations: new Map([["default/busy/busy", Promise.resolve()]]), reconciliationControllers: new Map(),
    async reconcile(item: KubernetesObject) { scheduled.push(String(item.metadata.uid)); },
  }) as unknown as { enforceActiveDeadlines(signal?: AbortSignal): void };
  instance.enforceActiveDeadlines();
  instance.enforceActiveDeadlines(AbortSignal.abort());
  assert.deepEqual(scheduled, ["uid"]);
});

test("Pod API validates active deadlines on create and permits a shorter deadline", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token" });
  await server.listen();
  const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
  const base = `http://127.0.0.1:${port}/api/v1/namespaces/default/pods`;
  const headers = { authorization: "Bearer admin-token", "content-type": "application/json" };
  const create = (seconds: number) => fetch(base, { method: "POST", headers,
    body: JSON.stringify(pod(seconds)) });
  const patch = (seconds: number) => fetch(base + "/web", { method: "PATCH",
    headers: { ...headers, "content-type": "application/merge-patch+json" },
    body: JSON.stringify({ spec: { activeDeadlineSeconds: seconds } }) });
  try {
    for (const seconds of [0, -1, 2_147_483_648]) assert.equal((await create(seconds)).status, 422);
    assert.equal((await create(10)).status, 201);
    assert.equal((await patch(5)).status, 200);
    assert.equal((await patch(6)).status, 422);
    assert.equal((await patch(0)).status, 200);
  } finally {
    await server.close();
    await server.store.close?.();
  }
});
