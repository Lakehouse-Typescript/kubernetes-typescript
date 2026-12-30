import assert from "node:assert/strict";
import test from "node:test";
import { PodRuntimeReconciler } from "../../src/node/pod-runtime-reconciler.js";

const uidLabel = "io.kubernetes.pod.uid", nameLabel = "io.kubernetes.container.name";

function fixture(count: number) {
  const pods = Array.from({ length: count }, (_, i) => ({ apiVersion: "v1", kind: "Pod",
    metadata: { name: `pod-${i}`, namespace: "default", uid: `uid-${i}` }, spec: { nodeName: "node" },
    status: { phase: "Running" } }));
  const stats = pods.map((pod, i) => ({ attributes: { id: `id-${i}`,
    labels: { [uidLabel]: pod.metadata.uid, [nameLabel]: "app" } },
    writable_layer: { used_bytes: { value: "10" } }, memory: { working_set_bytes: { value: "20" } } }));
  const calls: string[] = [];
  const failures = new Set<string>();
  const unreadable = new Set<string>();
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    nodeName: "node", podLogsDirectory: "/logs", cri: {
      async listContainerStats() { return { stats }; },
      async containerStatus({ container_id }: { container_id: string }) {
        calls.push(container_id);
        if (failures.has(container_id)) throw new Error("status unavailable");
        return { status: { log_path: "app/0.log" } };
      },
    }, volumeManager: { async pathUsage(path: string) {
      if (unreadable.has(path)) throw new Error("logs unavailable");
      return 1n;
    }, async localVolumeUsage() { return []; } },
  }) as unknown as PodRuntimeReconciler;
  return { runtime, pods, stats, calls, failures, unreadable };
}

test("storage checks reuse successful log paths and refresh missing or expired entries", async (context) => {
  context.mock.timers.enable({ apis: ["Date", "setTimeout"], now: 1_000 });
  const { runtime, pods, stats, calls, failures } = fixture(2);
  failures.add("id-1");
  const first = await runtime.enforceLocalStorageLimits(pods);
  assert.equal(first.get("uid-0")?.nodeFilesystemBytes, 1n);
  assert.equal(first.get("uid-1")?.nodeFilesystemBytes, undefined);
  failures.clear();
  await runtime.enforceLocalStorageLimits(pods);
  assert.deepEqual(calls, ["id-0", "id-1", "id-1"]);
  const removed = stats.pop()!;
  await runtime.enforceLocalStorageLimits(pods);
  stats.push(removed);
  await runtime.enforceLocalStorageLimits(pods);
  assert.deepEqual(calls, ["id-0", "id-1", "id-1", "id-1"]);
  context.mock.timers.tick(60_000);
  await runtime.enforceLocalStorageLimits(pods);
  assert.deepEqual(calls.slice(-2), ["id-0", "id-1"]);
});

test("storage log path cache is bounded and skips unrelated containers", async (context) => {
  context.mock.timers.enable({ apis: ["setTimeout"] });
  const { runtime, pods, stats, calls } = fixture(4_100);
  stats.push({ attributes: { id: "unrelated", labels: { [uidLabel]: "other", [nameLabel]: "app" } },
    writable_layer: { used_bytes: { value: "10" } }, memory: { working_set_bytes: { value: "20" } } });
  await runtime.enforceLocalStorageLimits(pods);
  const cache = runtime as unknown as { containerLogPaths?: { paths: Map<string, string | undefined> } };
  assert.equal(cache.containerLogPaths?.paths.size, 4_096);
  assert.equal(calls.includes("unrelated"), false);
  calls.length = 0;
  await runtime.enforceLocalStorageLimits(pods);
  assert.equal(calls.length, 4);
  context.mock.timers.tick(60_000);
  assert.equal(cache.containerLogPaths?.paths.size, 0);
});

test("unreadable log directories invalidate their cached paths", async () => {
  const { runtime, pods, calls, unreadable } = fixture(1);
  await runtime.enforceLocalStorageLimits(pods);
  unreadable.add("/logs/default_pod-0_uid-0/app");
  const failed = await runtime.enforceLocalStorageLimits(pods);
  assert.equal(failed.get("uid-0")?.nodeFilesystemBytes, undefined);
  unreadable.clear();
  await runtime.enforceLocalStorageLimits(pods);
  assert.deepEqual(calls, ["id-0", "id-0"]);
});
