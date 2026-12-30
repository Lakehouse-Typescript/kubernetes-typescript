import assert from "node:assert/strict";
import test from "node:test";
import type { KubernetesObject } from "../../src/api/types.js";
import { PodRuntimeReconciler } from "../../src/node/pod-runtime-reconciler.js";

const podUidLabel = "io.kubernetes.pod.uid";
const containerNameLabel = "io.kubernetes.container.name";

function fixture(cri: Record<string, (...args: never[]) => unknown>) {
  const pod: KubernetesObject = {
    apiVersion: "v1", kind: "Pod",
    metadata: { name: "web", namespace: "default", uid: "web" },
    status: { phase: "Running" },
  };
  const withoutUid: KubernetesObject = {
    apiVersion: "v1", kind: "Pod", metadata: { name: "untracked", namespace: "default" },
  };
  return Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    nodeName: "node-1",
    activePods: new Map([["web", pod], ["untracked", withoutUid]]),
    csiVolumeReportsByPod: new Map(),
    containerStatsAvailable: false,
    containerStatsError: "",
    sandboxStatsError: "",
    cri,
  }) as unknown as PodRuntimeReconciler;
}

test("node statistics use CRI metadata fallbacks and keep partial swap samples", async () => {
  const instance = fixture({
    async listContainerStats() {
      return { stats: [
        { attributes: { labels: { [podUidLabel]: "gone", [containerNameLabel]: "stale" } } },
        { attributes: { labels: { [podUidLabel]: "web" } } },
        { attributes: { labels: { [podUidLabel]: "web" }, metadata: { name: "app" } },
          swap: { timestamp: "1704067200000000000", swap_available_bytes: { value: "12" } } },
      ] };
    },
    async listPodSandboxStats() {
      return { stats: [
        { attributes: { labels: { [podUidLabel]: "web" } } },
        { attributes: { labels: { [podUidLabel]: "web" } }, linux: {} },
      ] };
    },
  });

  const summary = await instance.nodeStatsSummary("fallback-start") as {
    pods: Array<{ podRef: { name: string }; startTime: string; containers: Array<{
      name: string; startTime: string; swap: { time: string; swapAvailableBytes: bigint; swapUsageBytes?: bigint };
    }>; cpu?: unknown; network?: unknown }>;
  };
  assert.equal(summary.pods.length, 1);
  assert.equal(summary.pods[0]?.podRef.name, "web");
  assert.equal(summary.pods[0]?.startTime, "fallback-start");
  assert.equal(summary.pods[0]?.containers.length, 1);
  assert.equal(summary.pods[0]?.containers[0]?.name, "app");
  assert.equal(summary.pods[0]?.containers[0]?.startTime, "fallback-start");
  assert.equal(summary.pods[0]?.containers[0]?.swap.swapAvailableBytes, 12n);
  assert.equal(summary.pods[0]?.containers[0]?.swap.swapUsageBytes, undefined);
  assert.equal(summary.pods[0]?.containers[0]?.swap.time, "2024-01-01T00:00:00.000Z");
  assert.deepEqual(summary.pods[0]?.cpu, undefined);
  assert.equal(instance.resourceMetricsAvailable(), true);
});

test("node statistics omit negative and malformed CRI counters", async () => {
  const instance = fixture({
    async listContainerStats() {
      return { stats: [{
        attributes: { labels: { [podUidLabel]: "web", [containerNameLabel]: "app" } },
        cpu: { usage_core_nano_seconds: { value: "invalid" }, usage_nano_cores: { value: -1 } },
        memory: {
          available_bytes: { value: "invalid" }, usage_bytes: { value: -2 },
          working_set_bytes: { value: "0" }, rss_bytes: { value: [] },
          page_faults: { value: "invalid" }, major_page_faults: { value: -3 },
        },
        swap: { swap_available_bytes: { value: -4 }, swap_usage_bytes: { value: "invalid" } },
      }] };
    },
    async listPodSandboxStats() { return { stats: [] }; },
  });

  const summary = await instance.nodeStatsSummary("fallback-start") as {
    pods: Array<{ containers: Array<{ cpu: Record<string, unknown>; memory: Record<string, unknown>; swap: Record<string, unknown> }> }>;
  };
  const container = summary.pods[0]?.containers[0];

  assert.ok(container);
  assert.equal(container.cpu.usageCoreNanoSeconds, undefined);
  assert.equal(container.cpu.usageNanoCores, undefined);
  assert.equal(container.memory.availableBytes, undefined);
  assert.equal(container.memory.usageBytes, undefined);
  assert.equal(container.memory.workingSetBytes, 0n);
  assert.equal(container.memory.rssBytes, undefined);
  assert.equal(container.memory.pageFaults, undefined);
  assert.equal(container.memory.majorPageFaults, undefined);
  assert.equal(container.swap.swapAvailableBytes, undefined);
  assert.equal(container.swap.swapUsageBytes, undefined);
});

test("node statistics handle non-Error CRI failures", async (context) => {
  const logged: unknown[][] = [];
  context.mock.method(console, "error", (...args: unknown[]) => { logged.push(args); });
  const instance = fixture({
    async listContainerStats() { throw "container stats unavailable"; },
    async listPodSandboxStats() { throw "sandbox stats unavailable"; },
  });
  const summary = await instance.nodeStatsSummary("fallback-start") as { pods: unknown[] };
  assert.deepEqual(summary.pods, [{
    podRef: { name: "web", namespace: "default", uid: "web" },
    startTime: "fallback-start", containers: [],
  }]);
  assert.equal(instance.resourceMetricsAvailable(), false);
  assert.deepEqual(logged.map((entry) => String(entry[0])), [
    "CRI container statistics are unavailable", "CRI Pod sandbox statistics are unavailable",
  ]);
});
