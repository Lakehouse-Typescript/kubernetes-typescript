import { performance } from "node:perf_hooks";
import { parseArgs } from "node:util";
import { resolve } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { pathToFileURL } from "node:url";

const { values } = parseArgs({ options: {
  mode: { type: "string", default: "cpu" }, pods: { type: "string", default: "1000" },
  containers: { type: "string", default: "4" }, iterations: { type: "string", default: "5" },
  "rpc-latency-ms": { type: "string", default: "0" }, build: { type: "string" },
} });
const pods = Number(values.pods), containers = Number(values.containers), iterations = Number(values.iterations);
const rpcLatencyMs = Number(values["rpc-latency-ms"]);
if (!["full", "cpu"].includes(values.mode) || ![pods, containers, iterations].every((n) => Number.isSafeInteger(n) && n > 0) ||
  !Number.isSafeInteger(rpcLatencyMs) || rpcLatencyMs < 0 || typeof global.gc !== "function") {
  throw new Error("Use --expose-gc and valid workload sizes");
}
const moduleUrl = values.build ? pathToFileURL(resolve(values.build, "dist/node/pod-runtime-reconciler.js")) :
  new URL("../src/node/pod-runtime-reconciler.ts", import.meta.url);
const { PodRuntimeReconciler } = await import(moduleUrl);
const activePods = new Map(), containerStats = [], sandboxStats = [];
for (let i = 0; i < pods; i++) {
  const uid = `pod-${i}`, statuses = [];
  for (let j = 0; j < containers; j++) {
    const name = `app-${j}`;
    statuses.push({ name, state: { running: { startedAt: "2024-01-02T00:00:00Z" } } });
    containerStats.push({ attributes: { labels: { "io.kubernetes.pod.uid": uid, "io.kubernetes.container.name": name } },
      cpu: { usage_core_nano_seconds: { value: "1000000000" } }, memory: { working_set_bytes: { value: "1024" } },
      writable_layer: { fs_id: { mountpoint: "/tmp" }, used_bytes: { value: "2048" } }, swap: { swap_usage_bytes: { value: "3" } } });
  }
  activePods.set(uid, { apiVersion: "v1", kind: "Pod", metadata: { name: uid, namespace: "default", uid },
    status: { containerStatuses: statuses } });
  sandboxStats.push({ attributes: { labels: { "io.kubernetes.pod.uid": uid } }, linux: {
    cpu: { usage_core_nano_seconds: { value: "2000000000" } }, memory: { working_set_bytes: { value: "2048" } },
    network: { default_interface: { name: "eth0", rx_bytes: { value: "5" } } }, process: { process_count: { value: "2" } },
  } });
}
async function rpcResponse(stats) {
  if (rpcLatencyMs > 0) await delay(rpcLatencyMs);
  return { stats };
}
const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype), { nodeName: "node", activePods,
  csiVolumeReportsByPod: new Map(), cri: { async listContainerStats() { return rpcResponse(containerStats); },
    async listPodSandboxStats() { return rpcResponse(sandboxStats); } } });
async function sample() {
  const result = await runtime.nodeStatsSummary("2024-01-01T00:00:00Z", values.mode === "cpu");
  if (result.pods.length !== pods || result.pods.reduce((sum, pod) => sum + pod.containers.length, 0) !== pods * containers ||
    result.pods.some((pod) => pod.cpu?.usageCoreNanoSeconds !== 2_000_000_000n ||
      pod.containers.some((container) => container.cpu?.usageCoreNanoSeconds !== 1_000_000_000n))) {
    throw new Error("Unexpected CPU or memory summary");
  }
  return result;
}
await sample();
global.gc(); global.gc();
const before = process.memoryUsage().heapUsed, cpu = process.cpuUsage(), start = performance.now();
let result;
for (let i = 0; i < iterations; i++) result = await sample();
const elapsedMs = performance.now() - start, used = process.cpuUsage(cpu);
global.gc(); global.gc();
console.log(JSON.stringify({ mode: values.mode, pods, containers, iterations, rpcLatencyMs,
  filesystemRows: result.pods.reduce((sum, pod) => sum + pod.containers.filter((container) => container.rootfs !== undefined).length, 0),
  networkRows: result.pods.filter((pod) => pod.network !== undefined).length,
  elapsedMs: +elapsedMs.toFixed(1), cpuMs: +((used.user + used.system) / 1000).toFixed(1),
  retainedHeapDeltaMiB: +((process.memoryUsage().heapUsed - before) / 1048576).toFixed(2),
  peakRssMiB: +(process.resourceUsage().maxRSS / 1024).toFixed(1) }));
