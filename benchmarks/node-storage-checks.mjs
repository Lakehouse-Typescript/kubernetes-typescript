import { performance } from "node:perf_hooks";
import { resolve } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { parseArgs } from "node:util";
import { pathToFileURL } from "node:url";

const { values } = parseArgs({ options: {
  pods: { type: "string", default: "1000" }, containers: { type: "string", default: "3" },
  iterations: { type: "string", default: "5" }, "status-latency-ms": { type: "string", default: "0" },
  build: { type: "string" },
} });
const pods = Number(values.pods), containers = Number(values.containers), iterations = Number(values.iterations);
const latency = Number(values["status-latency-ms"]);
if (![pods, containers, iterations].every((n) => Number.isSafeInteger(n) && n > 0) ||
  !Number.isSafeInteger(latency) || latency < 0 || typeof global.gc !== "function") {
  throw new Error("Use --expose-gc and valid workload sizes");
}
const moduleUrl = values.build ? pathToFileURL(resolve(values.build, "dist/node/pod-runtime-reconciler.js")) :
  new URL("../src/node/pod-runtime-reconciler.ts", import.meta.url);
const { PodRuntimeReconciler } = await import(moduleUrl);
const items = Array.from({ length: pods }, (_, i) => ({ apiVersion: "v1", kind: "Pod",
  metadata: { name: `pod-${i}`, namespace: "default", uid: `uid-${i}` },
  spec: { nodeName: "node" }, status: { phase: "Running" } }));
const stats = items.flatMap((pod, i) => Array.from({ length: containers }, (_, j) => ({
  attributes: { id: `id-${i}-${j}`, labels: { "io.kubernetes.pod.uid": pod.metadata.uid,
    "io.kubernetes.container.name": `app-${j}` } }, writable_layer: { used_bytes: { value: "10" } },
  memory: { working_set_bytes: { value: "20" } },
})));
let statusCalls = 0;
const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype), { nodeName: "node", podLogsDirectory: "/logs",
  cri: { async listContainerStats() { return { stats }; }, async containerStatus({ container_id }) {
    statusCalls++; if (latency > 0) await delay(latency);
    return { status: { log_path: `${container_id}/0.log` } };
  } }, volumeManager: { async pathUsage() { return 1n; }, async localVolumeUsage() { return []; } } });
async function sample() {
  const result = await runtime.enforceLocalStorageLimits(items);
  if (result.size !== pods || result.get("uid-0")?.imageFilesystemBytes !== BigInt(containers * 10)) {
    throw new Error("Unexpected storage usage");
  }
}
await sample();
const warmupStatusCalls = statusCalls;
statusCalls = 0;
global.gc(); global.gc();
const before = process.memoryUsage().heapUsed, cpu = process.cpuUsage(), start = performance.now();
for (let i = 0; i < iterations; i++) await sample();
const elapsedMs = performance.now() - start, used = process.cpuUsage(cpu);
global.gc(); global.gc();
console.log(JSON.stringify({ pods, containers, iterations, latency, warmupStatusCalls, statusCalls,
  elapsedMs: +elapsedMs.toFixed(1), cpuMs: +((used.user + used.system) / 1000).toFixed(1),
  retainedHeapDeltaMiB: +((process.memoryUsage().heapUsed - before) / 1048576).toFixed(2),
  peakRssMiB: +(process.resourceUsage().maxRSS / 1024).toFixed(1) }));
