import { performance } from "node:perf_hooks";
import { parseArgs } from "node:util";
import { resolve } from "node:path";
import { pathToFileURL } from "node:url";

const { values } = parseArgs({ options: {
  scenario: { type: "string", default: "both" }, pods: { type: "string", default: "10000" },
  containers: { type: "string", default: "4" }, iterations: { type: "string", default: "10" },
  "probe-every": { type: "string", default: "0" }, "due-every": { type: "string", default: "1000" },
  "restart-every": { type: "string", default: "0" }, "deadline-every": { type: "string", default: "0" }, build: { type: "string" },
} });
const pods = Number(values.pods), containers = Number(values.containers), iterations = Number(values.iterations);
const probeEvery = Number(values["probe-every"]), dueEvery = Number(values["due-every"]);
const restartEvery = Number(values["restart-every"]), deadlineEvery = Number(values["deadline-every"]);
if (!["probes", "deadlines", "both"].includes(values.scenario) || ![pods, containers, iterations, probeEvery, dueEvery, restartEvery, deadlineEvery]
  .every((n) => Number.isSafeInteger(n) && n >= 0) || pods < 1 || containers < 1 || iterations < 1 || typeof global.gc !== "function") {
  throw new Error("Use --expose-gc and valid workload sizes");
}
const moduleUrl = values.build ? pathToFileURL(resolve(values.build, "dist/node/pod-runtime-reconciler.js")) :
  new URL("../src/node/pod-runtime-reconciler.ts", import.meta.url);
const { PodRuntimeReconciler } = await import(moduleUrl);
const activePods = new Map(), probeStates = new Map(), retryStates = new Map();
let expectedProbes = 0, expectedDeadlines = 0, reconciled = 0;
for (let i = 0; i < pods; i++) {
  const uid = `pod-${i}`, hasProbe = probeEvery > 0 && i % probeEvery === 0;
  const probeDue = hasProbe && dueEvery > 0 && i % dueEvery === 0;
  const restart = restartEvery > 0 && i % restartEvery === 0;
  const deadline = deadlineEvery > 0 && i % deadlineEvery === 0;
  const specContainers = Array.from({ length: containers }, (_, j) => ({ name: `app-${j}`, image: "example",
    ...(hasProbe && j === 0 ? { readinessProbe: { periodSeconds: 10 } } : {}) }));
  const statuses = specContainers.map(({ name }) => ({ name, containerID: `cri://${uid}/${name}`, started: true, state: { running: {} } }));
  activePods.set(uid, { apiVersion: "v1", kind: "Pod", metadata: { uid, namespace: "default", name: uid },
    spec: { containers: specContainers, ...(deadline ? { activeDeadlineSeconds: 1 } : {}) },
    status: { phase: "Running", containerStatuses: statuses, ...(deadline ? { startTime: "2000-01-01T00:00:00Z" } : {}) } });
  if (hasProbe) probeStates.set(`${uid}/app-0/readiness`, { containerId: statuses[0].containerID, nextProbeAt: probeDue ? 0 : Infinity });
  if (restart) retryStates.set(`${uid}/app-0`, { retryAt: 1 });
  if (probeDue || restart) expectedProbes++;
  if (deadline) expectedDeadlines++;
}
const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype), {
  activePods, probeStates, retryStates, reconciliations: new Map(), imagePullCoordinator: { duePods: () => new Set() },
  async reconcile() { reconciled++; },
});
async function check() {
  if (values.scenario !== "deadlines") await runtime.probeDue();
  if (values.scenario !== "probes") runtime.enforceActiveDeadlines();
}
await check();
const expected = (values.scenario === "deadlines" ? 0 : expectedProbes) + (values.scenario === "probes" ? 0 : expectedDeadlines);
if (reconciled !== expected) throw new Error("Unexpected reconciliation count");
reconciled = 0;
global.gc(); global.gc();
const before = process.memoryUsage().heapUsed, cpu = process.cpuUsage(), start = performance.now();
for (let i = 0; i < iterations; i++) await check();
const elapsedMs = performance.now() - start, used = process.cpuUsage(cpu);
if (reconciled !== expected * iterations) throw new Error("Unexpected reconciliation count");
global.gc(); global.gc();
console.log(JSON.stringify({ scenario: values.scenario, pods, containers, iterations, probeEvery, dueEvery, restartEvery, deadlineEvery, reconciled,
  elapsedMs: +elapsedMs.toFixed(1), cpuMs: +((used.user + used.system) / 1000).toFixed(1),
  retainedHeapDeltaMiB: +((process.memoryUsage().heapUsed - before) / 1048576).toFixed(2),
  peakRssMiB: +(process.resourceUsage().maxRSS / 1024).toFixed(1) }));
