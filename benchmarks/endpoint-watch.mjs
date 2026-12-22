import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { performance } from "node:perf_hooks";
import { isDeepStrictEqual, parseArgs } from "node:util";
import { pathToFileURL } from "node:url";

const { values } = parseArgs({ options: {
  mode: { type: "string", default: "endpoint" }, updates: { type: "string", default: "1000" },
  env: { type: "string", default: "32" }, statuses: { type: "string", default: "50" }, build: { type: "string" },
  "relevant-every": { type: "string", default: "0" },
} });
const updates = Number(values.updates), env = Number(values.env), statuses = Number(values.statuses);
const relevantEvery = Number(values["relevant-every"]);
if (!["full", "endpoint"].includes(values.mode) || ![updates, env, statuses, relevantEvery].every((n) => Number.isSafeInteger(n) && n >= 0) ||
  updates < 1 || typeof global.gc !== "function") throw new Error("Use --expose-gc and valid workload sizes");
const root = values.build ? pathToFileURL(resolve(values.build, "dist") + "/") : new URL("../src/", import.meta.url);
const load = (path) => import(new URL(path + (values.build ? ".js" : ".ts"), root));
const [{ ResourceRegistry }, { MemoryObjectStore }, { projectEndpointPod, projectEndpointPodChange }] = await Promise.all([
  load("api/resources"), load("storage/memory-object-store"), load("cluster/endpoint-pod"),
]);
const pods = new ResourceRegistry().getByPlural("pods");
if (!pods) throw new Error("Pods are required");
const store = new MemoryObjectStore(0);
const heap = () => { global.gc(); global.gc(); return process.memoryUsage().heapUsed; };
const round = (n) => +n.toFixed(2);
const usage = (start) => { const used = process.cpuUsage(start); return round((used.user + used.system) / 1000); };
try {
  let pod = await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: {
    name: "pod", namespace: "ns", uid: "pod", labels: { app: "web" },
  }, spec: { nodeName: "worker", containers: [{ name: "app", ports: [{ name: "http", containerPort: 80 }],
    env: Array.from({ length: env }, (_, i) => ({ name: `VAR_${i}`, value: `value-${i}` })) }] },
  status: { phase: "Running", podIP: "10.0.0.1", conditions: [{ type: "Ready", status: "True" }] } });
  const watch = await store.watch({ resource: pods, includeInitialState: false,
    ...(values.mode === "endpoint" ? { projectLiveChange: projectEndpointPodChange, projectedObjectsOwned: true } : {}) });
  let indexed = projectEndpointPod(pod);
  const initial = heap(), publishCpu = process.cpuUsage(), publishStart = performance.now();
  let ip = "10.0.0.1";
  for (let i = 0; i <= updates; i++) {
    if (i === updates) ip = "10.0.0.2";
    else if (relevantEvery > 0 && i % relevantEvery === 0) ip = `10.1.${(i >> 8) & 255}.${i & 255}`;
    const status = { ...pod.status, podIP: ip,
      containerStatuses: Array.from({ length: statuses }, (_, j) => ({ name: `container-${j}`, restartCount: i,
        lastState: { terminated: { reason: "Completed", message: `restart-${i}-${j}` } } })) };
    pod = await store.update(pods, { ...pod, status }, pod.metadata.resourceVersion);
  }
  const publishMs = round(performance.now() - publishStart), publishCpuMs = usage(publishCpu), queued = heap();
  const drainCpu = process.cpuUsage(), drainStart = performance.now();
  const iterator = watch.events[Symbol.asyncIterator]();
  let delivered = 0, relevant = 0;
  const expectedRelevant = relevantEvery > 0 ? Math.ceil(updates / relevantEvery) + 1 : 1;
  for (let i = 0; i < (values.mode === "full" ? updates + 1 : expectedRelevant); i++) {
    const event = await iterator.next();
    if (event.done || event.value.type !== "MODIFIED") throw new Error("Unexpected watch event");
    const current = values.mode === "full" ? projectEndpointPod(event.value.object) : event.value.object;
    if (!isDeepStrictEqual(indexed, current)) relevant++;
    indexed = current;
    delivered++;
  }
  const drainMs = round(performance.now() - drainStart), drainCpuMs = usage(drainCpu);
  if (indexed.status?.podIP !== "10.0.0.2" || relevant !== expectedRelevant) {
    throw new Error("The endpoint change was missed");
  }
  let peakRssMiB = process.resourceUsage().maxRSS / 1024;
  try {
    const match = /^VmHWM:\s+(\d+) kB$/m.exec(readFileSync("/proc/self/status", "utf8"));
    if (match) peakRssMiB = Number(match[1]) / 1024;
  } catch { /* Use the process high-water mark. */ }
  console.log(JSON.stringify({ mode: values.mode, updates: updates + 1, env, statuses, relevantEvery, delivered, relevant,
    publishMs, publishCpuMs, drainMs, drainCpuMs, queuedHeapMiB: round((queued - initial) / 1048576), peakRssMiB: round(peakRssMiB) }));
  watch.close();
} finally { await store.close(); }
