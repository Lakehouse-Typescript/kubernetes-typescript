import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { performance } from "node:perf_hooks";
import { parseArgs } from "node:util";
import { pathToFileURL } from "node:url";

const { values } = parseArgs({ options: {
  autoscalers: { type: "string", default: "100" },
  "pods-per-target": { type: "string", default: "10" },
  "other-pods": { type: "string", default: "1000" },
  payload: { type: "string", default: "8" },
  cycles: { type: "string", default: "3" },
  layout: { type: "string", default: "app" },
  build: { type: "string" },
} });
const count = Number(values.autoscalers), per = Number(values["pods-per-target"]);
const other = Number(values["other-pods"]), payload = Number(values.payload), cycles = Number(values.cycles);
const layout = values.layout;
if (![count, per, cycles].every((n) => Number.isSafeInteger(n) && n > 0) ||
    ![other, payload].every((n) => Number.isSafeInteger(n) && n >= 0) || !["app", "key"].includes(layout)) {
  throw new Error("Autoscalers, Pods per target and cycles must be positive integers. Other Pods and payload must be nonnegative.");
}
if (typeof global.gc !== "function") throw new Error("Run with --expose-gc");
const root = values.build ? pathToFileURL(resolve(values.build, "dist") + "/") : new URL("../src/", import.meta.url);
const extension = values.build ? ".js" : ".ts";
const load = (path) => import(new URL(path + extension, root));
const [{ ResourceRegistry }, { MemoryObjectStore }, { HorizontalPodAutoscalerController }] = await Promise.all([
  load("api/resources"), load("storage/memory-object-store"), load("cluster/horizontal-pod-autoscaler-controller"),
]);
const registry = new ResourceRegistry();
const autoscalers = registry.getByPlural("horizontalpodautoscalers", "autoscaling", "v2");
const deployments = registry.getByPlural("deployments", "apps", "v1"), pods = registry.getByPlural("pods");
if (!autoscalers || !deployments || !pods) throw new Error("Autoscaling resources are required");
class BenchmarkStore extends MemoryObjectStore {
  podLists = 0;
  async list(resource, ...args) {
    if (resource.plural === "pods") this.podLists++;
    return super.list(resource, ...args);
  }
}
const store = new BenchmarkStore(0);
const env = Array.from({ length: payload }, (_, i) => ({ name: `VAR_${i}`, value: `value-${i}` }));
const container = { name: "app", image: "example/image", env, resources: { requests: { cpu: "100m" } } };
const labelsFor = (app) => layout === "app" ? { app } : { [app]: "selected" };
async function createPod(name, app) {
  await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "ns", labels: labelsFor(app) },
    spec: { containers: [container] }, status: { phase: "Running", startTime: "2020-01-01T00:00:00Z",
      conditions: [{ type: "Ready", status: "True", lastTransitionTime: "2020-01-01T00:00:01Z" }] } });
}
let stop, calls = 0;
const errors = [];
const controller = new HorizontalPodAutoscalerController(store, registry, {
  tolerance: 0, cpuInitializationPeriodMs: 0, downscaleStabilizationWindowMs: 0,
  onError: (error) => errors.push(String(error)),
  onPodMetrics: async (selected) => {
    const metrics = new Map(selected.map((pod) => [`ns/${pod.metadata.name}`, {
      apiVersion: "metrics.k8s.io/v1beta1", kind: "PodMetrics", metadata: pod.metadata,
      containers: [{ name: "app", usage: { cpu: "100m" } }],
    }]));
    if (++calls === count) stop.abort();
    return metrics;
  },
});
const heap = () => { global.gc(); global.gc(); return process.memoryUsage(); };
const round = (n) => +n.toFixed(2);
try {
  for (let i = 0; i < count; i++) {
    const name = `target-${i}`;
    await store.create(deployments, { apiVersion: "apps/v1", kind: "Deployment", metadata: { name, namespace: "ns" },
      spec: { replicas: per, selector: { matchLabels: labelsFor(name) } }, status: { replicas: per } });
    await store.create(autoscalers, { apiVersion: "autoscaling/v2", kind: "HorizontalPodAutoscaler",
      metadata: { name, namespace: "ns" }, spec: { scaleTargetRef: { apiVersion: "apps/v1", kind: "Deployment", name },
        minReplicas: 1, maxReplicas: Math.max(2, per * 2),
        metrics: [{ type: "Resource", resource: { name: "cpu", target: { type: "Utilization", averageUtilization: 100 } } }] } });
    for (let j = 0; j < per; j++) await createPod(`${name}-${j}`, name);
  }
  for (let i = 0; i < other; i++) await createPod(`other-${i}`, "other");
  const before = heap(), measurements = [];
  for (let cycle = 0; cycle < cycles; cycle++) {
    stop = new AbortController();
    calls = 0;
    const lists = store.podLists, cpu = process.cpuUsage(), start = performance.now();
    const timeout = setTimeout(() => stop.abort(), 120_000);
    try { await controller.run(stop.signal); } finally { clearTimeout(timeout); }
    const elapsed = performance.now() - start, used = process.cpuUsage(cpu);
    if (calls !== count || errors.length) throw new Error(`Incomplete cycle ${cycle}: ${calls} calls, ${errors.join(", ")}`);
    measurements.push({ elapsedMs: round(elapsed), cpuMs: round((used.user + used.system) / 1000), podLists: store.podLists - lists });
  }
  const after = heap();
  let peakRss = process.resourceUsage().maxRSS * 1024;
  try {
    const match = /^VmHWM:\s+(\d+) kB$/m.exec(readFileSync("/proc/self/status", "utf8"));
    if (match) peakRss = Number(match[1]) * 1024;
  } catch { /* Other platforms use the process high-water mark. */ }
  console.log(JSON.stringify({ autoscalers: count, pods: count * per + other, payload, layout, cycles: measurements,
    retainedHeapDeltaMiB: round((after.heapUsed - before.heapUsed) / 1048576), peakRssMiB: round(peakRss / 1048576) }));
} finally {
  await store.close();
}
