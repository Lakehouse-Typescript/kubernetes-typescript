import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { performance } from "node:perf_hooks";
import { parseArgs } from "node:util";
import { pathToFileURL } from "node:url";

const { values } = parseArgs({ options: {
  jobs: { type: "string", default: "100" }, "pods-per-job": { type: "string", default: "5" },
  "other-pods": { type: "string", default: "1000" }, payload: { type: "string", default: "8" },
  cycles: { type: "string", default: "3" }, initial: { type: "string", default: "running" }, build: { type: "string" },
} });
const count = Number(values.jobs), per = Number(values["pods-per-job"]), other = Number(values["other-pods"]);
const payload = Number(values.payload), cycles = Number(values.cycles);
if (![count, per, cycles].every((n) => Number.isSafeInteger(n) && n > 0) ||
    ![other, payload].every((n) => Number.isSafeInteger(n) && n >= 0) || !["running", "empty"].includes(values.initial)) {
  throw new Error("Invalid workload size or initial state");
}
if (typeof global.gc !== "function") throw new Error("Run with --expose-gc");
const root = values.build ? pathToFileURL(resolve(values.build, "dist") + "/") : new URL("../src/", import.meta.url);
const extension = values.build ? ".js" : ".ts";
const load = (path) => import(new URL(path + extension, root));
const [{ ResourceRegistry }, { MemoryObjectStore }, { JobController }] = await Promise.all([
  load("api/resources"), load("storage/memory-object-store"), load("cluster/job-controller"),
]);
const registry = new ResourceRegistry(), jobs = registry.getByPlural("jobs", "batch", "v1"), pods = registry.getByPlural("pods");
if (!jobs || !pods) throw new Error("Job resources are required");
class BenchmarkStore extends MemoryObjectStore {
  podLists = 0;
  podGets = 0;
  async list(resource, ...args) {
    if (resource.plural === "pods") this.podLists++;
    return super.list(resource, ...args);
  }
  async get(resource, ...args) {
    if (resource.plural === "pods") this.podGets++;
    return super.get(resource, ...args);
  }
  async create(resource, object) {
    if (resource.plural === "pods" && object.metadata.uid === undefined) {
      object = { ...object, metadata: { ...object.metadata, uid: `${object.metadata.name}-uid` } };
    }
    return super.create(resource, object);
  }
}
const store = new BenchmarkStore(0), errors = [];
const controller = new JobController(store, registry, { onError: (error) => errors.push(String(error)) });
const env = Array.from({ length: payload }, (_, i) => ({ name: `VAR_${i}`, value: `value-${i}` }));
const spec = { restartPolicy: "Never", containers: [{ name: "work", image: "example/image", env }] };
async function createPod(name, labels, ownerReferences, finalizers) {
  await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { namespace: "ns", name, uid: `${name}-uid`, labels,
    ...(ownerReferences ? { ownerReferences, finalizers } : {}) }, spec,
    status: { phase: "Running", conditions: [{ type: "Ready", status: "True" }] } });
}
const heap = () => { global.gc(); global.gc(); return process.memoryUsage(); };
const round = (n) => +n.toFixed(2);
try {
  for (let i = 0; i < count; i++) {
    const name = `job-${i}`, labels = { app: name };
    const job = await store.create(jobs, { apiVersion: "batch/v1", kind: "Job", metadata: { namespace: "ns", name, uid: `${name}-uid`, generation: 1 },
      spec: { manualSelector: true, selector: { matchLabels: labels }, parallelism: per, completions: per,
        template: { metadata: { labels }, spec } }, status: { startTime: "2020-01-01T00:00:00Z" } });
    const owner = [{ apiVersion: "batch/v1", kind: "Job", name, uid: job.metadata.uid, controller: true, blockOwnerDeletion: true }];
    if (values.initial === "running") {
      for (let j = 0; j < per; j++) await createPod(`${name}-${j}`, labels, owner, ["batch.kubernetes.io/job-tracking"]);
    }
  }
  for (let i = 0; i < other; i++) await createPod(`other-${i}`, { app: "other" });
  const before = heap(), measurements = [];
  for (let cycle = 0; cycle < cycles; cycle++) {
    const lists = store.podLists, gets = store.podGets, cpu = process.cpuUsage(), start = performance.now();
    await controller.reconcile(jobs, pods, "ns");
    const elapsed = performance.now() - start, used = process.cpuUsage(cpu);
    if (errors.length) throw new Error(errors.join(", "));
    measurements.push({ elapsedMs: round(elapsed), cpuMs: round((used.user + used.system) / 1000),
      podLists: store.podLists - lists, podGets: store.podGets - gets });
  }
  const after = heap(), results = await store.list(jobs, "ns");
  if (results.items.length !== count || results.items.some((job) => job.status?.active !== per)) {
    throw new Error(`Unexpected Job status ${JSON.stringify(results.items.slice(0, 2).map((job) => job.status))}`);
  }
  let peakRss = process.resourceUsage().maxRSS * 1024;
  try {
    const match = /^VmHWM:\s+(\d+) kB$/m.exec(readFileSync("/proc/self/status", "utf8"));
    if (match) peakRss = Number(match[1]) * 1024;
  } catch { /* Other platforms use the process high-water mark. */ }
  console.log(JSON.stringify({ jobs: count, pods: (values.initial === "running" ? count * per : 0) + other,
    finalPods: count * per + other, payload, initial: values.initial, cycles: measurements,
    retainedHeapDeltaMiB: round((after.heapUsed - before.heapUsed) / 1048576), peakRssMiB: round(peakRss / 1048576) }));
} finally { await store.close(); }
