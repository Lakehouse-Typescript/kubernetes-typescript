import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { performance } from "node:perf_hooks";
import { parseArgs } from "node:util";
import { pathToFileURL } from "node:url";

const { values } = parseArgs({ options: {
  sets: { type: "string", default: "300" }, pods: { type: "string", default: "3" },
  other: { type: "string", default: "3000" }, siblings: { type: "string", default: "1" },
  payload: { type: "string", default: "0" }, build: { type: "string" },
} });
const sets = Number(values.sets), pods = Number(values.pods), other = Number(values.other), siblings = Number(values.siblings);
const payload = Number(values.payload);
if (![sets, pods, siblings].every((value) => Number.isSafeInteger(value) && value > 0) || pods < 2 ||
  ![other, payload].every((value) => Number.isSafeInteger(value) && value >= 0)) throw new Error("Invalid workload size");
if (typeof global.gc !== "function") throw new Error("Run with --expose-gc");
const root = values.build ? pathToFileURL(resolve(values.build, "dist") + "/") : new URL("../src/", import.meta.url);
const load = (path) => import(new URL(path + (values.build ? ".js" : ".ts"), root));
const [{ ResourceRegistry }, { MemoryObjectStore }, { ReplicaController }] = await Promise.all([
  load("api/resources"), load("storage/memory-object-store"), load("cluster/replica-controller"),
]);
const registry = new ResourceRegistry(), store = new MemoryObjectStore(0), errors = [];
const replicaSets = registry.getByPlural("replicasets", "apps", "v1"), podResource = registry.getByPlural("pods");
if (!replicaSets || !podResource) throw new Error("ReplicaSet and Pod resources are required");
const controller = new ReplicaController(store, registry, { onError: (error) => errors.push(String(error)) });
const env = Array.from({ length: payload }, (_, index) => ({ name: `VAR_${index}`, value: `value-${index}` }));
const spec = { containers: [{ name: "web", image: "example", env }] };
try {
  for (let index = 0; index < sets; index++) {
    const name = `set-${index}`, parent = `deployment-${Math.floor(index / siblings)}`;
    const labels = { app: name };
    await store.create(replicaSets, { apiVersion: "apps/v1", kind: "ReplicaSet", metadata: {
      namespace: "ns", name, uid: name, ownerReferences: [{ apiVersion: "apps/v1", kind: "Deployment", name: parent, uid: parent, controller: true }],
    }, spec: { replicas: pods - 1, selector: { matchLabels: labels }, template: { metadata: { labels }, spec } } });
    for (let pod = 0; pod < pods; pod++) {
      const podName = `${name}-${pod}`;
      await store.create(podResource, { apiVersion: "v1", kind: "Pod", metadata: { namespace: "ns", name: podName, uid: podName, labels,
        ownerReferences: [{ apiVersion: "apps/v1", kind: "ReplicaSet", name, uid: name, controller: true }] },
      spec: { ...spec, nodeName: `node-${pod}` }, status: { phase: "Running", conditions: [{ type: "Ready", status: "True" }] } });
    }
  }
  for (let index = 0; index < other; index++) {
    await store.create(podResource, { apiVersion: "v1", kind: "Pod", metadata: { namespace: "ns", name: `other-${index}`,
      labels: { app: "other" }, ownerReferences: [{ apiVersion: "batch/v1", kind: "Job", name: "other", uid: "other", controller: true }] },
    spec, status: { phase: "Running" } });
  }
  global.gc(); global.gc();
  const before = process.memoryUsage(), cpu = process.cpuUsage(), start = performance.now();
  await controller.reconcile("ns");
  const elapsed = performance.now() - start, used = process.cpuUsage(cpu);
  global.gc(); global.gc();
  const after = process.memoryUsage(), remaining = (await store.list(podResource, "ns")).items.length;
  if (errors.length || remaining !== sets * (pods - 1) + other) throw new Error("Unexpected scale-down " + errors.join(", "));
  let peakRss = process.resourceUsage().maxRSS * 1024;
  try {
    const match = /^VmHWM:\s+(\d+) kB$/m.exec(readFileSync("/proc/self/status", "utf8"));
    if (match) peakRss = Number(match[1]) * 1024;
  } catch { /* Other platforms use the process high-water mark. */ }
  const round = (value) => +value.toFixed(2);
  console.log(JSON.stringify({ sets, pods, other, siblings, payload, elapsedMs: round(elapsed), cpuMs: round((used.user + used.system) / 1000),
    retainedHeapDeltaMiB: round((after.heapUsed - before.heapUsed) / 1048576), peakRssMiB: round(peakRss / 1048576) }));
} finally { await store.close(); }
