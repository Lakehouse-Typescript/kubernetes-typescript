import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { performance } from "node:perf_hooks";
import { parseArgs } from "node:util";
import { pathToFileURL } from "node:url";

const { values } = parseArgs({ options: {
  pods: { type: "string", default: "12000" }, nodes: { type: "string", default: "100" },
  env: { type: "string", default: "16" }, "delete-every": { type: "string", default: "0" },
  finished: { type: "boolean", default: false }, threshold: { type: "string", default: "12500" }, build: { type: "string" },
} });
const pods = Number(values.pods), nodes = Number(values.nodes), env = Number(values.env), deleteEvery = Number(values["delete-every"]);
const threshold = Number(values.threshold);
if (![pods, nodes, env, deleteEvery, threshold].every((n) => Number.isSafeInteger(n) && n >= 0) || pods < 1 || nodes < 1 ||
  values.finished && deleteEvery > 0) {
  throw new Error("Invalid workload size");
}
if (typeof global.gc !== "function") throw new Error("Run with --expose-gc");
const root = values.build ? pathToFileURL(resolve(values.build, "dist") + "/") : new URL("../src/", import.meta.url);
const load = (path) => import(new URL(path + (values.build ? ".js" : ".ts"), root));
const [{ ResourceRegistry }, { MemoryObjectStore }, { PodGarbageCollector }] = await Promise.all([
  load("api/resources"), load("storage/memory-object-store"), load("cluster/pod-garbage-collector"),
]);
const registry = new ResourceRegistry(), podResource = registry.getByPlural("pods"), nodeResource = registry.getByPlural("nodes");
if (!podResource || !nodeResource) throw new Error("Pods and Nodes are required");
class SnapshotStore extends MemoryObjectStore {
  snapshots = [];
  async list(...args) {
    const snapshot = await super.list(...args);
    this.snapshots.push(snapshot);
    return snapshot;
  }
}
const store = new SnapshotStore(0, 0);
const containers = Array.from({ length: 2 }, (_, index) => ({ name: `container-${index}`, image: "example",
  env: Array.from({ length: env }, (_, item) => ({ name: `VAR_${item}`, value: `value-${item}` })) }));
const volumes = Array.from({ length: 4 }, (_, index) => ({ name: `volume-${index}`, emptyDir: {} }));
const age = (index) => Math.imul(index + 1, 2_654_435_761) >>> 0;
const heap = () => { global.gc(); global.gc(); return process.memoryUsage().heapUsed; };
const round = (value) => +value.toFixed(2);
try {
  for (let index = 0; index < nodes; index++) {
    await store.create(nodeResource, { apiVersion: "v1", kind: "Node", metadata: { name: `node-${index}` },
      spec: { taints: [] }, status: { conditions: [{ type: "Ready", status: "True" }], allocatable: { cpu: "8", memory: "32Gi" } } });
  }
  for (let index = 0; index < pods; index++) {
    const deleting = deleteEvery > 0 && index % deleteEvery === 0;
    await store.create(podResource, { apiVersion: "v1", kind: "Pod", metadata: { name: `pod-${index}`, namespace: "ns", uid: `uid-${index}`,
      ...(values.finished ? { creationTimestamp: new Date(1_700_000_000_000 + age(index)).toISOString() } : {}),
      ...(deleting ? { deletionTimestamp: "2026-01-01T00:00:00Z" } : {}) },
      spec: { containers, volumes, ...(deleting ? {} : { nodeName: `node-${index % nodes}` }) },
      status: { phase: values.finished ? "Succeeded" : "Running", containerStatuses: [{ name: "container-0", ready: true, image: "example" }] } });
  }
  let deleted = 0;
  const deletedNames = new Set();
  const collector = new PodGarbageCollector(store, registry, async (resource, pod) => {
    if (!Array.isArray(pod.spec?.containers)) throw new Error("Deletion requires the full Pod");
    await store.delete(resource, pod.metadata.namespace, pod.metadata.name, pod.metadata.resourceVersion);
    deleted++;
    deletedNames.add(pod.metadata.name);
  }, { terminatedPodThreshold: threshold });
  const before = heap(), cpu = process.cpuUsage(), start = performance.now();
  await collector.reconcile(new AbortController().signal);
  const elapsed = performance.now() - start, used = process.cpuUsage(cpu), after = heap();
  const expected = values.finished ? threshold === 0 ? 0 : Math.max(0, pods - threshold) : deleteEvery === 0 ? 0 : Math.ceil(pods / deleteEvery);
  if (deleted !== expected || store.snapshots.length !== 2) throw new Error("Unexpected reconciliation result");
  if (values.finished && expected > 0) {
    const oldest = Array.from({ length: pods }, (_, index) => index).sort((a, b) => age(a) - age(b)).slice(0, expected);
    if (oldest.some((index) => !deletedNames.has(`pod-${index}`))) throw new Error("Unexpected terminated Pod selection");
  }
  let peakRss = process.resourceUsage().maxRSS * 1024;
  try {
    const match = /^VmHWM:\s+(\d+) kB$/m.exec(readFileSync("/proc/self/status", "utf8"));
    if (match) peakRss = Number(match[1]) * 1024;
  } catch { /* Other platforms use the process high-water mark. */ }
  console.log(JSON.stringify({ pods, nodes, env, deleteEvery, finished: values.finished, threshold, deleted, elapsedMs: round(elapsed),
    cpuMs: round((used.user + used.system) / 1000), snapshotHeapMiB: round((after - before) / 1048576), peakRssMiB: round(peakRss / 1048576) }));
} finally { await store.close(); }
