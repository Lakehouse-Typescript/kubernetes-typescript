import { resolve } from "node:path";
import { performance } from "node:perf_hooks";
import { setTimeout as delay } from "node:timers/promises";
import { parseArgs } from "node:util";
import { isDeepStrictEqual } from "node:util";
import { pathToFileURL } from "node:url";

const { values } = parseArgs({ options: {
  pods: { type: "string", default: "12000" }, nodes: { type: "string", default: "100" },
  env: { type: "string", default: "16" }, evict: { type: "boolean", default: false }, build: { type: "string" },
  latency: { type: "string", default: "0" }, concurrency: { type: "string", default: "16" },
} });
const pods = Number(values.pods), nodes = Number(values.nodes), env = Number(values.env);
const latency = Number(values.latency), concurrency = Number(values.concurrency);
if (![pods, nodes, env, latency, concurrency].every((n) => Number.isSafeInteger(n) && n >= 0) ||
  pods < 1 || nodes < 1 || concurrency < 1) throw new Error("Invalid workload size");
if (typeof global.gc !== "function") throw new Error("Run with --expose-gc");
const root = values.build ? pathToFileURL(resolve(values.build, "dist") + "/") : new URL("../src/", import.meta.url);
const load = (path) => import(new URL(path + (values.build ? ".js" : ".ts"), root));
const [{ ResourceRegistry }, { MemoryObjectStore }, { TaintEvictionController }] = await Promise.all([
  load("api/resources"), load("storage/memory-object-store"), load("cluster/taint-eviction-controller"),
]);
const registry = new ResourceRegistry(), podResource = registry.getByPlural("pods"), nodeResource = registry.getByPlural("nodes");
if (!podResource || !nodeResource) throw new Error("Pods and Nodes are required");
class SnapshotStore extends MemoryObjectStore {
  snapshots = [];
  reads = 0;
  activeReads = 0;
  peakReads = 0;
  async list(...args) { const snapshot = await super.list(...args); this.snapshots.push(snapshot); return snapshot; }
  async get(...args) {
    this.reads++; this.activeReads++; this.peakReads = Math.max(this.peakReads, this.activeReads);
    try { if (latency > 0) await delay(latency); return await super.get(...args); }
    finally { this.activeReads--; }
  }
}
const store = new SnapshotStore(0), containers = [{ name: "app", image: "example", env: Array.from({ length: env }, (_, index) =>
  ({ name: `VAR_${index}`, value: `value-${index}` })) }];
const heap = () => { global.gc(); global.gc(); return process.memoryUsage().heapUsed; };
const round = (value) => +value.toFixed(2);
try {
  for (let index = 0; index < nodes; index++) {
    await store.create(nodeResource, { apiVersion: "v1", kind: "Node", metadata: { name: `node-${index}`, uid: `node-${index}` },
      spec: { providerID: `cloud://${index}`, taints: index === 0 ? [{ key: "maintenance", effect: "NoExecute" }] : [] },
      status: { capacity: { cpu: "8", memory: "32Gi" } } });
  }
  for (let index = 0; index < pods; index++) {
    await store.create(podResource, { apiVersion: "v1", kind: "Pod", metadata: { name: `pod-${index}`, namespace: "ns", uid: `uid-${index}` },
      spec: { nodeName: `node-${index % nodes}`, containers,
        ...(values.evict ? {} : { tolerations: [{ key: "maintenance", operator: "Exists", effect: "NoExecute", tolerationSeconds: 60 }] }) },
      status: { phase: "Running", podIP: "10.0.0.1" } });
  }
  let evictions = 0;
  const controller = new TaintEvictionController(store, registry, { now: () => 1_000, evictReadsCurrentObjects: true,
    evictionConcurrency: concurrency, evict: async (pod, node) => {
    const [currentPod, currentNode] = await Promise.all([
      store.get(podResource, pod.metadata.namespace, pod.metadata.name), store.get(nodeResource, undefined, node.metadata.name),
    ]);
    if (!currentPod || !currentNode || currentPod.metadata.uid !== pod.metadata.uid ||
      currentPod.metadata.resourceVersion !== pod.metadata.resourceVersion || currentNode.metadata.uid !== node.metadata.uid ||
      !isDeepStrictEqual(currentNode.spec?.taints, node.spec?.taints)) return false;
    if (!Array.isArray(currentPod.spec?.containers) || typeof currentNode.spec?.providerID !== "string") throw new Error("Full objects are required");
    evictions++;
    return true;
  } });
  const before = heap(), cpu = process.cpuUsage(), start = performance.now();
  const next = await controller.reconcile();
  const elapsed = performance.now() - start, used = process.cpuUsage(cpu), after = heap();
  if (evictions !== (values.evict ? Math.ceil(pods / nodes) : 0) || store.snapshots.length !== 2 ||
    next !== (values.evict ? undefined : 61_000)) throw new Error("Unexpected eviction result");
  console.log(JSON.stringify({ pods, nodes, env, evict: values.evict, evictions, latency, concurrency, reads: store.reads,
    peakReads: store.peakReads, elapsedMs: round(elapsed),
    cpuMs: round((used.user + used.system) / 1000), snapshotHeapMiB: round((after - before) / 1048576) }));
} finally { await store.close(); }
