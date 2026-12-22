import { resolve } from "node:path";
import { performance } from "node:perf_hooks";
import { parseArgs } from "node:util";
import { pathToFileURL } from "node:url";
import { setTimeout as delay } from "node:timers/promises";

const { values } = parseArgs({ options: {
  pods: { type: "string", default: "10000" }, nodes: { type: "string", default: "400" },
  changes: { type: "string", default: "24" }, cycles: { type: "string", default: "10" },
  payload: { type: "string", default: "16" }, build: { type: "string" },
  "cached-store": { type: "boolean", default: false }, "read-latency-ms": { type: "string", default: "0" },
} });
const pods = Number(values.pods), nodes = Number(values.nodes), changes = Number(values.changes);
const cycles = Number(values.cycles), payload = Number(values.payload);
const readLatencyMs = Number(values["read-latency-ms"]);
if (![pods, nodes, cycles].every((n) => Number.isSafeInteger(n) && n > 0) ||
    !Number.isSafeInteger(changes) || changes < 0 || changes > pods ||
    ![payload, readLatencyMs].every((n) => Number.isSafeInteger(n) && n >= 0) || readLatencyMs > 2_147_483_647 || typeof global.gc !== "function") {
  throw new Error("Use --expose-gc and valid workload sizes");
}
const root = values.build ? pathToFileURL(resolve(values.build, "dist") + "/") : new URL("../src/", import.meta.url);
const load = (file) => import(new URL(file + (values.build ? ".js" : ".ts"), root));
const [{ ResourceRegistry }, { MemoryObjectStore }, { ReadCachingObjectStore }, { DefaultScheduler }] = await Promise.all([
  load("api/resources"), load("storage/memory-object-store"), load("storage/read-caching-object-store"), load("scheduler/default-scheduler"),
]);
const registry = new ResourceRegistry(), resource = registry.getByPlural("pods");
if (resource === undefined) throw new Error("Pod resource is required");
class BenchmarkStore extends MemoryObjectStore {
  reads = 0;
  async get(...args) {
    this.reads++;
    if (readLatencyMs > 0) await delay(readLatencyMs);
    return super.get(...args);
  }
  localGet(...args) { return super.get(...args); }
}
const backing = new BenchmarkStore(0), store = values["cached-store"] ? new ReadCachingObjectStore(backing) : backing;
const scheduler = new DefaultScheduler(store, registry);
const name = (index) => "pod-" + String(index).padStart(8, "0");
const containers = Array.from({ length: 3 }, (_, index) => ({ name: `app-${index}`, image: "example/image",
  env: Array.from({ length: payload }, (_, item) => ({ name: `VAR_${item}`, value: `value-${item}` })),
  resources: { requests: { cpu: "100m", memory: "128Mi" } } }));
const nodeObjects = Array.from({ length: nodes }, (_, index) => ({ apiVersion: "v1", kind: "Node", metadata: { name: `node-${index}` } }));
try {
  for (let index = 0; index < pods; index++) {
    await backing.create(resource, { apiVersion: "v1", kind: "Pod", metadata: { name: name(index), namespace: "default", uid: `uid-${index}` },
      spec: { nodeName: `node-${index % nodes}`, containers }, status: { phase: "Running" } });
  }
  const cache = scheduler.podSnapshots;
  const initial = await cache.list(resource);
  scheduler.assignedUsageFor(initial, nodeObjects);
  global.gc(); global.gc();
  const samples = [];
  let cpuMs = 0, backingReads = 0;
  for (let cycle = 0; cycle < cycles; cycle++) {
    // Leave watch updates undelivered to exercise snapshot refreshes.
    for (let index = 0; index < changes; index++) {
      const current = await backing.localGet(resource, "default", name((cycle * changes + index) % pods));
      if (current === undefined) throw new Error("Missing Pod");
      current.status = { phase: "Running", message: `cycle-${cycle}` };
      await store.update(resource, current);
    }
    const reads = backing.reads, cpu = process.cpuUsage(), start = performance.now();
    const snapshot = await cache.list(resource);
    const usage = scheduler.assignedUsageFor(snapshot, nodeObjects);
    const scoring = scheduler.scoringUsageFor(snapshot);
    samples.push(performance.now() - start);
    const used = process.cpuUsage(cpu);
    cpuMs += (used.user + used.system) / 1000;
    backingReads += backing.reads - reads;
    const expected = BigInt(Math.ceil(pods / nodes) * 300);
    if (usage.get("node-0")?.get("cpu") !== expected || scoring.get("node-0")?.get("cpu") !== expected) {
      throw new Error("Unexpected resource totals");
    }
  }
  samples.sort((left, right) => left - right);
  const round = (value) => +value.toFixed(2);
  console.log(JSON.stringify({ pods, nodes, changes, cycles, payload, cachedStore: values["cached-store"], readLatencyMs, backingReads, cpuMs: round(cpuMs),
    p50Ms: round(samples[Math.floor(samples.length / 2)]), p95Ms: round(samples[Math.ceil(samples.length * 0.95) - 1]),
    peakRssMiB: round(process.resourceUsage().maxRSS / 1024) }));
} finally {
  if (store !== backing) await store.close();
  await backing.close();
}
