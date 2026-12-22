import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { performance } from "node:perf_hooks";
import { parseArgs } from "node:util";
import { pathToFileURL } from "node:url";

const { values } = parseArgs({ options: {
  children: { type: "string", default: "1000" }, "owner-fields": { type: "string", default: "2000" },
  "child-fields": { type: "string", default: "0" }, scenario: { type: "string", default: "dangling" }, build: { type: "string" },
} });
const children = Number(values.children), ownerFields = Number(values["owner-fields"]), childFields = Number(values["child-fields"]);
if (!Number.isSafeInteger(children) || children < 1 || ![ownerFields, childFields].every((n) => Number.isSafeInteger(n) && n >= 0)) {
  throw new Error("Invalid workload size");
}
if (values.scenario !== "dangling" && values.scenario !== "sweep") throw new Error("Invalid scenario");
if (typeof global.gc !== "function") throw new Error("Run with --expose-gc");
const root = values.build ? pathToFileURL(resolve(values.build, "dist") + "/") : new URL("../src/", import.meta.url);
const load = (path) => import(new URL(path + (values.build ? ".js" : ".ts"), root));
const [{ ResourceRegistry }, { MemoryObjectStore }, { GarbageCollectorController }] = await Promise.all([
  load("api/resources"), load("storage/memory-object-store"), load("cluster/garbage-collector"),
]);
const registry = new ResourceRegistry(), configMaps = registry.getByPlural("configmaps");
if (!configMaps) throw new Error("ConfigMaps are required");
class BenchmarkStore extends MemoryObjectStore {
  gets = 0;
  projectedGets = 0;
  async get(resource, namespace, name, options) {
    this.gets++;
    if (options?.projection !== undefined) this.projectedGets++;
    return super.get(resource, namespace, name, options);
  }
}
const store = new BenchmarkStore(0);
let deleted = 0;
const controller = new GarbageCollectorController(store, registry,
  async (resource, object) => { await store.update(resource, object, object.metadata.resourceVersion); },
  async (resource, object) => { await store.delete(resource, object.metadata.namespace, object.metadata.name, object.metadata.resourceVersion); deleted++; });
const data = (count) => Object.fromEntries(Array.from({ length: count }, (_, i) => [`field-${i}`, `value-${i}`]));
const heap = () => { global.gc(); global.gc(); return process.memoryUsage(); };
const round = (value) => +value.toFixed(2);
try {
  const owner = await store.create(configMaps, { apiVersion: "v1", kind: "ConfigMap", metadata: {
    namespace: "ns", name: "owner", uid: "new-owner",
  }, data: data(ownerFields) });
  const childData = data(childFields);
  for (let i = 0; i < children; i++) {
    const child = await store.create(configMaps, { apiVersion: "v1", kind: "ConfigMap", metadata: {
      namespace: "ns", name: `child-${i}`, uid: `child-${i}`,
      ownerReferences: [{ apiVersion: "v1", kind: "ConfigMap", name: "owner", uid: values.scenario === "sweep" ? "new-owner" : "old-owner" }],
    }, data: childData });
    controller.graph.change(configMaps, { type: "ADDED", revision: "1", object: child });
  }
  controller.graph.change(configMaps, { type: "ADDED", revision: "1", object: owner });
  controller.synced = true;
  controller.registryRevision = registry.openApiV3Revision;
  const entries = values.scenario === "dangling" ? [...controller.graph.values()].filter((entry) => entry.object.metadata.name !== "owner") : [];
  const before = heap(), cpu = process.cpuUsage(), start = performance.now();
  let queued = 0;
  if (values.scenario === "sweep") {
    controller.enqueueAll();
    queued = controller.pending.size;
    await controller.reconcilePromise;
  } else {
    for (const entry of entries) await controller.reconcile(entry);
  }
  const elapsed = performance.now() - start, used = process.cpuUsage(cpu), after = heap();
  const expectedDeletions = values.scenario === "dangling" ? children : 0;
  if (deleted !== expectedDeletions) throw new Error(`Expected ${expectedDeletions} deletions, got ${deleted}`);
  let peakRss = process.resourceUsage().maxRSS * 1024;
  try {
    const match = /^VmHWM:\s+(\d+) kB$/m.exec(readFileSync("/proc/self/status", "utf8"));
    if (match) peakRss = Number(match[1]) * 1024;
  } catch { /* Other platforms use the process high-water mark. */ }
  console.log(JSON.stringify({ scenario: values.scenario, children, ownerFields, childFields, queued, elapsedMs: round(elapsed), cpuMs: round((used.user + used.system) / 1000),
    gets: store.gets, projectedGets: store.projectedGets, retainedHeapDeltaMiB: round((after.heapUsed - before.heapUsed) / 1048576),
    peakRssMiB: round(peakRss / 1048576) }));
} finally { await store.close(); }
