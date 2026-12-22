import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { performance } from "node:perf_hooks";
import { parseArgs } from "node:util";
import { pathToFileURL } from "node:url";

const { values } = parseArgs({ options: {
  sets: { type: "string", default: "60" }, replicas: { type: "string", default: "3" },
  other: { type: "string", default: "500" }, payload: { type: "string", default: "8" },
  cycles: { type: "string", default: "3" }, build: { type: "string" },
} });
const count = Number(values.sets), replicas = Number(values.replicas), other = Number(values.other);
const payload = Number(values.payload), cycles = Number(values.cycles);
if (![count, replicas, cycles].every((n) => Number.isSafeInteger(n) && n > 0) ||
    ![other, payload].every((n) => Number.isSafeInteger(n) && n >= 0)) throw new Error("Invalid workload size");
if (typeof global.gc !== "function") throw new Error("Run with --expose-gc");
const root = values.build ? pathToFileURL(resolve(values.build, "dist") + "/") : new URL("../src/", import.meta.url);
const extension = values.build ? ".js" : ".ts";
const load = (path) => import(new URL(path + extension, root));
const [{ ResourceRegistry }, { MemoryObjectStore }, { StatefulSetController }] = await Promise.all([
  load("api/resources"), load("storage/memory-object-store"), load("cluster/stateful-set-controller"),
]);
const registry = new ResourceRegistry();
const resources = { statefulSets: registry.getByPlural("statefulsets", "apps", "v1"), pods: registry.getByPlural("pods"),
  claims: registry.getByPlural("persistentvolumeclaims"), revisions: registry.getByPlural("controllerrevisions", "apps", "v1") };
if (Object.values(resources).some((resource) => !resource)) throw new Error("StatefulSet resources are required");
class BenchmarkStore extends MemoryObjectStore {
  lists = {};
  gets = {};
  async list(resource, ...args) {
    this.lists[resource.plural] = (this.lists[resource.plural] ?? 0) + 1;
    return super.list(resource, ...args);
  }
  async get(resource, ...args) {
    this.gets[resource.plural] = (this.gets[resource.plural] ?? 0) + 1;
    return super.get(resource, ...args);
  }
}
const store = new BenchmarkStore(0), errors = [], stop = new AbortController();
const controller = new StatefulSetController(store, registry, { onError: (error) => errors.push(String(error)) });
const env = Array.from({ length: payload }, (_, i) => ({ name: `VAR_${i}`, value: `value-${i}` }));
const spec = { containers: [{ name: "app", image: "example/image", env }] };
const heap = () => { global.gc(); global.gc(); return process.memoryUsage(); };
const round = (n) => +n.toFixed(2);
try {
  for (let i = 0; i < count; i++) {
    const name = `set-${i}`, labels = { app: name };
    const set = await store.create(resources.statefulSets, { apiVersion: "apps/v1", kind: "StatefulSet",
      metadata: { namespace: "ns", name, uid: `${name}-uid`, generation: 1 },
      spec: { replicas, podManagementPolicy: "Parallel", serviceName: name, selector: { matchLabels: labels },
        template: { metadata: { labels }, spec }, volumeClaimTemplates: [{ metadata: { name: "data" },
          spec: { accessModes: ["ReadWriteOnce"] } }] } });
    await controller.reconcileStatefulSet(set, [], [], [], resources);
  }
  for (const pod of (await store.list(resources.pods, "ns")).items) {
    await store.update(resources.pods, { ...pod, status: { phase: "Running", conditions: [
      { type: "Ready", status: "True", lastTransitionTime: "2020-01-01T00:00:00Z" },
    ] } }, pod.metadata.resourceVersion);
  }
  for (let i = 0; i < other; i++) {
    await store.create(resources.pods, { apiVersion: "v1", kind: "Pod", metadata: { namespace: "ns", name: `other-${i}` }, spec });
    await store.create(resources.claims, { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: { namespace: "ns", name: `other-${i}` }, spec });
    await store.create(resources.revisions, { apiVersion: "apps/v1", kind: "ControllerRevision", metadata: { namespace: "ns", name: `other-${i}` }, data: spec });
  }
  const before = heap(), measurements = [];
  for (let cycle = 0; cycle < cycles; cycle++) {
    store.lists = {};
    store.gets = {};
    const cpu = process.cpuUsage(), start = performance.now();
    await controller.reconcile(stop.signal, resources, "ns");
    const elapsed = performance.now() - start, used = process.cpuUsage(cpu);
    if (errors.length) throw new Error(errors.join(", "));
    measurements.push({ elapsedMs: round(elapsed), cpuMs: round((used.user + used.system) / 1000),
      lists: { ...store.lists }, gets: { ...store.gets } });
  }
  const after = heap(), sets = (await store.list(resources.statefulSets, "ns")).items;
  if (sets.length !== count || sets.some((set) => set.status?.readyReplicas !== replicas)) throw new Error("Unexpected StatefulSet status");
  let peakRss = process.resourceUsage().maxRSS * 1024;
  try {
    const match = /^VmHWM:\s+(\d+) kB$/m.exec(readFileSync("/proc/self/status", "utf8"));
    if (match) peakRss = Number(match[1]) * 1024;
  } catch { /* Other platforms use the process high-water mark. */ }
  console.log(JSON.stringify({ sets: count, replicas, other, payload, cycles: measurements,
    retainedHeapDeltaMiB: round((after.heapUsed - before.heapUsed) / 1048576), peakRssMiB: round(peakRss / 1048576) }));
} finally { await store.close(); }
