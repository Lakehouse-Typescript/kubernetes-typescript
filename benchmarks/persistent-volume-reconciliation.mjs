import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { performance } from "node:perf_hooks";
import { parseArgs } from "node:util";
import { pathToFileURL } from "node:url";

const { values } = parseArgs({ options: {
  pairs: { type: "string", default: "2000" }, other: { type: "string", default: "500" },
  cycles: { type: "string", default: "3" }, build: { type: "string" },
} });
const pairs = Number(values.pairs), other = Number(values.other), cycles = Number(values.cycles);
if (![pairs, cycles].every((value) => Number.isSafeInteger(value) && value > 0) || !Number.isSafeInteger(other) || other < 0) {
  throw new Error("Invalid workload size");
}
if (typeof global.gc !== "function") throw new Error("Run with --expose-gc");
const root = values.build ? pathToFileURL(resolve(values.build, "dist") + "/") : new URL("../src/", import.meta.url);
const load = (path) => import(new URL(path + (values.build ? ".js" : ".ts"), root));
const [{ ResourceRegistry }, { MemoryObjectStore }, { PersistentVolumeController }] = await Promise.all([
  load("api/resources"), load("storage/memory-object-store"), load("cluster/persistent-volume-controller"),
]);
const registry = new ResourceRegistry();
const resources = { volumes: registry.getByPlural("persistentvolumes", "", "v1"), claims: registry.getByPlural("persistentvolumeclaims", "", "v1") };
if (Object.values(resources).some((resource) => !resource)) throw new Error("Persistent volume resources are required");
class BenchmarkStore extends MemoryObjectStore {
  gets = {};
  lists = {};
  async get(resource, ...args) {
    this.gets[resource.plural] = (this.gets[resource.plural] ?? 0) + 1;
    return super.get(resource, ...args);
  }
  async list(resource, ...args) {
    this.lists[resource.plural] = (this.lists[resource.plural] ?? 0) + 1;
    return super.list(resource, ...args);
  }
}
const store = new BenchmarkStore(0), errors = [], signal = new AbortController().signal;
const controller = new PersistentVolumeController(store, registry, { onError: (error) => errors.push(String(error)) });
const heap = () => { global.gc(); global.gc(); return process.memoryUsage(); };
const round = (value) => +value.toFixed(2);
try {
  for (let index = 0; index < pairs + other; index++) {
    const volume = `volume-${index}`, claim = `claim-${index}`, uid = `${claim}-uid`;
    const bound = index < pairs;
    await store.create(resources.volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: volume, uid: `${volume}-uid` },
      spec: { storageClassName: "fast", capacity: { storage: "1Gi" }, accessModes: ["ReadWriteOnce"], persistentVolumeReclaimPolicy: "Retain",
        ...(bound ? { claimRef: { apiVersion: "v1", kind: "PersistentVolumeClaim", namespace: "ns", name: claim, uid } } : {}) },
      status: { phase: bound ? "Bound" : "Available" } });
    if (bound) await store.create(resources.claims, { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: {
      namespace: "ns", name: claim, uid, annotations: { "pv.kubernetes.io/bind-completed": "yes" },
    }, spec: { volumeName: volume, storageClassName: "fast", accessModes: ["ReadWriteOnce"], resources: { requests: { storage: "1Gi" } } },
    status: { phase: "Bound", accessModes: ["ReadWriteOnce"], capacity: { storage: "1Gi" } } });
  }
  await controller.reconcile(signal);
  const before = heap(), measurements = [];
  for (let cycle = 0; cycle < cycles; cycle++) {
    store.gets = {}; store.lists = {};
    const cpu = process.cpuUsage(), start = performance.now();
    await controller.reconcile(signal);
    const elapsed = performance.now() - start, used = process.cpuUsage(cpu);
    measurements.push({ elapsedMs: round(elapsed), cpuMs: round((used.user + used.system) / 1000),
      gets: { ...store.gets }, lists: { ...store.lists } });
  }
  const after = heap(), claims = (await store.list(resources.claims, "ns")).items;
  if (errors.length || claims.length !== pairs || claims.some((claim) => claim.status?.phase !== "Bound")) {
    throw new Error("Unexpected persistent volume status " + errors.join(", "));
  }
  let peakRss = process.resourceUsage().maxRSS * 1024;
  try {
    const match = /^VmHWM:\s+(\d+) kB$/m.exec(readFileSync("/proc/self/status", "utf8"));
    if (match) peakRss = Number(match[1]) * 1024;
  } catch { /* Other platforms use the process high-water mark. */ }
  console.log(JSON.stringify({ pairs, other, cycles: measurements,
    retainedHeapDeltaMiB: round((after.heapUsed - before.heapUsed) / 1048576), peakRssMiB: round(peakRss / 1048576) }));
} finally { await store.close(); }
