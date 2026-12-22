import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { performance } from "node:perf_hooks";
import { parseArgs } from "node:util";
import { pathToFileURL } from "node:url";

const { values } = parseArgs({ options: {
  sets: { type: "string", default: "40" }, nodes: { type: "string", default: "80" },
  other: { type: "string", default: "500" }, payload: { type: "string", default: "8" },
  cycles: { type: "string", default: "3" }, build: { type: "string" },
} });
const sets = Number(values.sets), nodes = Number(values.nodes), other = Number(values.other);
const payload = Number(values.payload), cycles = Number(values.cycles);
if (![sets, nodes, cycles].every((value) => Number.isSafeInteger(value) && value > 0) ||
  ![other, payload].every((value) => Number.isSafeInteger(value) && value >= 0)) throw new Error("Invalid workload size");
if (typeof global.gc !== "function") throw new Error("Run with --expose-gc");
const root = values.build ? pathToFileURL(resolve(values.build, "dist") + "/") : new URL("../src/", import.meta.url);
const load = (path) => import(new URL(path + (values.build ? ".js" : ".ts"), root));
const [{ ResourceRegistry }, { MemoryObjectStore }, { DaemonSetController }] = await Promise.all([
  load("api/resources"), load("storage/memory-object-store"), load("cluster/daemon-set-controller"),
]);
const registry = new ResourceRegistry(), store = new MemoryObjectStore(0), errors = [];
const resources = { daemonSets: registry.getByPlural("daemonsets", "apps", "v1"), pods: registry.getByPlural("pods"),
  nodes: registry.getByPlural("nodes"), revisions: registry.getByPlural("controllerrevisions", "apps", "v1") };
if (Object.values(resources).some((resource) => !resource)) throw new Error("DaemonSet resources are required");
const controller = new DaemonSetController(store, registry, { onError: (error) => errors.push(String(error)) });
const env = Array.from({ length: payload }, (_, index) => ({ name: `VAR_${index}`, value: `value-${index}` }));
const podSpec = { containers: [{ name: "app", image: "example/image", env }] };
const heap = () => { global.gc(); global.gc(); return process.memoryUsage(); };
const round = (value) => +value.toFixed(2);
try {
  const nodeList = [];
  for (let index = 0; index < nodes; index++) {
    const name = `node-${index}`;
    nodeList.push(await store.create(resources.nodes, { apiVersion: "v1", kind: "Node", metadata: { name, uid: name,
      labels: { zone: `zone-${index % 3}` } }, spec: {} }));
  }
  for (let index = 0; index < sets; index++) {
    const name = `daemon-${index}`, labels = { app: name };
    const set = await store.create(resources.daemonSets, { apiVersion: "apps/v1", kind: "DaemonSet",
      metadata: { namespace: "ns", name, uid: name, generation: 1 }, spec: { selector: { matchLabels: labels },
        template: { metadata: { labels }, spec: podSpec } } });
    await controller.reconcileDaemonSet(set, [], nodeList, [], resources);
  }
  for (const pod of (await store.list(resources.pods, "ns")).items) {
    await store.update(resources.pods, { ...pod, status: { phase: "Running", conditions: [
      { type: "Ready", status: "True", lastTransitionTime: "2020-01-01T00:00:00Z" },
    ] } }, pod.metadata.resourceVersion);
  }
  for (let index = 0; index < other; index++) {
    await store.create(resources.pods, { apiVersion: "v1", kind: "Pod", metadata: { namespace: "ns", name: `other-${index}`,
      ownerReferences: [{ apiVersion: "batch/v1", kind: "Job", name: "other", uid: "other", controller: true }] }, spec: podSpec });
  }
  await controller.reconcile(resources, "ns");
  const before = heap(), measurements = [];
  for (let cycle = 0; cycle < cycles; cycle++) {
    const cpu = process.cpuUsage(), start = performance.now();
    await controller.reconcile(resources, "ns");
    const elapsed = performance.now() - start, used = process.cpuUsage(cpu);
    measurements.push({ elapsedMs: round(elapsed), cpuMs: round((used.user + used.system) / 1000) });
  }
  const after = heap(), results = (await store.list(resources.daemonSets, "ns")).items;
  if (errors.length || results.length !== sets || results.some((set) => set.status?.numberReady !== nodes)) {
    throw new Error("Unexpected DaemonSet status " + errors.join(", "));
  }
  let peakRss = process.resourceUsage().maxRSS * 1024;
  try {
    const match = /^VmHWM:\s+(\d+) kB$/m.exec(readFileSync("/proc/self/status", "utf8"));
    if (match) peakRss = Number(match[1]) * 1024;
  } catch { /* Other platforms use the process high-water mark. */ }
  console.log(JSON.stringify({ sets, nodes, other, payload, cycles: measurements,
    retainedHeapDeltaMiB: round((after.heapUsed - before.heapUsed) / 1048576), peakRssMiB: round(peakRss / 1048576) }));
} finally { await store.close(); }
