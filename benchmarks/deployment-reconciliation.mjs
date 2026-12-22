import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { performance } from "node:perf_hooks";
import { parseArgs } from "node:util";
import { pathToFileURL } from "node:url";

const { values } = parseArgs({ options: {
  deployments: { type: "string", default: "100" }, replicas: { type: "string", default: "3" },
  revisions: { type: "string", default: "2" }, payload: { type: "string", default: "32" },
  cycles: { type: "string", default: "3" }, build: { type: "string" },
} });
const deployments = Number(values.deployments), replicas = Number(values.replicas), revisions = Number(values.revisions);
const payload = Number(values.payload), cycles = Number(values.cycles);
if (![deployments, replicas, revisions, cycles].every((value) => Number.isSafeInteger(value) && value > 0) ||
  !Number.isSafeInteger(payload) || payload < 0 || revisions > 11) throw new Error("Invalid workload size");
if (typeof global.gc !== "function") throw new Error("Run with --expose-gc");
const root = values.build ? pathToFileURL(resolve(values.build, "dist") + "/") : new URL("../src/", import.meta.url);
const load = (path) => import(new URL(path + (values.build ? ".js" : ".ts"), root));
const [{ ResourceRegistry }, { MemoryObjectStore }, { DeploymentController }] = await Promise.all([
  load("api/resources"), load("storage/memory-object-store"), load("cluster/deployment-controller"),
]);
const registry = new ResourceRegistry();
const resources = { deployments: registry.getByPlural("deployments", "apps", "v1"),
  replicaSets: registry.getByPlural("replicasets", "apps", "v1"), pods: registry.getByPlural("pods") };
if (Object.values(resources).some((resource) => !resource)) throw new Error("Deployment resources are required");
class BenchmarkStore extends MemoryObjectStore {
  gets = 0;
  updates = 0;
  async get(...args) { this.gets++; return super.get(...args); }
  async update(...args) { this.updates++; return super.update(...args); }
}
const store = new BenchmarkStore(0), errors = [];
const controller = new DeploymentController(store, registry, { onError: (error) => errors.push(String(error)) });
const env = Array.from({ length: payload }, (_, index) => ({ name: `VAR_${index}`, value: `value-${index}` }));
const heap = () => { global.gc(); global.gc(); return process.memoryUsage(); };
const round = (value) => +value.toFixed(2);
try {
  for (let index = 0; index < deployments; index++) {
    const name = `web-${index}`, labels = { app: name }, selector = { matchLabels: labels };
    const template = (revision) => ({ metadata: { labels }, spec: { containers: [
      { name: "web", image: `image-${revision}`, env },
    ] } });
    await store.create(resources.deployments, { apiVersion: "apps/v1", kind: "Deployment",
      metadata: { namespace: "ns", name, uid: name, generation: 1 }, spec: { replicas, selector, template: template(0) } });
    for (let revision = 0; revision < revisions; revision++) {
      const setName = `${name}-${revision}`, podTemplate = template(revision);
      podTemplate.metadata = { labels: { ...labels, "pod-template-hash": String(revision) } };
      await store.create(resources.replicaSets, { apiVersion: "apps/v1", kind: "ReplicaSet", metadata: {
        namespace: "ns", name: setName, uid: setName, labels,
        ownerReferences: [{ apiVersion: "apps/v1", kind: "Deployment", name, uid: name, controller: true }],
        annotations: { "deployment.kubernetes.io/revision": String(revisions - revision) },
      }, spec: { replicas: revision === 0 ? replicas : 0, minReadySeconds: 0, selector, template: podTemplate },
      status: { replicas: revision === 0 ? replicas : 0, readyReplicas: revision === 0 ? replicas : 0,
        availableReplicas: revision === 0 ? replicas : 0 } });
      if (revision !== 0) continue;
      for (let pod = 0; pod < replicas; pod++) {
        const podName = `${setName}-${pod}`;
        await store.create(resources.pods, { apiVersion: "v1", kind: "Pod", metadata: { namespace: "ns", name: podName,
          uid: podName, labels, ownerReferences: [{ apiVersion: "apps/v1", kind: "ReplicaSet", name: setName, uid: setName, controller: true }] },
        spec: podTemplate.spec, status: { phase: "Running" } });
      }
    }
  }
  await controller.reconcile(resources, "ns");
  const before = heap(), measurements = [];
  for (let cycle = 0; cycle < cycles; cycle++) {
    store.gets = 0; store.updates = 0;
    const cpu = process.cpuUsage(), start = performance.now();
    await controller.reconcile(resources, "ns");
    const elapsed = performance.now() - start, used = process.cpuUsage(cpu);
    measurements.push({ elapsedMs: round(elapsed), cpuMs: round((used.user + used.system) / 1000), gets: store.gets, updates: store.updates });
  }
  const after = heap(), results = (await store.list(resources.deployments, "ns")).items;
  if (errors.length || results.length !== deployments || results.some((item) => item.status?.availableReplicas !== replicas)) {
    throw new Error("Unexpected Deployment status " + errors.join(", "));
  }
  let peakRss = process.resourceUsage().maxRSS * 1024;
  try {
    const match = /^VmHWM:\s+(\d+) kB$/m.exec(readFileSync("/proc/self/status", "utf8"));
    if (match) peakRss = Number(match[1]) * 1024;
  } catch { /* Other platforms use the process high-water mark. */ }
  console.log(JSON.stringify({ deployments, replicas, revisions, payload, cycles: measurements,
    retainedHeapDeltaMiB: round((after.heapUsed - before.heapUsed) / 1048576), peakRssMiB: round(peakRss / 1048576) }));
} finally { await store.close(); }
