import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { performance } from "node:perf_hooks";
import { parseArgs } from "node:util";
import { pathToFileURL } from "node:url";

const { values } = parseArgs({ options: {
  budgets: { type: "string", default: "60" }, pods: { type: "string", default: "30" },
  sets: { type: "string", default: "2" }, other: { type: "string", default: "500" },
  cycles: { type: "string", default: "3" }, layout: { type: "string", default: "separate" },
  "read-delay-ms": { type: "string", default: "0" }, build: { type: "string" },
} });
const budgets = Number(values.budgets), pods = Number(values.pods), sets = Number(values.sets);
const other = Number(values.other), cycles = Number(values.cycles), readDelay = Number(values["read-delay-ms"]);
if (![budgets, pods, sets, cycles].every((value) => Number.isSafeInteger(value) && value > 0) ||
  ![other, readDelay].every((value) => Number.isSafeInteger(value) && value >= 0) ||
  !["separate", "shared"].includes(values.layout)) throw new Error("Invalid workload size");
if (typeof global.gc !== "function") throw new Error("Run with --expose-gc");
const root = values.build ? pathToFileURL(resolve(values.build, "dist") + "/") : new URL("../src/", import.meta.url);
const load = (path) => import(new URL(path + (values.build ? ".js" : ".ts"), root));
const [{ ResourceRegistry }, { MemoryObjectStore }, { DisruptionBudgetController }] = await Promise.all([
  load("api/resources"), load("storage/memory-object-store"), load("cluster/disruption-budget-controller"),
]);
const registry = new ResourceRegistry();
const resources = { budgets: registry.getByPlural("poddisruptionbudgets", "policy", "v1"), pods: registry.getByPlural("pods"),
  deployments: registry.getByPlural("deployments", "apps", "v1"), sets: registry.getByPlural("replicasets", "apps", "v1") };
if (Object.values(resources).some((resource) => !resource)) throw new Error("Disruption budget resources are required");
class BenchmarkStore extends MemoryObjectStore {
  gets = {};
  async get(resource, ...args) {
    this.gets[resource.plural] = (this.gets[resource.plural] ?? 0) + 1;
    if (readDelay > 0) await new Promise((resolve) => setTimeout(resolve, readDelay));
    return super.get(resource, ...args);
  }
}
const store = new BenchmarkStore(0), errors = [];
const controller = new DisruptionBudgetController(store, registry, { onError: (error) => errors.push(String(error)) });
const ref = (kind, name) => ({ apiVersion: "apps/v1", kind, name, uid: name, controller: true });
const heap = () => { global.gc(); global.gc(); return process.memoryUsage(); };
const round = (value) => +value.toFixed(2);
try {
  const groups = values.layout === "shared" ? 1 : budgets;
  for (let group = 0; group < groups; group++) {
    const deployment = `deployment-${group}`;
    await store.create(resources.deployments, { apiVersion: "apps/v1", kind: "Deployment",
      metadata: { namespace: "ns", name: deployment, uid: deployment }, spec: { replicas: pods } });
    for (let set = 0; set < sets; set++) {
      const name = `set-${group}-${set}`;
      await store.create(resources.sets, { apiVersion: "apps/v1", kind: "ReplicaSet",
        metadata: { namespace: "ns", name, uid: name, ownerReferences: [ref("Deployment", deployment)] }, spec: { replicas: 0 } });
    }
    for (let pod = 0; pod < pods; pod++) {
      const name = `pod-${group}-${pod}`, set = `set-${group}-${pod % sets}`;
      await store.create(resources.pods, { apiVersion: "v1", kind: "Pod", metadata: {
        namespace: "ns", name, labels: { app: deployment }, ownerReferences: [ref("ReplicaSet", set)],
      }, status: { phase: "Running", conditions: [{ type: "Ready", status: "True" }] } });
    }
  }
  for (let index = 0; index < budgets; index++) {
    const group = values.layout === "shared" ? 0 : index;
    await store.create(resources.budgets, { apiVersion: "policy/v1", kind: "PodDisruptionBudget",
      metadata: { namespace: "ns", name: `budget-${index}` },
      spec: { maxUnavailable: "25%", selector: { matchLabels: { app: `deployment-${group}` } } } });
  }
  for (let index = 0; index < other; index++) {
    await store.create(resources.pods, { apiVersion: "v1", kind: "Pod", metadata: { namespace: "ns", name: `other-${index}` } });
  }
  await controller.reconcile(resources.budgets, "ns");
  const before = heap(), measurements = [];
  for (let cycle = 0; cycle < cycles; cycle++) {
    store.gets = {};
    const cpu = process.cpuUsage(), start = performance.now();
    await controller.reconcile(resources.budgets, "ns");
    const elapsed = performance.now() - start, used = process.cpuUsage(cpu);
    measurements.push({ elapsedMs: round(elapsed), cpuMs: round((used.user + used.system) / 1000), gets: { ...store.gets } });
  }
  const after = heap(), results = (await store.list(resources.budgets, "ns")).items;
  if (errors.length || results.length !== budgets || results.some((budget) => budget.status?.expectedPods !== pods ||
    budget.status?.currentHealthy !== pods)) throw new Error("Unexpected disruption budget status " + errors.join(", "));
  let peakRss = process.resourceUsage().maxRSS * 1024;
  try {
    const match = /^VmHWM:\s+(\d+) kB$/m.exec(readFileSync("/proc/self/status", "utf8"));
    if (match) peakRss = Number(match[1]) * 1024;
  } catch { /* Other platforms use the process high-water mark. */ }
  console.log(JSON.stringify({ budgets, pods, sets, other, readDelay, layout: values.layout, cycles: measurements,
    retainedHeapDeltaMiB: round((after.heapUsed - before.heapUsed) / 1048576), peakRssMiB: round(peakRss / 1048576) }));
} finally { await store.close(); }
