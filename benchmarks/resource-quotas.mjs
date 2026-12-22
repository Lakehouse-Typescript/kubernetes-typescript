import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { performance } from "node:perf_hooks";
import { parseArgs } from "node:util";
import { pathToFileURL } from "node:url";

const { values } = parseArgs({ options: {
  namespaces: { type: "string", default: "20" }, pods: { type: "string", default: "30" },
  other: { type: "string", default: "50" }, cycles: { type: "string", default: "3" }, payload: { type: "string", default: "0" },
  scenario: { type: "string", default: "reconcile" }, profile: { type: "string", default: "basic" }, build: { type: "string" },
} });
const namespaces = Number(values.namespaces), pods = Number(values.pods), other = Number(values.other), cycles = Number(values.cycles), payload = Number(values.payload);
if (![namespaces, pods, cycles].every((value) => Number.isSafeInteger(value) && value > 0) ||
  ![other, payload].every((value) => Number.isSafeInteger(value) && value >= 0) ||
  !["reconcile", "watch"].includes(values.scenario) || !["basic", "compute"].includes(values.profile)) {
  throw new Error("Invalid workload size");
}
if (typeof global.gc !== "function") throw new Error("Run with --expose-gc");
const root = values.build ? pathToFileURL(resolve(values.build, "dist") + "/") : new URL("../src/", import.meta.url);
const load = (path) => import(new URL(path + (values.build ? ".js" : ".ts"), root));
const [{ ResourceRegistry }, { MemoryObjectStore }, { ResourceQuotaController }] = await Promise.all([
  load("api/resources"), load("storage/memory-object-store"), load("cluster/resource-quota-controller"),
]);
const registry = new ResourceRegistry();
const resources = { quotas: registry.getByPlural("resourcequotas"), pods: registry.getByPlural("pods"),
  configMaps: registry.getByPlural("configmaps") };
if (Object.values(resources).some((resource) => !resource)) throw new Error("Quota resources are required");
class BenchmarkStore extends MemoryObjectStore {
  listCalls = 0;
  listedObjects = 0;
  activeWatches = 0;
  openedWatches = 0;
  async list(resource, ...args) {
    const result = await super.list(resource, ...args);
    this.listCalls++;
    this.listedObjects += result.items.length;
    return result;
  }
  async watch(...args) {
    const subscription = await super.watch(...args);
    this.activeWatches++; this.openedWatches++;
    let closed = false;
    return { ...subscription, close: () => {
      if (!closed) { closed = true; this.activeWatches--; }
      subscription.close();
    } };
  }
}
const store = new BenchmarkStore(0), errors = [];
const controller = new ResourceQuotaController(store, registry, { onError: (error) => errors.push(String(error)) });
const heap = () => { global.gc(); global.gc(); return process.memoryUsage(); };
const round = (value) => +value.toFixed(2);
const env = Array.from({ length: payload }, (_, index) => ({ name: `SETTING_${index}`, value: "example".repeat(8) }));
try {
  for (let index = 0; index < namespaces; index++) {
    const namespace = `ns-${index}`;
    const hard = values.profile === "compute" ? {
      pods: "1000", cpu: "1000", "requests.cpu": "1000", "requests.memory": "1000Gi",
      "limits.cpu": "1000", "limits.memory": "1000Gi", "requests.ephemeral-storage": "1000Gi",
      "limits.ephemeral-storage": "1000Gi",
    } : { pods: "1000", "requests.cpu": "1000" };
    await store.create(resources.quotas, { apiVersion: "v1", kind: "ResourceQuota", metadata: { namespace, name: "compute" },
      spec: { hard } });
    for (let pod = 0; pod < pods; pod++) {
      const spec = values.profile === "compute" ? {
        containers: [{ name: "app", image: "example", ...(payload === 0 ? {} : { env }), resources: {
          requests: { cpu: "100m", memory: "64Mi", "ephemeral-storage": "32Mi" },
          limits: { cpu: "200m", memory: "128Mi", "ephemeral-storage": "64Mi" },
        } }],
        initContainers: [{ name: "sidecar", restartPolicy: "Always", resources: {
          requests: { cpu: "10m", memory: "8Mi" }, limits: { cpu: "20m", memory: "16Mi" },
        } }], overhead: { cpu: "5m", memory: "4Mi" },
      } : { containers: [{ name: "app", image: "example", ...(payload === 0 ? {} : { env }), resources: { requests: { cpu: "100m" } } }] };
      await store.create(resources.pods, { apiVersion: "v1", kind: "Pod", metadata: { namespace, name: `pod-${pod}` },
        spec, status: { phase: "Running" } });
    }
    for (let item = 0; item < other; item++) {
      await store.create(resources.configMaps, { apiVersion: "v1", kind: "ConfigMap", metadata: { namespace, name: `config-${item}` },
        data: { value: "example" } });
    }
  }
  await controller.initialize();
  if (values.scenario === "watch") {
    const before = heap(), cpu = process.cpuUsage(), start = performance.now(), stop = new AbortController();
    const running = controller.run(stop.signal);
    try {
      await new Promise((resolve) => setTimeout(resolve, 150));
      const after = heap(), used = process.cpuUsage(cpu);
      console.log(JSON.stringify({ namespaces, pods, other, payload, profile: values.profile, scenario: "watch", activeWatches: store.activeWatches,
        openedWatches: store.openedWatches, elapsedMs: round(performance.now() - start),
        cpuMs: round((used.user + used.system) / 1000), retainedHeapDeltaMiB: round((after.heapUsed - before.heapUsed) / 1048576) }));
    } finally { stop.abort(); await running; }
  } else {
    const before = heap(), measurements = [];
    for (let cycle = 0; cycle < cycles; cycle++) {
      store.listCalls = 0; store.listedObjects = 0;
      const cpu = process.cpuUsage(), start = performance.now();
      await controller.reconcile(resources.quotas);
      const elapsed = performance.now() - start, used = process.cpuUsage(cpu);
      measurements.push({ elapsedMs: round(elapsed), cpuMs: round((used.user + used.system) / 1000),
        listCalls: store.listCalls, listedObjects: store.listedObjects });
    }
    const after = heap(), quotas = (await store.list(resources.quotas)).items;
    if (errors.length || quotas.length !== namespaces || quotas.some((quota) => quota.status?.used?.pods !== String(pods))) {
      throw new Error("Unexpected quota status " + errors.join(", "));
    }
    if (values.profile === "compute") {
      const cpu = (milli) => pods * milli % 1000 === 0 ? String(pods * milli / 1000) : `${pods * milli}m`;
      const bytes = (mi) => String(BigInt(pods) * BigInt(mi) * 1024n * 1024n);
      const expected = { cpu: cpu(115), "requests.cpu": cpu(115), "limits.cpu": cpu(225),
        "requests.memory": bytes(76), "limits.memory": bytes(148),
        "requests.ephemeral-storage": bytes(32), "limits.ephemeral-storage": bytes(64) };
      if (quotas.some((quota) => Object.entries(expected).some(([key, value]) => quota.status?.used?.[key] !== value))) {
        throw new Error("Unexpected compute quota usage");
      }
    }
    let peakRss = process.resourceUsage().maxRSS * 1024;
    try {
      const match = /^VmHWM:\s+(\d+) kB$/m.exec(readFileSync("/proc/self/status", "utf8"));
      if (match) peakRss = Number(match[1]) * 1024;
    } catch { /* Other platforms use the process high-water mark. */ }
    console.log(JSON.stringify({ namespaces, pods, other, payload, profile: values.profile, cycles: measurements,
      retainedHeapDeltaMiB: round((after.heapUsed - before.heapUsed) / 1048576), peakRssMiB: round(peakRss / 1048576) }));
  }
} finally { await store.close(); }
