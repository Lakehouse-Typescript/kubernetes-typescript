import { resolve } from "node:path";
import { performance } from "node:perf_hooks";
import { setTimeout as delay } from "node:timers/promises";
import { parseArgs } from "node:util";
import { pathToFileURL } from "node:url";

const { values } = parseArgs({ options: {
  nodes: { type: "string", default: "2000" }, latency: { type: "string", default: "2" }, images: { type: "string", default: "0" }, build: { type: "string" },
} });
const nodes = Number(values.nodes), latency = Number(values.latency), images = Number(values.images);
if (![nodes, latency, images].every((n) => Number.isSafeInteger(n) && n >= 0) || nodes < 1) throw new Error("Invalid workload size");
const root = values.build ? pathToFileURL(resolve(values.build, "dist") + "/") : new URL("../src/", import.meta.url);
const load = (path) => import(new URL(path + (values.build ? ".js" : ".ts"), root));
const [{ ResourceRegistry }, { MemoryObjectStore }, { ReadCachingObjectStore }, { NodeLifecycleController }] = await Promise.all([
  load("api/resources"), load("storage/memory-object-store"), load("storage/read-caching-object-store"), load("cluster/node-lifecycle-controller"),
]);
const registry = new ResourceRegistry(), nodeResource = registry.getByPlural("nodes"), leases = registry.getByPlural("leases", "coordination.k8s.io", "v1");
if (!nodeResource || !leases) throw new Error("Nodes and Leases are required");
class DelayedStore extends MemoryObjectStore {
  leaseGets = 0;
  leasePages = 0;
  nodeSnapshot;
  async list(resource, ...args) {
    const result = await super.list(resource, ...args);
    if (resource.plural === "nodes") this.nodeSnapshot = result;
    return result;
  }
  async get(resource, ...args) {
    if (resource.plural === "leases") { this.leaseGets++; if (latency > 0) await delay(latency); }
    return super.get(resource, ...args);
  }
  async listPage(resource, ...args) {
    if (resource.plural === "leases") { this.leasePages++; if (latency > 0) await delay(latency); }
    return super.listPage(resource, ...args);
  }
}
const backing = new DelayedStore(0), store = new ReadCachingObjectStore(backing, false, false);
const imageList = Array.from({ length: images }, (_, index) => ({ names: [`registry.example/image-${index}:latest`], sizeBytes: 100_000 + index }));
const heap = () => { if (global.gc) { global.gc(); global.gc(); } return process.memoryUsage().heapUsed; };
try {
  for (let index = 0; index < nodes; index++) {
    const name = `node-${index}`;
    await backing.create(nodeResource, { apiVersion: "v1", kind: "Node", metadata: { name, uid: name },
      status: { conditions: [{ type: "Ready", status: "True", lastHeartbeatTime: "2026-01-01T00:00:00Z" }], images: imageList } });
    await backing.create(leases, { apiVersion: "coordination.k8s.io/v1", kind: "Lease", metadata: { name, namespace: "kube-node-lease" },
      spec: { renewTime: "2026-01-01T00:00:00Z" } });
  }
  const controller = new NodeLifecycleController(store, registry);
  const before = heap(), cpu = process.cpuUsage(), start = performance.now();
  await controller.reconcile();
  const elapsedMs = performance.now() - start, used = process.cpuUsage(cpu), after = heap();
  if (controller.probes.size !== nodes) throw new Error("Node probes mismatch");
  console.log(JSON.stringify({ nodes, latency, images, elapsedMs: +elapsedMs.toFixed(2), cpuMs: +((used.user + used.system) / 1000).toFixed(2),
    heapDeltaMiB: +((after - before) / 1048576).toFixed(2), leaseGets: backing.leaseGets, leasePages: backing.leasePages }));
} finally { await store.close(); await backing.close(); }
