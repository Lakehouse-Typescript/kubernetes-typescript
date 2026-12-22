import { resolve } from "node:path";
import { performance } from "node:perf_hooks";
import { setImmediate as turn } from "node:timers/promises";
import { parseArgs } from "node:util";
import { pathToFileURL } from "node:url";

const { values } = parseArgs({ options: {
  services: { type: "string", default: "1000" },
  nodes: { type: "string", default: "100" },
  build: { type: "string" },
} });
const servicesCount = Number(values.services), nodesCount = Number(values.nodes);
if (!Number.isSafeInteger(servicesCount) || servicesCount < 1 || !Number.isSafeInteger(nodesCount) || nodesCount < 2) {
  throw new Error("Use at least one Service and two Nodes");
}
if (typeof global.gc !== "function") throw new Error("Run with --expose-gc");
const root = values.build ? pathToFileURL(resolve(values.build, "dist") + "/") : new URL("../src/", import.meta.url);
const extension = values.build ? ".js" : ".ts";
const load = (path) => import(new URL(path + extension, root));
const [{ ResourceRegistry }, { MemoryObjectStore }, { ServiceEndpointController }] = await Promise.all([
  load("api/resources"), load("storage/memory-object-store"), load("cluster/service-endpoint-controller"),
]);
const registry = new ResourceRegistry();
const services = registry.getByPlural("services"), pods = registry.getByPlural("pods"), nodes = registry.getByPlural("nodes");
const slices = registry.getByPlural("endpointslices", "discovery.k8s.io", "v1");
if (!services || !pods || !nodes || !slices) throw new Error("Endpoint resources are required");

let reads = 0, created = 0, complete, fail;
const ready = new Promise((resolve, reject) => { complete = resolve; fail = reject; });
const errors = [];
class CountingStore extends MemoryObjectStore {
  async get(resource, ...args) {
    if (resource.plural === "endpoints" || resource.plural === "endpointslices") reads++;
    return super.get(resource, ...args);
  }
  async create(resource, ...args) {
    const object = await super.create(resource, ...args);
    if (resource.plural === "endpointslices" && ++created === servicesCount) complete();
    return object;
  }
}
const store = new CountingStore(0), stop = new AbortController();
const timeout = setTimeout(() => fail(new Error("Endpoint initialization timed out")), 120_000);
const heap = () => { global.gc(); global.gc(); return process.memoryUsage().heapUsed; };
async function settle() {
  let previous = -1, stable = 0;
  while (stable < 10) {
    await turn();
    stable = previous === reads ? stable + 1 : 0;
    previous = reads;
  }
}
async function measure(operation) {
  reads = 0;
  const cpu = process.cpuUsage(), start = performance.now();
  await operation();
  await settle();
  const used = process.cpuUsage(cpu);
  return { cpuMs: +((used.user + used.system) / 1000).toFixed(2),
    elapsedMs: +(performance.now() - start).toFixed(2), endpointReads: reads };
}

let running;
try {
  for (let node = 0; node < nodesCount; node++) {
    await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: {
      name: `worker-${node}`, labels: { "topology.kubernetes.io/zone": "a" },
    } });
  }
  for (let service = 0; service < servicesCount; service++) {
    await store.create(services, { apiVersion: "v1", kind: "Service", metadata: {
      name: `svc-${service}`, namespace: "ns", uid: `s-${service}`,
    }, spec: { selector: { app: `s-${service}` }, ipFamilies: ["IPv4"], ports: [{ port: 80 }] } });
    for (let replica = 0; replica < 2; replica++) {
      const pod = service * 2 + replica;
      await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: {
        name: `pod-${pod}`, namespace: "ns", uid: `p-${pod}`, labels: { app: `s-${service}` },
      }, spec: { nodeName: `worker-${pod % nodesCount}` }, status: {
        phase: "Running", podIP: `10.${(pod >> 16) & 255}.${(pod >> 8) & 255}.${pod & 255}`,
        conditions: [{ type: "Ready", status: "True" }],
      } });
    }
  }
  running = new ServiceEndpointController(store, registry, { onError: (error) => { errors.push(error); fail(error); } }).run(stop.signal);
  await ready;
  await settle();
  const node = await store.get(nodes, undefined, "worker-0");
  if (node === undefined) throw new Error("The first Node is required");
  const before = heap();
  const zone = await measure(() => store.update(nodes, { ...node, metadata: {
    ...node.metadata, labels: { "topology.kubernetes.io/zone": "b" },
  } }));
  const retainedHeapDeltaMiB = +((heap() - before) / 1_048_576).toFixed(2);
  const unrelated = await measure(() => store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: {
    name: "unused", labels: { "topology.kubernetes.io/zone": "b" },
  } }));
  const first = (await store.list(slices, "ns")).items.find((slice) => slice.metadata.labels?.["kubernetes.io/service-name"] === "svc-0");
  const endpoints = first?.endpoints;
  if (!Array.isArray(endpoints) || !endpoints.some((endpoint) => endpoint.targetRef?.name === "pod-0" && endpoint.zone === "b")) {
    throw new Error("The Node zone change did not reach the EndpointSlice");
  }
  if (errors.length) throw new Error(errors.join(", "));
  console.log(JSON.stringify({ services: servicesCount, nodes: nodesCount, pods: servicesCount * 2,
    zone, unrelated, retainedHeapDeltaMiB }));
} finally {
  clearTimeout(timeout);
  stop.abort();
  await running;
  await store.close();
}
