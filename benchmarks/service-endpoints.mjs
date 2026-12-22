import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { performance } from "node:perf_hooks";
import { setImmediate as turn, setTimeout as delay } from "node:timers/promises";
import { parseArgs } from "node:util";
import { pathToFileURL } from "node:url";

const { values } = parseArgs({ options: {
  services: { type: "string", default: "200" },
  "pods-per-service": { type: "string", default: "10" },
  payload: { type: "string", default: "8" },
  changes: { type: "string", default: "0" },
  build: { type: "string" },
  help: { type: "boolean", default: false },
} });
if (values.help) {
  console.log("node --expose-gc --import tsx benchmarks/service-endpoints.mjs [--services 200] [--pods-per-service 10] [--payload 8] [--changes 0] [--build /path/to/build]");
  process.exit(0);
}
if (typeof global.gc !== "function") throw new Error("Run with --expose-gc");
const count = Number(values.services), per = Number(values["pods-per-service"]), payload = Number(values.payload), changes = Number(values.changes);
if (!Number.isSafeInteger(count) || count < 2 || !Number.isSafeInteger(per) || per < 1 ||
    !Number.isSafeInteger(payload) || payload < 0 || !Number.isSafeInteger(changes) || changes < 0 || changes >= count) {
  throw new Error("Use at least two Services, one Pod per Service, and fewer changes than Services");
}
const root = values.build ? pathToFileURL(resolve(values.build, "dist") + "/") : new URL("../src/", import.meta.url);
const extension = values.build ? ".js" : ".ts";
const load = (path) => import(new URL(path + extension, root));
const [{ ResourceRegistry }, { MemoryObjectStore }, { ServiceEndpointController }] = await Promise.all([
  load("api/resources"), load("storage/memory-object-store"), load("cluster/service-endpoint-controller"),
]);
const registry = new ResourceRegistry();
const services = registry.getByPlural("services"), pods = registry.getByPlural("pods"), nodes = registry.getByPlural("nodes");
const endpoints = registry.getByPlural("endpoints"), slices = registry.getByPlural("endpointslices", "discovery.k8s.io", "v1");
if (!services || !pods || !nodes || !endpoints || !slices) throw new Error("Endpoint resources are required");
const containers = Array.from({ length: payload ? 3 : 1 }, (_, i) => ({
  name: `app-${i}`, image: "example/image", ports: [{ name: "http", containerPort: 80 }],
  ...(payload ? { env: Array.from({ length: payload }, (_, j) => ({ name: `VAR_${j}`, value: `value-${j}` })),
    resources: { requests: { cpu: "100m", memory: "128Mi" } } } : {}),
}));
const volumes = Array.from({ length: payload ? 8 : 0 }, (_, i) => ({ name: `volume-${i}`, emptyDir: {} }));
const expectedSlices = count * Math.ceil(per / 100);
let made = 0, reads = 0, complete, fail;
const ready = new Promise((resolve, reject) => { complete = resolve; fail = reject; });
class BenchmarkStore extends MemoryObjectStore {
  async get(resource, namespace, name, options) {
    if (resource.plural === "endpoints" || resource.plural === "endpointslices") reads++;
    return super.get(resource, namespace, name, options);
  }
  async create(resource, object) {
    const result = await super.create(resource, object);
    if (resource.plural === "endpointslices" && ++made === expectedSlices) complete();
    return result;
  }
}
const store = new BenchmarkStore(0);
const stop = new AbortController();
let running;
const timeout = setTimeout(() => fail(new Error("Endpoint initialization timed out")), 120_000);
const round = (number) => +number.toFixed(2);
const heap = () => { global.gc(); global.gc(); return process.memoryUsage(); };
async function settled() {
  let previous = -1, stable = 0;
  while (stable < 10) {
    await turn();
    stable = previous === reads ? stable + 1 : 0;
    previous = reads;
  }
}
try {
  await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "worker" } });
  for (let i = 0; i < count; i++) {
    await store.create(services, { apiVersion: "v1", kind: "Service", metadata: { name: `svc-${i}`, namespace: "ns", uid: `svc-${i}` },
      spec: { selector: { tier: "backend", app: `svc-${i}` }, ports: [{ port: 80 }], ipFamilies: ["IPv4"] } });
    for (let j = 0; j < per; j++) {
      const n = i * per + j, ip = `10.${(n >> 16) & 255}.${(n >> 8) & 255}.${n & 255}`;
      await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: `pod-${n}`, namespace: "ns", uid: `pod-${n}`,
        ...(payload ? { annotations: { description: "a".repeat(payload * 16) },
          managedFields: [{ manager: "client", operation: "Update", fieldsV1: { "f:spec": { "f:containers": {} } } }] } : {}),
        labels: { tier: "backend", app: `svc-${i}`, zone: "east" } },
        spec: { nodeName: "worker", containers, volumes },
        status: { phase: "Running", podIP: ip, conditions: [{ type: "Ready", status: "True" }] } });
    }
  }
  const before = heap(), cpu = process.cpuUsage(), start = performance.now(), errors = [];
  running = new ServiceEndpointController(store, registry, { onError: (error) => { errors.push(String(error)); fail(error); } }).run(stop.signal);
  await ready;
  await settled();
  const elapsed = performance.now() - start, used = process.cpuUsage(cpu), after = heap();
  const all = await store.list(slices);
  if (all.items.length !== expectedSlices || all.items.reduce((total, slice) => total + (slice.endpoints?.length ?? 0), 0) !== count * per) {
    throw new Error("Unexpected EndpointSlices");
  }
  const first = await store.get(pods, "ns", "pod-0");
  if (first === undefined) throw new Error("The first Pod is required");
  const moveCpu = process.cpuUsage(), moveStart = performance.now();
  await store.update(pods, { ...first, metadata: { ...first.metadata, labels: { ...first.metadata.labels, app: "svc-1" } } }, first.metadata.resourceVersion);
  const size = (object) => object?.subsets?.flatMap((subset) => subset.addresses ?? []).length;
  for (;;) {
    const [a, b] = await Promise.all([store.get(endpoints, "ns", "svc-0"), store.get(endpoints, "ns", "svc-1")]);
    if (size(a) === per - 1 && size(b) === per + 1) break;
    if (performance.now() - moveStart > 30_000) throw new Error("Pod move timed out");
    await delay(1);
  }
  const moveUsed = process.cpuUsage(moveCpu);
  const moveMs = performance.now() - moveStart;
  const changesCpu = process.cpuUsage(), changesStart = performance.now();
  for (let i = 1; i <= changes; i++) {
    const current = await store.get(pods, "ns", `pod-${i * per}`);
    if (current === undefined) throw new Error("A changed Pod is required");
    await store.update(pods, { ...current, status: { ...current.status, podIP: `10.1.${(i >> 8) & 255}.${i & 255}` } },
      current.metadata.resourceVersion);
  }
  if (changes > 0) await settled();
  const changesUsed = process.cpuUsage(changesCpu), changesMs = performance.now() - changesStart;
  for (let i = 1; i <= changes; i++) {
    const endpoint = await store.get(endpoints, "ns", `svc-${i}`);
    if (!JSON.stringify(endpoint?.subsets).includes(`10.1.${(i >> 8) & 255}.${i & 255}`)) throw new Error("A Pod change was missed");
  }
  if (errors.length) throw new Error(errors.join(", "));
  let peakRss = process.resourceUsage().maxRSS * 1024;
  try {
    const match = /^VmHWM:\s+(\d+) kB$/m.exec(readFileSync("/proc/self/status", "utf8"));
    if (match) peakRss = Number(match[1]) * 1024;
  } catch { /* Other platforms use the process high-water mark. */ }
  console.log(JSON.stringify({ services: count, pods: count * per, payload,
    startupMs: round(elapsed), startupCpuMs: round((used.user + used.system) / 1000),
    moveMs: round(moveMs), moveCpuMs: round((moveUsed.user + moveUsed.system) / 1000),
    changes, changesMs: round(changesMs), changesCpuMs: round((changesUsed.user + changesUsed.system) / 1000),
    retainedHeapDeltaMiB: round((after.heapUsed - before.heapUsed) / 1048576),
    rssDeltaMiB: round((after.rss - before.rss) / 1048576), peakRssMiB: round(peakRss / 1048576), endpointReads: reads }));
} finally {
  clearTimeout(timeout);
  stop.abort();
  await running;
  await store.close();
}
