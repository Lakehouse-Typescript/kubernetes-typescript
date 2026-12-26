import { randomBytes } from "node:crypto";
import { resolve } from "node:path";
import { performance } from "node:perf_hooks";
import { parseArgs } from "node:util";
import { pathToFileURL } from "node:url";

const { values } = parseArgs({ options: {
  resource: { type: "string", default: "configmaps" },
  "label-buckets": { type: "string", default: "2" },
  objects: { type: "string", default: "12000" },
  clients: { type: "string", default: "3" },
  bytes: { type: "string", default: "4096" },
  representation: { type: "string", default: "full" },
  method: { type: "string", default: "GET" },
  selector: { type: "string" },
  "field-selector": { type: "string" },
  limit: { type: "string" },
  build: { type: "string" },
  help: { type: "boolean", default: false },
} });
if (values.help) {
  console.log("node --expose-gc --import tsx benchmarks/api-lists.mjs [--resource configmaps|pods] [--label-buckets 2] [--objects 12000] [--clients 3] [--bytes 4096] [--method GET|HEAD] [--representation full|metadata|table|protobuf|metadata-protobuf] [--selector app=even] [--field-selector metadata.name=item-00000001] [--limit 500] [--build /path/to/project]");
  process.exit(0);
}
if (typeof global.gc !== "function") throw new Error("Run with --expose-gc");
const objects = Number(values.objects), clients = Number(values.clients), bytes = Number(values.bytes);
if (![objects, clients, bytes].every((value) => Number.isSafeInteger(value) && value > 0)) throw new Error("Use positive integer sizes");
const labelBuckets = Number(values["label-buckets"]);
if (!Number.isSafeInteger(labelBuckets) || labelBuckets < 2) throw new Error("Use at least two label buckets");
if (values.method !== "GET" && values.method !== "HEAD") throw new Error("Choose GET or HEAD");
const accepts = {
  full: "application/json",
  metadata: "application/json;as=PartialObjectMetadataList;g=meta.k8s.io;v=v1",
  table: "application/json;as=Table;g=meta.k8s.io;v=v1",
  protobuf: "application/vnd.kubernetes.protobuf",
  "metadata-protobuf": "application/vnd.kubernetes.protobuf;as=PartialObjectMetadataList;g=meta.k8s.io;v=v1",
};
if (!Object.hasOwn(accepts, values.representation)) throw new Error("Choose full, metadata, table, protobuf or metadata-protobuf");
const accept = accepts[values.representation];
const root = values.build ? pathToFileURL(resolve(values.build, "dist") + "/") : new URL("../src/", import.meta.url);
const load = (name) => import(new URL(name + (values.build ? ".js" : ".ts"), root));
const [{ ResourceRegistry }, { KubeApiServer }, { MemoryObjectStore }] = await Promise.all([
  load("api/resources"), load("server/kube-api-server"), load("storage/memory-object-store"),
]);
const registry = new ResourceRegistry();
if (!["configmaps", "pods"].includes(values.resource)) throw new Error("Choose configmaps or pods");
const resource = registry.getByPlural(values.resource);
if (resource === undefined) throw new Error("Resource is required");
const store = new MemoryObjectStore(0);
const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, bearerToken: "benchmark", shutdownGracePeriodMs: 0 });

try {
  for (let index = 0; index < objects; index++) await store.create(resource, {
    apiVersion: "v1", kind: resource.kind, metadata: { name: `item-${String(index).padStart(8, "0")}`,
      namespace: "default", labels: { app: labelBuckets === 2 ? index % 2 ? "odd" : "even" : String(index % labelBuckets) } },
    ...(values.resource === "configmaps"
      ? { data: { payload: randomBytes(Math.ceil(bytes * 0.75)).toString("base64").slice(0, bytes) } }
      : { spec: { nodeName: "node-1", containers: Array.from({ length: 4 }, (_, i) => ({
          name: "container-" + i, image: "example:latest", env: Array.from({ length: 8 }, (_, j) => ({
            name: "VAR_" + j, value: randomBytes(Math.ceil(bytes * 0.75 / 32)).toString("base64"),
          })),
        })) }, status: { phase: "Running" } }),
  });
  await server.listen();
  const address = server.address ?? server.server?.address();
  if (address === undefined || address === null || typeof address === "string") throw new Error("The API server did not listen");
  const url = new URL(`http://127.0.0.1:${address.port}/api/v1/namespaces/default/${values.resource}`);
  if (values.selector !== undefined) url.searchParams.set("labelSelector", values.selector);
  if (values["field-selector"] !== undefined) url.searchParams.set("fieldSelector", values["field-selector"]);
  if (values.limit !== undefined) url.searchParams.set("limit", values.limit);
  global.gc(); global.gc();
  const before = process.memoryUsage(), cpu = process.cpuUsage(), start = performance.now();
  let peakHeap = before.heapUsed, peakRss = before.rss;
  const sample = () => {
    const memory = process.memoryUsage();
    peakHeap = Math.max(peakHeap, memory.heapUsed);
    peakRss = Math.max(peakRss, memory.rss);
  };
  const timer = setInterval(sample, 5);
  let sizes;
  try {
    sizes = await Promise.all(Array.from({ length: clients }, async () => {
      const response = await fetch(url, { method: values.method, headers: { authorization: "Bearer benchmark", accept } });
      if (response.status !== 200 || (response.body === null && values.method !== "HEAD")) throw new Error(`HTTP ${response.status}`);
      let length = 0;
      if (response.body !== null) for await (const chunk of response.body) { length += chunk.length; sample(); }
      return length;
    }));
  } finally { clearInterval(timer); }
  const elapsed = performance.now() - start, usage = process.cpuUsage(cpu);
  global.gc(); global.gc();
  console.log(JSON.stringify({ resource: values.resource, labelBuckets, objects, clients, bytes, method: values.method, representation: values.representation, sizes,
    selector: values.selector, fieldSelector: values["field-selector"], limit: values.limit,
    elapsedMs: +elapsed.toFixed(1), cpuMs: +((usage.user + usage.system) / 1000).toFixed(1),
    baselineHeapMiB: +(before.heapUsed / 1048576).toFixed(1), peakHeapMiB: +(peakHeap / 1048576).toFixed(1),
    peakRssMiB: +(peakRss / 1048576).toFixed(1), retainedHeapDeltaMiB: +((process.memoryUsage().heapUsed - before.heapUsed) / 1048576).toFixed(2) }));
} finally { await server.close(); await store.close(); }
