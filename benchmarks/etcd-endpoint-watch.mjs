import { randomUUID } from "node:crypto";
import { performance } from "node:perf_hooks";
import { setTimeout as sleep } from "node:timers/promises";
import { isDeepStrictEqual, parseArgs } from "node:util";
import { resolve } from "node:path";
import { pathToFileURL } from "node:url";

const { values } = parseArgs({ options: {
  endpoint: { type: "string" }, mode: { type: "string", default: "endpoint" }, updates: { type: "string", default: "300" },
  env: { type: "string", default: "32" }, statuses: { type: "string", default: "50" },
  "relevant-every": { type: "string", default: "0" }, build: { type: "string" },
} });
const updates = Number(values.updates), env = Number(values.env), statuses = Number(values.statuses);
const relevantEvery = Number(values["relevant-every"]);
if (!values.endpoint || !/^https?:\/\//.test(values.endpoint) || !["full", "endpoint"].includes(values.mode) ||
  ![updates, env, statuses, relevantEvery].every((n) => Number.isSafeInteger(n) && n >= 0) || updates < 1 ||
  typeof global.gc !== "function") throw new Error("Use an isolated etcd endpoint, --expose-gc and valid workload sizes");
const root = values.build ? pathToFileURL(resolve(values.build, "dist") + "/") : new URL("../src/", import.meta.url);
const load = (path) => import(new URL(path + (values.build ? ".js" : ".ts"), root));
const [{ ResourceRegistry }, { EtcdV3ObjectStore }, { projectEndpointPod, projectEndpointPodChange }] = await Promise.all([
  load("api/resources"), load("storage/etcd-v3-object-store"), load("cluster/endpoint-pod"),
]);
const pods = new ResourceRegistry().getByPlural("pods");
if (!pods) throw new Error("Pods are required");
const options = { endpoints: [values.endpoint], prefix: `/endpoint-watch-benchmark/${randomUUID()}`, compactionIntervalMs: 0 };
const reader = new EtcdV3ObjectStore(options), writer = new EtcdV3ObjectStore(options);
let decoded = 0, streams = 0, watch, consumer, timeout, created = false;
const decode = reader.decodeObject.bind(reader), open = reader.openWatch.bind(reader);
reader.decodeObject = async (...args) => { decoded++; return decode(...args); };
reader.openWatch = async (...args) => { const response = await open(...args); streams++; return response; };
try {
  let pod = await writer.create(pods, { apiVersion: "v1", kind: "Pod", metadata: {
    name: "web", namespace: "default", labels: { app: "web" },
  }, spec: { nodeName: "worker", containers: [{ name: "app", image: "sample", ports: [{ name: "http", containerPort: 80 }],
    env: Array.from({ length: env }, (_, i) => ({ name: `VAR_${i}`, value: `value-${i}` })) }] },
  status: { phase: "Running", podIP: "10.0.0.1", conditions: [{ type: "Ready", status: "True" }] } });
  created = true;
  watch = await reader.watch({ resource: pods, includeInitialState: false, ...(values.mode === "endpoint" ? {
    projectInitialObject: projectEndpointPod, projectLiveChange: projectEndpointPodChange, projectedObjectsOwned: true,
  } : {}) });
  const deadline = Date.now() + 30_000;
  while (streams === 0 && Date.now() < deadline) await sleep(5);
  if (streams === 0) throw new Error("The etcd watch did not open");
  let indexed = projectEndpointPod(pod), delivered = 0, relevant = 0;
  global.gc(); global.gc();
  const before = process.memoryUsage().heapUsed, cpu = process.cpuUsage(), start = performance.now();
  timeout = setTimeout(() => watch.close(), 120_000);
  consumer = (async () => {
    for await (const event of watch.events) {
      if (event.type === "BOOKMARK") continue;
      const current = values.mode === "full" ? projectEndpointPod(event.object) : event.object;
      delivered++;
      if (!isDeepStrictEqual(indexed, current)) relevant++;
      indexed = current;
      if (current.status?.podIP === "10.255.255.254") return;
    }
    throw new Error("The watch closed before the final change");
  })();
  void consumer.catch(() => {});
  let ip = "10.0.0.1";
  for (let i = 0; i <= updates; i++) {
    if (i === updates) ip = "10.255.255.254";
    else if (relevantEvery > 0 && i % relevantEvery === 0) ip = `10.1.${(i >> 8) & 255}.${i & 255}`;
    const status = { ...pod.status, podIP: ip, containerStatuses: Array.from({ length: statuses }, (_, j) => ({
      name: `container-${j}`, restartCount: i, lastState: { terminated: { reason: "Completed", message: `restart-${i}-${j}` } },
    })) };
    pod = await writer.update(pods, { ...pod, status }, pod.metadata.resourceVersion);
  }
  await consumer;
  const elapsedMs = performance.now() - start, used = process.cpuUsage(cpu);
  const expected = relevantEvery > 0 ? Math.ceil(updates / relevantEvery) + 1 : 1;
  if (relevant !== expected) throw new Error("The endpoint changes were missed");
  global.gc(); global.gc();
  console.log(JSON.stringify({ mode: values.mode, updates: updates + 1, env, statuses, relevantEvery, decoded, delivered, relevant,
    elapsedMs: +elapsedMs.toFixed(1), cpuMs: +((used.user + used.system) / 1000).toFixed(1),
    retainedHeapDeltaMiB: +((process.memoryUsage().heapUsed - before) / 1048576).toFixed(2),
    peakRssMiB: +(process.resourceUsage().maxRSS / 1024).toFixed(1) }));
} finally {
  clearTimeout(timeout);
  watch?.close();
  await consumer?.catch(() => {});
  try { if (created) await writer.delete(pods, "default", "web"); }
  finally { await Promise.all([reader.close(), writer.close()]); }
}
