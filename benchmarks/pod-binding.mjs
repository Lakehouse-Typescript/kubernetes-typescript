import { createHash } from "node:crypto";
import { resolve } from "node:path";
import { performance } from "node:perf_hooks";
import { parseArgs } from "node:util";
import { pathToFileURL } from "node:url";

const { values } = parseArgs({ options: {
  pods: { type: "string", default: "500" }, env: { type: "string", default: "32" }, build: { type: "string" },
} });
const count = Number(values.pods), envCount = Number(values.env);
if (!Number.isSafeInteger(count) || count < 1 || !Number.isSafeInteger(envCount) || envCount < 0 || typeof global.gc !== "function") {
  throw new Error("Use --expose-gc and valid workload sizes");
}
const root = values.build ? pathToFileURL(resolve(values.build, "dist") + "/") : new URL("../src/", import.meta.url);
const load = (file) => import(new URL(file + (values.build ? ".js" : ".ts"), root));
const [{ ResourceRegistry }, { MemoryObjectStore }, { PodBinder }] = await Promise.all([
  load("api/resources"), load("storage/memory-object-store"), load("cluster/pod-binder"),
]);
const registry = new ResourceRegistry(), store = new MemoryObjectStore(0);
const pods = registry.getByPlural("pods"), nodes = registry.getByPlural("nodes");
if (pods === undefined || nodes === undefined) throw new Error("Pod and Node APIs are required");
const binder = new PodBinder(store, registry);
const name = (index) => "pod-" + index;
const containers = Array.from({ length: 3 }, (_, index) => ({ name: `app-${index}`, image: "example/image",
  env: Array.from({ length: envCount }, (_, item) => ({ name: `VAR_${item}`, value: `value-${item}` })),
  resources: { requests: { cpu: "100m", memory: "128Mi" } } }));
try {
  await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "node", uid: "node-uid" } });
  for (let index = 0; index < count; index++) {
    await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: name(index), namespace: "default", uid: `uid-${index}` },
      spec: { containers }, status: { phase: "Pending", nominatedNodeName: "node",
        conditions: [{ type: "Ready", status: "False" }, { type: "PodScheduled", status: "False" }] } });
  }
  global.gc(); global.gc();
  const cpu = process.cpuUsage(), start = performance.now(), samples = [];
  for (let index = 0; index < count; index++) {
    const begin = performance.now();
    await binder.bind("default", name(index), "node");
    samples.push(performance.now() - begin);
  }
  const used = process.cpuUsage(cpu), elapsed = performance.now() - start;
  samples.sort((left, right) => left - right);
  const hash = createHash("sha256");
  for (let index = 0; index < count; index++) {
    const pod = await store.get(pods, "default", name(index));
    if (pod?.spec?.nodeName !== "node" || pod.status?.nominatedNodeName !== undefined) throw new Error("Invalid binding");
    const conditions = pod.status?.conditions;
    hash.update(JSON.stringify([pod.spec.nodeName, pod.spec.containers, pod.status?.phase,
      Array.isArray(conditions) ? conditions.map(({ type, status }) => [type, status]) : []]));
  }
  const round = (value) => +value.toFixed(2);
  console.log(JSON.stringify({ pods: count, env: envCount, signature: hash.digest("hex"),
    cpuMs: round((used.user + used.system) / 1000), elapsedMs: round(elapsed),
    p50Ms: round(samples[Math.floor(samples.length / 2)]), p95Ms: round(samples[Math.ceil(samples.length * 0.95) - 1]),
    peakRssMiB: round(process.resourceUsage().maxRSS / 1024) }));
} finally { await store.close(); }
