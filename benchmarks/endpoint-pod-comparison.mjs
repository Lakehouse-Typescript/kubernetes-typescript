import { performance } from "node:perf_hooks";
import { isDeepStrictEqual, parseArgs } from "node:util";
import { resolve } from "node:path";
import { pathToFileURL } from "node:url";

const { values } = parseArgs({ options: {
  mode: { type: "string", default: "inputs" }, iterations: { type: "string", default: "150000" },
  containers: { type: "string", default: "4" }, ports: { type: "string", default: "3" },
  env: { type: "string", default: "32" }, "relevant-every": { type: "string", default: "0" }, build: { type: "string" },
} });
const iterations = Number(values.iterations), containers = Number(values.containers), ports = Number(values.ports);
const env = Number(values.env), relevantEvery = Number(values["relevant-every"]);
if (!["full", "inputs"].includes(values.mode) || ![iterations, containers, ports, env, relevantEvery]
  .every((n) => Number.isSafeInteger(n) && n >= 0) || iterations < 1 || typeof global.gc !== "function") {
  throw new Error("Use --expose-gc, a valid mode and nonnegative workload sizes");
}
const moduleUrl = values.build ? pathToFileURL(resolve(values.build, "dist/cluster/endpoint-pod.js")) :
  new URL("../src/cluster/endpoint-pod.ts", import.meta.url);
const { projectEndpointPod, projectEndpointPodChange } = await import(moduleUrl);

const pod = { apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "default", labels: { app: "web" } },
  spec: { nodeName: "worker", containers: Array.from({ length: containers }, (_, i) => ({ name: `app-${i}`, image: "sample",
    ports: Array.from({ length: ports }, (_, j) => ({ name: `port-${j}`, protocol: "TCP", containerPort: 80 + i * ports + j })),
    env: Array.from({ length: env }, (_, j) => ({ name: `VAR_${j}`, value: `value-${j}` })) })),
  initContainers: [{ name: "sidecar", restartPolicy: "Always", ports: [{ name: "metrics", containerPort: 9090 }] }] },
  status: { phase: "Running", podIP: "10.0.0.1", conditions: [{ type: "Ready", status: "True" }] } };

// Distinct objects model the independently decoded versions in an etcd watch.
const versions = Array.from({ length: 2 }, (_, index) => Array.from({ length: 2 }, (_, address) => {
  const copy = structuredClone(pod);
  copy.status.podIP = `10.0.0.${address + 1}`;
  copy.status.containerStatuses = [{ restartCount: index }];
  return copy;
}));

function run(count) {
  let previous = versions[0][0], indexed = projectEndpointPod(previous), address = 0, relevant = 0, delivered = 0;
  for (let i = 1; i <= count; i++) {
    if (relevantEvery > 0 && i % relevantEvery === 0) address ^= 1;
    const object = versions[i & 1][address];
    const change = { type: "MODIFIED", revision: "2", object, previous };
    const projected = values.mode === "full" ? { object: projectEndpointPod(object) } : projectEndpointPodChange(change);
    if (projected !== undefined) {
      delivered++;
      if (!isDeepStrictEqual(indexed, projected.object)) relevant++;
      indexed = projected.object;
    }
    previous = object;
  }
  return { delivered, relevant };
}

run(Math.min(iterations, 1000));
global.gc(); global.gc();
const cpu = process.cpuUsage(), start = performance.now();
const counts = run(iterations);
const elapsedMs = performance.now() - start, used = process.cpuUsage(cpu);
if (counts.relevant !== (relevantEvery === 0 ? 0 : Math.floor(iterations / relevantEvery))) throw new Error("Unexpected endpoint changes");
console.log(JSON.stringify({ mode: values.mode, iterations, containers, ports, env, relevantEvery, ...counts,
  elapsedMs: +elapsedMs.toFixed(1), cpuMs: +((used.user + used.system) / 1000).toFixed(1),
  peakRssMiB: +(process.resourceUsage().maxRSS / 1024).toFixed(1) }));
