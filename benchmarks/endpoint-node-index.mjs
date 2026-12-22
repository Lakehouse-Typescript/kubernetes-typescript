import { resolve } from "node:path";
import { parseArgs } from "node:util";
import { pathToFileURL } from "node:url";

const { values } = parseArgs({ options: {
  pods: { type: "string", default: "50000" },
  nodes: { type: "string", default: "1000" },
  iterations: { type: "string", default: "100" },
  build: { type: "string" },
} });
const count = Number(values.pods), nodes = Number(values.nodes), iterations = Number(values.iterations);
if (![count, nodes, iterations].every((value) => Number.isSafeInteger(value) && value > 0)) {
  throw new Error("Pods, Nodes and iterations must be positive integers");
}
if (typeof global.gc !== "function") throw new Error("Run with --expose-gc");
const path = values.build ? pathToFileURL(resolve(values.build, "dist/cluster/endpoint-pod.js")) :
  new URL("../src/cluster/endpoint-pod.ts", import.meta.url);
const { EndpointPodNodeIndex } = await import(path);
const pods = new Map();
for (let i = 0; i < count; i++) {
  pods.set(`ns/pod-${i}`, { apiVersion: "v1", kind: "Pod", metadata: { name: `pod-${i}`, namespace: "ns" },
    spec: { nodeName: `node-${i % nodes}` } });
}
const heap = () => { global.gc(); global.gc(); return process.memoryUsage().heapUsed; };
const time = (operation) => {
  const cpu = process.cpuUsage(), value = operation(), used = process.cpuUsage(cpu);
  return { cpuMs: +((used.user + used.system) / 1000).toFixed(2), value };
};
const scan = (node) => {
  const found = [];
  for (const [key, pod] of pods) if (pod.spec?.nodeName === node) found.push(key);
  return found;
};
const repeat = (lookup) => {
  let total = 0;
  for (let i = 0; i < iterations; i++) for (const key of lookup("node-0")) if (key.length > 0) total++;
  return total;
};
const before = heap();
const scanCold = time(() => scan("node-0").length);
const scanWarm = time(() => repeat(scan));
const index = new EndpointPodNodeIndex(() => pods);
const indexCold = time(() => [...index.forNode("node-0")].length);
const retainedHeapMiB = +((heap() - before) / 1_048_576).toFixed(2);
const indexWarm = time(() => repeat((node) => index.forNode(node)));
if (scanCold.value !== indexCold.value || scanWarm.value !== indexWarm.value) throw new Error("Lookup results differ");
console.log(JSON.stringify({ pods: count, nodes, iterations, scanCold, scanWarm, indexCold, indexWarm, retainedHeapMiB }));
