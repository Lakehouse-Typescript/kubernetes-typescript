import { createHash } from "node:crypto";
import { performance } from "node:perf_hooks";
import { resolve } from "node:path";
import { parseArgs } from "node:util";
import { pathToFileURL } from "node:url";

const { values } = parseArgs({ options: {
  iterations: { type: "string", default: "150" },
  env: { type: "string", default: "64" },
  warmup: { type: "string", default: "20" },
  build: { type: "string" },
} });
const iterations = Number(values.iterations), env = Number(values.env), warmup = Number(values.warmup);
if (!Number.isSafeInteger(iterations) || iterations < 1 ||
    !Number.isSafeInteger(env) || env < 0 || !Number.isSafeInteger(warmup) || warmup < 0) {
  throw new Error("Use valid workload sizes");
}
const root = values.build ? pathToFileURL(resolve(values.build, "dist") + "/") : new URL("../src/", import.meta.url);
const { ResourceRegistry, normalizeObject } = await import(new URL(
  "api/resources" + (values.build ? ".js" : ".ts"), root,
));
const resource = new ResourceRegistry().getByPlural("pods");
if (resource === undefined) throw new Error("Pods are required");
const input = {
  apiVersion: "v1", kind: "Pod", metadata: { name: "sample", namespace: "default" },
  spec: { containers: Array.from({ length: 3 }, (_, container) => ({
    name: "container-" + container, image: "example/image",
    env: Array.from({ length: env }, (_, index) => ({ name: "VAR_" + index, value: "value-" + index })),
    resources: { requests: { cpu: "100m", memory: "128Mi" } },
  })) },
  status: { phase: "Running" },
};
const hash = (value) => createHash("sha256").update(JSON.stringify(value)).digest("hex");
const inputSignature = hash(input);
const normalize = () => normalizeObject(input, resource, "default", { statusOnly: true, fieldValidation: "Ignore" });
for (let index = 0; index < warmup; index++) normalize();
global.gc?.();
const baselineHeapMiB = process.memoryUsage().heapUsed / 1048576;
const cpu = process.cpuUsage(), start = performance.now();
let result;
for (let index = 0; index < iterations; index++) result = normalize();
const elapsedMs = performance.now() - start, used = process.cpuUsage(cpu);
if (result?.spec?.containers?.length !== 3 || result.status?.phase !== "Running" || hash(input) !== inputSignature) {
  throw new Error("Unexpected normalization result");
}
global.gc?.();
console.log(JSON.stringify({ iterations, env, warmup, signature: hash(result),
  cpuMs: +((used.user + used.system) / 1000).toFixed(2), elapsedMs: +elapsedMs.toFixed(2),
  baselineHeapMiB: +baselineHeapMiB.toFixed(2), retainedHeapMiB: +(process.memoryUsage().heapUsed / 1048576).toFixed(2),
  peakRssMiB: +(process.resourceUsage().maxRSS / 1024).toFixed(2) }));
