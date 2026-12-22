import { performance } from "node:perf_hooks";
import { resolve } from "node:path";
import { parseArgs } from "node:util";
import { pathToFileURL } from "node:url";

const { values } = parseArgs({ options: {
  images: { type: "string", default: "50000" }, limit: { type: "string", default: "50" },
  iterations: { type: "string", default: "5" }, layout: { type: "string", default: "random" }, build: { type: "string" },
} });
const count = Number(values.images), limit = Number(values.limit), iterations = Number(values.iterations);
if (![count, iterations].every((n) => Number.isSafeInteger(n) && n > 0) || !Number.isSafeInteger(limit) || limit < -1 ||
  !["random", "ascending", "descending", "ties"].includes(values.layout) || typeof global.gc !== "function") {
  throw new Error("Use --expose-gc and valid workload sizes");
}
const moduleUrl = values.build ? pathToFileURL(resolve(values.build, "dist/node/node-image-status.js")) :
  new URL("../src/node/node-image-status.ts", import.meta.url);
const { imagesForNodeStatus } = await import(moduleUrl);
let seed = 42;
const random = () => ((seed = (seed * 1664525 + 1013904223) >>> 0) / 4294967296);
const images = Array.from({ length: count }, (_, i) => ({ id: `sha-${i}`,
  repo_tags: [`registry.example/repo-${i}:latest`, `tag-${i % 17}`], repo_digests: [`repo-${i}@sha256:${i}`],
  size: String(values.layout === "ties" ? i % 5 : values.layout === "ascending" ? i :
    values.layout === "descending" ? count - i : Math.floor(random() * 1e10)) }));
function sample() {
  const result = imagesForNodeStatus(images, limit);
  if (result.length !== (limit < 0 ? count : Math.min(limit, count))) throw new Error("Unexpected image count");
  return result;
}
await sample();
global.gc(); global.gc();
const before = process.memoryUsage().heapUsed, cpu = process.cpuUsage(), start = performance.now();
let result;
for (let i = 0; i < iterations; i++) result = sample();
const elapsedMs = performance.now() - start, used = process.cpuUsage(cpu);
global.gc(); global.gc();
console.log(JSON.stringify({ images: count, limit, iterations, layout: values.layout,
  firstSize: result[0]?.sizeBytes, elapsedMs: +elapsedMs.toFixed(1), cpuMs: +((used.user + used.system) / 1000).toFixed(1),
  retainedHeapDeltaMiB: +((process.memoryUsage().heapUsed - before) / 1048576).toFixed(2),
  peakRssMiB: +(process.resourceUsage().maxRSS / 1024).toFixed(1) }));
