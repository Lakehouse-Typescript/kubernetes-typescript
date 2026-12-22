import { readFileSync } from "node:fs";
import { performance } from "node:perf_hooks";
import { resolve } from "node:path";
import { parseArgs } from "node:util";
import { pathToFileURL } from "node:url";

const { values } = parseArgs({ options: {
  documents: { type: "string", default: "3" },
  iterations: { type: "string", default: "3" },
  conflict: { type: "boolean", default: false },
  build: { type: "string" },
} });
const documents = Number(values.documents), iterations = Number(values.iterations);
if (!Number.isSafeInteger(documents) || documents < 1 || !Number.isSafeInteger(iterations) || iterations < 1) {
  throw new Error("Documents and iterations must be positive integers");
}
if (typeof global.gc !== "function") throw new Error("Run with --expose-gc");
const root = values.build ? pathToFileURL(resolve(values.build) + "/") : new URL("../", import.meta.url);
const modulePath = values.build ? "dist/api/openapi-v2-aggregation.js" : "src/api/openapi-v2-aggregation.ts";
const { mergeOpenApiV2Documents } = await import(new URL(modulePath, root));
const source = readFileSync(new URL("upstream/v1.37/swagger.json", root), "utf8");
const incoming = Array.from({ length: documents }, (_, index) => {
  const document = JSON.parse(source);
  document.paths = { [`/apis/remote${index}.example/v1/widgets`]: { get: { responses: {
    "200": { schema: { $ref: "#/definitions/io.k8s.api.core.v1.Pod" } },
  } } } };
  return document;
});
const base = { swagger: "2.0", paths: {}, definitions: values.conflict ? { "io.k8s.api.core.v1.Pod": { type: "string" } } : {} };
const samples = [];
let result;
for (let index = 0; index < iterations; index++) {
  result = undefined;
  global.gc();
  const cpu = process.cpuUsage(), start = performance.now();
  result = mergeOpenApiV2Documents(base, incoming);
  const elapsedMs = performance.now() - start, used = process.cpuUsage(cpu);
  samples.push({ elapsedMs: +elapsedMs.toFixed(2), cpuMs: +((used.user + used.system) / 1000).toFixed(2) });
}
global.gc();
console.log(JSON.stringify({ documents, conflict: values.conflict, samples, paths: Object.keys(result.paths).length,
  definitions: Object.keys(result.definitions).length, heapMiB: +(process.memoryUsage().heapUsed / 1048576).toFixed(2),
  peakRssMiB: +(process.resourceUsage().maxRSS / 1024).toFixed(2) }));
