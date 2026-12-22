import { performance } from "node:perf_hooks";
import { resolve } from "node:path";
import { parseArgs } from "node:util";
import { pathToFileURL } from "node:url";

const { values } = parseArgs({ options: {
  objects: { type: "string", default: "100" },
  "managed-fields": { type: "string", default: "200" },
  fields: { type: "string", default: "40" },
  "skip-schema": { type: "boolean", default: false },
  build: { type: "string" },
} });
const objects = Number(values.objects), managers = Number(values["managed-fields"]), fields = Number(values.fields);
if (![objects, managers, fields].every((value) => Number.isSafeInteger(value) && value > 0)) throw new Error("Use positive integers");
if (typeof global.gc !== "function") throw new Error("Run with --expose-gc");
const root = values.build ? pathToFileURL(resolve(values.build) + "/") : new URL("../", import.meta.url);
const modulePath = values.build ? "dist/api/resources.js" : "src/api/resources.ts";
const { ResourceRegistry, normalizeObject } = await import(new URL(modulePath, root));
const resource = new ResourceRegistry().getByPlural("configmaps");
const managedFields = Array.from({ length: managers }, (_, index) => ({
  manager: "manager-" + index, operation: "Update", apiVersion: "v1", fieldsType: "FieldsV1",
  fieldsV1: { "f:data": Object.fromEntries(Array.from({ length: fields }, (_, field) => ["f:key" + field, {}])) },
}));
const input = { apiVersion: "v1", kind: "ConfigMap", metadata: { name: "example", namespace: "default", managedFields },
  data: { message: "hello" } };
global.gc();
const before = process.memoryUsage(), cpu = process.cpuUsage(), start = performance.now();
let result;
for (let index = 0; index < objects; index++) result = normalizeObject(input, resource, "default", { validateSchema: !values["skip-schema"] });
const elapsedMs = performance.now() - start, used = process.cpuUsage(cpu);
global.gc();
console.log(JSON.stringify({ objects, managers, fields, skipSchema: values["skip-schema"], elapsedMs: +elapsedMs.toFixed(2),
  cpuMs: +((used.user + used.system) / 1000).toFixed(2), baselineHeapMiB: +(before.heapUsed / 1048576).toFixed(2),
  retainedHeapMiB: +(process.memoryUsage().heapUsed / 1048576).toFixed(2), peakRssMiB: +(process.resourceUsage().maxRSS / 1024).toFixed(2),
  normalizedManagers: result.metadata.managedFields.length }));
