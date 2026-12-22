import { performance } from "node:perf_hooks";
import { resolve } from "node:path";
import { parseArgs } from "node:util";
import { pathToFileURL } from "node:url";

const { values } = parseArgs({ options: {
  items: { type: "string", default: "100000" },
  kind: { type: "string", default: "Pod" },
  build: { type: "string" },
  codec: { type: "boolean", default: false },
} });
const count = Number(values.items);
if (!Number.isSafeInteger(count) || count < 1) throw new Error("Items must be positive");
if (!["Pod", "ConfigMap", "Event"].includes(values.kind)) throw new Error("Choose Pod, ConfigMap, or Event");
if (typeof global.gc !== "function") throw new Error("Run with --expose-gc");
const root = values.build ? pathToFileURL(resolve(values.build) + "/") : new URL("../", import.meta.url);
const module = values.codec ? "kubernetes-protobuf" : "kubernetes-json-times";
const { kubernetesJsonListItemNormalizer, normalizeKubernetesJsonTimes } = await import(new URL(
  (values.build ? "dist/api/" : "src/api/") + module + (values.build ? ".js" : ".ts"), root,
));
const list = { apiVersion: "v1", kind: values.kind + "List", metadata: { resourceVersion: "1" }, items: [] };
const time = "2026-12-20T12:34:56.123456789Z";
const item = { apiVersion: "v1", kind: values.kind, metadata: { name: "example", creationTimestamp: time },
  ...(values.kind === "Pod" ? { status: { startTime: time, containerStatuses: [{ state: { running: { startedAt: time } } }] } } : {}),
  ...(values.kind === "Event" ? { eventTime: time } : {}) };
const heap = () => {
  global.gc();
  const memory = process.memoryUsage();
  return { heapMiB: +(memory.heapUsed / 1048576).toFixed(2), rssMiB: +(memory.rss / 1048576).toFixed(2) };
};
const before = heap(), start = performance.now();
normalizeKubernetesJsonTimes(list);
const normalize = kubernetesJsonListItemNormalizer(list), firstMs = performance.now() - start, afterFirst = heap();
const cpu = process.cpuUsage(), repeatStart = performance.now();
let result;
for (let index = 0; index < count; index++) result = normalize(item);
const repeatMs = performance.now() - repeatStart, used = process.cpuUsage(cpu);
console.log(JSON.stringify({ kind: values.kind, items: count, firstMs: +firstMs.toFixed(2), repeatMs: +repeatMs.toFixed(2),
  cpuMs: +((used.user + used.system) / 1000).toFixed(2), before, afterFirst, after: heap(),
  peakRssMiB: +(process.resourceUsage().maxRSS / 1024).toFixed(2), timestamp: result.metadata.creationTimestamp }));
