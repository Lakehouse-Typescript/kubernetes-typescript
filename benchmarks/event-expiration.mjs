import { resolve } from "node:path";
import { performance } from "node:perf_hooks";
import { parseArgs } from "node:util";
import { pathToFileURL } from "node:url";

const { values } = parseArgs({ options: {
  count: { type: "string", default: "30000" }, ttl: { type: "string", default: "3600" },
  updates: { type: "string", default: "0" }, expire: { type: "boolean", default: false }, build: { type: "string" },
} });
const count = Number(values.count), ttl = Number(values.ttl), updates = Number(values.updates);
if (!Number.isSafeInteger(count) || count < 1 || !Number.isSafeInteger(ttl) || ttl < 0 ||
  !Number.isSafeInteger(updates) || updates < 0) throw new Error("Invalid workload size");
if (values.expire && (ttl < 1 || ttl > 30)) throw new Error("Expiration runs require a TTL from 1 to 30 seconds");
if (typeof global.gc !== "function") throw new Error("Run with --expose-gc");
const root = values.build ? pathToFileURL(resolve(values.build, "dist") + "/") : new URL("../src/", import.meta.url);
const load = (path) => import(new URL(path + (values.build ? ".js" : ".ts"), root));
const [{ ResourceRegistry }, { MemoryObjectStore }] = await Promise.all([load("api/resources"), load("storage/memory-object-store")]);
const events = new ResourceRegistry().getByPlural("events", "", "v1");
if (!events) throw new Error("Events are required");
const store = new MemoryObjectStore(0, ttl);
const watch = values.expire ? await store.watch({ resource: events }) : undefined;
const expiration = watch === undefined ? undefined : (async () => {
  let deleted = 0;
  for await (const event of watch.events) if (event.type === "DELETED" && ++deleted === count) return;
  throw new Error("Event watch closed before expiration completed");
})();
void expiration?.catch(() => {});
const heap = () => { global.gc(); global.gc(); return process.memoryUsage().heapUsed; };
const round = (value) => +value.toFixed(2);
try {
  const before = heap(), cpu = process.cpuUsage(), start = performance.now();
  for (let index = 0; index < count; index++) {
    await store.create(events, { apiVersion: "v1", kind: "Event", metadata: { name: `event-${index}`, namespace: "ns" },
      reason: "Started", message: "Started container" });
  }
  const elapsed = performance.now() - start, used = process.cpuUsage(cpu);
  const updateCpu = process.cpuUsage(), updateStart = performance.now();
  for (let round = 0; round < updates; round++) {
    for (let index = 0; index < count; index++) {
      const current = await store.get(events, "ns", `event-${index}`);
      if (current === undefined) throw new Error("Event expired during the benchmark");
      await store.update(events, { ...current, reason: "Updated" }, current.metadata.resourceVersion);
    }
  }
  const updateElapsed = performance.now() - updateStart, updateUsed = process.cpuUsage(updateCpu), after = heap();
  if (await store.count(events) !== count) throw new Error("Event count mismatch");
  let expirationMetrics;
  if (expiration !== undefined) {
    let timeout;
    const expiryCpu = process.cpuUsage(), expiryStart = performance.now();
    try {
      await Promise.race([expiration, new Promise((_, reject) => {
        timeout = setTimeout(() => reject(new Error("Event expiration timed out")), (ttl + 30) * 1000);
      })]);
    } finally { clearTimeout(timeout); }
    const used = process.cpuUsage(expiryCpu);
    expirationMetrics = { elapsedMs: round(performance.now() - expiryStart), cpuMs: round((used.user + used.system) / 1000) };
    if (await store.count(events) !== 0) throw new Error("Events remain after expiration");
  }
  console.log(JSON.stringify({ count, ttl, updates, elapsedMs: round(elapsed), cpuMs: round((used.user + used.system) / 1000),
    updateElapsedMs: round(updateElapsed), updateCpuMs: round((updateUsed.user + updateUsed.system) / 1000),
    retainedHeapMiB: round((after - before) / 1048576), expiration: expirationMetrics }));
} finally { watch?.close(); await store.close(); }
