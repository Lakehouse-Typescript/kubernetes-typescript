import { resolve } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { parseArgs } from "node:util";
import { pathToFileURL } from "node:url";

const { values } = parseArgs({ options: {
  pods: { type: "string", default: "10000" }, containers: { type: "string", default: "4" },
  "idle-ms": { type: "string", default: "5500" }, mode: { type: "string", default: "cpu" }, build: { type: "string" },
} });
const pods = Number(values.pods), containers = Number(values.containers), idleMs = Number(values["idle-ms"]);
if (![pods, containers].every((n) => Number.isSafeInteger(n) && n > 0) ||
  !Number.isSafeInteger(idleMs) || idleMs < 0 || !["cpu", "full"].includes(values.mode) || typeof global.gc !== "function") {
  throw new Error("Use --expose-gc and valid workload sizes");
}
const moduleUrl = values.build ? pathToFileURL(resolve(values.build, "dist/node/node-stats-server.js")) :
  new URL("../src/node/node-stats-server.ts", import.meta.url);
const { NodeStatsServer } = await import(moduleUrl);
const server = new NodeStatsServer({}, (resourceOnly) => {
  const stats = () => ({ time: "2024-01-01T00:00:00Z", usageCoreNanoSeconds: 1_000_000_000n });
  return { node: { nodeName: "node", cpu: stats() }, pods: Array.from({ length: pods }, (_, i) => ({
    podRef: { name: `pod-${i}`, namespace: "default", uid: `pod-${i}` }, cpu: stats(),
    containers: Array.from({ length: containers }, (_, j) => ({ name: `app-${j}`, cpu: stats(),
      ...(resourceOnly ? {} : { rootfs: { usedBytes: 2048n } }) })),
    ...(resourceOnly ? {} : { network: { rxBytes: 5n } }),
  })) };
}, () => []);
function heap() {
  global.gc(); global.gc();
  return process.memoryUsage().heapUsed / 1048576;
}
async function collect() { await server.currentSummary(values.mode === "cpu"); }
const before = heap();
await collect();
const cached = heap();
await delay(idleMs);
const idle = heap();
console.log(JSON.stringify({ mode: values.mode, pods, containers, idleMs,
  cachedMiB: +(cached - before).toFixed(2), idleMiB: +(idle - before).toFixed(2),
  releasedMiB: +(cached - idle).toFixed(2) }));
server.close();
