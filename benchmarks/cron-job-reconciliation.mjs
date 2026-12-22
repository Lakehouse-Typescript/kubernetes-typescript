import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { performance } from "node:perf_hooks";
import { parseArgs } from "node:util";
import { pathToFileURL } from "node:url";

const { values } = parseArgs({ options: {
  cronjobs: { type: "string", default: "500" }, jobs: { type: "string", default: "8" },
  other: { type: "string", default: "500" }, schedules: { type: "string", default: "1" },
  cycles: { type: "string", default: "3" }, build: { type: "string" },
} });
const cronJobs = Number(values.cronjobs), jobs = Number(values.jobs), other = Number(values.other);
const schedules = Number(values.schedules), cycles = Number(values.cycles);
if (![cronJobs, jobs, schedules, cycles].every((value) => Number.isSafeInteger(value) && value > 0) ||
  !Number.isSafeInteger(other) || other < 0 || schedules > 1440) throw new Error("Invalid workload size");
if (typeof global.gc !== "function") throw new Error("Run with --expose-gc");
const root = values.build ? pathToFileURL(resolve(values.build, "dist") + "/") : new URL("../src/", import.meta.url);
const load = (path) => import(new URL(path + (values.build ? ".js" : ".ts"), root));
const [{ ResourceRegistry }, { MemoryObjectStore }, { CronJobController }] = await Promise.all([
  load("api/resources"), load("storage/memory-object-store"), load("cluster/cron-job-controller"),
]);
const registry = new ResourceRegistry(), store = new MemoryObjectStore(0), errors = [];
const resources = { cronJobs: registry.getByPlural("cronjobs", "batch", "v1"), jobs: registry.getByPlural("jobs", "batch", "v1") };
if (Object.values(resources).some((resource) => !resource)) throw new Error("CronJob resources are required");
const controller = new CronJobController(store, registry, { onError: (error) => errors.push(String(error)) });
const heap = () => { global.gc(); global.gc(); return process.memoryUsage(); };
const round = (value) => +value.toFixed(2);
try {
  for (let index = 0; index < cronJobs; index++) {
    const name = `cron-${index}`;
    const minute = index % schedules % 60, hour = Math.floor(index % schedules / 60);
    await store.create(resources.cronJobs, { apiVersion: "batch/v1", kind: "CronJob",
      metadata: { namespace: "ns", name, uid: name }, spec: { schedule: `${minute} ${hour} * * *`, timeZone: "UTC",
        suspend: true, successfulJobsHistoryLimit: jobs, jobTemplate: { spec: {} } } });
    for (let child = 0; child < jobs; child++) {
      await store.create(resources.jobs, { apiVersion: "batch/v1", kind: "Job", metadata: { namespace: "ns",
        name: `${name}-${child}`, uid: `${name}-${child}`, ownerReferences: [
          { apiVersion: "batch/v1", kind: "CronJob", name, uid: name, controller: true },
        ] }, status: { conditions: [{ type: "Complete", status: "True", lastTransitionTime: "2025-01-01T00:00:00Z" }] } });
    }
  }
  for (let index = 0; index < other; index++) {
    await store.create(resources.jobs, { apiVersion: "batch/v1", kind: "Job", metadata: {
      namespace: "ns", name: `other-${index}`, uid: `other-${index}`,
      ownerReferences: [{ apiVersion: "apps/v1", kind: "Other", name: "other", uid: "other", controller: true }],
    } });
  }
  await controller.reconcile(resources.cronJobs, resources.jobs, "ns");
  const before = heap(), measurements = [];
  for (let cycle = 0; cycle < cycles; cycle++) {
    const cpu = process.cpuUsage(), start = performance.now();
    await controller.reconcile(resources.cronJobs, resources.jobs, "ns");
    const elapsed = performance.now() - start, used = process.cpuUsage(cpu);
    measurements.push({ elapsedMs: round(elapsed), cpuMs: round((used.user + used.system) / 1000) });
  }
  const after = heap(), results = (await store.list(resources.cronJobs, "ns")).items;
  if (errors.length || results.length !== cronJobs || results.some((cron) => cron.status?.lastSuccessfulTime !== "2025-01-01T00:00:00.000Z")) {
    throw new Error("Unexpected CronJob status " + errors.join(", "));
  }
  let peakRss = process.resourceUsage().maxRSS * 1024;
  try {
    const match = /^VmHWM:\s+(\d+) kB$/m.exec(readFileSync("/proc/self/status", "utf8"));
    if (match) peakRss = Number(match[1]) * 1024;
  } catch { /* Other platforms use the process high-water mark. */ }
  console.log(JSON.stringify({ cronJobs, jobs, other, schedules, cycles: measurements,
    retainedHeapDeltaMiB: round((after.heapUsed - before.heapUsed) / 1048576), peakRssMiB: round(peakRss / 1048576) }));
} finally { await store.close(); }
