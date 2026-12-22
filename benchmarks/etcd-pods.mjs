import { randomUUID } from "node:crypto";
import { performance } from "node:perf_hooks";
import { setTimeout as sleep } from "node:timers/promises";
import { parseArgs } from "node:util";
import { ResourceRegistry } from "../src/api/resources.ts";
import { EtcdV3ObjectStore } from "../src/storage/etcd-v3-object-store.ts";
import { ReadCachingObjectStore } from "../src/storage/read-caching-object-store.ts";

const { values } = parseArgs({ options: {
  endpoint: { type: "string" },
  scenario: { type: "string", default: "live" },
  "page-size": { type: "string", default: "50" },
  cache: { type: "boolean", default: false },
  "shared-node": { type: "boolean", default: false },
  watchers: { type: "string", default: "50" },
  "events-per-watch": { type: "string", default: "10" },
  help: { type: "boolean", default: false },
} });

if (values.help) {
  console.log("node --expose-gc --import tsx benchmarks/etcd-pods.mjs --endpoint http://127.0.0.1:2379 [--scenario live|snapshot|list|page|continuation] [--watchers 50] [--events-per-watch 10] [--page-size 50] [--cache] [--shared-node]");
  process.exit(0);
}
if (!values.endpoint || !/^https?:\/\//.test(values.endpoint)) throw new Error("An isolated etcd endpoint is required");
if (!["live", "snapshot", "list", "page", "continuation"].includes(values.scenario)) {
  throw new Error("Choose the live, snapshot, list, page or continuation scenario");
}
if (values.cache && !["page", "continuation"].includes(values.scenario)) throw new Error("Use --cache with page or continuation");
if (values["shared-node"] && !["live", "snapshot"].includes(values.scenario)) throw new Error("Use --shared-node with live or snapshot");
if (typeof global.gc !== "function") throw new Error("Run with --expose-gc for comparable heap measurements");
const watchers = Number(values.watchers);
const eventsPerWatch = Number(values["events-per-watch"]);
const pageSize = Number(values["page-size"]);
const sharedNode = values["shared-node"];
if (!Number.isSafeInteger(watchers) || watchers < 1 || watchers > 1_000 ||
  !Number.isSafeInteger(eventsPerWatch) || eventsPerWatch < 1 || eventsPerWatch > 4_096 ||
  !Number.isSafeInteger(pageSize) || pageSize < 1) {
  throw new Error("Use 1–1000 watchers, 1–4096 events per watch and a positive page size");
}

const pods = new ResourceRegistry().getByPlural("pods");
if (pods === undefined) throw new Error("The Pod resource is required");
const prefix = `/pod-watch-benchmark/${randomUUID()}`;
const store = new EtcdV3ObjectStore({ endpoints: [values.endpoint], prefix, compactionIntervalMs: 0 });
const cache = values.cache ? new ReadCachingObjectStore(store) : undefined;
const reader = cache ?? store;
const subscriptions = [];
let streams = 0, decoded = 0;
const openWatch = store.openWatch.bind(store);
store.openWatch = async (...args) => {
  const response = await openWatch(...args);
  streams++;
  return response;
};
const decodeObject = store.decodeObject.bind(store);
store.decodeObject = async (...args) => {
  decoded++;
  return decodeObject(...args);
};

let consumers = [];
let timeout;
async function createPod(index) {
  return store.create(pods, {
    apiVersion: "v1", kind: "Pod", metadata: { name: `pod-${index}`, namespace: "default" },
    spec: { nodeName: `node-${sharedNode ? 0 : index % watchers}`, containers: [{ name: "main", image: "sample" }] },
    status: { phase: "Running" },
  });
}

async function waitForStreams() {
  const deadline = Date.now() + 30_000;
  while (streams === 0 && Date.now() < deadline) await sleep(10);
  if (streams === 0) throw new Error("The etcd watch did not open");
}

function report(start, cpu, before, received) {
  const elapsedMs = performance.now() - start;
  const usage = process.cpuUsage(cpu);
  global.gc(); global.gc();
  console.log(JSON.stringify({
    scenario: values.scenario, cache: values.cache, sharedNode, watchers, eventsPerWatch,
    ...(["page", "continuation"].includes(values.scenario) ? { pageSize } : {}), streams, decoded, received,
    elapsedMs: +elapsedMs.toFixed(1), cpuMs: +((usage.user + usage.system) / 1000).toFixed(1),
    retainedHeapDeltaMiB: +((process.memoryUsage().heapUsed - before) / 1048576).toFixed(2),
    peakRssMiB: +(process.resourceUsage().maxRSS / 1024).toFixed(1),
  }));
}

try {
  if (values.scenario !== "live") {
    for (let index = 0; index < (sharedNode ? eventsPerWatch : watchers * eventsPerWatch); index++) await createPod(index);
    if (cache !== undefined) await cache.list(pods, "default", { metadataFields: ["name"] }, { podNodeName: "node-0" });
    const cursors = values.scenario === "continuation" ? await Promise.all(Array.from({ length: watchers }, async (_, index) => {
      const page = await reader.listPage(pods, undefined, { podNodeName: `node-${index}`, limit: pageSize });
      const last = page.items.at(-1);
      if (last?.metadata.name === undefined) throw new Error("Missing first page cursor");
      return { revision: page.revision, after: { namespace: last.metadata.namespace ?? "", name: last.metadata.name } };
    })) : undefined;
    decoded = 0;
    global.gc(); global.gc();
    const before = process.memoryUsage().heapUsed, cpu = process.cpuUsage(), start = performance.now();
    const results = await Promise.allSettled(Array.from({ length: watchers }, async (_, index) => {
      const podNodeName = `node-${index}`;
      if (values.scenario === "list") return (await store.list(pods, undefined, undefined, { podNodeName })).items.length;
      if (values.scenario === "page") return (await reader.listPage(pods, undefined, { podNodeName, limit: pageSize })).items.length;
      if (cursors !== undefined) return (await reader.listPage(pods, undefined, { podNodeName, limit: pageSize, ...cursors[index] })).items.length;
      const watch = await store.watch({ resource: pods, includeInitialState: true, podNodeName: sharedNode ? "node-0" : podNodeName });
      subscriptions.push(watch);
      return watch.initial.length;
    }));
    const failure = results.find((result) => result.status === "rejected");
    if (failure !== undefined) throw failure.reason;
    if (values.scenario === "snapshot") await waitForStreams();
    const received = results.reduce((sum, result) => sum + (result.status === "fulfilled" ? result.value : 0), 0);
    const expected = watchers * (values.scenario === "page" ? Math.min(eventsPerWatch, pageSize) :
      values.scenario === "continuation" ? Math.min(Math.max(0, eventsPerWatch - pageSize), pageSize) : eventsPerWatch);
    if (received !== expected) throw new Error("Unexpected snapshot size");
    report(start, cpu, before, received);
  } else {
    const revision = await store.currentRevision();
    for (let index = 0; index < watchers; index++) {
      subscriptions.push(await store.watch({ resource: pods, resourceVersion: revision, includeInitialState: false, podNodeName: `node-${sharedNode ? 0 : index}` }));
    }
    await waitForStreams();
    global.gc(); global.gc();
    const before = process.memoryUsage().heapUsed;
    const cpu = process.cpuUsage();
    const start = performance.now();
    timeout = setTimeout(() => { for (const watch of subscriptions) watch.close(); }, 120_000);
    consumers = subscriptions.map(async (watch) => {
      let received = 0;
      for await (const event of watch.events) {
        if (event.type !== "BOOKMARK" && ++received === eventsPerWatch) return received;
      }
      throw new Error("A watch closed before receiving its events");
    });
    const completed = Promise.all(consumers);
    void completed.catch(() => {});
    for (let index = 0; index < (sharedNode ? eventsPerWatch : watchers * eventsPerWatch); index++) {
      await createPod(index);
    }
    const received = (await completed).reduce((sum, count) => sum + count, 0);
    report(start, cpu, before, received);
  }
} finally {
  clearTimeout(timeout);
  for (const watch of subscriptions) watch.close();
  await Promise.allSettled(consumers);
  await cache?.close();
  try {
    const snapshot = await store.list(pods);
    for (let offset = 0; offset < snapshot.items.length; offset += 32) {
      await Promise.all(snapshot.items.slice(offset, offset + 32).map((object) =>
        store.delete(pods, object.metadata.namespace, object.metadata.name)));
    }
  } catch (error) {
    console.error(`Could not clean up benchmark prefix ${prefix}`, error);
    process.exitCode = 1;
  } finally { await store.close(); }
}
