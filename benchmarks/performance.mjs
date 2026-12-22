import { performance } from "node:perf_hooks";
import { setImmediate as nextTurn } from "node:timers/promises";
import { parseArgs } from "node:util";
import { ResourceRegistry } from "../src/api/resources.ts";
import { kubernetesJsonListItemNormalizer } from "../src/api/kubernetes-protobuf.ts";
import { MemoryObjectStore } from "../src/storage/memory-object-store.ts";
import { ReadCachingObjectStore } from "../src/storage/read-caching-object-store.ts";

const scenarios = ["pages", "list-full", "list-projected", "cache-list-full", "cache-list-projected", "watch-full", "watch-projected", "node-list", "node-cache-list", "node-watch", "node-churn", "history-churn", "json-times", "scheduler", "scheduler-backlog"];
const { values } = parseArgs({ options: {
  scenario: { type: "string", default: "pages" },
  pods: { type: "string", default: "5000" },
  nodes: { type: "string", default: "100" },
  iterations: { type: "string", default: "5" },
  "page-size": { type: "string", default: "0" },
  help: { type: "boolean", default: false },
} });

if (values.help) {
  console.log(`node --expose-gc --import tsx benchmarks/performance.mjs [options]
  --scenario ${scenarios.join(" | ")}
  --pods 5000 --nodes 100 --iterations 5 --page-size 0`);
  process.exit(0);
}

function positiveInteger(value, name) {
  const number = Number(value);
  if (!Number.isSafeInteger(number) || number < 1) throw new Error(`${name} must be a positive integer`);
  return number;
}

if (!scenarios.includes(values.scenario)) throw new Error("Unknown benchmark scenario");
if (typeof global.gc !== "function") throw new Error("Run with --expose-gc for comparable heap measurements");
const podCount = positiveInteger(values.pods, "pods");
const nodeCount = positiveInteger(values.nodes, "nodes");
const iterations = positiveInteger(values.iterations, "iterations");
const pageSize = Number(values["page-size"]);
if (!Number.isSafeInteger(pageSize) || pageSize < 0) throw new Error("page-size must be a nonnegative integer");
const registry = new ResourceRegistry();
const pods = registry.getByPlural("pods");
const nodes = registry.getByPlural("nodes");
if (pods === undefined || nodes === undefined) throw new Error("Pod and Node resources are required");
const historyLimit = values.scenario === "history-churn" ? positiveInteger(String(podCount * iterations + 1), "history limit") :
  values.scenario === "pages" ? 1000 : 0;
const store = new MemoryObjectStore(historyLimit);
const containers = Array.from({ length: 3 }, (_, i) => ({
  name: `container-${i}`, image: "example/image",
  env: Array.from({ length: 16 }, (_, j) => ({ name: `VAR_${j}`, value: `value-${j}` })),
  resources: { requests: { cpu: "100m", memory: "128Mi" } },
}));
const volumes = Array.from({ length: 8 }, (_, i) => ({ name: `volume-${i}`, emptyDir: {} }));
const metadataFields = ["name", "namespace", "uid", "ownerReferences", "deletionTimestamp"];

function podName(i) { return `pod-${String(i).padStart(8, "0")}`; }

function pod(i, nodeName) {
  return {
    apiVersion: "v1", kind: "Pod",
    metadata: { name: podName(i), namespace: "default", uid: `uid-${i}`,
      labels: { app: `app-${i % 20}` },
      ownerReferences: [{ apiVersion: "apps/v1", kind: "ReplicaSet", name: "app", uid: "app", controller: true }] },
    spec: { containers, volumes, ...(nodeName === undefined ? {} : { nodeName }) },
    status: { phase: "Running" },
  };
}

function heap() {
  global.gc();
  global.gc();
  return process.memoryUsage().heapUsed;
}

function startSample() { return { time: performance.now(), cpu: process.cpuUsage() }; }
function finishSample(start) {
  const cpu = process.cpuUsage(start.cpu);
  return { ms: performance.now() - start.time, cpuMs: (cpu.user + cpu.system) / 1000 };
}
function summarize(samples, before, retained, details) {
  const times = samples.map((sample) => sample.ms).sort((a, b) => a - b);
  const round = (number) => +number.toFixed(2);
  return {
    scenario: values.scenario, nodeVersion: process.version, platform: process.platform, architecture: process.arch,
    pods: podCount, iterations,
    ...details,
    elapsedMs: round(times.reduce((sum, time) => sum + time, 0)),
    p50Ms: round(times[Math.floor(times.length / 2)]),
    p95Ms: round(times[Math.ceil(times.length * 0.95) - 1]),
    cpuMs: round(samples.reduce((sum, sample) => sum + sample.cpuMs, 0)),
    retainedHeapDeltaMiB: round((retained - before) / 1048576),
    peakRssMiB: round(process.resourceUsage().maxRSS / 1024),
  };
}

async function listBenchmark() {
  const projection = values.scenario === "list-projected" ? { metadataFields, statusFields: ["phase"] } : undefined;
  const before = heap();
  const samples = [];
  let result;
  for (let i = 0; i < iterations; i++) {
    const start = startSample();
    result = await store.list(pods, "default", projection);
    samples.push(finishSample(start));
    if (result.items.length !== podCount) throw new Error("Unexpected list size");
  }
  const retained = heap();
  return summarize(samples, before, retained, { items: result.items.length });
}

async function cachedListBenchmark() {
  const cache = new ReadCachingObjectStore(store);
  const projection = values.scenario === "cache-list-projected" ? { metadataFields, statusFields: ["phase"] } : undefined;
  try {
    await cache.list(pods, "default", { metadataFields: ["name"] });
    const before = heap(), samples = [];
    let result;
    for (let i = 0; i < iterations; i++) {
      const start = startSample();
      result = await cache.list(pods, "default", projection);
      samples.push(finishSample(start));
      if (result.items.length !== podCount) throw new Error("Unexpected cached list size");
    }
    return summarize(samples, before, heap(), { items: result.items.length });
  } finally { await cache.close(); }
}

async function jsonTimesBenchmark() {
  const { items } = await store.list(pods, "default");
  const normalize = kubernetesJsonListItemNormalizer({ apiVersion: "v1", kind: "PodList" });
  const before = heap(), samples = [];
  for (let iteration = 0; iteration < iterations; iteration++) {
    const start = startSample();
    let normalized = 0;
    for (const item of items) {
      const result = normalize(item);
      if (result !== item) normalized++;
    }
    if (normalized !== podCount) throw new Error("Unexpected normalized Pod count");
    samples.push(finishSample(start));
  }
  return summarize(samples, before, heap(), { items: items.length });
}

async function pagesBenchmark() {
  const revision = await store.currentRevision();
  for (let i = 0; i < Math.min(100, podCount); i++) {
    const name = pod(i).metadata.name;
    const current = await store.get(pods, "default", name);
    await store.update(pods, { ...current, status: { phase: "Pending" } });
  }
  const before = heap();
  const samples = [];
  let items = 0, pages = 0;
  for (let i = 0; i < iterations; i++) {
    const start = startSample();
    let after;
    items = 0;
    pages = 0;
    do {
      const page = await store.listPage(pods, "default", { revision, after, limit: 100 });
      items += page.items.length;
      pages++;
      const last = page.items.at(-1);
      after = page.more && last !== undefined ? { namespace: "default", name: last.metadata.name } : undefined;
      if (page.more && after === undefined) throw new Error("Missing page cursor");
    } while (after !== undefined);
    samples.push(finishSample(start));
    if (items !== podCount) throw new Error("Unexpected historical list size");
  }
  return summarize(samples, before, heap(), { items, pages });
}

async function watchBenchmark() {
  const { runWatchLoop } = await import("../src/storage/watch-loop.ts");
  const before = heap();
  const samples = [];
  let retained = before;
  for (let i = 0; i < iterations; i++) {
    const controller = new AbortController();
    let ready, failed;
    const initialized = new Promise((resolve, reject) => { ready = resolve; failed = reject; });
    const start = startSample();
    const loop = runWatchLoop(store, {
      resource: pods, includeInitialState: true,
      ...(values.scenario === "watch-projected" ? { metadataFields } : {}),
    }, controller.signal, {
      onInitial: (changes) => ready(changes.length), onChange: () => {},
      onError: (error) => { failed(error); controller.abort(); },
    });
    try {
      if (await initialized !== podCount) throw new Error("Unexpected watch snapshot size");
      await nextTurn();
      samples.push(finishSample(start));
      retained = heap();
    } finally {
      controller.abort();
      await loop;
    }
  }
  return summarize(samples, before, retained, { items: podCount });
}

async function nodeBenchmark() {
  const before = heap();
  const samples = [];
  let retained = before, items = 0, pages = 0;
  for (let iteration = 0; iteration < iterations; iteration++) {
    const watches = [];
    const start = startSample();
    try {
      if (values.scenario === "node-list") {
        pages = 0;
        const counts = await Promise.all(Array.from({ length: nodeCount }, async (_, index) => {
          const podNodeName = `node-${index}`;
          let after, revision, count = 0;
          do {
            const page = pageSize === 0
              ? await store.list(pods, "default", undefined, { podNodeName })
              : await store.listPage(pods, "default", { podNodeName, limit: pageSize, after, revision });
            pages++;
            revision ??= page.revision;
            for (const item of page.items) {
              if (item.spec?.nodeName !== podNodeName) throw new Error("Unexpected Pod node");
              count++;
            }
            const last = page.items.at(-1);
            after = page.more && last !== undefined ? { namespace: "default", name: last.metadata.name } : undefined;
            if (page.more && after === undefined) throw new Error("Missing page cursor");
          } while (after !== undefined);
          return count;
        }));
        items = counts.reduce((sum, count) => sum + count, 0);
      } else {
        for (let index = 0; index < nodeCount; index++) {
          watches.push(await store.watch({ resource: pods, podNodeName: `node-${index}`,
            includeInitialState: values.scenario === "node-watch" }));
        }
        if (values.scenario === "node-watch") {
          items = watches.reduce((sum, watch) => sum + watch.initial.length, 0);
        } else {
          for (let index = 0; index < podCount; index++) {
            const name = podName(index);
            const current = await store.get(pods, "default", name);
            await store.update(pods, { ...current, status: { phase: iteration % 2 ? "Running" : "Pending" } });
          }
          items = podCount;
        }
      }
      samples.push(finishSample(start));
      if (items !== podCount) throw new Error("Unexpected node Pod count");
      retained = heap();
    } finally { for (const watch of watches) watch.close(); }
  }
  return summarize(samples, before, retained, { nodes: nodeCount, pageSize, items, pages });
}

async function historyBenchmark() {
  const before = heap();
  const samples = [];
  for (let iteration = 0; iteration < iterations; iteration++) {
    const start = startSample();
    for (let index = 0; index < podCount; index++) {
      const current = await store.get(pods, "default", podName(index));
      if (current === undefined) throw new Error("Missing Pod");
      await store.update(pods, { ...current, status: { phase: iteration % 2 ? "Running" : "Pending" } });
    }
    samples.push(finishSample(start));
  }
  return summarize(samples, before, heap(), { updates: podCount * iterations, historyLimit });
}

async function cachedNodeListBenchmark() {
  const cache = new ReadCachingObjectStore(store);
  try {
    await cache.list(pods, undefined, { metadataFields: ["name"] });
    const before = heap();
    const samples = [];
    let items = 0;
    for (let iteration = 0; iteration < iterations; iteration++) {
      const start = startSample();
      items = 0;
      for (let index = 0; index < nodeCount; index++) {
        const page = await cache.list(pods, undefined, { metadataFields: ["name"] }, { podNodeName: `node-${index}` });
        for (const item of page.items) {
          const number = Number(item.metadata.name?.slice(4));
          if (number % nodeCount !== index) throw new Error("Unexpected cached Pod node");
        }
        items += page.items.length;
      }
      if (items !== podCount) throw new Error("Unexpected cached Pod count");
      samples.push(finishSample(start));
    }
    return summarize(samples, before, heap(), { nodes: nodeCount, items });
  } finally { await cache.close(); }
}

async function schedulerBenchmark() {
  const { DefaultScheduler } = await import("../src/scheduler/default-scheduler.ts");
  const controller = new AbortController();
  const watch = await store.watch({ resource: pods, includeInitialState: false });
  const events = watch.events[Symbol.asyncIterator]();
  const errors = [];
  const scheduler = new DefaultScheduler(store, registry, { onError: (error) => errors.push(String(error)) });
  const before = heap();
  const samples = [];
  const start = startSample();
  let failure;
  const running = scheduler.run(controller.signal).catch((error) => { failure = error; watch.close(); });
  try {
    for (let i = 0; i < iterations; i++) {
      const candidate = pod(podCount + i);
      candidate.status.phase = "Pending";
      const sample = startSample();
      await store.create(pods, candidate);
      const timeout = setTimeout(() => { controller.abort(); watch.close(); }, 60_000);
      try {
        while (true) {
          const event = await events.next();
          if (event.done) throw failure ?? new Error(`Scheduling stopped before binding ${candidate.metadata.name}`);
          if (event.value.type !== "BOOKMARK" && event.value.object.metadata.name === candidate.metadata.name &&
            event.value.object.spec?.nodeName) break;
        }
      } finally { clearTimeout(timeout); }
      samples.push(finishSample(sample));
    }
    const total = finishSample(start);
    return summarize(samples, before, heap(), { nodes: nodeCount, startupAndBindingMs: +total.ms.toFixed(2), errors });
  } finally {
    controller.abort();
    watch.close();
    await running;
  }
}

async function schedulerBacklogBenchmark() {
  const { DefaultScheduler } = await import("../src/scheduler/default-scheduler.ts");
  const expected = new Set();
  for (let index = 0; index < iterations; index++) {
    const candidate = pod(podCount + index);
    candidate.status.phase = "Pending";
    expected.add(candidate.metadata.name);
    await store.create(pods, candidate);
  }
  const controller = new AbortController();
  const watch = await store.watch({ resource: pods, includeInitialState: false });
  const events = watch.events[Symbol.asyncIterator]();
  const errors = [];
  const scheduler = new DefaultScheduler(store, registry, { onError: (error) => errors.push(String(error)) });
  const before = heap(), samples = [], start = startSample();
  let sample = start, failure;
  const running = scheduler.run(controller.signal).catch((error) => { failure = error; watch.close(); });
  const stop = () => { controller.abort(); watch.close(); };
  let timeout = setTimeout(stop, 60_000);
  try {
    while (expected.size > 0) {
      const event = await events.next();
      if (event.done) throw failure ?? new Error("Scheduling stopped with Pods waiting");
      if (event.value.type === "BOOKMARK" || !event.value.object.spec?.nodeName ||
        !expected.delete(event.value.object.metadata.name)) continue;
      samples.push(finishSample(sample));
      sample = startSample();
      clearTimeout(timeout);
      timeout = setTimeout(stop, 60_000);
    }
    const total = finishSample(start);
    return summarize(samples, before, heap(), { nodes: nodeCount, errors,
      firstBindingMs: +samples[0].ms.toFixed(2), startupAndBindingMs: +total.ms.toFixed(2) });
  } finally {
    clearTimeout(timeout);
    stop();
    await running;
  }
}

try {
  if (values.scenario.startsWith("scheduler")) {
    const capacity = Math.ceil(podCount / nodeCount) + iterations + 1;
    for (let i = 0; i < nodeCount; i++) {
      const name = `node-${i}`;
      await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name, labels: { "kubernetes.io/hostname": name } },
        status: { allocatable: { cpu: String(capacity), memory: `${capacity}Gi`, pods: String(capacity) },
          conditions: [{ type: "Ready", status: "True" }] } });
    }
  }
  for (let i = 0; i < podCount; i++) {
    const item = pod(i, values.scenario.startsWith("scheduler") || values.scenario === "history-churn" ||
      values.scenario.startsWith("node-") ? `node-${i % nodeCount}` : undefined);
    if (values.scenario === "json-times") {
      const timestamp = "2026-01-02T03:04:05.123456+01:00";
      item.metadata.creationTimestamp = timestamp;
      item.status = { startTime: timestamp, conditions: [{ type: "Ready", status: "True", lastTransitionTime: timestamp }] };
    }
    await store.create(pods, item);
  }
  const result = values.scenario === "pages" ? await pagesBenchmark() :
    values.scenario.startsWith("list-") ? await listBenchmark() :
      values.scenario.startsWith("cache-list-") ? await cachedListBenchmark() :
        values.scenario.startsWith("watch-") ? await watchBenchmark() :
        values.scenario === "node-cache-list" ? await cachedNodeListBenchmark() :
          values.scenario.startsWith("node-") ? await nodeBenchmark() :
          values.scenario === "history-churn" ? await historyBenchmark() :
            values.scenario === "json-times" ? await jsonTimesBenchmark() :
              values.scenario === "scheduler-backlog" ? await schedulerBacklogBenchmark() : await schedulerBenchmark();
  console.log(JSON.stringify(result));
} finally {
  await store.close();
}
