import assert from "node:assert/strict";
import { createServer } from "node:net";
import test from "node:test";
import { NodeAgent } from "../../src/node/node-agent.js";
import { PodRuntimeReconciler } from "../../src/node/pod-runtime-reconciler.js";
import { NodeStatsServer } from "../../src/node/node-stats-server.js";

async function freePort(): Promise<number> {
  const server = createServer();
  await new Promise<void>((resolve, reject) => { server.once("error", reject); server.listen(0, "127.0.0.1", resolve); });
  const address = server.address();
  assert.ok(address !== null && typeof address !== "string");
  await new Promise<void>((resolve, reject) => server.close((error) => error === undefined ? resolve() : reject(error)));
  return address.port;
}

test("CPU and memory summaries collect only their requested runtime fields", async () => {
  const unexpected = (): never => { throw new Error("Unexpected collection"); };
  const stats = { attributes: { labels: { "io.kubernetes.pod.uid": "web", "io.kubernetes.container.name": "app" } },
    cpu: { usage_core_nano_seconds: { value: "100" } }, memory: { working_set_bytes: { value: "200" } },
    get writable_layer() { return unexpected(); }, swap: { swap_usage_bytes: { value: "5" } } };
  const linux = { cpu: { usage_core_nano_seconds: { value: "300" } }, memory: { working_set_bytes: { value: "400" } },
    get network() { return unexpected(); }, get process() { return unexpected(); } };
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, { nodeName: "node",
    activePods: new Map([["web", { apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "default", uid: "web" } }]]),
    csiVolumeReportsByPod: { get: unexpected }, cri: { async listContainerStats() { return { stats: [stats] }; },
      async listPodSandboxStats() { return { stats: [{ attributes: { labels: { "io.kubernetes.pod.uid": "web" } }, linux }] }; } },
  }) as unknown as PodRuntimeReconciler;
  const result = await runtime.nodeStatsSummary("start", true) as { pods: Array<Record<string, unknown>> };
  const pod = result.pods[0]!;
  assert.equal((pod.cpu as { usageCoreNanoSeconds: bigint }).usageCoreNanoSeconds, 300n);
  assert.equal((pod.memory as { workingSetBytes: bigint }).workingSetBytes, 400n);
  assert.equal(pod.network, undefined);
  assert.equal(pod.volume, undefined);
  const container = (pod.containers as Array<Record<string, unknown>>)[0]!;
  assert.equal((container.cpu as { usageCoreNanoSeconds: bigint }).usageCoreNanoSeconds, 100n);
  assert.equal(container.rootfs, undefined);
  assert.equal((container.swap as { swapUsageBytes: bigint }).swapUsageBytes, 5n);
  assert.equal(runtime.resourceMetricsAvailable(), true);

  const calls: boolean[] = [];
  const agent = Object.assign(Object.create(NodeAgent.prototype) as object, { nodeStartTime: "start", hugepageAwareEviction: false,
    podRuntime: { async nodeStatsSummary(_start: string, cpuOnly: boolean) { calls.push(cpuOnly); return result; } },
    podCgroups: { podStats: unexpected }, cri: { imageFsInfo: unexpected },
  }) as unknown as { nodeStatsSummary(cpuOnly: boolean): Promise<unknown> };
  await agent.nodeStatsSummary(true);
  assert.deepEqual(calls, [true]);
});

test("CPU-only requests share samples and full requests wait for an in-flight smaller sample", async () => {
  const port = await freePort(), calls: boolean[] = [];
  let release!: () => void, started!: () => void;
  const gate = new Promise<void>((resolve) => { release = resolve; });
  const ready = new Promise<void>((resolve) => { started = resolve; });
  const server = new NodeStatsServer({ host: "127.0.0.1", port }, async (cpuOnly) => {
    calls.push(cpuOnly === true);
    if (cpuOnly) { started(); await gate; }
    return { node: { nodeName: "node", cpu: { usageCoreNanoSeconds: 1_000_000_000n },
      swap: { swapUsageBytes: 7n }, fs: { capacityBytes: 10n } }, pods: [] };
  }, () => []);
  await server.listen();
  const base = `http://127.0.0.1:${port}`;
  try {
    const first = fetch(base + "/stats/summary?only_cpu_and_memory=true");
    await ready;
    const second = fetch(base + "/stats/summary?only_cpu_and_memory=true");
    const metrics = fetch(base + "/metrics/resource");
    const full = fetch(base + "/stats/summary");
    await new Promise((resolve) => setTimeout(resolve, 20));
    assert.deepEqual(calls, [true]);
    release();
    const [a, b, c] = await Promise.all([first, second, full]);
    assert.deepEqual(await a.json(), await b.json());
    assert.match(await (await metrics).text(), /node_swap_usage_bytes 7/);
    assert.ok((await c.json() as { node: { fs?: unknown } }).node.fs);
    assert.deepEqual(calls, [true, false]);
    await (await fetch(base + "/stats/summary?only_cpu_and_memory=true")).text();
    assert.deepEqual(calls, [true, false]);
    assert.match(await (await fetch(base + "/metrics/resource")).text(), /node_swap_usage_bytes 7/);
    assert.deepEqual(calls, [true, false]);
  } finally { release(); server.close(); }
});

test("a failed CPU-only sample allows a waiting full sample to recover", async (context) => {
  context.mock.method(console, "error", () => {});
  const port = await freePort(), calls: boolean[] = [];
  let fail!: () => void, started!: () => void;
  const gate = new Promise<void>((_resolve, reject) => { fail = () => reject(new Error("sample failed")); });
  const ready = new Promise<void>((resolve) => { started = resolve; });
  const server = new NodeStatsServer({ host: "127.0.0.1", port }, async (cpuOnly) => {
    calls.push(cpuOnly === true);
    if (cpuOnly) { started(); await gate; }
    return { node: { nodeName: "node" }, pods: [] };
  }, () => []);
  await server.listen();
  try {
    const base = `http://127.0.0.1:${port}`;
    const partial = fetch(base + "/stats/summary?only_cpu_and_memory=true");
    await ready;
    const full = fetch(base + "/stats/summary");
    fail();
    assert.equal((await partial).status, 500);
    assert.equal((await full).status, 200);
    assert.deepEqual(calls, [true, false]);
  } finally { server.close(); }
});

test("container statistics retain status precedence for large and small Pods", async () => {
  const pod = (uid: string, padding: number) => ({ apiVersion: "v1", kind: "Pod", metadata: {
    name: uid, namespace: "default", uid, creationTimestamp: "fallback",
  }, status: { initContainerStatuses: [{ name: "dup", state: { running: { startedAt: "init" } } }, null],
    containerStatuses: [{ name: "dup", state: { running: { startedAt: "regular" } } },
      ...Array.from({ length: padding }, (_, i) => ({ name: `other-${i}` }))],
    ephemeralContainerStatuses: [{ name: "debug", state: { running: { startedAt: "ephemeral" } } }] } });
  const pods = [pod("small", 0), pod("large", 10)];
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, { nodeName: "node",
    activePods: new Map(pods.map((item) => [item.metadata.uid, item])), csiVolumeReportsByPod: new Map(),
    cri: { async listContainerStats() { return { stats: pods.flatMap((item) => ["dup", "debug", "missing"].map((name) => ({
      attributes: { labels: { "io.kubernetes.pod.uid": item.metadata.uid, "io.kubernetes.container.name": name } },
    }))) }; }, async listPodSandboxStats() { return { stats: [] }; } },
  }) as unknown as PodRuntimeReconciler;
  const summary = await runtime.nodeStatsSummary("start", true) as { pods: Array<{ containers: Array<{ startTime: string }> }> };
  for (const item of summary.pods) assert.deepEqual(item.containers.map((container) => container.startTime), ["init", "ephemeral", "fallback"]);
});

test("node statistics request container and sandbox data concurrently", async () => {
  const calls: string[] = [];
  let release!: () => void;
  const gate = new Promise<void>((resolve) => { release = resolve; });
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, { nodeName: "node",
    activePods: new Map(), csiVolumeReportsByPod: new Map(), cri: {
      async listContainerStats() { calls.push("containers"); await gate; return { stats: [] }; },
      async listPodSandboxStats() { calls.push("sandboxes"); return { stats: [] }; },
    },
  }) as unknown as PodRuntimeReconciler;
  const summary = runtime.nodeStatsSummary("start", true);
  try {
    await new Promise<void>((resolve) => setImmediate(resolve));
    assert.deepEqual(calls, ["containers", "sandboxes"]);
  } finally { release(); }
  await summary;
  assert.equal(runtime.resourceMetricsAvailable(), true);
});

test("an early sandbox failure leaves container statistics available", async (context) => {
  const logged: unknown[][] = [];
  context.mock.method(console, "error", (...args: unknown[]) => { logged.push(args); });
  let release!: () => void;
  const gate = new Promise<void>((resolve) => { release = resolve; });
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, { nodeName: "node",
    activePods: new Map(), csiVolumeReportsByPod: new Map(), cri: {
      async listContainerStats() { await gate; return { stats: [] }; },
      async listPodSandboxStats() { throw new Error("sandbox unavailable"); },
    },
  }) as unknown as PodRuntimeReconciler;
  const summary = runtime.nodeStatsSummary("start", true);
  await new Promise<void>((resolve) => setImmediate(resolve));
  release();
  await summary;
  assert.equal(runtime.resourceMetricsAvailable(), true);
  assert.deepEqual(logged.map((entry) => String(entry[0])), ["CRI Pod sandbox statistics are unavailable"]);
});

test("idle node statistics expire and replacement samples keep their own lifetime", async (context) => {
  context.mock.timers.enable({ apis: ["setTimeout"] });
  const server = new NodeStatsServer({}, () => ({ node: {}, pods: [] }), () => []);
  const cache = server as unknown as {
    currentSummary(resourceOnly?: boolean): Promise<unknown>;
    summaryCache?: unknown;
    resourceSummaryCache?: unknown;
  };
  try {
    await cache.currentSummary(true);
    assert.ok(cache.resourceSummaryCache);
    context.mock.timers.tick(4_000);
    await cache.currentSummary(false);
    assert.equal(cache.resourceSummaryCache, undefined);
    assert.ok(cache.summaryCache);
    context.mock.timers.tick(1_000);
    assert.ok(cache.summaryCache);
    context.mock.timers.tick(4_000);
    assert.equal(cache.summaryCache, undefined);
    await cache.currentSummary(true);
    context.mock.timers.tick(5_000);
    assert.equal(cache.resourceSummaryCache, undefined);
  } finally { server.close(); }
});

test("closing the node stats server prevents old collections from replacing new samples", async () => {
  const calls: boolean[] = [];
  let releaseOld!: () => void, releaseNew!: () => void;
  const oldGate = new Promise<void>((resolve) => { releaseOld = resolve; });
  const newGate = new Promise<void>((resolve) => { releaseNew = resolve; });
  const server = new NodeStatsServer({}, async (resourceOnly) => {
    calls.push(resourceOnly === true);
    await (resourceOnly ? oldGate : newGate);
    return { node: {}, pods: [] };
  }, () => []);
  const cache = server as unknown as { currentSummary(resourceOnly?: boolean): Promise<unknown> };
  const old = cache.currentSummary(true);
  const waiting = assert.rejects(cache.currentSummary(false), /server closed/);
  await Promise.resolve();
  server.close();
  const current = cache.currentSummary(false);
  await Promise.resolve();
  releaseOld();
  await old;
  await waiting;
  const shared = cache.currentSummary(true);
  assert.deepEqual(calls, [true, false]);
  releaseNew();
  await Promise.all([current, shared]);
  server.close();
});
