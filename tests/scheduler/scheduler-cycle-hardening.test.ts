import assert from "node:assert/strict";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import test from "node:test";
import { ResourceRegistry, type ResourceDefinition } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { nodesInZoneOrder } from "../../src/scheduler/node-scoring.js";
import { DefaultScheduler, type SchedulerOptions } from "../../src/scheduler/default-scheduler.js";
import type { SchedulerExtenderConfig } from "../../src/scheduler/scheduler-extenders.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

const registry = new ResourceRegistry();
const pods = registry.getByPlural("pods")!, nodes = registry.getByPlural("nodes")!;

function node(name: string, cpu = "4", extra: Partial<KubernetesObject> & { labels?: Record<string, string> } = {}): KubernetesObject {
  const { labels, ...rest } = extra;
  return { apiVersion: "v1", kind: "Node", metadata: { name, labels: { "kubernetes.io/hostname": name, ...labels } },
    status: { allocatable: { cpu, memory: "8Gi", pods: "110" }, conditions: [{ type: "Ready", status: "True" }] }, ...rest };
}

function pod(name: string, cpu = "1", spec: Record<string, unknown> = {}, extra: Record<string, unknown> = {}): KubernetesObject {
  const { status, ...metadata } = extra;
  return { apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "default", uid: name, ...metadata },
    spec: { containers: [{ name: "app", resources: { requests: { cpu } } }], ...spec },
    status: { phase: spec.nodeName === undefined ? "Pending" : "Running", ...status as Record<string, unknown> } };
}

async function until(condition: () => boolean | Promise<boolean>, message: string, limitMs = 5_000): Promise<void> {
  const deadline = Date.now() + limitMs;
  while (!await condition()) {
    if (Date.now() > deadline) assert.fail(message);
    await new Promise<void>((resolve) => setTimeout(resolve, 5));
  }
}

async function reconcileOnce(store: MemoryObjectStore, options: SchedulerOptions = {}): Promise<void> {
  const scheduler = new DefaultScheduler(store, registry, options);
  const internal = scheduler as unknown as { reconcile(): Promise<void>; volumeBindings: { close(): void } };
  try { await internal.reconcile(); } finally { internal.volumeBindings.close(); }
}

async function nodeOf(store: MemoryObjectStore, name: string): Promise<unknown> {
  return (await store.get(pods, "default", name))?.spec?.nodeName;
}

function extender(port: number, options: Partial<SchedulerExtenderConfig>): SchedulerExtenderConfig {
  return { urlPrefix: `http://127.0.0.1:${port}`, filterVerb: undefined, preemptVerb: undefined, prioritizeVerb: undefined,
    bindVerb: undefined, weight: 1, enableHTTPS: false, tlsConfig: undefined, timeoutMs: 2_000, nodeCacheCapable: true,
    managedResources: [], ignorable: false, ...options };
}

async function withServer(status: number, body: unknown, run: (port: number) => Promise<void>): Promise<void> {
  const server = createServer((request, response) => {
    request.resume();
    request.on("end", () => { response.writeHead(status, { "content-type": "application/json" }); response.end(JSON.stringify(body)); });
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  try { await run((server.address() as AddressInfo).port); } finally { server.closeAllConnections(); server.close(); }
}

test("a scheduler that lost its lease writes nothing after the current request", async () => {
  const stop = new AbortController();
  let writesAfterStop = 0, bindings = 0;
  class ObservedStore extends MemoryObjectStore {
    override async update(resource: ResourceDefinition, object: KubernetesObject, version?: string) {
      if (stop.signal.aborted) writesAfterStop++;
      if (resource.plural === "pods" && typeof object.spec?.nodeName === "string" && ++bindings === 3) stop.abort();
      return super.update(resource, object, version);
    }
    override async create(resource: ResourceDefinition, object: KubernetesObject) {
      if (stop.signal.aborted) writesAfterStop++;
      return super.create(resource, object);
    }
  }
  const store = new ObservedStore(), errors: unknown[] = [];
  try {
    await store.create(nodes, node("a", "100"));
    for (let index = 0; index < 20; index++) await store.create(pods, pod(`pod-${index}`));
    await new DefaultScheduler(store, registry, { onError: (error) => errors.push(error) }).run(stop.signal);
    assert.equal(bindings, 3);
    assert.equal(writesAfterStop, 0);
    assert.deepEqual(errors, []);
  } finally { await store.close(); }
});

test("a stopped scheduler does not start a preemption", async () => {
  const store = new MemoryObjectStore(), stop = new AbortController();
  let preemptions = 0;
  try {
    await store.create(nodes, node("a", "1"));
    await store.create(pods, pod("victim", "1", { nodeName: "a", priority: 0 }));
    await store.create(pods, pod("incoming", "1", { priority: 10 }));
    const scheduler = new DefaultScheduler(store, registry, { async onPreempt() { preemptions++; } });
    const internal = scheduler as unknown as { reconcile(): Promise<void>; signal: AbortSignal; volumeBindings: { close(): void } };
    internal.signal = stop.signal;
    const update = store.update.bind(store);
    store.update = async (...args) => { stop.abort(); return update(...args); };
    await internal.reconcile();
    internal.volumeBindings.close();
    assert.equal(preemptions, 0);
  } finally { await store.close(); }
});

test("a decision for a deleted Pod is not used for a Pod recreated under its name", async () => {
  const store = new MemoryObjectStore();
  const scheduler = new DefaultScheduler(store, registry);
  const internal = scheduler as unknown as { volumeBindings: { close(): void };
    bind(pod: KubernetesObject, candidate: unknown, usage: unknown, storage: unknown, dynamic: unknown): Promise<boolean> };
  const candidate = { name: "a", storageClaims: [], staticBindings: [], dynamicResourceClaims: [], requested: new Map() };
  try {
    await store.create(nodes, node("a"));
    await store.create(pods, pod("web", "1", {}, { uid: "new" }));
    await store.create(pods, pod("leaving", "1", {}, { deletionTimestamp: "2026-01-01T00:00:00Z", finalizers: ["example.com/hold"] }));
    assert.equal(await internal.bind(pod("web", "1", {}, { uid: "old" }), candidate, new Map(), {}, {}), false);
    assert.equal(await nodeOf(store, "web"), undefined);
    assert.equal(await internal.bind(pod("leaving"), candidate, new Map(), {}, {}), false);
    assert.equal(await internal.bind(pod("web", "1", {}, { uid: "new" }), candidate, new Map(), {}, {}), true);
  } finally {
    internal.volumeBindings.close();
    await store.close();
  }
});

test("a feasible nominated node wins over a better score", async () => {
  const store = new MemoryObjectStore();
  try {
    await store.create(nodes, node("empty", "64"));
    await store.create(nodes, node("nominated", "4"));
    await store.create(pods, pod("existing", "2", { nodeName: "nominated" }));
    await store.create(pods, pod("preemptor", "2", { priority: 10 }, { status: { nominatedNodeName: "nominated" } }));
    await store.create(pods, pod("misplaced", "3", { priority: 5 }, { status: { nominatedNodeName: "nominated" } }));
    await reconcileOnce(store);
    assert.equal(await nodeOf(store, "preemptor"), "nominated");
    assert.equal(await nodeOf(store, "misplaced"), "empty");
  } finally { await store.close(); }
});

test("PodScheduled keeps its position and transition time while the Pod stays unscheduled", async () => {
  const store = new MemoryObjectStore();
  const since = "2026-01-01T00:00:00Z";
  try {
    await store.create(nodes, node("a", "1"));
    await store.create(pods, pod("large", "2", {}, { generation: 3, status: { conditions: [
      { type: "PodScheduled", status: "False", reason: "Unschedulable", message: "old message", lastTransitionTime: since },
      { type: "example.com/other", status: "True", lastTransitionTime: since },
    ] } }));
    await reconcileOnce(store);
    const updated = (await store.get(pods, "default", "large"))!;
    assert.deepEqual(updated.status?.conditions, [
      { type: "PodScheduled", status: "False", reason: "Unschedulable", message: "0/1 nodes are available: 1 Insufficient cpu.",
        lastTransitionTime: since, observedGeneration: 3 },
      { type: "example.com/other", status: "True", lastTransitionTime: since },
    ]);
    await reconcileOnce(store);
    assert.equal((await store.get(pods, "default", "large"))!.metadata.resourceVersion, updated.metadata.resourceVersion);
  } finally { await store.close(); }
});

test("an extender failure is reported on the Pod and does not delay other Pods", async () => {
  await withServer(500, {}, async (port) => {
    const store = new MemoryObjectStore(), stop = new AbortController(), errors: unknown[] = [];
    const scheduler = new DefaultScheduler(store, registry, { onError: (error) => errors.push(error), extenders: [
      extender(port, { filterVerb: "filter", managedResources: [{ name: "example.com/managed", ignoredByScheduler: true }] }),
    ], podInitialBackoffSeconds: 1, podMaxBackoffSeconds: 1 });
    await store.create(nodes, node("a", "100"));
    await store.create(pods, pod("failing", "1", {
      containers: [{ name: "app", resources: { requests: { "example.com/managed": "1" }, limits: { "example.com/managed": "1" } } }],
    }));
    const running = scheduler.run(stop.signal);
    try {
      await until(async () => {
        const conditions = (await store.get(pods, "default", "failing"))?.status?.conditions as Array<Record<string, unknown>> | undefined;
        return conditions?.[0]?.reason === "SchedulerError";
      }, "the scheduler error was not recorded");
      // A failed pass used to pause the whole queue for up to five seconds.
      await until(() => errors.length >= 3, "the failing Pod was not retried", 10_000);
      const started = Date.now();
      await store.create(pods, pod("healthy"));
      await until(async () => await nodeOf(store, "healthy") === "a", "the healthy Pod was not scheduled");
      assert.ok(Date.now() - started < 400, `the healthy Pod waited ${Date.now() - started} ms`);
    } finally {
      stop.abort();
      await running;
      await store.close();
    }
  });
});

test("the default binder takes over from a failing ignorable extender", async () => {
  await withServer(500, {}, async (port) => {
    const store = new MemoryObjectStore();
    try {
      await store.create(nodes, node("a"));
      await store.create(pods, pod("web"));
      await reconcileOnce(store, { onError: () => undefined, extenders: [extender(port, { bindVerb: "bind", ignorable: true })] });
      assert.equal(await nodeOf(store, "web"), "a");
    } finally { await store.close(); }
  });
});

test("preemption waits for a terminating Pod instead of evicting another one", async () => {
  const store = new MemoryObjectStore();
  const calls: Array<{ node: string; victims: unknown[] }> = [];
  try {
    await store.create(nodes, node("a", "1"));
    await store.create(nodes, node("b", "1"));
    await store.create(pods, pod("running", "1", { nodeName: "a", priority: 1 }, { status: { startTime: "2026-01-02T00:00:00Z" } }));
    await store.create(pods, pod("leaving", "1", { nodeName: "b", priority: 0 },
      { deletionTimestamp: "2026-01-01T00:00:00Z", deletionGracePeriodSeconds: 30, status: { startTime: "2026-01-01T00:00:00Z" } }));
    await store.create(pods, pod("incoming", "1", { priority: 10 }));
    await reconcileOnce(store, { async onPreempt(_pod, name, victims) {
      calls.push({ node: name, victims: victims.map((victim) => victim.metadata.name) });
    } });
    assert.deepEqual(calls, [{ node: "b", victims: ["leaving"] }]);
  } finally { await store.close(); }
});

test("a Pod preempts elsewhere when its nominated node can no longer hold it", async () => {
  for (const blocked of [
    node("a", "4", { spec: { taints: [{ key: "example.com/down", effect: "NoSchedule" }] } }),
    node("a", "1"),
  ]) {
    const store = new MemoryObjectStore(), calls: string[] = [];
    const victim = (name: string, on: string, extra: Record<string, unknown> = {}): KubernetesObject =>
      pod(name, "1", { nodeName: on, priority: 0 }, extra);
    try {
      await store.create(nodes, blocked);
      await store.create(nodes, node("b", "2"));
      await store.create(pods, victim("old", "a", { deletionTimestamp: "2026-01-01T00:00:00Z", status: { conditions: [
        { type: "DisruptionTarget", status: "True", reason: "PreemptionByScheduler" }] } }));
      await store.create(pods, victim("next", "b"));
      await store.create(pods, pod("incoming", "2", { priority: 10 }, { status: { nominatedNodeName: "a" } }));
      await reconcileOnce(store, { async onPreempt(_pod, name) { calls.push(name); } });
      assert.deepEqual(calls, ["b"]);
    } finally { await store.close(); }
  }
});

test("deprecated zone labels take part in the node order", () => {
  const zoned = (name: string, zone: string): KubernetesObject =>
    ({ apiVersion: "v1", kind: "Node", metadata: { name, labels: { "failure-domain.beta.kubernetes.io/zone": zone } } });
  assert.deepEqual(nodesInZoneOrder([zoned("a1", "a"), zoned("a2", "a"), zoned("b1", "b")]).map((item) => item.metadata.name),
    ["a1", "b1", "a2"]);
});
