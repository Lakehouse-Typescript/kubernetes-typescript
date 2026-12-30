import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { addDefaultTolerations, nodeNotReady, nodeUnreachable } from "../../../src/cluster/default-tolerations.js";
import { NodeLifecycleController } from "../../../src/cluster/node-lifecycle-controller.js";
import { noExecuteTolerationSeconds, TaintEvictionController } from "../../../src/cluster/taint-eviction-controller.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";
import { ReadCachingObjectStore } from "../../../src/storage/read-caching-object-store.js";

const registry = new ResourceRegistry();
const nodes = registry.getByPlural("nodes")!;
const pods = registry.getByPlural("pods")!;
const leases = registry.getByPlural("leases", "coordination.k8s.io", "v1")!;
const node = (name: string, ready: string, zone: string): KubernetesObject => ({
  apiVersion: "v1", kind: "Node", metadata: { name, uid: name, labels: { "topology.kubernetes.io/zone": zone } },
  status: { conditions: [{ type: "Ready", status: ready, lastHeartbeatTime: "2026-01-01T00:00:00Z" }] },
});
const pod = (name: string, nodeName: string): KubernetesObject => ({
  apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "default", uid: name },
  spec: { nodeName, terminationGracePeriodSeconds: 30 }, status: { phase: "Running", conditions: [{ type: "Ready", status: "True" }] },
});
function taints(value: KubernetesObject | undefined, effect: string): unknown[] {
  return (Array.isArray(value?.spec?.taints) ? value.spec.taints : []).filter((item: { effect?: string }) => item.effect === effect);
}

test("default tolerations preserve explicit and wildcard choices", () => {
  const p = pod("p", "n");
  p.spec!.tolerations = [{ key: nodeNotReady, operator: "Exists", effect: "NoExecute" }];
  addDefaultTolerations(pods, p);
  addDefaultTolerations(pods, p);
  assert.deepEqual(p.spec!.tolerations, [
    { key: nodeNotReady, operator: "Exists", effect: "NoExecute" },
    { key: nodeUnreachable, operator: "Exists", effect: "NoExecute", tolerationSeconds: 300 },
  ]);
  p.spec!.tolerations = [{ operator: "Exists" }];
  addDefaultTolerations(pods, p);
  assert.equal((p.spec!.tolerations as unknown[]).length, 1);
  const missingSpec: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "bare" } };
  addDefaultTolerations(pods, missingSpec);
  assert.deepEqual(missingSpec.spec?.tolerations, [
    { key: nodeNotReady, operator: "Exists", effect: "NoExecute", tolerationSeconds: 300 },
    { key: nodeUnreachable, operator: "Exists", effect: "NoExecute", tolerationSeconds: 300 },
  ]);
});

test("heartbeat and Lease changes keep nodes healthy and stale nodes become unreachable", async () => {
  const store = new MemoryObjectStore();
  let now = 100_000;
  const controller = new NodeLifecycleController(store, registry, { now: () => now, monitorGraceMs: 50, startupGraceMs: 60 });
  await store.create(nodes, node("healthy", "True", "a"));
  await store.create(nodes, { ...node("worker", "True", "b"), status: { conditions: [
    { type: "Ready", status: "True", lastHeartbeatTime: "old" },
    { type: "NetworkUnavailable", status: "False", reason: "External" },
  ] } });
  await store.create(pods, pod("p", "worker"));
  const lease = await store.create(leases, { apiVersion: "coordination.k8s.io/v1", kind: "Lease",
    metadata: { name: "worker", namespace: "kube-node-lease" }, spec: { renewTime: "2026-01-01T00:00:00Z" } });
  await controller.reconcile();
  now += 40;
  await store.update(leases, { ...lease, spec: { renewTime: "2026-01-01T00:00:01Z" } }, lease.metadata.resourceVersion);
  const healthy = (await store.get(nodes, undefined, "healthy"))!;
  await store.update(nodes, { ...healthy, status: { conditions: [{ type: "Ready", status: "True", lastHeartbeatTime: "new" }] } }, healthy.metadata.resourceVersion);
  await controller.reconcile();
  now += 20;
  await controller.reconcile();
  assert.equal(taints(await store.get(nodes, undefined, "worker"), "NoExecute").length, 0);
  now += 31;
  const healthyAgain = (await store.get(nodes, undefined, "healthy"))!;
  await store.update(nodes, { ...healthyAgain, status: { conditions: [{ type: "Ready", status: "True", lastHeartbeatTime: "newer" }] } }, healthyAgain.metadata.resourceVersion);
  await controller.reconcile();
  const worker = (await store.get(nodes, undefined, "worker"))!;
  const conditions = worker.status!.conditions as Array<Record<string, unknown>>;
  assert.equal(conditions.find((c) => c.type === "Ready")?.status, "Unknown");
  assert.equal(conditions.find((c) => c.type === "NetworkUnavailable")?.reason, "External");
  assert.deepEqual(taints(worker, "NoExecute").map((t) => (t as { key: string }).key), [nodeUnreachable]);
  assert.equal(((await store.get(pods, "default", "p"))!.status!.conditions as Array<{ status: string }>)[0]?.status, "False");
});

test("node lifecycle confirms a stale Lease with a fresh snapshot before marking a Node unknown", async () => {
  const backing = new MemoryObjectStore(), store = new ReadCachingObjectStore(backing);
  let now = 100_000, refresh = false, pages = 0;
  const controller = new NodeLifecycleController(store, registry, { now: () => now, monitorGraceMs: 50 });
  await backing.create(nodes, node("worker", "True", "a"));
  let lease = await backing.create(leases, { apiVersion: "coordination.k8s.io/v1", kind: "Lease",
    metadata: { name: "worker", namespace: "kube-node-lease" }, spec: { renewTime: "2026-01-01T00:00:00Z" } });
  const listPage = store.listPage.bind(store);
  store.listPage = async (...args) => {
    const page = await listPage(...args);
    if (args[0] === leases) {
      pages++;
      if (refresh) {
        refresh = false;
        lease = await backing.update(leases, { ...lease, spec: { renewTime: "2026-01-01T00:00:01Z" } }, lease.metadata.resourceVersion);
      }
    }
    return page;
  };
  try {
    await controller.reconcile();
    now += 100;
    refresh = true;
    await controller.reconcile();
    const worker = await backing.get(nodes, undefined, "worker");
    assert.equal((worker?.status?.conditions as Array<{ type: string; status: string }>).find((c) => c.type === "Ready")?.status, "True");
    assert.equal(pages, 2);
  } finally { await store.close(); await backing.close(); }
});

test("node lifecycle observes a Lease renewed while another Node is updated", async () => {
  const store = new MemoryObjectStore();
  let now = 100_000;
  const controller = new NodeLifecycleController(store, registry, { now: () => now, monitorGraceMs: 50 });
  // Sixteen Nodes are updated at a time, so "b" follows the batch that contains "a".
  for (const name of ["a", ...Array.from({ length: 15 }, (_, index) => `a${index}`), "b"]) {
    await store.create(nodes, node(name, "True", "a"));
    await store.create(leases, { apiVersion: "coordination.k8s.io/v1", kind: "Lease",
      metadata: { name, namespace: "kube-node-lease" }, spec: { renewTime: "2026-01-01T00:00:00Z" } });
  }
  const update = store.update.bind(store);
  store.update = async (...args) => {
    const updated = await update(...args);
    if (args[0] === nodes && args[1].metadata.name === "a") {
      const lease = (await store.get(leases, "kube-node-lease", "b"))!;
      await update(leases, { ...lease, spec: { renewTime: "2026-01-01T00:00:01Z" } }, lease.metadata.resourceVersion);
    }
    return updated;
  };
  try {
    await controller.reconcile();
    now += 100;
    await controller.reconcile();
    const ready = async (name: string) => ((await store.get(nodes, undefined, name))?.status?.conditions as Array<{ type: string; status: string }>)
      .find((condition) => condition.type === "Ready")?.status;
    assert.equal(await ready("a"), "Unknown");
    assert.equal(await ready("b"), "True");
  } finally { await store.close(); }
});

test("node lifecycle projects scans and preserves full Nodes and Pods when updating", async () => {
  class ObservedStore extends MemoryObjectStore {
    readonly snapshots = new Map<string, KubernetesObject[]>();
    override async list(...args: Parameters<MemoryObjectStore["list"]>) {
      const result = await super.list(...args);
      this.snapshots.set(args[0].plural, result.items);
      return result;
    }
  }
  const store = new ObservedStore();
  let now = 100_000;
  const controller = new NodeLifecycleController(store, registry, { now: () => now, monitorGraceMs: 50 });
  await store.create(nodes, { ...node("worker", "True", "a"), spec: { providerID: "cloud://worker" },
    status: { ...node("worker", "True", "a").status, images: [{ names: ["example"] }], capacity: { cpu: "8" } } });
  await store.create(pods, { ...pod("p", "worker"), spec: { ...pod("p", "worker").spec, containers: [{ name: "web" }] },
    status: { ...pod("p", "worker").status, podIP: "10.0.0.1" } });
  try {
    await controller.reconcile();
    now += 100;
    await controller.reconcile();
    assert.equal(store.snapshots.get("nodes")?.[0]?.status?.images, undefined);
    assert.equal(store.snapshots.get("nodes")?.[0]?.spec?.providerID, undefined);
    assert.equal(store.snapshots.get("pods")?.[0]?.spec?.containers, undefined);
    const worker = await store.get(nodes, undefined, "worker"), currentPod = await store.get(pods, "default", "p");
    assert.deepEqual(worker?.status?.images, [{ names: ["example"] }]);
    assert.deepEqual(worker?.status?.capacity, { cpu: "8" });
    assert.equal(worker?.spec?.providerID, "cloud://worker");
    assert.deepEqual(currentPod?.spec?.containers, [{ name: "web" }]);
    assert.equal(currentPod?.status?.podIP, "10.0.0.1");
    assert.equal((currentPod?.status?.conditions as Array<{ status: string }>)[0]?.status, "False");
  } finally { await store.close(); }
});

test("node lifecycle reads Leases across snapshot pages", async () => {
  const backing = new MemoryObjectStore(0), store = new ReadCachingObjectStore(backing, false, false);
  let now = 100_000;
  const controller = new NodeLifecycleController(store, registry, { now: () => now, monitorGraceMs: 50 });
  await backing.create(nodes, node("z-worker", "True", "a"));
  for (let index = 0; index < 1_000; index++) {
    await backing.create(leases, { apiVersion: "coordination.k8s.io/v1", kind: "Lease",
      metadata: { name: `a-${String(index).padStart(4, "0")}`, namespace: "kube-node-lease" } });
  }
  const lease = await backing.create(leases, { apiVersion: "coordination.k8s.io/v1", kind: "Lease",
    metadata: { name: "z-worker", namespace: "kube-node-lease" }, spec: { renewTime: "2026-01-01T00:00:00Z" } });
  try {
    await controller.reconcile();
    now += 40;
    await backing.update(leases, { ...lease, spec: { renewTime: "2026-01-01T00:00:01Z" } }, lease.metadata.resourceVersion);
    now += 20;
    await controller.reconcile();
    const worker = await backing.get(nodes, undefined, "z-worker");
    assert.equal((worker?.status?.conditions as Array<{ type: string; status: string }>).find((c) => c.type === "Ready")?.status, "True");
  } finally { await store.close(); await backing.close(); }
});

test("a cluster-wide disruption removes automatic eviction taints and recovery restores them selectively", async () => {
  const store = new MemoryObjectStore();
  const controller = new NodeLifecycleController(store, registry, { now: () => 100_000 });
  await store.create(nodes, node("a", "True", "a"));
  await store.create(nodes, node("b", "False", "b"));
  await controller.reconcile();
  assert.equal(taints(await store.get(nodes, undefined, "b"), "NoExecute").length, 1);
  const a = (await store.get(nodes, undefined, "a"))!;
  await store.update(nodes, { ...a, status: { conditions: [{ type: "Ready", status: "False", lastHeartbeatTime: "new" }] } }, a.metadata.resourceVersion);
  await controller.reconcile();
  assert.equal(taints(await store.get(nodes, undefined, "b"), "NoExecute").length, 0);
  assert.equal(taints(await store.get(nodes, undefined, "b"), "NoSchedule").length, 1);
});

test("node lifecycle reconciliation retries conflicts while applying scheduling taints", async () => {
  const store = new MemoryObjectStore();
  const update = store.update.bind(store);
  let conflictOnce = true;
  store.update = async (resource, object, resourceVersion) => {
    if (resource === nodes && conflictOnce) {
      conflictOnce = false;
      throw new ApiError("Conflict", "the node changed during reconciliation");
    }
    return update(resource, object, resourceVersion);
  };
  const controller = new NodeLifecycleController(store, registry, { now: () => 100_000 });
  try {
    await store.create(nodes, { ...node("worker", "True", "a"), spec: { unschedulable: true } });
    await controller.reconcile();
    assert.equal(conflictOnce, false);
    await controller.reconcile();
    assert.ok(taints(await store.get(nodes, undefined, "worker"), "NoSchedule")
      .some((taint) => (taint as { key: string }).key === "node.kubernetes.io/unschedulable"));
  } finally { await store.close(); }
});

test("zone disruption pauses eviction in small zones and rate limits normal zones", async () => {
  const store = new MemoryObjectStore();
  let now = 100_000;
  const controller = new NodeLifecycleController(store, registry, { now: () => now });
  for (const [name, ready, zone] of [
    ["a1", "False", "a"], ["a2", "False", "a"], ["a3", "False", "a"], ["a4", "True", "a"],
    ["b1", "False", "b"], ["b2", "False", "b"], ["b3", "True", "b"],
  ]) await store.create(nodes, node(name!, ready!, zone!));
  await controller.reconcile();
  for (const name of ["a1", "a2", "a3"]) assert.equal(taints(await store.get(nodes, undefined, name), "NoExecute").length, 0);
  const count = async () => (await Promise.all(["b1", "b2"].map((name) => store.get(nodes, undefined, name))))
    .reduce((total, item) => total + taints(item, "NoExecute").length, 0);
  assert.equal(await count(), 1);
  now += 10_000;
  await controller.reconcile();
  assert.equal(await count(), 2);
});

test("taint eviction observes toleration deadlines, cancellation and immediate eviction", async () => {
  const store = new MemoryObjectStore();
  let now = 1000;
  const evicted: string[] = [];
  const controller = new TaintEvictionController(store, registry, { now: () => now,
    evict: async (p) => { evicted.push(p.metadata.name!); } });
  const n = await store.create(nodes, { ...node("n", "True", "a"), spec: { taints: [{ key: "maintenance", effect: "NoExecute" }] } });
  const p = pod("timed", "n");
  p.spec!.tolerations = [{ key: "maintenance", operator: "Exists", tolerationSeconds: 2 }];
  await store.create(pods, p);
  await store.create(pods, pod("immediate", "n"));
  const forever = pod("forever", "n");
  forever.spec!.tolerations = [{ operator: "Exists" }];
  await store.create(pods, forever);
  assert.equal(noExecuteTolerationSeconds(forever, n), Infinity);
  assert.equal(await controller.reconcile(), 3000);
  assert.deepEqual(evicted, ["immediate"]);
  now = 2000;
  const clear = await store.update(nodes, { ...n, spec: { taints: [] } }, n.metadata.resourceVersion);
  assert.equal(await controller.reconcile(), undefined);
  now = 5000;
  await store.update(nodes, { ...clear, spec: n.spec }, clear.metadata.resourceVersion);
  assert.equal(await controller.reconcile(), 7000);
  now = 7000;
  await controller.reconcile();
  assert.ok(evicted.includes("timed"));
  assert.ok(!evicted.includes("forever"));
});

test("taint eviction starts a fresh timer after indefinite tolerance is removed", async () => {
  const store = new MemoryObjectStore();
  let now = 1_000;
  const evicted: string[] = [];
  const controller = new TaintEvictionController(store, registry, { now: () => now,
    evict: async (pod) => { evicted.push(pod.metadata.name!); } });
  await store.create(nodes, { ...node("n", "True", "a"), spec: { taints: [{ key: "maintenance", effect: "NoExecute" }] } });
  const original = pod("timed", "n");
  original.spec!.tolerations = [{ key: "maintenance", operator: "Exists" }];
  let current = await store.create(pods, original);
  const change = async (seconds?: number) => {
    current = await store.update(pods, { ...current, spec: { ...current.spec, tolerations: [{ key: "maintenance", operator: "Exists",
      ...(seconds === undefined ? {} : { tolerationSeconds: seconds }) }] } }, current.metadata.resourceVersion);
  };
  assert.equal(await controller.reconcile(), undefined);
  now = 5_000;
  await change(2);
  assert.equal(await controller.reconcile(), 7_000);
  now = 5_500;
  await change(10);
  assert.equal(await controller.reconcile(), 7_000);
  await change();
  assert.equal(await controller.reconcile(), undefined);
  now = 8_000;
  await change(1);
  assert.equal(await controller.reconcile(), 9_000);
  now = 9_000;
  await controller.reconcile();
  assert.deepEqual(evicted, ["timed"]);
});

test("taint deletion checks current objects and records the disruption condition", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token" });
  const namespaces = server.registry.getByPlural("namespaces")!;
  await server.store.create(namespaces, { apiVersion: "v1", kind: "Namespace", metadata: { name: "default" } });
  const n = await server.store.create(nodes, { ...node("n", "True", "a"), spec: { taints: [{ key: "maintenance", effect: "NoExecute" }] } });
  const p = await server.store.create(pods, pod("p", "n"));
  try {
    const projectedPod = (await server.store.get(pods, "default", "p", { projection: {
      metadataFields: ["name", "namespace", "uid", "resourceVersion"], specFields: ["nodeName", "tolerations"],
    } }))!;
    const projectedNode = (await server.store.get(nodes, undefined, "n", { projection: {
      metadataFields: ["name", "uid"], specFields: ["taints"],
    } }))!;
    const cleared = await server.store.update(nodes, { ...n, spec: { taints: [] } }, n.metadata.resourceVersion);
    assert.equal(await server.evictPodForTaint(projectedPod, projectedNode), false);
    assert.equal((await server.store.get(pods, "default", "p"))?.metadata.deletionTimestamp, undefined);
    const restored = await server.store.update(nodes, { ...cleared, spec: n.spec }, cleared.metadata.resourceVersion);
    assert.equal(await server.evictPodForTaint(p, restored), true);
    const deleting = (await server.store.get(pods, "default", "p"))!;
    assert.ok(deleting.metadata.deletionTimestamp);
    assert.equal((deleting.status!.conditions as Array<{ reason?: string }>).find((c) => c.reason === "DeletionByTaintManager")?.reason, "DeletionByTaintManager");
  } finally { await server.close(); await server.store.close?.(); }
});

test("taint eviction projects scans and supplies full current objects to callbacks", async () => {
  class ObservedStore extends MemoryObjectStore {
    readonly snapshots = new Map<string, KubernetesObject[]>();
    nodeReads = 0;
    override async list(...args: Parameters<MemoryObjectStore["list"]>) {
      const result = await super.list(...args);
      this.snapshots.set(args[0].plural, result.items);
      return result;
    }
    override async get(...args: Parameters<MemoryObjectStore["get"]>) {
      if (args[0] === nodes) this.nodeReads++;
      return super.get(...args);
    }
  }
  const store = new ObservedStore();
  await store.create(nodes, { ...node("n", "True", "a"), spec: {
    providerID: "cloud://n", taints: [{ key: "maintenance", effect: "NoExecute" }],
  } });
  for (const name of ["a", "b"]) await store.create(pods, { ...pod(name, "n"), spec: {
    nodeName: "n", containers: [{ name: "web" }],
  } });
  const evicted: string[] = [];
  const controller = new TaintEvictionController(store, registry, { evict: async (currentPod, currentNode) => {
    assert.deepEqual(currentPod.spec?.containers, [{ name: "web" }]);
    assert.equal(currentNode.spec?.providerID, "cloud://n");
    evicted.push(currentPod.metadata.name!);
    return true;
  } });
  try {
    assert.equal(await controller.reconcile(), undefined);
    assert.deepEqual(evicted, ["a", "b"]);
    assert.equal(store.nodeReads, 2);
    assert.equal(store.snapshots.get("nodes")?.[0]?.spec?.providerID, undefined);
    assert.equal(store.snapshots.get("pods")?.[0]?.spec?.containers, undefined);
  } finally { await store.close(); }
});

test("taint eviction lets validating callbacks read current objects once", async () => {
  class ObservedStore extends MemoryObjectStore {
    reads = 0;
    override async get(...args: Parameters<MemoryObjectStore["get"]>) {
      this.reads++;
      return super.get(...args);
    }
  }
  const store = new ObservedStore();
  await store.create(nodes, { ...node("n", "True", "a"), spec: {
    providerID: "cloud://n", taints: [{ key: "maintenance", effect: "NoExecute" }],
  } });
  await store.create(pods, { ...pod("p", "n"), spec: { nodeName: "n", containers: [{ name: "web" }] } });
  const controller = new TaintEvictionController(store, registry, { now: () => 1000, evictReadsCurrentObjects: true,
    evict: async (snapshotPod, snapshotNode) => {
      assert.equal(store.reads, 0);
      assert.equal(snapshotPod.spec?.containers, undefined);
      assert.equal(snapshotNode.spec?.providerID, undefined);
      const current = await store.get(pods, "default", "p");
      assert.deepEqual(current?.spec?.containers, [{ name: "web" }]);
      return false;
    },
  });
  try {
    assert.equal(await controller.reconcile(), 1250);
    assert.equal(store.reads, 1);
  } finally { await store.close(); }
});

test("taint eviction bounds concurrent callbacks and finishes the others before reporting errors", async () => {
  const store = new MemoryObjectStore();
  await store.create(nodes, { ...node("n", "True", "a"), spec: { taints: [{ key: "maintenance", effect: "NoExecute" }] } });
  for (const name of ["a", "b", "c", "d"]) await store.create(pods, pod(name, "n"));
  let active = 0, peak = 0, started = 0, settled = false;
  let release: (() => void) | undefined, finishSecond: (() => void) | undefined;
  let bothStarted: (() => void) | undefined, signalFailure: (() => void) | undefined;
  const gate = new Promise<void>((resolve) => { release = resolve; });
  const secondGate = new Promise<void>((resolve) => { finishSecond = resolve; });
  const ready = new Promise<void>((resolve) => { bothStarted = resolve; });
  const failed = new Promise<void>((resolve) => { signalFailure = resolve; });
  const failure = new Error("eviction failed"), reported: unknown[] = [];
  const controller = new TaintEvictionController(store, registry, { evictionConcurrency: 2, evictReadsCurrentObjects: true,
    now: () => 1_000, onError: (error) => reported.push(error),
    evict: async (currentPod) => {
      active++; peak = Math.max(peak, active); started++;
      if (started === 2) bothStarted?.();
      try {
        if (currentPod.metadata.name === "a") { await gate; signalFailure?.(); throw failure; }
        await secondGate;
      } finally { active--; }
    },
  });
  const result = controller.reconcile().finally(() => { settled = true; });
  try {
    await ready;
    assert.equal(started, 2);
    assert.equal(peak, 2);
    release?.();
    await failed;
    await new Promise<void>((resolve) => setImmediate(resolve));
    assert.equal(settled, false);
    finishSecond?.();
    assert.equal(await result, 1_250);
    assert.deepEqual(reported, [failure]);
    assert.equal(active, 0);
    assert.equal(started, 4);
    assert.throws(() => new TaintEvictionController(store, registry, { evict: async () => {}, evictionConcurrency: 0 }), RangeError);
  } finally { release?.(); finishSecond?.(); await result; await store.close(); }
});

test("taint eviction watches changes and stops with its controller", async () => {
  const store = new MemoryObjectStore(), stop = new AbortController();
  const original = await store.create(nodes, node("worker", "True", "a"));
  await store.create(pods, pod("p", "worker"));
  let resolveEviction: (() => void) | undefined;
  const eviction = new Promise<void>((resolve) => { resolveEviction = resolve; });
  const controller = new TaintEvictionController(store, registry, { evict: async (p) => {
    await store.delete(pods, p.metadata.namespace, p.metadata.name!, p.metadata.resourceVersion);
    resolveEviction?.();
  } });
  const running = controller.run(stop.signal);
  let timeout: ReturnType<typeof setTimeout> | undefined;
  try {
    await store.update(nodes, { ...original, spec: { taints: [{ key: "maintenance", effect: "NoExecute" }] } },
      original.metadata.resourceVersion);
    await Promise.race([eviction, new Promise<never>((_, reject) => {
      timeout = setTimeout(() => reject(new Error("eviction did not run")), 2_000);
    })]);
    assert.equal(await store.get(pods, "default", "p"), undefined);
  } finally {
    if (timeout) clearTimeout(timeout);
    stop.abort();
    await running;
  }
});
