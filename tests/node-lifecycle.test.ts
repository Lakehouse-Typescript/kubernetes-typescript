import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../src/api/errors.js";
import { ResourceRegistry } from "../src/api/resources.js";
import type { KubernetesObject } from "../src/api/types.js";
import { addDefaultTolerations, nodeNotReady, nodeUnreachable } from "../src/cluster/default-tolerations.js";
import { NodeLifecycleController } from "../src/cluster/node-lifecycle-controller.js";
import { noExecuteTolerationSeconds, TaintEvictionController } from "../src/cluster/taint-eviction-controller.js";
import { KubeApiServer } from "../src/server/kube-api-server.js";
import { MemoryObjectStore } from "../src/storage/memory-object-store.js";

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
    const cleared = await server.store.update(nodes, { ...n, spec: { taints: [] } }, n.metadata.resourceVersion);
    await server.evictPodForTaint(p, n);
    assert.equal((await server.store.get(pods, "default", "p"))?.metadata.deletionTimestamp, undefined);
    const restored = await server.store.update(nodes, { ...cleared, spec: n.spec }, cleared.metadata.resourceVersion);
    await server.evictPodForTaint(p, restored);
    const deleting = (await server.store.get(pods, "default", "p"))!;
    assert.ok(deleting.metadata.deletionTimestamp);
    assert.equal((deleting.status!.conditions as Array<{ reason?: string }>).find((c) => c.reason === "DeletionByTaintManager")?.reason, "DeletionByTaintManager");
  } finally { await server.close(); await server.store.close?.(); }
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
