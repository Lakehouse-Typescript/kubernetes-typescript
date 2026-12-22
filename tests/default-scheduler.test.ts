import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry, type ResourceDefinition } from "../src/api/resources.js";
import { DefaultScheduler, podLimits } from "../src/scheduler/default-scheduler.js";
import { KubeApiServer } from "../src/server/kube-api-server.js";
import { MemoryObjectStore } from "../src/storage/memory-object-store.js";
import type { StoreList, WatchOptions, WatchSubscription } from "../src/storage/object-store.js";

test("Pod limits aggregate restartable init containers and apply overhead", () => {
  const gib = 1024n ** 3n, mib = 1024n ** 2n;
  const pod = {
    apiVersion: "v1", kind: "Pod", metadata: { name: "limits" },
    spec: {
      containers: [{ resources: { limits: { cpu: "1", memory: "1Gi", "example.com/device": "2", invalid: "bad" } } }],
      initContainers: [
        { restartPolicy: "Always", resources: { limits: { cpu: "500m", memory: "512Mi" } } },
        { resources: { limits: { cpu: "2", memory: "2Gi" } } },
        { restartPolicy: "Always", resources: { limits: { cpu: "250m" } } },
      ],
      resources: { limits: { cpu: "3", memory: "3Gi", "hugepages-2Mi": "2Mi", "example.com/device": "4" } },
      overhead: { cpu: "100m", memory: "32Mi", "hugepages-2Mi": "1Mi", "example.com/device": "1", "missing.limit": "1" },
    },
  };
  const limits = podLimits(pod);
  assert.equal(limits.get("cpu"), 3_100n);
  assert.equal(limits.get("memory"), 3n * gib + 32n * mib);
  assert.equal(limits.get("hugepages-2Mi"), 3n * mib);
  assert.equal(limits.get("example.com/device"), 3n);
  assert.equal(limits.has("invalid"), false);
  assert.equal(limits.has("missing.limit"), false);

  const withoutOverhead = podLimits(pod, { excludeOverhead: true });
  assert.equal(withoutOverhead.get("cpu"), 3_000n);
  assert.equal(withoutOverhead.get("memory"), 3n * gib);
  assert.equal(withoutOverhead.get("hugepages-2Mi"), 2n * mib);
  assert.deepEqual(podLimits({ apiVersion: "v1", kind: "Pod", metadata: { name: "empty" } }), new Map());
});

test("scheduler retries storage and watch failures and binds a pending Pod", async () => {
  class UnstableStore extends MemoryObjectStore {
    failList = true;
    failWatch = true;
    override async list(resource: ResourceDefinition, namespace?: string): Promise<StoreList> {
      if (this.failList && resource.plural === "pods") {
        this.failList = false;
        throw new Error("temporary list failure");
      }
      return super.list(resource, namespace);
    }
    override async watch(options: WatchOptions): Promise<WatchSubscription> {
      if (this.failWatch && options.resource.plural === "nodes") {
        this.failWatch = false;
        throw new Error("temporary watch failure");
      }
      return super.watch(options);
    }
  }
  const registry = new ResourceRegistry();
  const pods = registry.getByPlural("pods");
  const nodes = registry.getByPlural("nodes");
  assert.ok(pods);
  assert.ok(nodes);
  const store = new UnstableStore();
  await store.create(nodes, {
    apiVersion: "v1", kind: "Node", metadata: { name: "node-1" },
    status: { allocatable: { cpu: "4", memory: "8Gi", pods: "100" }, conditions: [{ type: "Ready", status: "True" }] },
  });
  await store.create(pods, {
    apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "default" },
    spec: { containers: [{ name: "web", image: "example" }] },
  });
  const errors: unknown[] = [];
  const controller = new AbortController();
  const running = new DefaultScheduler(store, registry, { onError: (error) => errors.push(error) }).run(controller.signal);
  try {
    const deadline = Date.now() + 4_000;
    let nodeName: unknown;
    while (nodeName === undefined || store.failWatch) {
      nodeName = (await store.get(pods, "default", "web"))?.spec?.nodeName;
      if (nodeName !== undefined && !store.failWatch) break;
      if (Date.now() > deadline) assert.fail("scheduler did not recover");
      await new Promise<void>((resolve) => setTimeout(resolve, 10));
    }
    assert.equal(nodeName, "node-1");
    assert.equal(store.failList, false);
    assert.ok(errors.length >= 2);
  } finally {
    controller.abort();
    await running;
  }
});

test("scheduler reconnects a closed node watch and resumes scheduling", { timeout: 10_000 }, async () => {
  class DisconnectingNodeWatchStore extends MemoryObjectStore {
    nodeWatches = 0;
    override async watch(options: WatchOptions): Promise<WatchSubscription> {
      const subscription = await super.watch(options);
      if (options.resource.plural !== "nodes" || this.nodeWatches++ > 0) return subscription;
      return { ...subscription, events: { async *[Symbol.asyncIterator]() {
        yield* [];
        throw new Error("temporary node watch disconnect");
      } } };
    }
  }
  const registry = new ResourceRegistry(), store = new DisconnectingNodeWatchStore();
  const nodes = registry.getByPlural("nodes")!, pods = registry.getByPlural("pods")!;
  await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "node" },
    status: { allocatable: { cpu: "4", memory: "8Gi", pods: "100" }, conditions: [{ type: "Ready", status: "True" }] } });
  await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "default" },
    spec: { containers: [{ name: "web", image: "example" }] } });
  const errors: unknown[] = [], controller = new AbortController();
  const running = new DefaultScheduler(store, registry, { onError: (error) => errors.push(error) }).run(controller.signal);
  try {
    const deadline = Date.now() + 4_000;
    while (store.nodeWatches < 2 || (await store.get(pods, "default", "web"))?.spec?.nodeName !== "node") {
      if (Date.now() > deadline) assert.fail("scheduler did not reconnect its node watch");
      await new Promise<void>((resolve) => setTimeout(resolve, 10));
    }
    assert.ok(errors.some((error) => error instanceof Error && error.message === "temporary node watch disconnect"));
  } finally {
    controller.abort();
    await running;
  }
});

test("scheduler retries when a node arrives while the scheduling snapshot is being read", { timeout: 10_000 }, async () => {
  let snapshotCaptured!: () => void, releaseSnapshot!: () => void, nodeWatchReady!: () => void, nodeEventDelivered!: () => void;
  const captured = new Promise<void>((resolve) => { snapshotCaptured = resolve; });
  const release = new Promise<void>((resolve) => { releaseSnapshot = resolve; });
  const watching = new Promise<void>((resolve) => { nodeWatchReady = resolve; });
  const delivered = new Promise<void>((resolve) => { nodeEventDelivered = resolve; });
  class PausedSnapshotStore extends MemoryObjectStore {
    pause = true;
    override async list(resource: ResourceDefinition, namespace?: string): Promise<StoreList> {
      const result = await super.list(resource, namespace);
      if (resource.plural === "nodes" && this.pause) {
        this.pause = false;
        snapshotCaptured();
        await release;
      }
      return result;
    }
    override async watch(options: WatchOptions): Promise<WatchSubscription> {
      const subscription = await super.watch(options);
      if (options.resource.plural !== "nodes") return subscription;
      nodeWatchReady();
      return { ...subscription, events: { async *[Symbol.asyncIterator]() {
        for await (const event of subscription.events) {
          yield event;
          if (event.type === "ADDED" && event.object.metadata.name === "node-b") nodeEventDelivered();
        }
      } } };
    }
  }
  const registry = new ResourceRegistry(), store = new PausedSnapshotStore();
  const nodes = registry.getByPlural("nodes")!, pods = registry.getByPlural("pods")!;
  const node = (name: string) => ({ apiVersion: "v1", kind: "Node", metadata: {
    name, labels: { "kubernetes.io/hostname": name },
  }, status: { allocatable: { cpu: "4", memory: "8Gi", pods: "100" }, conditions: [{ type: "Ready", status: "True" }] } });
  await store.create(nodes, node("node-a"));
  await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "default" },
    spec: { nodeSelector: { "kubernetes.io/hostname": "node-b" }, containers: [{ name: "web", image: "example" }] } });
  const stop = new AbortController(), errors: unknown[] = [];
  const running = new DefaultScheduler(store, registry, { onError: (error) => errors.push(error) }).run(stop.signal);
  try {
    await Promise.all([captured, watching]);
    await store.create(nodes, node("node-b"));
    await delivered;
    releaseSnapshot();
    const deadline = Date.now() + 4_000;
    while ((await store.get(pods, "default", "web"))?.spec?.nodeName !== "node-b") {
      if (Date.now() > deadline) assert.fail("the new node was missed by the scheduler");
      await new Promise<void>((resolve) => setTimeout(resolve, 10));
    }
    assert.deepEqual(errors, []);
  } finally {
    releaseSnapshot();
    stop.abort();
    await running;
  }
});

test("preemption prefers unprotected Pods and uses budgets as a best effort", { timeout: 30_000 }, async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const nodes = registry.getByPlural("nodes")!, pods = registry.getByPlural("pods")!;
  const budgets = registry.getByPlural("poddisruptionbudgets", "policy", "v1")!;
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, store });
  await server.listen();
  const stop = new AbortController(), errors: unknown[] = [], evictions: string[][] = [];
  const conditions: unknown[] = [];
  const pod = (name: string, priority: number, cpu: string, nodeName?: string, policy?: string) => ({
    apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "default", uid: name, labels: { app: name } },
    spec: { priority, terminationGracePeriodSeconds: 1, ...(nodeName ? { nodeName } : {}),
      ...(policy ? { preemptionPolicy: policy } : {}),
      containers: [{ name, image: "example", resources: { requests: { cpu } } }] },
    ...(nodeName ? { status: { phase: "Running" } } : {}),
  });
  await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "node" },
    status: { allocatable: { cpu: "2", memory: "8Gi", pods: "100" }, conditions: [{ type: "Ready", status: "True" }] } });
  await store.create(pods, pod("protected", 1, "1", "node"));
  await store.create(pods, pod("unprotected", 2, "1", "node"));
  await store.create(budgets, { apiVersion: "policy/v1", kind: "PodDisruptionBudget", metadata: { name: "protect", namespace: "default" },
    spec: { selector: { matchLabels: { app: "protected" } }, minAvailable: 1 }, status: { disruptionsAllowed: 0 } });
  await store.create(pods, pod("first", 100, "1"));
  const running = new DefaultScheduler(store, registry, {
    onError: (error) => errors.push(error),
    onPreempt: async (preemptor, node, victims) => {
      evictions.push(victims.map((victim) => String(victim.metadata.name)).sort());
      await server.preemptPods(preemptor, node, victims);
      for (const victim of victims) {
        const current = await store.get(pods, "default", String(victim.metadata.name));
        conditions.push(current?.status?.conditions);
      }
    },
  }).run(stop.signal);
  const waitFor = async (check: () => Promise<boolean>): Promise<void> => {
    const deadline = Date.now() + 12_000;
    while (!await check()) {
      if (Date.now() > deadline) assert.fail("preemption did not reach the expected state " + JSON.stringify({
        evictions, errors: errors.map(String), pods: (await store.list(pods)).items.map((item) => ({
          name: item.metadata.name, deleting: item.metadata.deletionTimestamp, spec: item.spec, status: item.status,
        })),
      }));
      await new Promise<void>((resolve) => setTimeout(resolve, 20));
    }
  };
  try {
    await waitFor(async () => (await store.get(pods, "default", "first"))?.spec?.nodeName === "node");
    assert.deepEqual(evictions[0], ["unprotected"]);
    assert.ok(Array.isArray(conditions[0]) && conditions[0].some((condition) => condition.reason === "PreemptionByScheduler"));
    await store.create(pods, pod("never", 300, "2", undefined, "Never"));
    await waitFor(async () => {
      const conditions = (await store.get(pods, "default", "never"))?.status?.conditions;
      return Array.isArray(conditions) && conditions.some((condition) => condition.type === "PodScheduled" && condition.status === "False");
    });
    assert.equal(evictions.length, 1);
    await store.delete(pods, "default", "never");
    await store.create(pods, pod("second", 200, "2"));
    await waitFor(async () => (await store.get(pods, "default", "second"))?.spec?.nodeName === "node");
    assert.deepEqual(evictions[1], ["first", "protected"]);
    assert.deepEqual(errors, []);
  } finally {
    stop.abort();
    await running;
    await server.close();
  }
});
