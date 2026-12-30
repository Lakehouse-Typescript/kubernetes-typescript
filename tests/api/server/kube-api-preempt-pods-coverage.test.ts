import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";
import type { StoreTransactionOperation } from "../../../src/storage/object-store.js";

function podObject(
  name: string,
  priority: number,
  options: { nodeName?: string; nominatedNodeName?: string; preemptionPolicy?: string; schedulerName?: string; deleting?: boolean } = {},
): KubernetesObject {
  return {
    apiVersion: "v1", kind: "Pod",
    metadata: { name, namespace: "default", uid: name,
      ...(options.deleting ? { deletionTimestamp: "2026-12-23T00:00:00Z" } : {}) },
    spec: { priority, terminationGracePeriodSeconds: 0,
      ...(options.nodeName === undefined ? {} : { nodeName: options.nodeName }),
      ...(options.preemptionPolicy === undefined ? {} : { preemptionPolicy: options.preemptionPolicy }),
      ...(options.schedulerName === undefined ? {} : { schedulerName: options.schedulerName }) },
    ...(options.nominatedNodeName === undefined ? {} : { status: { nominatedNodeName: options.nominatedNodeName } }),
  };
}

async function createPod(
  store: MemoryObjectStore,
  pods: NonNullable<ReturnType<ResourceRegistry["getByPlural"]>>,
  name: string,
  priority: number,
  options: Parameters<typeof podObject>[2] = {},
): Promise<KubernetesObject> {
  return store.create(pods, podObject(name, priority, options));
}

test("Pod preemption ignores stale, terminating, disabled, and already assigned preemptors", async () => {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const pods = registry.getByPlural("pods", "", "v1");
  assert.ok(pods);
  const server = new KubeApiServer({ registry, store });
  try {
    await server.preemptPods({ apiVersion: "v1", kind: "Pod", metadata: {}, spec: {} } as KubernetesObject, "worker", []);
    const missing = podObject("missing", 10);
    await server.preemptPods(missing, "worker", []);

    const staleCurrent = await createPod(store, pods, "stale", 10);
    await server.preemptPods({ ...staleCurrent, metadata: { ...staleCurrent.metadata, uid: "old-uid" } }, "worker", []);

    const terminating = await createPod(store, pods, "terminating", 10, { deleting: true });
    await server.preemptPods(terminating, "worker", []);

    const disabled = await createPod(store, pods, "disabled", 10, { preemptionPolicy: "Never" });
    await server.preemptPods(disabled, "worker", []);

    const assigned = await createPod(store, pods, "assigned", 10, { nodeName: "worker" });
    await server.preemptPods(assigned, "worker", []);
    const malformedSpec = await store.create(pods, {
      ...podObject("malformed-preemptor", 10, { nominatedNodeName: "worker" }), spec: null,
    } as unknown as KubernetesObject);
    await server.preemptPods(malformedSpec, "worker", []);

    for (const name of ["stale", "terminating", "disabled", "assigned"]) {
      assert.equal((await store.get(pods, "default", name))?.status?.nominatedNodeName, undefined, name);
    }
  } finally {
    await store.close();
  }
});

test("Pod preemption clears lower nominations and marks only current eligible victims", async () => {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const pods = registry.getByPlural("pods", "", "v1");
  assert.ok(pods);
  const server = new KubeApiServer({ registry, store });
  try {
    const preemptor = await createPod(store, pods, "incoming", 10, { schedulerName: "custom-scheduler" });
    const lower = await createPod(store, pods, "lower", 1, { nodeName: "worker", nominatedNodeName: "worker" });
    const otherNode = await createPod(store, pods, "other-node", 1, { nodeName: "other" });
    const equal = await createPod(store, pods, "equal", 10, { nodeName: "worker" });
    const higher = await createPod(store, pods, "higher", 20, { nodeName: "worker" });
    const terminating = await createPod(store, pods, "terminating-victim", 1, { nodeName: "worker", deleting: true });
    const malformedSpec = await store.create(pods, { ...podObject("malformed-spec", 1), spec: "invalid" } as unknown as KubernetesObject);
    await store.create(pods, { ...podObject("malformed-status", 1), status: "invalid" } as unknown as KubernetesObject);
    const stale = { ...lower, metadata: { ...lower.metadata, uid: "replaced" } };
    const missing = podObject("missing-victim", 1, { nodeName: "worker" });
    const malformed = { apiVersion: "v1", kind: "Pod", metadata: {}, spec: { priority: 1, nodeName: "worker" } } as KubernetesObject;

    await server.preemptPods(preemptor, "worker", [lower, otherNode, equal, higher, terminating, malformedSpec,
      stale, missing, malformed]);

    assert.equal((await store.get(pods, "default", "incoming"))?.status?.nominatedNodeName, "worker");
    assert.equal(await store.get(pods, "default", "lower"), undefined);
    for (const name of ["other-node", "equal", "higher", "terminating-victim"]) {
      assert.ok(await store.get(pods, "default", name), name);
    }

    const defaultPreemptor = await createPod(store, pods, "default-incoming", 10);
    const defaultVictim = await createPod(store, pods, "default-victim", 1, { nodeName: "worker" });
    await server.preemptPods(defaultPreemptor, "worker", [defaultVictim]);
    assert.equal(await store.get(pods, "default", "default-victim"), undefined);
  } finally {
    await store.close();
  }
});

test("an already nominated preemptor keeps its resource version", async () => {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const pods = registry.getByPlural("pods", "", "v1");
  assert.ok(pods);
  const server = new KubeApiServer({ registry, store });
  try {
    const preemptor = await createPod(store, pods, "incoming", 10, { nominatedNodeName: "worker" });
    await server.preemptPods(preemptor, "worker", []);
    assert.equal((await store.get(pods, "default", "incoming"))?.metadata.resourceVersion, preemptor.metadata.resourceVersion);
  } finally {
    await store.close();
  }
});

class ConflictClearingStore extends MemoryObjectStore {
  override async transact(operations: StoreTransactionOperation[]): Promise<KubernetesObject[]> {
    const clearing = operations.find((operation) => operation.type === "update" && operation.resource.plural === "pods" &&
      operation.object.metadata.name === "lower" && operation.object.status?.nominatedNodeName === undefined &&
      operation.object.status?.conditions === undefined);
    if (clearing !== undefined) {
      throw new ApiError("Conflict", "the lower Pod changed while clearing its nomination");
    }
    return super.transact(operations);
  }
}

test("Pod preemption continues when clearing a lower nomination conflicts", async () => {
  const registry = new ResourceRegistry();
  const store = new ConflictClearingStore();
  const pods = registry.getByPlural("pods", "", "v1");
  assert.ok(pods);
  const server = new KubeApiServer({ registry, store });
  try {
    const preemptor = await createPod(store, pods, "incoming", 10);
    await createPod(store, pods, "lower", 1, { nodeName: "worker", nominatedNodeName: "worker" });

    await server.preemptPods(preemptor, "worker", []);

    assert.equal((await store.get(pods, "default", "incoming"))?.status?.nominatedNodeName, "worker");
    assert.equal((await store.get(pods, "default", "lower"))?.status?.nominatedNodeName, "worker");
  } finally {
    await store.close();
  }
});

class FailingClearingStore extends MemoryObjectStore {
  override async transact(operations: StoreTransactionOperation[]): Promise<KubernetesObject[]> {
    const clearing = operations.find((operation) => operation.type === "update" && operation.resource.plural === "pods" &&
      operation.object.metadata.name === "lower" && operation.object.status?.nominatedNodeName === undefined &&
      operation.object.status?.conditions === undefined);
    if (clearing !== undefined) {
      throw new Error("nomination update failed");
    }
    return super.transact(operations);
  }
}

class CandidateLookupStore extends MemoryObjectStore {
  constructor(private readonly mode: "missing" | "replaced" | "renominated" | "raised" | "malformed-status") { super(); }

  stored(...args: Parameters<MemoryObjectStore["get"]>): ReturnType<MemoryObjectStore["get"]> {
    return super.get(...args);
  }

  override async get(...args: Parameters<MemoryObjectStore["get"]>): ReturnType<MemoryObjectStore["get"]> {
    const result = await super.get(...args);
    if (args[2] !== "lower" || result === undefined) return result;
    if (this.mode === "missing") return undefined;
    if (this.mode === "replaced") return { ...result, metadata: { ...result.metadata, uid: "replacement" } };
    if (this.mode === "renominated") return { ...result, status: { nominatedNodeName: "other" } };
    if (this.mode === "raised") return { ...result, spec: { ...result.spec, priority: 20 } };
    return { ...result, status: "invalid" } as unknown as KubernetesObject;
  }
}

test("unexpected nomination cleanup failures reach the caller", async () => {
  const registry = new ResourceRegistry();
  const store = new FailingClearingStore();
  const pods = registry.getByPlural("pods", "", "v1");
  assert.ok(pods);
  const server = new KubeApiServer({ registry, store });
  try {
    const preemptor = await createPod(store, pods, "incoming", 10);
    await createPod(store, pods, "lower", 1, { nodeName: "worker", nominatedNodeName: "worker" });

    await assert.rejects(server.preemptPods(preemptor, "worker", []), /nomination update failed/);
  } finally {
    await store.close();
  }
});

test("Pod preemption skips nominations whose current identity or priority changed", async () => {
  for (const mode of ["missing", "replaced", "renominated", "raised", "malformed-status"] as const) {
    const registry = new ResourceRegistry();
    const store = new CandidateLookupStore(mode);
    const pods = registry.getByPlural("pods", "", "v1");
    assert.ok(pods);
    const server = new KubeApiServer({ registry, store });
    try {
      const preemptor = await createPod(store, pods, "incoming", 10);
      const lower = await createPod(store, pods, "lower", 1, { nodeName: "worker", nominatedNodeName: "worker" });

      await server.preemptPods(preemptor, "worker", []);

      assert.equal((await store.stored(pods, "default", "incoming"))?.status?.nominatedNodeName, "worker", mode);
      assert.equal((await store.stored(pods, "default", "lower"))?.status?.nominatedNodeName, "worker", mode);
      assert.ok(lower.metadata.uid);
    } finally {
      await store.close();
    }
  }
});
