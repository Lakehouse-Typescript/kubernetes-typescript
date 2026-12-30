import assert from "node:assert/strict";
import test from "node:test";
import { setImmediate as nextTurn } from "node:timers/promises";
import { ApiError } from "../../src/api/errors.js";
import { ResourceRegistry } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import {
  ApiPriorityAndFairness,
  bootstrapApiPriorityAndFairness,
  isMandatoryFlowControlObject,
  mandatoryFlowControlSpec,
} from "../../src/server/api-priority-and-fairness.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

async function fixture(
  queueWaitMs = 5_000,
  configureStore?: (
    store: MemoryObjectStore,
    levels: NonNullable<ReturnType<ResourceRegistry["getByPlural"]>>,
    schemas: NonNullable<ReturnType<ResourceRegistry["getByPlural"]>>,
  ) => Promise<void> | void,
  maxRequestsInFlight = 1,
) {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const group = "flowcontrol.apiserver.k8s.io";
  const levels = registry.getByPlural("prioritylevelconfigurations", group, "v1")!;
  const schemas = registry.getByPlural("flowschemas", group, "v1")!;
  const level = (name: string, spec: Record<string, unknown>) => store.create(levels, { apiVersion: group + "/v1",
    kind: "PriorityLevelConfiguration", metadata: { name, uid: name }, spec });
  const schema = (name: string, priority: string, user: string) => store.create(schemas, { apiVersion: group + "/v1",
    kind: "FlowSchema", metadata: { name, uid: name }, spec: { matchingPrecedence: 100,
      priorityLevelConfiguration: { name: priority }, distinguisherMethod: { type: "ByUser" }, rules: [{
        subjects: [{ kind: "User", user: { name: user } }], resourceRules: [{ verbs: ["get", "list", "watch", "create"],
          apiGroups: [""], resources: ["pods"], namespaces: ["*"], clusterScope: true }],
      }] } });
  const limited = (response: Record<string, unknown>) => ({ type: "Limited", limited: { nominalConcurrencyShares: 100,
    lendablePercent: 0, borrowingLimitPercent: 0, limitResponse: response } });
  await level("queued", limited({ type: "Queue", queuing: { queues: 1, handSize: 1, queueLengthLimit: 1 } }));
  await level("reject", limited({ type: "Reject" }));
  await level("exempt", { type: "Exempt", exempt: { nominalConcurrencyShares: 0 } });
  await schema("alice-flow", "queued", "alice"); await schema("bob-flow", "reject", "bob");
  await schema("admin-flow", "exempt", "admin");
  await configureStore?.(store, levels, schemas);
  const apf = new ApiPriorityAndFairness(store, registry, { maxRequestsInFlight, maxMutatingRequestsInFlight: 0, queueWaitMs });
  await apf.initialize();
  const attributes = { verb: "get", group: "", resource: "pods", namespace: "ns", name: "web" };
  const admit = (name: string, signal = new AbortController().signal) => apf.admit({ username: name, groups: [] }, attributes, signal);
  const close = async () => { await apf.close(); await store.close(); };
  return { apf, store, levels, schemas, admit, close };
}

async function eventually(check: () => Promise<boolean>) {
  const deadline = Date.now() + 8_000;
  while (!await check()) {
    if (Date.now() > deadline) assert.fail("FlowSchema status did not update");
    await new Promise<void>((resolve) => setTimeout(resolve, 10));
  }
}

test("queued requests cancel, respect capacity and resume when a seat opens", async () => {
  const f = await fixture();
  try {
    const first = await f.admit("alice");
    assert.equal(first.flowSchemaUid, "alice-flow");
    const cancel = new AbortController();
    const waiting = f.admit("alice", cancel.signal);
    const canceled = assert.rejects(waiting, (error: unknown) => error instanceof ApiError && error.reason === "Timeout");
    await nextTurn();
    await assert.rejects(f.admit("alice"), (error: unknown) => error instanceof ApiError && error.reason === "TooManyRequests");
    cancel.abort(); await canceled;
    const next = f.admit("alice");
    await nextTurn();
    const exempt = await f.admit("admin");
    assert.equal(exempt.priorityLevelUid, "exempt");
    exempt.release(); first.release(); first.release();
    const granted = await next;
    assert.equal(granted.priorityLevelUid, "queued");
    granted.release();
  } finally { await f.close(); }
});

test("large cluster lists are limited while exempt requests remain available", async (context) => {
  const f = await fixture(50, (store) => {
    context.mock.method(store, "count", async () => 2_000);
    context.mock.method(store, "estimatedAverageObjectSize", async () => 100_000);
  }, 20);
  const attributes = { verb: "list", group: "", resource: "pods" };
  const url = new URL("http://localhost/api/v1/pods");
  const results = Array.from({ length: 16 }, () => f.apf.admit({ username: "alice", groups: [] }, attributes,
    new AbortController().signal, url).then((admission) => ({ admission }), (error: unknown) => ({ error })));
  try {
    const admin = await f.apf.admit({ username: "admin", groups: [] }, attributes, new AbortController().signal, url);
    assert.equal(admin.priorityLevelUid, "exempt");
    admin.release();
    const outcomes = await Promise.all(results);
    assert.ok(outcomes.some((result) => "admission" in result));
    assert.ok(outcomes.some((result) => "error" in result && result.error instanceof ApiError && result.error.reason === "TooManyRequests"));
    for (const result of outcomes) if ("admission" in result) result.admission.release();
  } finally { await f.close(); }
});

test("exempt requests and canceled admissions do not wait for storage estimates", async (context) => {
  const f = await fixture();
  let release!: (count: number) => void;
  const count = new Promise<number>((resolve) => { release = resolve; });
  context.mock.method(f.store, "count", () => count);
  const attributes = { verb: "list", group: "", resource: "pods" };
  const url = new URL("http://localhost/api/v1/pods");
  const cancel = new AbortController();
  const pending = f.apf.admit({ username: "alice", groups: [] }, attributes, cancel.signal, url);
  try {
    const admin = await f.apf.admit({ username: "admin", groups: [] }, attributes, new AbortController().signal, url);
    admin.release();
    cancel.abort();
    await assert.rejects(pending, (error: unknown) => error instanceof ApiError && error.reason === "Timeout");
  } finally { release(0); await f.close(); }
});

test("queue deadlines and dangling priority levels update FlowSchema status", async () => {
  const f = await fixture(30);
  try {
    const held = await f.admit("alice");
    await assert.rejects(f.admit("alice"), (error: unknown) => error instanceof ApiError && error.reason === "TooManyRequests");
    held.release();
    const rejectedLevel = await f.admit("bob");
    await assert.rejects(f.admit("bob"), (error: unknown) => error instanceof ApiError && error.reason === "TooManyRequests");
    rejectedLevel.release();
    await eventually(async () => ((await f.store.get(f.schemas, undefined, "alice-flow"))?.status?.conditions as Array<{ type: string; status: string }> | undefined)
      ?.some((condition) => condition.type === "Dangling" && condition.status === "False") === true);
    await f.store.delete(f.levels, undefined, "queued");
    await eventually(async () => ((await f.store.get(f.schemas, undefined, "alice-flow"))?.status?.conditions as Array<{ type: string; status: string }> | undefined)
      ?.some((condition) => condition.type === "Dangling" && condition.status === "True") === true);
    const fallback = await f.admit("alice");
    assert.equal(fallback.priorityLevelUid, "catch-all");
    fallback.release();
  } finally { await f.close(); }
});

test("watch registrations release once and canceled requests never enter a queue", async () => {
  const f = await fixture();
  try {
    const release = f.apf.registerWatch("", "pods", "ns", "web", undefined);
    const second = f.apf.registerWatch("", "pods", "ns", "web", undefined);
    const nodeWatch = f.apf.registerWatch("", "pods", "ns", "", "worker");
    release(); release(); second(); nodeWatch();
    await assert.rejects(f.admit("alice", AbortSignal.abort()), (error: unknown) => error instanceof ApiError && error.reason === "Timeout");
    const admission = await f.admit("alice");
    admission.release();
  } finally { await f.close(); }
});

test("FlowSchemas classify group, service-account, non-resource and cluster requests", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const group = "flowcontrol.apiserver.k8s.io";
  const levels = registry.getByPlural("prioritylevelconfigurations", group, "v1")!;
  const schemas = registry.getByPlural("flowschemas", group, "v1")!;
  await store.create(levels, { apiVersion: group + "/v1", kind: "PriorityLevelConfiguration", metadata: { name: "exempt", uid: "exempt" },
    spec: { type: "Exempt", exempt: { nominalConcurrencyShares: 0 } } });
  const addSchema = async (
    name: string,
    precedence: number,
    subjects: unknown[],
    rule: Record<string, unknown>,
    distinguisherType = "ByUser",
  ) =>
    store.create(schemas, { apiVersion: group + "/v1", kind: "FlowSchema", metadata: { name, uid: name }, spec: {
      matchingPrecedence: precedence,
      priorityLevelConfiguration: { name: "exempt" },
      distinguisherMethod: { type: distinguisherType },
      rules: [{ subjects, ...rule }],
    } });
  await store.create(schemas, { apiVersion: group + "/v1", kind: "FlowSchema", metadata: { name: "malformed-flow", uid: "malformed-flow" },
    spec: { matchingPrecedence: 5, priorityLevelConfiguration: { name: "exempt" }, rules: [{ subjects: "invalid" }] } });
  await addSchema("group-flow", 10, [
    null,
    { kind: "Group", group: { name: "other" } },
    { kind: "User", user: { name: "other" } },
    { kind: "Group", group: { name: "developers" } },
  ], {
    resourceRules: [null, { verbs: [], apiGroups: [], resources: [], namespaces: [] }],
    nonResourceRules: [null, { verbs: ["get"], nonResourceURLs: ["/healthz/*"] }],
  });
  await addSchema("service-account-flow", 20, [
    { kind: "ServiceAccount", serviceAccount: { namespace: 7, name: "runner" } },
    { kind: "ServiceAccount", serviceAccount: { namespace: "build", name: "runner" } },
  ], { nonResourceRules: [
    { verbs: ["get"], nonResourceURLs: ["/version"] },
    { verbs: ["*"], nonResourceURLs: ["*"] },
  ] });
  await addSchema("resource-flow", 30, [{ kind: "User", user: { name: "deployer" } }], {
    resourceRules: [null, { verbs: ["get"], apiGroups: ["apps"], resources: ["deployments/scale"], namespaces: ["production"] }],
  }, "ByNamespace");
  await addSchema("cluster-flow", 40, [{ kind: "User", user: { name: "observer" } }], {
    resourceRules: [{ verbs: ["list"], apiGroups: [""], resources: ["nodes"], clusterScope: true }],
  });
  await addSchema("unknown-distinguisher-flow", 50, [{ kind: "User", user: { name: "scoper" } }], {
    resourceRules: [{ verbs: ["get"], apiGroups: [""], resources: ["pods"], namespaces: ["*"] }],
  }, "ByWorkload");

  const apf = new ApiPriorityAndFairness(store, registry);
  await apf.initialize();
  try {
    const groupAdmission = await apf.admit({ username: "alice", groups: ["developers"] }, {
      verb: "get", nonResourceURL: "/healthz/ready",
    }, new AbortController().signal);
    assert.equal(groupAdmission.flowSchemaUid, "group-flow");
    groupAdmission.release();

    const serviceAccountAdmission = await apf.admit({ username: "system:serviceaccount:build:runner", groups: [] }, {
      verb: "get", nonResourceURL: "/version",
    }, new AbortController().signal);
    assert.equal(serviceAccountAdmission.flowSchemaUid, "service-account-flow");
    serviceAccountAdmission.release();

    const wildcardAdmission = await apf.admit({ username: "system:serviceaccount:build:runner", groups: [] }, {
      verb: "patch", nonResourceURL: "/custom",
    }, new AbortController().signal);
    assert.equal(wildcardAdmission.flowSchemaUid, "service-account-flow");
    wildcardAdmission.release();

    const resourceAdmission = await apf.admit({ username: "deployer", groups: [] }, {
      verb: "get", group: "apps", resource: "deployments", subresource: "scale", namespace: "production",
    }, new AbortController().signal);
    assert.equal(resourceAdmission.flowSchemaUid, "resource-flow");
    resourceAdmission.release();

    const clusterAdmission = await apf.admit({ username: "observer", groups: [] }, {
      verb: "list", resource: "nodes",
    }, new AbortController().signal);
    assert.equal(clusterAdmission.flowSchemaUid, "cluster-flow");
    clusterAdmission.release();

    const unknownDistinguisherAdmission = await apf.admit({ username: "scoper", groups: [] }, {
      verb: "get", resource: "pods", namespace: "ns",
    }, new AbortController().signal);
    assert.equal(unknownDistinguisherAdmission.flowSchemaUid, "unknown-distinguisher-flow");
    unknownDistinguisherAdmission.release();
  } finally {
    await apf.close();
    await store.close();
  }
});

test("mandatory Flow Control defaults are copied and bootstrap idempotently", async () => {
  const exemptSpec = mandatoryFlowControlSpec("PriorityLevelConfiguration", "exempt");
  assert.ok(exemptSpec);
  exemptSpec.type = "Changed";
  assert.equal(mandatoryFlowControlSpec("PriorityLevelConfiguration", "exempt")?.type, "Exempt");
  assert.equal(mandatoryFlowControlSpec("FlowSchema", "catch-all")?.matchingPrecedence, 10_000);
  assert.equal(mandatoryFlowControlSpec("FlowSchema", "other"), undefined);
  assert.equal(mandatoryFlowControlSpec("PriorityLevelConfiguration", "other"), undefined);
  assert.equal(isMandatoryFlowControlObject("FlowSchema", "exempt"), true);
  assert.equal(isMandatoryFlowControlObject("PriorityLevelConfiguration", "catch-all"), true);
  assert.equal(isMandatoryFlowControlObject("FlowSchema", "other"), false);
  assert.equal(isMandatoryFlowControlObject("Other", "exempt"), false);

  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const levels = registry.getByPlural("prioritylevelconfigurations", "flowcontrol.apiserver.k8s.io", "v1")!;
  const schemas = registry.getByPlural("flowschemas", "flowcontrol.apiserver.k8s.io", "v1")!;
  try {
    await bootstrapApiPriorityAndFairness(store, registry);
    const levelCount = (await store.list(levels)).items.length;
    const schemaCount = (await store.list(schemas)).items.length;
    assert.ok(levelCount > 0);
    assert.ok(schemaCount > 0);
    await bootstrapApiPriorityAndFairness(store, registry);
    assert.equal((await store.list(levels)).items.length, levelCount);
    assert.equal((await store.list(schemas)).items.length, schemaCount);
  } finally {
    await store.close();
  }

  const emptyStore = new MemoryObjectStore();
  try {
    await bootstrapApiPriorityAndFairness(emptyStore, {
      getByPlural: () => undefined,
    } as unknown as ResourceRegistry);
    assert.equal((await emptyStore.list(levels)).items.length, 0);
  } finally {
    await emptyStore.close();
  }
});

test("APF validates seat limits and accepts disabled sizing estimates", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  try {
    for (const options of [
      { maxRequestsInFlight: -1, maxMutatingRequestsInFlight: 1 },
      { maxRequestsInFlight: 1, maxMutatingRequestsInFlight: -1 },
      { maxRequestsInFlight: 0, maxMutatingRequestsInFlight: 0 },
      { maxRequestsInFlight: Number.MAX_SAFE_INTEGER, maxMutatingRequestsInFlight: 1 },
    ]) {
      assert.throws(() => new ApiPriorityAndFairness(store, registry, options), /non-negative integers with a positive sum/);
    }
    const apf = new ApiPriorityAndFairness(store, registry, {
      maxRequestsInFlight: 1,
      maxMutatingRequestsInFlight: 0,
      queueWaitMs: 0,
      sizeBasedListCostEstimate: false,
    });
    await apf.initialize();
    await apf.close();
  } finally {
    await store.close();
  }
});

test("mutation admissions retain final seats until queued work can start", async () => {
  const f = await fixture();
  const unregister = Array.from({ length: 10 }, () => f.apf.registerWatch("", "pods", undefined, undefined, undefined));
  try {
    const user = { username: "alice", groups: [] };
    const attributes = { verb: "create", group: "", resource: "pods", namespace: "ns" };
    const first = await f.apf.admit(user, attributes, new AbortController().signal);
    const waiting = f.apf.admit(user, attributes, new AbortController().signal);
    await nextTurn();

    let resolved = false;
    void waiting.then(() => { resolved = true; });
    first.release();
    assert.equal(resolved, false);

    const second = await waiting;
    second.release();
    await new Promise((resolve) => setTimeout(resolve, 10));
  } finally {
    for (const release of unregister) release();
    await f.close();
  }
});

test("deleted priority levels remain allocated until their active admission releases", async () => {
  const f = await fixture();
  try {
    const active = await f.admit("alice");
    await f.store.delete(f.levels, undefined, "queued");
    await eventually(async () => ((await f.store.get(f.schemas, undefined, "alice-flow"))?.status?.conditions as Array<{ type: string; status: string }> | undefined)
      ?.some((condition) => condition.type === "Dangling" && condition.status === "True") === true);

    const fallback = await f.admit("alice");
    assert.equal(fallback.priorityLevelUid, "catch-all");
    fallback.release();
    active.release();

    const afterRetirement = await f.admit("alice");
    assert.equal(afterRetirement.priorityLevelUid, "catch-all");
    afterRetirement.release();
  } finally {
    await f.close();
  }
});

test("FlowSchema status writes retry after a transient storage failure", async () => {
  let aliceWrites = 0;
  const f = await fixture(5_000, (store) => {
    const update = store.update.bind(store);
    store.update = async (resource, object, expectedResourceVersion) => {
      if (object.metadata.name === "alice-flow") {
        aliceWrites += 1;
        if (aliceWrites === 1) throw new Error("temporary status write failure");
      }
      return update(resource, object, expectedResourceVersion);
    };
  });
  try {
    await eventually(async () => {
      const conditions = (await f.store.get(f.schemas, undefined, "alice-flow"))?.status?.conditions as Array<{ type: string; status: string }> | undefined;
      return aliceWrites >= 2 && conditions?.some((condition) => condition.type === "Dangling" && condition.status === "False") === true;
    });
    assert.equal(aliceWrites, 2);
  } finally {
    await f.close();
  }
});

test("APF watch recovery retries after a watch and relist failure", async () => {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const levels = registry.getByPlural("prioritylevelconfigurations", "flowcontrol.apiserver.k8s.io", "v1");
  const flowSchemas = registry.getByPlural("flowschemas", "flowcontrol.apiserver.k8s.io", "v1");
  assert.ok(levels);
  assert.ok(flowSchemas);
  await store.create(levels, { apiVersion: "flowcontrol.apiserver.k8s.io/v1", kind: "PriorityLevelConfiguration",
    metadata: { name: "limited", uid: "limited" }, spec: { type: "Limited", limited: {
      nominalConcurrencyShares: 10, lendablePercent: 0, limitResponse: { type: "Reject" },
    } } });
  const flowSchema = (name: string) => ({ apiVersion: "flowcontrol.apiserver.k8s.io/v1", kind: "FlowSchema",
    metadata: { name, uid: name }, spec: { matchingPrecedence: 100,
      priorityLevelConfiguration: { name: "limited" }, distinguisherMethod: { type: "ByUser" }, rules: [{
        subjects: [{ kind: "User", user: { name: "alice" } }], resourceRules: [{ verbs: ["get"],
          apiGroups: [""], resources: ["pods"], namespaces: ["*"] }],
      }] } });
  await store.create(flowSchemas, flowSchema("gone-flow"));
  await store.create(flowSchemas, flowSchema("keeper-flow"));
  const originalList = store.list.bind(store);
  const originalWatch = store.watch.bind(store);
  let flowListCalls = 0;
  let flowWatchCalls = 0;
  store.list = async (resource, namespace) => {
    if (resource.plural === flowSchemas.plural) {
      flowListCalls += 1;
      if (flowListCalls === 2) throw new Error("temporary relist failure");
    }
    return originalList(resource, namespace);
  };
  store.watch = async (options) => {
    if (options.resource.plural === flowSchemas.plural) {
      flowWatchCalls += 1;
      if (flowWatchCalls === 1) {
        await store.delete(flowSchemas, undefined, "gone-flow");
        throw new Error("temporary watch failure");
      }
      if (flowWatchCalls === 2) throw new Error("temporary reconnect failure");
    }
    return originalWatch(options);
  };

  const apf = new ApiPriorityAndFairness(store, registry);
  try {
    await apf.initialize();
    await eventually(async () => flowWatchCalls >= 3 && flowListCalls === 3);
  } finally {
    await apf.close();
    await store.close();
  }
});

test("queued priority levels dispatch tied arrivals in stable name order", async () => {
  const f = await fixture();
  try {
    type QueueRequest = {
      flowId: string;
      schema: KubernetesObject;
      priorityLevel: KubernetesObject;
      seats: number;
      work: { initialSeats: number; finalSeats: number; additionalLatencyMs: number };
      enqueuedAt: number;
      arrivalR: number;
      queueIndex: number;
      signal: AbortSignal;
      resolve(admission: { priorityLevelUid: string; release(): void }): void;
      reject(error: Error): void;
      onAbort(): void;
      timeout: ReturnType<typeof setTimeout>;
    };
    type QueueState = {
      currentSeats: number;
      activeSeats: number;
      dispatchOrder: number;
      queue: { enqueue(request: QueueRequest, atConcurrencyLimit: boolean): boolean };
    };
    const internal = f.apf as unknown as {
      levels: Map<string, QueueState>;
      levelState(name: string, level: KubernetesObject): QueueState;
      dispatchPending(): void;
    };
    const queued = internal.levels.get("queued");
    assert.ok(queued);
    const otherLevel: KubernetesObject = { apiVersion: "flowcontrol.apiserver.k8s.io/v1", kind: "PriorityLevelConfiguration",
      metadata: { name: "other-queued", uid: "other-queued" }, spec: { type: "Limited", limited: {
        nominalConcurrencyShares: 10, limitResponse: { type: "Queue", queuing: { queues: 1, handSize: 1, queueLengthLimit: 2 } },
      } } };
    const other = internal.levelState("other-queued", otherLevel);
    const order: string[] = [];
    const admissions: Array<{ priorityLevelUid: string; release(): void }> = [];
    const schema: KubernetesObject = { apiVersion: "flowcontrol.apiserver.k8s.io/v1", kind: "FlowSchema",
      metadata: { name: "test-flow", uid: "test-flow" }, spec: {} };
    const enqueue = (state: QueueState, level: KubernetesObject, flowId: string) => {
      state.currentSeats = 1;
      state.activeSeats = 0;
      state.dispatchOrder = 0;
      const timeout = setTimeout(() => undefined, 60_000);
      timeout.unref();
      const request: QueueRequest = {
        flowId, schema, priorityLevel: level, seats: 1, work: { initialSeats: 1, finalSeats: 0, additionalLatencyMs: 0 },
        enqueuedAt: 1, arrivalR: 0, queueIndex: -1, signal: new AbortController().signal,
        resolve: (admission) => { order.push(admission.priorityLevelUid); admissions.push(admission); },
        reject: (error) => { throw error; }, onAbort: () => undefined, timeout,
      };
      assert.equal(state.queue.enqueue(request, true), true);
    };
    enqueue(queued, { apiVersion: "flowcontrol.apiserver.k8s.io/v1", kind: "PriorityLevelConfiguration",
      metadata: { name: "queued", uid: "queued" }, spec: {} }, "alice-flow\u0000alice");
    enqueue(other, otherLevel, "other-flow\u0000carol");

    internal.dispatchPending();
    assert.deepEqual(order, ["other-queued", "queued"]);
    for (const admission of admissions) admission.release();
  } finally {
    await f.close();
  }
});

test("seat rebalance covers shared, allocated, and impossible bounds", async () => {
  const f = await fixture();
  type RebalanceState = {
    name: string;
    queue: { size: number; seatCount: number; configure(settings: unknown): void; setConcurrencyLimit(limit: number): void };
    exempt: boolean;
    quiescing: boolean;
    config: Record<string, unknown>;
    activeSeats: number;
    currentSeats: number;
    minimumSeats: number;
    maximumSeats: number;
    nominalSeats: number;
    seatDemandLastAt: number;
    seatDemandIntegral: number;
    seatDemandSquaredIntegral: number;
    seatDemandElapsed: number;
    seatDemandHighWatermark: number;
    averageSeatDemand: number;
    seatDemandStdDev: number;
    smoothedSeatDemand: number;
  };
  const internal = f.apf as unknown as {
    levels: Map<string, RebalanceState>;
    nominalSeatsSum: number;
    rebalanceLimits(): void;
  };
  try {
    const states = [...internal.levels.values()];
    assert.ok(states.length > 0);
    const queued = states.find((state) => state.name === "queued");
    assert.ok(queued);
    for (const state of states) {
      state.nominalSeats = 10;
      state.minimumSeats = 0;
      state.maximumSeats = 10;
      state.currentSeats = 1;
      state.activeSeats = 0;
      state.seatDemandHighWatermark = 0;
      state.seatDemandIntegral = 0;
      state.seatDemandSquaredIntegral = 0;
      state.seatDemandElapsed = 0;
      state.smoothedSeatDemand = 0;
    }

    internal.nominalSeatsSum = 4;
    queued.seatDemandHighWatermark = 4;
    internal.rebalanceLimits();
    assert.equal(queued.currentSeats, 4);

    internal.nominalSeatsSum = 10;
    internal.rebalanceLimits();
    const allocatedLimits = states.map((state) => state.currentSeats);
    assert.ok(allocatedLimits.some((limit) => limit > 0));

    for (const state of states) state.maximumSeats = 0;
    internal.rebalanceLimits();
    assert.deepEqual(states.map((state) => state.currentSeats), allocatedLimits);
  } finally {
    await f.close();
  }
});

test("status reconciliation clears missing schemas and drops write retries", async () => {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const schemas = registry.getByPlural("flowschemas", "flowcontrol.apiserver.k8s.io", "v1");
  assert.ok(schemas);
  const apf = new ApiPriorityAndFairness(store, registry);
  type StatusInternals = {
    pendingFlowSchemaStatuses: Set<string>;
    flowSchemaStatusWrites: Map<string, number[]>;
    flowSchemaStatusRetries: Map<string, ReturnType<typeof setTimeout>>;
    reconcileFlowSchemaStatuses(): Promise<void>;
  };
  const internal = apf as unknown as StatusInternals;
  try {
    internal.pendingFlowSchemaStatuses.add("missing");
    internal.flowSchemaStatusWrites.set("missing", [Date.now()]);
    const timer = setTimeout(() => undefined, 60_000);
    timer.unref();
    internal.flowSchemaStatusRetries.set("missing", timer);
    await internal.reconcileFlowSchemaStatuses();
    assert.equal(internal.pendingFlowSchemaStatuses.has("missing"), false);
    assert.equal(internal.flowSchemaStatusWrites.has("missing"), false);
    assert.equal(internal.flowSchemaStatusRetries.has("missing"), false);
  } finally {
    await apf.close();
    await store.close();
  }
});

test("status reconciliation delays writes beyond its per-schema limit", async () => {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const schemas = registry.getByPlural("flowschemas", "flowcontrol.apiserver.k8s.io", "v1");
  assert.ok(schemas);
  await store.create(schemas, { apiVersion: "flowcontrol.apiserver.k8s.io/v1", kind: "FlowSchema",
    metadata: { name: "busy-flow", uid: "busy-flow" }, spec: { priorityLevelConfiguration: { name: "missing" } } });
  const apf = new ApiPriorityAndFairness(store, registry);
  type StatusInternals = {
    pendingFlowSchemaStatuses: Set<string>;
    flowSchemaStatusWrites: Map<string, number[]>;
    flowSchemaStatusRetries: Map<string, ReturnType<typeof setTimeout>>;
    reconcileFlowSchemaStatuses(): Promise<void>;
  };
  const internal = apf as unknown as StatusInternals;
  try {
    internal.pendingFlowSchemaStatuses.add("busy-flow");
    internal.flowSchemaStatusWrites.set("busy-flow", Array.from({ length: 6 }, () => Date.now()));
    await internal.reconcileFlowSchemaStatuses();
    assert.equal(internal.flowSchemaStatusRetries.has("busy-flow"), true);
  } finally {
    await apf.close();
    await store.close();
  }
});

test("status reconciliation clears pending names when its resource is unavailable", async () => {
  const registry = { getByPlural: () => undefined } as unknown as ResourceRegistry;
  const store = new MemoryObjectStore();
  const apf = new ApiPriorityAndFairness(store, registry);
  const internal = apf as unknown as {
    pendingFlowSchemaStatuses: Set<string>;
    reconcileFlowSchemaStatuses(): Promise<void>;
  };
  try {
    internal.pendingFlowSchemaStatuses.add("pending");
    await internal.reconcileFlowSchemaStatuses();
    assert.equal(internal.pendingFlowSchemaStatuses.size, 0);
  } finally {
    await apf.close();
    await store.close();
  }
});
