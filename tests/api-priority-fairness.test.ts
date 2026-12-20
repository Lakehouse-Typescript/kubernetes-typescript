import assert from "node:assert/strict";
import test from "node:test";
import { setImmediate as nextTurn } from "node:timers/promises";
import { ApiError } from "../src/api/errors.js";
import { ResourceRegistry } from "../src/api/resources.js";
import {
  ApiPriorityAndFairness,
  bootstrapApiPriorityAndFairness,
  isMandatoryFlowControlObject,
  mandatoryFlowControlSpec,
} from "../src/server/api-priority-and-fairness.js";
import { MemoryObjectStore } from "../src/storage/memory-object-store.js";

async function fixture(queueWaitMs = 5_000) {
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
          apiGroups: [""], resources: ["pods"], namespaces: ["*"] }],
      }] } });
  const limited = (response: Record<string, unknown>) => ({ type: "Limited", limited: { nominalConcurrencyShares: 100,
    lendablePercent: 0, borrowingLimitPercent: 0, limitResponse: response } });
  await level("queued", limited({ type: "Queue", queuing: { queues: 1, handSize: 1, queueLengthLimit: 1 } }));
  await level("reject", limited({ type: "Reject" }));
  await level("exempt", { type: "Exempt", exempt: { nominalConcurrencyShares: 0 } });
  await schema("alice-flow", "queued", "alice"); await schema("bob-flow", "reject", "bob");
  await schema("admin-flow", "exempt", "admin");
  const apf = new ApiPriorityAndFairness(store, registry, { maxRequestsInFlight: 1, maxMutatingRequestsInFlight: 0, queueWaitMs });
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
