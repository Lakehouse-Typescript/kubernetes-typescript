import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { records } from "../../../src/api/json.js";
import { ResourceRegistry } from "../../../src/api/resources.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";
import { evictPod } from "../../../src/server/pod-eviction.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

async function evictionFixture(options: {
  includePod?: boolean;
  phase?: string;
  ready?: boolean;
  deleting?: boolean;
  omitPodStatus?: boolean;
  budgetCount?: number;
  budgetSelector?: unknown;
  unhealthyPodEvictionPolicy?: string;
  currentHealthy?: number;
  desiredHealthy?: number;
  omitBudgetStatus?: boolean;
} = {}) {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const pods = registry.getByPlural("pods")!, budgets = registry.getByPlural("poddisruptionbudgets", "policy", "v1")!;
  const calls = { consumed: 0, deleted: 0, accepted: 0, deleteOptions: [] as Record<string, unknown>[], dryRun: [] as boolean[] };
  if (options.includePod !== false) {
    await store.create(pods, {
      apiVersion: "v1", kind: "Pod", metadata: {
        name: "web", namespace: "ns", labels: { app: "web" },
        ...(options.deleting ? { deletionTimestamp: "2026-01-01T00:00:00Z" } : {}),
      },
      ...(options.omitPodStatus ? {} : { status: {
        phase: options.phase ?? "Running",
        conditions: options.ready === false ? [] : [{ type: "Ready", status: "True" }],
      } }),
    });
  }
  for (let index = 0; index < (options.budgetCount ?? 0); index += 1) {
    await store.create(budgets, {
      apiVersion: "policy/v1", kind: "PodDisruptionBudget", metadata: { name: "budget-" + index, namespace: "ns" },
      spec: {
        selector: options.budgetSelector ?? { matchLabels: { app: "web" } },
        ...(options.unhealthyPodEvictionPolicy === undefined ? {} : { unhealthyPodEvictionPolicy: options.unhealthyPodEvictionPolicy }),
      },
      ...(options.omitBudgetStatus ? {} : { status: {
        currentHealthy: options.currentHealthy ?? 1, desiredHealthy: options.desiredHealthy ?? 1,
      } }),
    });
  }
  const evictionOptions: Parameters<typeof evictPod>[0] = {
    request: {} as never,
    response: {} as never,
    url: new URL("http://example.test/api/v1/namespaces/ns/pods/web/eviction"),
    route: { resource: pods, group: "", version: "v1", namespace: "ns", name: "web", subresource: "eviction" },
    user: { username: "test-user", groups: [] },
    dryRun: false,
    fieldValidation: "Strict",
    admissionWarnings: [],
    store,
    registry,
    readBody: async () => ({ apiVersion: "policy/v1", kind: "Eviction", metadata: { name: "web" } }),
    runAdmissionWebhooks: async (_configuration, _resource, _route, _operation, object) => object,
    runValidatingAdmissionPolicies: async () => {},
    consumeDisruptionBudget: async () => { calls.consumed += 1; },
    validateDeletePreconditions: () => {},
    deletionPropagationPolicy: () => undefined,
    requestStoredDeletion: async (_resource, _namespace, _name, _pod, deleteOptions, _policy, dryRun) => {
      calls.deleted += 1;
      calls.deleteOptions.push(deleteOptions as Record<string, unknown>);
      calls.dryRun.push(dryRun);
    },
    sendAccepted: () => { calls.accepted += 1; },
  };
  return { registry, store, pods, budgets, options: evictionOptions, calls, close: () => store.close() };
}

test("evictions respect budget freshness, invalid counts and dry runs", { timeout: 20_000 }, async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const pods = registry.getByPlural("pods")!, budgets = registry.getByPlural("poddisruptionbudgets", "policy", "v1")!;
  const cases = [
    { name: "stale", status: { observedGeneration: 1, disruptionsAllowed: 1 }, expected: 429 },
    { name: "negative", status: { observedGeneration: 2, disruptionsAllowed: -1 }, expected: 403 },
    { name: "pending", status: { observedGeneration: 2, disruptionsAllowed: 1,
      disruptedPods: Object.fromEntries(Array.from({ length: 2_001 }, (_, index) => [`pod-${index}`, "2020-01-01T00:00:00Z"])) }, expected: 403 },
    { name: "dry-run", status: { observedGeneration: 2, disruptionsAllowed: 1, disruptedPods: {} }, expected: 201 },
  ];
  for (const item of cases) {
    await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: item.name, namespace: "default", labels: { app: item.name } },
      spec: { nodeName: "node", terminationGracePeriodSeconds: 0 },
      status: { phase: "Running", conditions: [{ type: "Ready", status: "True" }] } });
    await store.create(budgets, { apiVersion: "policy/v1", kind: "PodDisruptionBudget",
      metadata: { name: item.name, namespace: "default", generation: 2 },
      spec: { minAvailable: 1, selector: { matchLabels: { app: item.name } } }, status: item.status });
  }
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, bearerToken: "test" });
  await server.listen();
  const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
  try {
    for (const item of cases) {
      const response = await fetch(`http://127.0.0.1:${port}/api/v1/namespaces/default/pods/${item.name}/eviction`, {
        method: "POST", headers: { authorization: "Bearer test", "content-type": "application/json" },
        body: JSON.stringify({ apiVersion: "policy/v1", kind: "Eviction", metadata: { name: item.name },
          ...(item.name === "dry-run" ? { deleteOptions: { dryRun: ["All"] } } : {}) }),
      });
      assert.equal(response.status, item.expected, await response.text());
      assert.ok(await store.get(pods, "default", item.name));
      assert.deepEqual((await store.get(budgets, "default", item.name))?.status, item.status);
    }
  } finally { await server.close(); await store.close(); }
});

test("eviction requests validate the route, body and matching dry-run options", async () => {
  const f = await evictionFixture();
  try {
    const invoke = (overrides: Partial<Parameters<typeof evictPod>[0]> = {}) => evictPod({ ...f.options, ...overrides });
    await assert.rejects(invoke({ route: { ...f.options.route, resource: undefined } }), /requires a namespaced Pod path/);
    await assert.rejects(invoke({ route: { ...f.options.route, resource: f.registry.getByPlural("nodes")! } }), /requires a namespaced Pod path/);
    await assert.rejects(invoke({ route: { ...f.options.route, namespace: undefined } }), /requires a namespaced Pod path/);
    await assert.rejects(invoke({ route: { ...f.options.route, name: undefined } }), /requires a namespaced Pod path/);
    await assert.rejects(invoke({ readBody: async () => ({ apiVersion: "policy/v1", kind: "Eviction", metadata: { name: "other" } }) }),
      /metadata.name must match/);
    await assert.rejects(invoke({ readBody: async () => ({ apiVersion: "policy/v1", kind: "Pod", metadata: { name: "web" } }) }),
      /request body must be a policy\/v1 Eviction/);
    await assert.rejects(invoke({ readBody: async () => ({ apiVersion: "policy/v1", kind: "Eviction",
      metadata: { name: "web", namespace: "other" } }) }), /metadata.namespace must match/);
    const invalidQuery = new URL(f.options.url);
    invalidQuery.searchParams.set("dryRun", "invalid");
    await assert.rejects(invoke({ url: invalidQuery }), /dryRun query parameters must contain only All/);
    await assert.rejects(invoke({ readBody: async () => ({ apiVersion: "policy/v1", kind: "Eviction", metadata: { name: "web" },
      deleteOptions: { dryRun: ["invalid"] } }) }), /deleteOptions.dryRun must contain only All/);
    const queryDryRun = new URL(f.options.url);
    queryDryRun.searchParams.set("dryRun", "All");
    await assert.rejects(invoke({ url: queryDryRun, readBody: async () => ({ apiVersion: "policy/v1", kind: "Eviction",
      metadata: { name: "web" }, deleteOptions: { dryRun: ["All", "All"] } }) }), /Non-matching dry-run options/);
  } finally { await f.close(); }
});

test("eviction admission failures and forbidden delete options are reported", async () => {
  const f = await evictionFixture();
  try {
    const removedByMutation: Parameters<typeof evictPod>[0] = {
      ...f.options,
      runAdmissionWebhooks: async (configuration, _resource, _route, _operation, object) =>
        configuration === "mutatingwebhookconfigurations" ? undefined : object,
    };
    await assert.rejects(evictPod(removedByMutation), /admission removed the eviction request/);

    const removedByValidation: Parameters<typeof evictPod>[0] = {
      ...f.options,
      runAdmissionWebhooks: async (configuration, _resource, _route, _operation, object) =>
        configuration === "validatingwebhookconfigurations" ? undefined : object,
    };
    await assert.rejects(evictPod(removedByValidation), /admission removed the eviction request/);

    const invalidResponse: Parameters<typeof evictPod>[0] = {
      ...f.options,
      runAdmissionWebhooks: async (configuration, _resource, _route, _operation, object) =>
        configuration === "validatingwebhookconfigurations" ? { ...object!, kind: "Pod" } : object,
    };
    await assert.rejects(evictPod(invalidResponse), /admission returned an invalid Eviction/);

    const queryDryRun = new URL(f.options.url);
    queryDryRun.searchParams.set("dryRun", "All");
    const changedDryRun: Parameters<typeof evictPod>[0] = {
      ...f.options,
      url: queryDryRun,
      readBody: async () => ({ apiVersion: "policy/v1", kind: "Eviction", metadata: { name: "web" },
        deleteOptions: { dryRun: ["All"] } }),
      runAdmissionWebhooks: async (configuration, _resource, _route, _operation, object) =>
        configuration === "mutatingwebhookconfigurations"
          ? { ...object!, deleteOptions: { dryRun: ["All", "All"] } } : object,
    };
    await assert.rejects(evictPod(changedDryRun), /Non-matching dry-run options/);

    const forbiddenOption: Parameters<typeof evictPod>[0] = {
      ...f.options,
      runAdmissionWebhooks: async (configuration, _resource, _route, _operation, object) =>
        configuration === "mutatingwebhookconfigurations"
          ? { ...object!, deleteOptions: { ignoreStoreReadErrorWithClusterBreakingPotential: true } } : object,
    };
    await assert.rejects(evictPod(forbiddenOption), /can not be set for pod eviction/);
  } finally { await f.close(); }
});

test("eviction budgets distinguish terminal, unhealthy and matching selector states", async () => {
  for (const phase of ["Succeeded", "Failed", "Pending"]) {
    const f = await evictionFixture({ phase, budgetCount: 1 });
    try {
      await evictPod(f.options);
      assert.equal(f.calls.consumed, 0);
      assert.equal(f.calls.deleted, 1);
    } finally { await f.close(); }
  }

  const deleting = await evictionFixture({ deleting: true, budgetCount: 1 });
  try {
    await evictPod(deleting.options);
    assert.equal(deleting.calls.consumed, 0);
  } finally { await deleting.close(); }

  const healthy = await evictionFixture({ budgetCount: 1 });
  try {
    await evictPod(healthy.options);
    assert.equal(healthy.calls.consumed, 1);
  } finally { await healthy.close(); }

  const unhealthyAllowed = await evictionFixture({ ready: false, budgetCount: 1, unhealthyPodEvictionPolicy: "AlwaysAllow" });
  try {
    await evictPod(unhealthyAllowed.options);
    assert.equal(unhealthyAllowed.calls.consumed, 0);
    assert.equal(unhealthyAllowed.calls.deleteOptions[0]?.preconditions &&
      (unhealthyAllowed.calls.deleteOptions[0]?.preconditions as Record<string, unknown>).resourceVersion !== undefined, true);
  } finally { await unhealthyAllowed.close(); }

  const unhealthyWithinBudget = await evictionFixture({ ready: false, budgetCount: 1, currentHealthy: 1, desiredHealthy: 1 });
  try {
    await evictPod(unhealthyWithinBudget.options);
    assert.equal(unhealthyWithinBudget.calls.consumed, 0);
    assert.equal((unhealthyWithinBudget.calls.deleteOptions[0]?.preconditions as Record<string, unknown>)?.resourceVersion !== undefined, true);
  } finally { await unhealthyWithinBudget.close(); }

  const selector = await evictionFixture({ budgetCount: 1, budgetSelector: { matchLabels: { app: "web" }, matchExpressions: [
    { key: "app", operator: "In", values: ["web"] }, { key: "tier", operator: "NotIn", values: ["blocked"] },
    { key: "app", operator: "Exists" }, { key: "missing", operator: "DoesNotExist" },
  ] } });
  try {
    await evictPod(selector.options);
    assert.equal(selector.calls.consumed, 1);
  } finally { await selector.close(); }

  const nonmatching = await evictionFixture({ budgetCount: 1, budgetSelector: { matchExpressions: [
    { key: "app", operator: "Unknown", values: ["web"] },
  ] } });
  try {
    await evictPod(nonmatching.options);
    assert.equal(nonmatching.calls.consumed, 0);
  } finally { await nonmatching.close(); }

  const malformedSelector = await evictionFixture({ budgetCount: 1, budgetSelector: "not-an-object" });
  try {
    await evictPod(malformedSelector.options);
    assert.equal(malformedSelector.calls.consumed, 0);
  } finally { await malformedSelector.close(); }

  const noStatus = await evictionFixture({ omitPodStatus: true });
  try {
    await evictPod(noStatus.options);
    assert.equal(noStatus.calls.deleted, 1);
  } finally { await noStatus.close(); }

  const noBudgetStatus = await evictionFixture({ ready: false, budgetCount: 1, omitBudgetStatus: true });
  try {
    await evictPod(noBudgetStatus.options);
    assert.equal(noBudgetStatus.calls.consumed, 1);
  } finally { await noBudgetStatus.close(); }

  const missingBudgetApi = await evictionFixture();
  try {
    const originalRegistry = missingBudgetApi.registry;
    missingBudgetApi.options.registry = {
      getByPlural: (plural, apiGroup, version) => plural === "poddisruptionbudgets"
        ? undefined : originalRegistry.getByPlural(plural, apiGroup, version),
    } as ResourceRegistry;
    await assert.rejects(evictPod(missingBudgetApi.options), /PodDisruptionBudget API is not registered/);
  } finally { await missingBudgetApi.close(); }

  const missingPod = await evictionFixture({ includePod: false });
  try {
    await assert.rejects(evictPod(missingPod.options), (error: unknown) => error instanceof ApiError && error.reason === "NotFound");
  } finally { await missingPod.close(); }

  const duplicate = await evictionFixture({ budgetCount: 2 });
  try {
    await assert.rejects(evictPod(duplicate.options), /more than one PodDisruptionBudget/);
  } finally { await duplicate.close(); }
});

test("eviction deletion retries safe conflicts and reports budget-bound conflicts", async () => {
  const retry = await evictionFixture();
  try {
    let attempts = 0;
    const options: Parameters<typeof evictPod>[0] = {
      ...retry.options,
      requestStoredDeletion: async (resource, namespace, name, current, _deleteOptions, _policy, _dryRun) => {
        attempts += 1;
        if (attempts === 1) {
          await retry.store.update(resource, { ...current, metadata: { ...current.metadata, annotations: { retried: "true" } } },
            current.metadata.resourceVersion);
          throw new ApiError("Conflict", "the Pod changed during deletion");
        }
      },
    };
    await evictPod(options);
    assert.equal(attempts, 2);
    assert.equal(retry.calls.accepted, 1);
  } finally { await retry.close(); }

  const clientPrecondition = await evictionFixture();
  try {
    const options: Parameters<typeof evictPod>[0] = {
      ...clientPrecondition.options,
      readBody: async () => ({ apiVersion: "policy/v1", kind: "Eviction", metadata: { name: "web" },
        deleteOptions: { preconditions: { resourceVersion: "stale" } } }),
      requestStoredDeletion: async () => { throw new ApiError("Conflict", "the supplied resource version is stale"); },
    };
    await assert.rejects(evictPod(options), (error: unknown) => error instanceof ApiError && error.reason === "Conflict");
  } finally { await clientPrecondition.close(); }

  const pending = await evictionFixture({ phase: "Pending" });
  try {
    const options: Parameters<typeof evictPod>[0] = {
      ...pending.options,
      requestStoredDeletion: async () => { throw new ApiError("Conflict", "the Pod changed during deletion"); },
    };
    await assert.rejects(evictPod(options), (error: unknown) => error instanceof ApiError && error.reason === "Conflict");
  } finally { await pending.close(); }

  const namedBudgetBound = await evictionFixture({ ready: false, budgetCount: 1, unhealthyPodEvictionPolicy: "AlwaysAllow" });
  try {
    const options: Parameters<typeof evictPod>[0] = {
      ...namedBudgetBound.options,
      requestStoredDeletion: async () => { throw new ApiError("Conflict", "the Pod changed after the budget check"); },
    };
    await assert.rejects(evictPod(options), (error: unknown) => error instanceof ApiError &&
      error.reason === "TooManyRequests" && error.details.retryAfterSeconds === 10 &&
      error.details.causes?.[0]?.message === "The disruption budget budget-0 is still being processed by the server.");
  } finally { await namedBudgetBound.close(); }

  const replacedCondition = await evictionFixture();
  try {
    const pod = (await replacedCondition.store.get(replacedCondition.pods, "ns", "web"))!;
    await replacedCondition.store.update(replacedCondition.pods, { ...pod, status: { ...pod.status,
      conditions: [...records(pod.status?.conditions), { type: "DisruptionTarget", status: "False", reason: "Previous" }] } },
    pod.metadata.resourceVersion);
    await evictPod(replacedCondition.options);
    const latest = await replacedCondition.store.get(replacedCondition.pods, "ns", "web");
    const disruption = records(latest?.status?.conditions).find((entry) => entry.type === "DisruptionTarget");
    assert.equal(disruption?.status, "True");
    assert.equal(disruption?.reason, "EvictionByEvictionAPI");
  } finally { await replacedCondition.close(); }
});
