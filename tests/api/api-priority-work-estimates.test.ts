import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import type { AuthorizationAttributes } from "../../src/auth/rbac-authorizer.js";
import { ApiPriorityAndFairness } from "../../src/server/api-priority-and-fairness.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

interface WorkEstimate {
  initialSeats: number;
  finalSeats: number;
  additionalLatencyMs: number;
}

function fixture(sizeBasedListCostEstimate: boolean) {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const apf = new ApiPriorityAndFairness(store, registry, { sizeBasedListCostEstimate });
  const internal = apf as unknown as {
    estimateWork(state: { nominalSeats: number }, level: KubernetesObject, attributes: AuthorizationAttributes, url?: URL): Promise<WorkEstimate>;
  };
  const level: KubernetesObject = { apiVersion: "flowcontrol.apiserver.k8s.io/v1", kind: "PriorityLevelConfiguration",
    metadata: { name: "limited" }, spec: { type: "Limited", limited: { limitResponse: { type: "Reject" } } } };
  const attributes: AuthorizationAttributes = { verb: "list", group: "", resource: "pods", namespace: "ns" };
  const estimate = (query = "", changes: Partial<AuthorizationAttributes> = {}, path = "/api/v1/namespaces/ns/pods") =>
    internal.estimateWork({ nominalSeats: 100 }, level, { ...attributes, ...changes }, new URL("http://localhost" + path + query));
  return { store, apf, estimate };
}

const seats = (initialSeats: number): WorkEstimate => ({ initialSeats, finalSeats: 0, additionalLatencyMs: 0 });

test("size-based list estimates account for cache, storage, selectors and missing measurements", async (context) => {
  const f = fixture(true);
  context.mock.method(f.store, "count", async () => 750);
  const average = context.mock.method(f.store, "estimatedAverageObjectSize", async () => 12_000);
  try {
    assert.deepEqual(await f.estimate(), seats(90));
    assert.deepEqual(await f.estimate("", {}, "/pods"), seats(90));
    assert.deepEqual(await f.estimate("", { group: "apps", resource: "deployments" }, "/apis/apps/v1/deployments"), seats(90));
    assert.deepEqual(await f.estimate("?limit=20&resourceVersion=10&resourceVersionMatch=Exact"), seats(3));
    assert.deepEqual(await f.estimate("?limit=20&resourceVersion=10&resourceVersionMatch=Exact&labelSelector=app%3Dweb"), seats(90));
    assert.deepEqual(await f.estimate("?limit=20&continue=token&fieldSelector=metadata.name%3Dweb"), seats(90));
    assert.deepEqual(await f.estimate("?limit=20&labelSelector=app%3Dweb"), seats(90));
    assert.deepEqual(await f.estimate("?limit=20", { name: "web" }), seats(1));
    assert.deepEqual(await f.estimate("?limit=-1"), seats(100));
    assert.deepEqual(await f.estimate("?resourceVersionMatch=Unknown"), seats(100));
    assert.deepEqual(await f.estimate("?sendInitialEvents=false", { verb: "watch" }), seats(1));
    assert.deepEqual(await f.estimate("?resourceVersion=10", { verb: "watch" }), seats(1));
    assert.deepEqual(await f.estimate("?sendInitialEvents=true", { verb: "watch" }), seats(90));
    assert.deepEqual(await f.estimate("", { resource: "unknown" }), seats(1));
    average.mock.mockImplementation(async () => 0);
    assert.deepEqual(await f.estimate("?limit=20&continue=token"), seats(100));
    average.mock.mockImplementation(async () => { throw new Error("measurement unavailable"); });
    assert.deepEqual(await f.estimate(), seats(100));
  } finally { await f.apf.close(); await f.store.close(); }
});

test("legacy list estimates and mutation watch costs follow their separate limits", async (context) => {
  const f = fixture(false);
  const count = context.mock.method(f.store, "count", async () => 750);
  try {
    assert.deepEqual(await f.estimate(), seats(8));
    assert.deepEqual(await f.estimate("?limit=20&resourceVersion=10"), seats(1));
    assert.deepEqual(await f.estimate("?limit=20&resourceVersion=10&labelSelector=app%3Dweb"), seats(8));
    assert.deepEqual(await f.estimate("?limit=20&resourceVersionMatch=NotOlderThan"), seats(8));
    assert.deepEqual(await f.estimate("", { name: "web" }), seats(1));
    assert.deepEqual(await f.estimate("?limit=999999999999999999999"), seats(8));
    count.mock.mockImplementation(async () => { throw new Error("store unavailable"); });
    assert.deepEqual(await f.estimate(), seats(10));
    assert.deepEqual(await f.estimate("", { resource: undefined, verb: "create" }), seats(1));

    const exactNameWatches = Array.from({ length: 10 }, () => f.apf.registerWatch("", "pods", undefined, "web", undefined));
    assert.deepEqual(await f.estimate("", { verb: "update", namespace: undefined, name: "web" }), {
      initialSeats: 1, finalSeats: 1, additionalLatencyMs: 5,
    });
    for (const release of exactNameWatches) release();

    const unregister = Array.from({ length: 110 }, (_, index) => f.apf.registerWatch("", "pods", index < 90 ? undefined : "ns", undefined, undefined));
    assert.deepEqual(await f.estimate("", { verb: "create" }), { initialSeats: 1, finalSeats: 10, additionalLatencyMs: 5.5 });
    assert.deepEqual(await f.estimate("", { verb: "create", resource: "serviceaccounts", subresource: "token" }), seats(1));
    for (const release of unregister) release();
    assert.deepEqual(await f.estimate("", { verb: "create" }), seats(1));
  } finally { await f.apf.close(); await f.store.close(); }
});
