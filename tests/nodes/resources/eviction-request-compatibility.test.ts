import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

const registry = new ResourceRegistry();
const pods = registry.getByPlural("pods")!, budgets = registry.getByPlural("poddisruptionbudgets", "policy", "v1")!;

// Changes the Pod right after the eviction request has read it for the first time.
class RacingStore extends MemoryObjectStore {
  change: ((pod: KubernetesObject) => KubernetesObject) | undefined;
  override async get(...args: Parameters<MemoryObjectStore["get"]>) {
    const object = await super.get(...args);
    const change = this.change;
    if (args[0].plural === "pods" && object !== undefined && change !== undefined) {
      this.change = undefined;
      await super.update(args[0], change(structuredClone(object)), object.metadata.resourceVersion);
    }
    return object;
  }
}

async function fixture() {
  const store = new RacingStore();
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, bearerToken: "test" });
  await server.listen();
  const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
  await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "default", uid: "web-uid", labels: { app: "web" } },
    spec: { containers: [{ name: "web", image: "example" }] }, status: { phase: "Pending" } });
  const evict = async (body: Record<string, unknown> = {}) => {
    const response = await fetch(`http://127.0.0.1:${port}/api/v1/namespaces/default/pods/web/eviction`, {
      method: "POST", headers: { authorization: "Bearer test", "content-type": "application/json" },
      body: JSON.stringify({ apiVersion: "policy/v1", kind: "Eviction", metadata: { name: "web" }, ...body }),
    });
    return { code: response.status, retryAfter: response.headers.get("retry-after"),
      body: await response.json() as { reason?: string; message?: string; details?: { causes?: { reason: string; message: string }[] } } };
  };
  const budget = (disruptionsAllowed: number, status: Record<string, unknown> = {}) => store.create(budgets, { apiVersion: "policy/v1", kind: "PodDisruptionBudget",
    metadata: { name: "web", namespace: "default", generation: 1 }, spec: { minAvailable: 1, selector: { matchLabels: { app: "web" } } },
    status: { observedGeneration: 1, currentHealthy: 1 + disruptionsAllowed, desiredHealthy: 1, disruptionsAllowed, expectedPods: 2, ...status } });
  const pod = () => store.get(pods, "default", "web");
  return { store, evict, budget, pod, close: async () => { await server.close(); await store.close(); } };
}

const annotate = (pod: KubernetesObject): KubernetesObject => ({ ...pod, metadata: { ...pod.metadata, annotations: { touched: "true" } } });
const becomeReady = (pod: KubernetesObject): KubernetesObject => ({ ...pod,
  status: { phase: "Running", conditions: [{ type: "Ready", status: "True" }] } });

test("evictions accept policy/v1beta1 bodies and reject other versions", async () => {
  const f = await fixture();
  try {
    const rejected = await f.evict({ apiVersion: "policy/v2" });
    assert.equal(rejected.code, 400);
    assert.ok(await f.pod());
    const accepted = await f.evict({ apiVersion: "policy/v1beta1", deleteOptions: { gracePeriodSeconds: 0 } });
    assert.equal(accepted.code, 201, JSON.stringify(accepted.body));
    assert.equal(await f.pod(), undefined);
  } finally { await f.close(); }
});

test("evicting a Pending Pod retries after an unrelated change", async () => {
  const f = await fixture();
  try {
    await f.budget(0);
    f.store.change = annotate;
    const result = await f.evict();
    assert.equal(result.code, 201, JSON.stringify(result.body));
    assert.equal(await f.pod(), undefined);
  } finally { await f.close(); }
});

test("evicting a Pending Pod that becomes ready checks its disruption budget", async (context) => {
  for (const allowed of [0, 1]) await context.test(`${allowed} disruptions allowed`, async () => {
    const f = await fixture();
    try {
      await f.budget(allowed);
      f.store.change = becomeReady;
      const result = await f.evict();
      assert.equal(result.code, allowed === 0 ? 429 : 201, JSON.stringify(result.body));
      assert.equal(await f.pod() === undefined, allowed === 1);
      assert.equal((await f.store.get(budgets, "default", "web"))?.status?.disruptionsAllowed, 0);
    } finally { await f.close(); }
  });
});

test("failed preconditions of a Pending Pod are reported as conflicts", async () => {
  const f = await fixture();
  try {
    for (const preconditions of [{ uid: "another-uid" }, { resourceVersion: "0" }]) {
      const result = await f.evict({ deleteOptions: { preconditions } });
      assert.equal(result.code, 409, JSON.stringify(result.body));
      assert.equal(result.body.reason, "Conflict");
    }
    f.store.change = annotate;
    const stale = await f.evict({ deleteOptions: { preconditions: { resourceVersion: (await f.pod())!.metadata.resourceVersion } } });
    assert.equal(stale.code, 409);
    assert.ok(await f.pod());
  } finally { await f.close(); }
});

test("evictions default an omitted body type", async () => {
  const f = await fixture();
  try {
    const result = await f.evict({ apiVersion: undefined, kind: undefined });
    assert.equal(result.code, 201, JSON.stringify(result.body));
  } finally { await f.close(); }
});

test("blocked evictions explain what the disruption budget is waiting for", async () => {
  const condition = (reason: string, message: string) => ({ conditions: [{ type: "DisruptionAllowed", status: "False", reason, message }] });
  for (const [allowed, status, code, message] of [
    [0, {}, 429, "The disruption budget web needs 1 healthy pods and has 1 currently"],
    [0, condition("SyncFailed", "daemonsets.apps does not implement the scale subresource"), 429,
      "The disruption budget web does not allow evicting pods currently because it failed sync: daemonsets.apps does not implement the scale subresource"],
    [0, { currentHealthy: 3, ...condition("InsufficientPods", "wait") }, 429,
      "The disruption budget web does not allow evicting pods currently (InsufficientPods): wait"],
    [0, { currentHealthy: 3 }, 429, "The disruption budget web does not allow evicting pods currently"],
    [-1, {}, 403, "The disruption budget web does not allow evicting pods currently: pdb disruptions allowed is negative"],
    [1, { observedGeneration: 0 }, 429, "The disruption budget web is still being processed by the server."],
  ] as const) {
    const f = await fixture();
    try {
      await f.store.update(pods, becomeReady((await f.pod())!));
      await f.budget(allowed, status);
      const result = await f.evict();
      assert.equal(result.code, code, JSON.stringify(result.body));
      assert.deepEqual(result.body.details?.causes, [{ reason: "DisruptionBudget", message }]);
      if (message.endsWith("by the server.")) assert.equal(result.retryAfter, "10");
      assert.ok(await f.pod());
    } finally { await f.close(); }
  }
});
