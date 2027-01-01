import assert from "node:assert/strict";
import test from "node:test";
import { NamespacedReconcileQueue } from "../../../src/cluster/namespaced-reconcile-queue.js";
import { ApiError } from "../../../src/api/errors.js";
import type { StoreChange } from "../../../src/storage/object-store.js";

test("a synchronous requeue waits for the current reconciliation", async () => {
  const stop = new AbortController();
  let calls = 0;
  let active = 0;
  let maximumActive = 0;
  const queue = new NamespacedReconcileQueue(stop.signal, async () => {
    active += 1;
    maximumActive = Math.max(maximumActive, active);
    calls += 1;
    if (calls === 1) void queue.request("default");
    await Promise.resolve();
    active -= 1;
  }, (error) => { throw error; });
  await queue.request("default");
  assert.equal(calls, 2);
  assert.equal(maximumActive, 1);
});

test("a continuously requeued controller yields to cancellation", async () => {
  const stop = new AbortController();
  let reconciliations = 0;
  const queue = new NamespacedReconcileQueue(stop.signal, async () => {
    await Promise.resolve();
    reconciliations += 1;
    if (reconciliations < 1_000) void queue.request("default");
  }, (error) => { throw error; });
  setImmediate(() => stop.abort());
  await queue.request("default");
  assert.ok(reconciliations > 0 && reconciliations < 1_000);
});

test("conflicts retry quietly while other errors are reported", { timeout: 5000 }, async () => {
  const stop = new AbortController();
  const reported: unknown[] = [];
  const failure = new Error("reconciliation failed");
  let calls = 0;
  const queue = new NamespacedReconcileQueue(stop.signal, async () => {
    calls += 1;
    if (calls === 1) throw new ApiError("Conflict", "object changed");
    if (calls === 2) throw failure;
  }, (error) => reported.push(error));
  try {
    await queue.request("default");
    assert.equal(calls, 3);
    assert.deepEqual(reported, [failure]);
  } finally {
    stop.abort();
  }
});

test("queue survives a throwing error callback", async (context) => {
  const stop = new AbortController();
  const logged: unknown[][] = [];
  context.mock.method(console, "error", (...args: unknown[]) => { logged.push(args); });
  const queue = new NamespacedReconcileQueue(stop.signal, async () => { throw new Error("reconciliation failed"); }, () => {
    stop.abort();
    throw new Error("error callback failed");
  });

  await queue.request("default");

  assert.equal(logged.length, 1);
  assert.equal(logged[0]?.[0], "controller error handler failed");
  assert.match(String(logged[0]?.[1]), /error callback failed/);
});

test("queue collects namespaces from initial and individual watch changes", async () => {
  const stop = new AbortController();
  const reconciled: Array<string | undefined> = [];
  const queue = new NamespacedReconcileQueue(stop.signal, async (namespace) => { reconciled.push(namespace); }, () => {});
  const change = (namespace: string | undefined, name: string): StoreChange => ({
    type: "ADDED", revision: name, object: { apiVersion: "v1", kind: "ConfigMap", metadata: { name, namespace } },
  });

  queue.requestInitial([change("default", "one"), change("kube-system", "two")]);
  queue.requestChange(change(undefined, "cluster-scoped"));
  await queue.settled();

  assert.deepEqual(reconciled, [undefined]);
});

test("queue ignores requests after cancellation", async () => {
  const stop = new AbortController();
  stop.abort();
  const reconciled: Array<string | undefined> = [];
  const queue = new NamespacedReconcileQueue(stop.signal, async (namespace) => { reconciled.push(namespace); }, () => {});
  await queue.request("default");
  assert.deepEqual(reconciled, []);
});

test("targeted changes coalesce and full requests take precedence in either order", async () => {
  const stop = new AbortController();
  const passes: unknown[] = [];
  const queue = new NamespacedReconcileQueue(stop.signal, async (namespace, targets) => {
    passes.push([namespace, targets && [...targets]]);
  }, (error) => { throw error; });
  void queue.request("one", "a");
  void queue.request("one", "a");
  void queue.request("one", "b");
  void queue.request("two", "c");
  void queue.request("two");
  void queue.request("three");
  await queue.request("three", "d");
  assert.deepEqual(passes, [["one", ["a", "b"]], ["two", undefined], ["three", undefined]]);
  stop.abort();
});

test("a full pass preserves changes received while a namespace is backing off", async () => {
  const versions: number[] = [];
  let version = 1;
  const queue = new NamespacedReconcileQueue(new AbortController().signal, async (namespace) => {
    versions.push(version);
    if (versions.length === 1) throw new Error("retry");
    if (namespace === undefined) {
      version++;
      void queue.request("a");
    }
  }, () => { void queue.request(); });
  await queue.request("a");
  assert.deepEqual(versions, [1, 1, 2]);
});
