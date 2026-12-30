import assert from "node:assert/strict";
import test from "node:test";
import { NamespacedReconcileQueue } from "../../../src/cluster/namespaced-reconcile-queue.js";

test("a failed global reconciliation requeues all namespaces before cancellation", async () => {
  const stop = new AbortController();
  const reconciled: Array<string | undefined> = [];
  const errors: unknown[] = [];
  const queue = new NamespacedReconcileQueue(stop.signal, async (namespace) => {
    reconciled.push(namespace);
    stop.abort();
    throw new Error("global reconciliation failed");
  }, (error) => errors.push(error));

  await queue.request();

  assert.deepEqual(reconciled, [undefined]);
  assert.equal(errors.length, 1);
  assert.match(String(errors[0]), /global reconciliation failed/);
});
