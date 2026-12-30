import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../src/api/errors.js";
import { normalizeObject, ResourceRegistry } from "../../src/api/resources.js";
import { taintInteger, toleratesTaint } from "../../src/api/taint-toleration.js";
import { noExecuteTolerationSeconds } from "../../src/cluster/taint-eviction-controller.js";
import { DefaultScheduler } from "../../src/scheduler/default-scheduler.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

test("numeric taint comparisons use canonical signed 64-bit values and require the gate", () => {
  assert.equal(taintInteger("-9223372036854775808"), -(1n << 63n));
  for (const value of ["01", "+1", "-0", "9223372036854775808", "1.2"]) assert.equal(taintInteger(value), undefined);
  const taint = { key: "load", value: "12", effect: "NoExecute" };
  const tolerance = { key: "load", value: "10", operator: "Gt", effect: "NoExecute" };
  assert.equal(toleratesTaint(tolerance, taint), false);
  assert.equal(toleratesTaint(tolerance, taint, true), true);
  assert.equal(toleratesTaint({ key: "load" }, { key: "load" }), true);
  assert.equal(toleratesTaint({ ...tolerance, operator: "Lt" }, taint, true), false);
  assert.equal(toleratesTaint(tolerance, { ...taint, value: "012" }, true), false);
});

test("admission gates comparison tolerations in Pods and RuntimeClasses", () => {
  const off = new ResourceRegistry(), on = new ResourceRegistry(undefined, { taintTolerationComparisonOperators: true });
  const tolerations = [{ key: "load", operator: "Lt", value: "20", effect: "NoExecute" }];
  const input = { metadata: { name: "p" }, spec: { containers: [{ name: "c", image: "example" }], tolerations } };
  assert.throws(() => normalizeObject(input, off.getByPlural("pods")!, "default"), ApiError);
  normalizeObject(input, on.getByPlural("pods")!, "default");
  assert.throws(() => normalizeObject({ ...input, spec: { ...input.spec, tolerations: [{ ...tolerations[0], value: "020" }] } },
    on.getByPlural("pods")!, "default"), ApiError);
  const runtime = { metadata: { name: "runtime" }, handler: "runc", scheduling: { tolerations } };
  assert.throws(() => normalizeObject(runtime, off.getByPlural("runtimeclasses", "node.k8s.io")!, undefined), ApiError);
  normalizeObject(runtime, on.getByPlural("runtimeclasses", "node.k8s.io")!, undefined);
  const pod = normalizeObject(input, on.getByPlural("pods")!, "default");
  const node = { apiVersion: "v1", kind: "Node", metadata: { name: "n" },
    spec: { taints: [{ key: "load", value: "12", effect: "NoExecute" }] } };
  assert.equal(noExecuteTolerationSeconds(pod, node, true), Infinity);
  assert.equal(noExecuteTolerationSeconds(pod, node, false), 0);
});

test("scheduler respects comparison tolerations when enabled", async () => {
  const registry = new ResourceRegistry(undefined, { taintTolerationComparisonOperators: true });
  const store = new MemoryObjectStore(), nodes = registry.getByPlural("nodes")!, pods = registry.getByPlural("pods")!;
  await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "n" },
    spec: { taints: [{ key: "load", value: "12", effect: "NoSchedule" }] },
    status: { allocatable: { cpu: "4", memory: "8Gi", pods: "100" }, conditions: [{ type: "Ready", status: "True" }] } });
  await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "p", namespace: "default" },
    spec: { containers: [{ name: "c", image: "example" }], tolerations: [{ key: "load", operator: "Gt", value: "10" }] } });
  const stop = new AbortController(), running = new DefaultScheduler(store, registry).run(stop.signal);
  try {
    const deadline = Date.now() + 4_000;
    while ((await store.get(pods, "default", "p"))?.spec?.nodeName !== "n") {
      if (Date.now() > deadline) assert.fail("scheduler did not bind the Pod");
      await new Promise<void>((resolve) => setTimeout(resolve, 10));
    }
  } finally { stop.abort(); await running; }
});
