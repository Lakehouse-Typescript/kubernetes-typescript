import assert from "node:assert/strict";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import { SchedulingBackoff } from "../../../src/scheduler/scheduling-backoff.js";
import { schedulingEventMayHelp, type SchedulingFailureContext } from "../../../src/scheduler/scheduling-queue-hints.js";
import type { StoreChange } from "../../../src/storage/object-store.js";

const pod = (name: string, spec: Record<string, unknown> = {}, status: Record<string, unknown> = {}): KubernetesObject =>
  ({ apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "default", uid: name }, spec, status });
const context = (name: string, ...plugins: string[]): SchedulingFailureContext => ({ pod: pod(name), plugins: new Set(plugins) });
const modified = (previous: KubernetesObject, object: KubernetesObject): StoreChange => ({ type: "MODIFIED", revision: "2", previous, object });
const deleted = (object: KubernetesObject): StoreChange => ({ type: "DELETED", revision: "3", object, previous: object });
const added = (object: KubernetesObject): StoreChange => ({ type: "ADDED", revision: "1", object });

test("only a Pod that leaves room wakes a Pod that needs room", () => {
  const fit = context("waiting", "NodeResourcesFit"), affinity = context("waiting", "InterPodAffinity");
  const pending = pod("other"), bound = pod("other", { nodeName: "a" });
  const nominated = pod("other", {}, { nominatedNodeName: "a" });
  const sized = (cpu: string): KubernetesObject => pod("other", { nodeName: "a", containers: [{ name: "app", resources: { requests: { cpu } } }] });
  const labelled = { ...bound, metadata: { ...bound.metadata, labels: { app: "web" } } };
  const cases: Array<[string, StoreChange, boolean, boolean]> = [
    ["bound", modified(pending, bound), false, true],
    ["created on a node", added(bound), false, true],
    ["nominated", modified(pending, nominated), false, true],
    ["bound to its nominated node", modified(nominated, bound), false, true],
    ["bound to another node than nominated", modified(nominated, pod("other", { nodeName: "b" })), true, true],
    ["nomination withdrawn", modified(nominated, pending), true, true],
    ["relabelled", modified(bound, labelled), false, true],
    ["finished", modified(bound, pod("other", { nodeName: "a" }, { phase: "Succeeded" })), true, true],
    ["resized", modified(sized("2"), sized("1")), true, true],
    ["deleted", deleted(bound), true, true],
    ["deleted before it was bound", deleted(pending), false, false],
    ["changed since an unknown version", { type: "MODIFIED", revision: "2", object: bound }, true, true],
  ];
  for (const [name, change, helpsFit, helpsAffinity] of cases) {
    assert.equal(schedulingEventMayHelp(fit, "pods", change), helpsFit, name);
    assert.equal(schedulingEventMayHelp(affinity, "pods", change), helpsAffinity, name);
  }
});

test("a nomination, a disruption budget and a priority class do not wake a Pod", () => {
  const waiting = context("waiting", "NodeResourcesFit");
  assert.equal(schedulingEventMayHelp(waiting, "pods", modified(pod("waiting"), pod("waiting", {}, { nominatedNodeName: "a" }))), false);
  assert.equal(schedulingEventMayHelp(waiting, "pods", modified(pod("waiting"), pod("waiting", { priority: 1 }, { nominatedNodeName: "a" }))), true);
  for (const resource of ["poddisruptionbudgets", "priorityclasses", "podgroups"]) {
    assert.equal(schedulingEventMayHelp(waiting, resource, modified(pod("x"), pod("x", { changed: true }))), false, resource);
  }
  assert.equal(schedulingEventMayHelp({ ...waiting, groupKeys: new Set(["default/x"]) }, "podgroups", added(pod("x"))), true);
  assert.equal(schedulingEventMayHelp(context("waiting", "CustomPlugin"), "poddisruptionbudgets", added(pod("x"))), true);
});

test("an event during an attempt wakes the Pod only when it can help", (testContext) => {
  testContext.mock.timers.enable({ apis: ["setTimeout", "Date"], now: 1_000 });
  let wakes = 0;
  const backoff = new SchedulingBackoff(20, 50, () => { wakes++; });
  try {
    const first = backoff.begin("first"), second = backoff.begin("second"), third = backoff.begin("third");
    backoff.notify("pods", modified(pod("other"), pod("other", { nodeName: "a" })));
    backoff.fail("first", first, false, context("first", "NodeResourcesFit"));
    testContext.mock.timers.tick(100);
    assert.equal(backoff.ready("first"), false);
    backoff.fail("second", second, false, context("second", "PodTopologySpread"));
    testContext.mock.timers.tick(20);
    assert.equal(backoff.ready("second"), true);
    // More events than the queue remembers: nobody knows what the attempt missed.
    for (let index = 0; index < 1_000; index++) backoff.notify("pods", modified(pod("other"), pod("other", { nodeName: "a" })));
    backoff.fail("third", third, false, context("third", "NodeResourcesFit"));
    testContext.mock.timers.tick(20);
    assert.equal(backoff.ready("third"), true);
    // A lost watch may have hidden an event from an attempt under way.
    const fourth = backoff.begin("fourth");
    backoff.reconnect();
    backoff.fail("fourth", fourth, false, context("fourth", "NodeResourcesFit"));
    testContext.mock.timers.tick(20);
    assert.equal(backoff.ready("fourth"), true);
    assert.ok(wakes > 0);
  } finally { backoff.close(); }
});

test("one event wakes every Pod that waits for it and no other", (testContext) => {
  testContext.mock.timers.enable({ apis: ["setTimeout", "Date"], now: 1_000 });
  const backoff = new SchedulingBackoff(20, 50, () => {});
  try {
    for (let index = 0; index < 20; index++) {
      backoff.fail("fit-" + index, backoff.begin("fit-" + index), false, context("fit-" + index, "NodeResourcesFit", "TaintToleration"));
      backoff.fail("claim-" + index, backoff.begin("claim-" + index), false, context("claim-" + index, "VolumeBinding"));
    }
    testContext.mock.timers.tick(50);
    backoff.notify("pods", deleted(pod("other", { nodeName: "a" })));
    for (let index = 0; index < 20; index++) {
      assert.equal(backoff.ready("fit-" + index), true);
      assert.equal(backoff.ready("claim-" + index), false);
    }
    // The change of a waiting Pod itself concerns that Pod alone.
    backoff.notify("pods", modified(pod("claim-3"), pod("claim-3", { priority: 2 })));
    assert.deepEqual(Array.from({ length: 20 }, (_, index) => index).filter((index) => backoff.ready("claim-" + index)), [3]);
    backoff.notify("persistentvolumeclaims", added(pod("data")));
    assert.equal(backoff.ready("claim-4"), true);
  } finally { backoff.close(); }
});
