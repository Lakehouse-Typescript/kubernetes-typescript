import assert from "node:assert/strict";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import { podMatchesSelector, PodLabelIndex } from "../../../src/cluster/pod-label-index.js";

function pod(namespace: string, name: string, labels: Record<string, string>, version = "1"): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { namespace, name, labels, resourceVersion: version } };
}

function fixture(options: { minimumPods?: number; maxIndexes?: number; maxPostings?: number } = {}) {
  const groups = new Map<string, Map<string, KubernetesObject>>();
  let visits = 0;
  function* pods(namespace: string): Iterable<KubernetesObject> {
    for (const object of groups.get(namespace)?.values() ?? []) { visits++; yield object; }
  }
  const index = new PodLabelIndex(pods, (namespace) => groups.get(namespace)?.size ?? 0, options);
  function change(previous: KubernetesObject | undefined, current: KubernetesObject | undefined): void {
    if (previous !== undefined) groups.get(previous.metadata.namespace!)?.delete(previous.metadata.name!);
    if (current !== undefined) {
      const namespace = current.metadata.namespace!;
      let group = groups.get(namespace);
      if (group === undefined) { group = new Map(); groups.set(namespace, group); }
      group.set(current.metadata.name!, current);
    }
    index.update(previous, current);
  }
  return { groups, index, change, visits: () => visits };
}

function names(objects: KubernetesObject[]): string[] {
  return objects.map((object) => object.metadata.name!).sort();
}

test("label indexes narrow candidates and follow Pod versions, moves and deletions", () => {
  const { index, change, visits } = fixture({ minimumPods: 0 });
  const pods = Array.from({ length: 80 }, (_, i) => pod("one", `pod-${i}`, { tier: "backend", app: `app-${i % 8}` }));
  for (const object of pods) change(undefined, object);
  change(undefined, pod("two", "other", { tier: "backend", app: "app-0" }));
  const selector = { tier: "backend", app: "app-0" };
  assert.equal(index.matching("one", selector).length, 10);
  const built = visits();
  assert.equal(built, 160);
  assert.equal(index.matching("one", selector).length, 10);
  assert.equal(visits(), built);

  const updated = pod("one", "pod-0", { tier: "backend", app: "app-1" }, "2");
  change(pods[0], updated);
  const sameLabels = pod("one", "pod-8", { tier: "backend", app: "app-0" }, "2");
  change(pods[8], sameLabels);
  assert.ok(index.matching("one", selector).includes(sameLabels));
  assert.ok(!index.matching("one", selector).includes(pods[8]!));
  change(sameLabels, undefined);
  change(updated, pod("two", "moved", { tier: "backend", app: "app-0" }));
  assert.equal(index.matching("one", selector).length, 8);
  assert.deepEqual(names(index.matching("two", selector)), ["moved", "other"]);
  assert.deepEqual(index.matching("one", { app: "missing" }), []);
  assert.equal(podMatchesSelector({ app: 3 }, pods[0]!), false);
  assert.equal(podMatchesSelector(null, pods[0]!), false);
  assert.equal(podMatchesSelector({}, pods[0]!), true);
});

test("index eviction and oversized indexes preserve selector results", () => {
  const { index, change, groups } = fixture({ minimumPods: 0, maxIndexes: 2, maxPostings: 5 });
  const pods = Array.from({ length: 4 }, (_, i) => pod("ns", `p${i}`, { a: "all", b: `${i % 2}`, c: "all" }));
  for (const object of pods) change(undefined, object);
  for (const selector of [{ a: "all" }, { b: "0" }, { c: "all" }, { a: "all", b: "1" }]) {
    assert.deepEqual(names(index.matching("ns", selector)), names(pods.filter((object) => podMatchesSelector(selector, object))));
  }
  for (let i = 4; i < 8; i++) change(undefined, pod("ns", `p${i}`, { a: "all", b: "0", c: "all" }));
  assert.equal(index.matching("ns", { a: "all" }).length, 8);
  assert.equal(index.matching("ns", { a: "all" }).length, 8);
  index.clear();
  assert.equal(index.matching("ns", { b: "0" }).length, 6);
  assert.equal(groups.get("ns")?.size, 8);
});

test("indexed selectors agree with scans through deterministic Pod churn", () => {
  const { index, change, groups } = fixture({ minimumPods: 0, maxIndexes: 4, maxPostings: 40 });
  let seed = 42;
  const random = (limit: number): number => { seed = (seed * 1664525 + 1013904223) >>> 0; return seed % limit; };
  const selectors = [{ app: "a" }, { app: "b", tier: "web" }, { tier: "worker" }, { missing: "x" }, {}, null];
  for (let step = 0; step < 400; step++) {
    const namespace = `ns${random(3)}`, name = `p${random(35)}`;
    const previous = groups.get(namespace)?.get(name);
    const current = random(5) === 0 ? undefined : pod(namespace, name, {
      app: random(2) === 0 ? "a" : "b", tier: random(2) === 0 ? "web" : "worker",
    }, String(step));
    change(previous, current);
    for (const selector of selectors) {
      const expected = [...groups.get(namespace)?.values() ?? []].filter((object) => podMatchesSelector(selector, object));
      const actual = index.matching(namespace, selector);
      assert.deepEqual(names(actual), names(expected));
      for (const object of actual) assert.equal(groups.get(namespace)?.get(object.metadata.name!), object);
    }
  }
});

test("primed label indexes share a Pod scan and follow updates", () => {
  const { index, change, visits } = fixture({ minimumPods: 0, maxIndexes: 4, maxPostings: 20 });
  const pods = Array.from({ length: 6 }, (_, i) => pod("ns", `p${i}`, { [`key-${i % 3}`]: "yes" }));
  for (const object of pods) change(undefined, object);
  index.prime("ns", ["key-0", "key-1", "key-2", "missing"]);
  assert.equal(visits(), 6);
  for (let i = 0; i < 3; i++) assert.equal(index.matching("ns", { [`key-${i}`]: "yes" }).length, 2);
  assert.deepEqual(index.matching("ns", { missing: "yes" }), []);
  assert.equal(visits(), 6);
  const updated = pod("ns", "p0", { "key-1": "yes" }, "2");
  change(pods[0], updated);
  assert.equal(index.matching("ns", { "key-0": "yes" }).length, 1);
  assert.ok(index.matching("ns", { "key-1": "yes" }).includes(updated));
});

test("priming respects the posting budget and falls back to complete indexes", () => {
  const { index, change } = fixture({ minimumPods: 0, maxIndexes: 2, maxPostings: 3 });
  const pods = Array.from({ length: 3 }, (_, i) => pod("ns", `p${i}`, { a: "yes", b: "yes" }));
  for (const object of pods) change(undefined, object);
  index.prime("ns", ["a", "b"]);
  assert.deepEqual(names(index.matching("ns", { a: "yes" })), names(pods));
  assert.deepEqual(names(index.matching("ns", { b: "yes" })), names(pods));
});
