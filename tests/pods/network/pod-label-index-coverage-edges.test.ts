import assert from "node:assert/strict";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import { PodLabelIndex } from "../../../src/cluster/pod-label-index.js";

function pod(name: string, labels: Record<string, string>): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "ns", labels } };
}

test("default index thresholds fall back to scanning and malformed label values never match", () => {
  const valid = pod("valid", { tier: "backend" });
  const malformed = pod("malformed", { tier: 7 as unknown as string });
  let visits = 0;
  const index = new PodLabelIndex(function* () {
    for (const item of [valid, malformed]) { visits++; yield item; }
  }, () => 2);

  assert.deepEqual(index.matching("ns", { tier: "backend" }), [valid]);
  assert.equal(visits, 2);

  const malformedIndex = new PodLabelIndex(() => [malformed], () => 1, { minimumPods: 0 });
  assert.deepEqual(malformedIndex.matching("ns", { tier: "7" }), []);
});

test("oversized selector indexes evict old skip entries while preserving scan results", () => {
  const pods = [pod("one", { a: "match", b: "match", c: "match" }), pod("two", { a: "match", b: "match", c: "match" })];
  const index = new PodLabelIndex(() => pods, () => pods.length, { minimumPods: 0, maxIndexes: 1, maxPostings: 1 });

  assert.equal(index.matching("ns", { a: "match" }).length, 2);
  assert.equal(index.matching("ns", { b: "match" }).length, 2);
  assert.equal(index.matching("ns", { c: "match" }).length, 2);
});

test("removing the final indexed Pod removes its empty label bucket", () => {
  const first = pod("first", { tier: "backend" });
  const second = pod("second", { tier: "backend" });
  const pods = new Map([[first.metadata.name!, first], [second.metadata.name!, second]]);
  const index = new PodLabelIndex(() => pods.values(), () => pods.size, { minimumPods: 0 });

  assert.equal(index.matching("ns", { tier: "backend" }).length, 2);
  pods.delete(first.metadata.name!);
  index.update(first, undefined);
  pods.delete(second.metadata.name!);
  index.update(second, undefined);

  assert.deepEqual(index.matching("ns", { tier: "backend" }), []);
});

test("priming handles disabled thresholds, empty keys and malformed label maps", () => {
  const skipped = new PodLabelIndex(() => [], () => 0);
  skipped.prime("ns", ["target"]);

  const empty = new PodLabelIndex(() => [], () => 0, { minimumPods: 0 });
  empty.prime("ns", []);

  const pods: KubernetesObject[] = [
    { apiVersion: "v1", kind: "Pod", metadata: { namespace: "ns", name: "without-labels" } },
    pod("non-string", { target: 7 as unknown as string, ignored: "value" }),
  ];
  const bounded = new PodLabelIndex(() => pods, () => pods.length, { minimumPods: 0, maxIndexes: 1 });
  bounded.prime("ns", ["target", "second-index"]);
  assert.deepEqual(bounded.matching("ns", { target: "7" }), []);
});
