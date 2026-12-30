import assert from "node:assert/strict";
import test from "node:test";
import { matchesLabels, parseLabelSelector } from "../../../src/api/selectors.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { AutoscalerSelectorIndex, type AutoscalerSelector } from "../../../src/cluster/autoscaler-selector-index.js";

test("autoscaler selector index agrees with full scans through updates and removals", () => {
  const selectors = ["", "app=web", "app==api,tier=front", "app in (web,api),tier!=edge", "app notin (web)",
    "!tier", "tier", "rank>2", "rank<4", "app in (a,b,c,d,e,f,g,h,i)", "app=web,app=api", "app=web,!tier"];
  const pods: KubernetesObject[] = Array.from({ length: 30 }, (_, i) => ({ apiVersion: "v1", kind: "Pod",
    metadata: { name: `pod-${i}`, namespace: i % 2 ? "one" : "two", labels: {
      ...(i % 5 ? { app: ["web", "api", "worker"][i % 3]! } : {}),
      ...(i % 4 ? { tier: ["front", "edge"][i % 2]! } : {}), rank: String(i % 6),
    } } }));
  const index = new AutoscalerSelectorIndex(), reference = new Map<string, AutoscalerSelector>();
  for (let step = 0; step < 180; step++) {
    const key = `hpa-${(step * 7) % 23}`;
    if (step % 9 === 0) {
      assert.equal(index.delete(key), reference.delete(key));
    } else {
      const entry = { namespace: step % 3 ? "one" : "two", name: key,
        selector: parseLabelSelector(selectors[(step * 11) % selectors.length]!) };
      index.set(key, entry);
      reference.set(key, entry);
      assert.equal(index.get(key), entry);
      assert.equal(index.has(key), true);
    }
    for (const namespace of ["one", "two", "missing"]) {
      const selected = pods.filter((pod) => pod.metadata.namespace === namespace && Number(pod.metadata.name!.slice(4)) % 3 === step % 3);
      const expected = [...reference.values()].filter((entry) => entry.namespace === namespace &&
        selected.some((pod) => matchesLabels(pod, entry.selector))).map((entry) => entry.name).sort();
      assert.deepEqual(index.selecting(namespace, selected), expected);
    }
    assert.deepEqual([...index.keys()].sort(), [...reference.keys()].sort());
  }
});

test("autoscaler selector index updates full requirements with an unchanged anchor", () => {
  const index = new AutoscalerSelectorIndex();
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { labels: { app: "web", tier: "front" } } };
  index.set("a", { namespace: "one", name: "first", selector: parseLabelSelector("app=web,tier=front") });
  assert.deepEqual(index.selecting("one", [pod]), ["first"]);
  index.set("a", { namespace: "one", name: "second", selector: parseLabelSelector("app=web,tier=edge") });
  assert.deepEqual(index.selecting("one", [pod]), []);
  index.set("a", { namespace: "two", name: "third", selector: parseLabelSelector("app in (web,api)") });
  assert.deepEqual(index.selecting("one", [pod]), []);
  assert.deepEqual(index.selecting("two", [pod]), ["third"]);
  assert.equal(index.delete("a"), true);
  assert.deepEqual(index.selecting("two", [pod]), []);
});

test("autoscaler selector index handles many label keys and inherited labels", () => {
  const index = new AutoscalerSelectorIndex();
  const entries = Array.from({ length: 24 }, (_, i) => ({ namespace: "ns", name: `hpa-${i}`,
    selector: parseLabelSelector(`key-${i}=yes`) }));
  for (const entry of entries) index.set(entry.name, entry);
  const inherited = Object.create({ "key-3": "yes" }) as Record<string, string>;
  const own = Object.defineProperty({ "key-4": "yes" }, "key-7", { value: "yes", enumerable: false });
  const pods = [inherited, own, { "key-22": "yes" }].map((labels): KubernetesObject => ({
    apiVersion: "v1", kind: "Pod", metadata: { labels },
  }));
  const expected = entries.filter((entry) => pods.some((pod) => matchesLabels(pod, entry.selector))).map((entry) => entry.name).sort();
  assert.deepEqual(index.selecting("ns", pods), expected);
});
