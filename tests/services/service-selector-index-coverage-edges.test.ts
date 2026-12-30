import assert from "node:assert/strict";
import test from "node:test";
import type { KubernetesObject } from "../../src/api/types.js";
import { ServiceSelectorIndex } from "../../src/cluster/service-selector-index.js";

function service(namespace: string, name: string, selector: Record<string, string>): KubernetesObject {
  return { apiVersion: "v1", kind: "Service", metadata: { namespace, name }, spec: { selector } };
}

function pod(namespace: string, labels: Record<string, string> | undefined): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { namespace, name: "pod", ...(labels === undefined ? {} : { labels }) } };
}

test("Service selector indexes remove empty groups and keep bounded caches", () => {
  let current = Array.from({ length: 32 }, (_, index) => service("empty", `svc-${index}`, { app: "demo" }));
  const removalIndex = new ServiceSelectorIndex(() => current, () => current.length);
  assert.equal(removalIndex.matching(pod("empty", { app: "demo" })).length, 32);
  for (const previous of [...current]) {
    current = current.filter((item) => item !== previous);
    removalIndex.update(previous, undefined);
  }
  assert.deepEqual(removalIndex.matching(pod("empty", { app: "demo" })), []);

  current = Array.from({ length: 32 }, (_, index) => service("many-shapes", `base-${index}`, { app: "demo" }));
  const shapeIndex = new ServiceSelectorIndex(() => current, () => current.length);
  assert.equal(shapeIndex.matching(pod("many-shapes", { app: "demo" })).length, 32);
  for (let index = 0; index < 65; index++) {
    const next = service("many-shapes", `shape-${index}`, { [`key-${index}`]: "yes" });
    current.push(next);
    shapeIndex.update(undefined, next);
  }
  assert.equal(shapeIndex.matching(pod("many-shapes", { "key-0": "yes" })).length, 1);

  const oversized = new ServiceSelectorIndex((namespace) => Array.from({ length: 65 }, (_, index) =>
    service(namespace, `svc-${index}`, { [`key-${index}`]: "yes" })), () => 65);
  for (let index = 0; index < 129; index++) assert.equal(oversized.matching(pod(`skip-${index}`, {})).length, 0);

  const bounded = new ServiceSelectorIndex((namespace) => Array.from({ length: 32 }, (_, index) =>
    service(namespace, `svc-${index}`, { app: "demo" })), () => 32);
  for (let index = 0; index < 129; index++) assert.equal(bounded.matching(pod(`namespace-${index}`, { app: "demo" })).length, 32);

  assert.deepEqual(bounded.matching(pod("bad", undefined)), []);
  assert.deepEqual(bounded.matching({ apiVersion: "v1", kind: "Pod", metadata: { name: "missing-namespace", labels: {} } }), []);
});
