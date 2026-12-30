import assert from "node:assert/strict";
import test from "node:test";
import type { KubernetesObject } from "../../src/api/types.js";
import { podMatchesSelector } from "../../src/cluster/pod-label-index.js";
import { serviceEndpointSelector, ServiceSelectorIndex } from "../../src/cluster/service-selector-index.js";

function service(namespace: string, name: string, selector: Record<string, unknown>, type?: string): KubernetesObject {
  return { apiVersion: "v1", kind: "Service", metadata: { namespace, name }, spec: { selector, type } };
}

function pod(namespace: string, labels: Record<string, string>): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { namespace, name: "pod", labels } };
}

function fixture() {
  const groups = new Map<string, Map<string, KubernetesObject>>();
  let visits = 0;
  function* services(namespace: string): Iterable<KubernetesObject> {
    for (const object of groups.get(namespace)?.values() ?? []) { visits++; yield object; }
  }
  const index = new ServiceSelectorIndex(services, (namespace) => groups.get(namespace)?.size ?? 0);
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
  return { index, groups, change, visits: () => visits };
}

test("Service selector groups match Pods and follow selector changes", () => {
  const { index, change, visits } = fixture();
  const services = Array.from({ length: 80 }, (_, i) => service("ns", `svc-${i}`, { tier: "backend", app: `app-${i % 4}` }));
  for (const object of services) change(undefined, object);
  change(undefined, service("other", "foreign", { app: "app-0" }));
  const selected = pod("ns", { app: "app-0", tier: "backend" });
  const expected = services.filter((object) => podMatchesSelector(serviceEndpointSelector(object), selected))
    .map((object) => `ns/${object.metadata.name}`).sort();
  assert.deepEqual(index.matching(selected).sort(), expected);
  const built = visits();
  assert.equal(built, 80);
  assert.deepEqual(index.matching(selected).sort(), expected);
  assert.equal(visits(), built);

  change(services[0], service("ns", "svc-0", { app: "changed" }));
  change(services[4], undefined);
  change(services[8], service("ns", "svc-8", { app: "app-0" }, "ExternalName"));
  change(undefined, service("ns", "new", { app: "app-0" }));
  const matches = index.matching(selected);
  assert.equal(matches.includes("ns/svc-0"), false);
  assert.equal(matches.includes("ns/svc-4"), false);
  assert.equal(matches.includes("ns/svc-8"), false);
  assert.equal(matches.includes("ns/new"), true);
  assert.deepEqual(index.matching(pod("ns", { app: "changed" })), ["ns/svc-0"]);
  assert.deepEqual(index.matching(pod("other", { app: "app-0" })), ["other/foreign"]);
});

test("many selector shapes and malformed selectors use the scan fallback", () => {
  const { index, change, groups } = fixture();
  for (let i = 0; i < 70; i++) change(undefined, service("ns", `svc-${i}`, { [`key-${i}`]: "yes" }));
  change(undefined, service("ns", "invalid", { bad: 42 }));
  change(undefined, service("ns", "external", { "key-0": "yes" }, "ExternalName"));
  const selected = pod("ns", { "key-0": "yes", "key-69": "yes" });
  assert.deepEqual(index.matching(selected).sort(), ["ns/svc-0", "ns/svc-69"]);
  for (const object of [...groups.get("ns")!.values()].slice(1, 70)) change(object, undefined);
  assert.deepEqual(index.matching(selected), ["ns/svc-0"]);
  assert.deepEqual(index.matching({ ...selected, metadata: { namespace: "ns", labels: {} } }), []);
});

test("indexed and scanned Services agree through selector churn", () => {
  const { index, change, groups } = fixture();
  let seed = 7;
  const random = (limit: number): number => { seed = (seed * 1664525 + 1013904223) >>> 0; return seed % limit; };
  for (let i = 0; i < 70; i++) change(undefined, service("ns", `svc-${i}`, { app: `${i % 6}`, tier: "web" }));
  for (let step = 0; step < 250; step++) {
    const name = `svc-${random(90)}`, previous = groups.get("ns")?.get(name);
    const current = random(5) === 0 ? undefined : service("ns", name,
      random(2) ? { app: `${random(6)}`, tier: "web" } : { app: `${random(6)}` });
    change(previous, current);
    const selected = pod("ns", { app: `${random(6)}`, tier: random(2) ? "web" : "worker" });
    const expected = [...groups.get("ns")!.values()].filter((object) =>
      podMatchesSelector(serviceEndpointSelector(object), selected)).map((object) => `ns/${object.metadata.name}`).sort();
    assert.deepEqual(index.matching(selected).sort(), expected);
  }
  index.clear();
  assert.ok(index.matching(pod("ns", { app: "1", tier: "web" })).length > 0);
});
